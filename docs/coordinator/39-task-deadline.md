# W-39 任务绝对截止时间 `deadline` 接线与活跃任务到期执行（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §4.3、§5.2、§9.4、§12.3、§14.3。
> 状态：2026-12-21 实现。编号按本轮指定为 W-39；补齐 `Task.Deadline` 只有持久化与
> queued 过期路径、调用方无法经 API 声明、活跃任务到期不自动失败且不取消 runtime 的断点。

## 1. 背景：模型与 SQL 已有 deadline，只有 queued 过期路径

DESIGN §4.3 的 `Task` 已包含 `Deadline *time.Time`，§5.2 的状态转换与 §14.3 的关键
验收用例写明：

> deadline：到期 → cancel + failed；不无限重试。

本项开始前，`tasks.deadline` 列、扫描/写入、`taskView.Deadline` 响应字段、
`ClaimTask` 的“deadline 未过才允许 claim”和 queued 任务的 `expireQueued` 已存在，
但存在三处断点：

1. `POST /v1/tasks` 的严格 JSON 解码请求结构没有 `deadline` 字段，调用方提交
   `deadline` 会得到 `400 invalid_request`（unknown field），无法经 API 设置截止时间；
2. 调度循环只在认领 queued 任务时检查 deadline，`scheduled`/`dispatching`/`running`/
   `retry_wait`/`aggregating` 等活跃状态任务超过 deadline 后不会自动失败，可能继续
   运行、重试或被自动迁移；
3. 派发器等待 turn 与崩溃对账时只检查单 attempt 的 `timeout`，不会因任务级 deadline
   取消 runtime；结果服务虽在 `shouldRetry` 拒绝 deadline 后的重试，但竞态下仍可能
   把迟到结果记成 `attempts_exhausted` 或 `awaiting_human`，或把迟到成功写成成功。

W-39 补齐这三处断点：deadline 可经 API 声明，对排队和活跃任务都生效，到期后取消
runtime 并稳定落到 `failed/deadline_exceeded`。

## 2. 实现

### 2.1 `POST /v1/tasks` 接受并校验可选 `deadline`

`internal/api/tasks.go`：

- `createTaskRequest` 新增可选字段 `Deadline *time.Time`（JSON 字段 `deadline`），
  沿用严格解码（`DisallowUnknownFields` 与单对象校验）。`encoding/json` 对
  `time.Time` 只接受 RFC3339/RFC3339Nano 字符串，非字符串（如数字）或非法时间
  文本返回 `400 invalid_request`，不创建任务；省略或 `null` 表示未设置。
- 合法值在创建时归一化为 UTC 写入 `domain.Task.Deadline`，经既有 `CreateTask`
  持久化到 `tasks.deadline`（毫秒整数列，无需新增迁移）；`taskView.Deadline`
  在详情/列表响应中按既有 `omitempty` 返回 UTC 时间，未设置时省略该键。
- 幂等哈希使用原始请求体 SHA-256：相同 `Idempotency-Key` 下修改 `deadline` 得到
  `409 idempotency_conflict`，相同 body 重放返回原任务（含原 deadline）。
- 过去时间文本同样被接受（不额外拒绝）：任务入队后由调度器按 queued 过期路径立即
  失败为 `failed/deadline_exceeded`，不产生 attempt/runtime 调用。这与既有 queued
  过期语义一致，也避免客户端与协调者时钟偏差导致创建失败。

### 2.2 存储：列出非终态过期任务并原子过期活跃任务

新增 `internal/store/deadline.go`，并在 `store.Store` 接口追加两个方法（仅
`store.DB` 实现，业务模块仍不直接写 SQL）：

- `ListExpiredTasks(ctx, now, limit)`：查询 `deadline IS NOT NULL AND deadline <= now`
  且状态不是 `succeeded/failed/cancelled/awaiting_human` 的任务，按
  `deadline, id` 升序返回，单次上限 200。`awaiting_human` 在 §5.2 中是等待人工
  处理的终态（只能人工 retry），不参与自动截止失败。
- `ExpireTask(ctx, id, now)`：在一个写事务内重新读取任务，校验任务非终态且
  `deadline` 已到（否则返回 `domain.ErrConflict`，不会误伤刚完成或尚未到期的任务）；
  随后：
  1. 将任务置为 `failed`、`state_reason/error.code = deadline_exceeded`、
     `Retryable=false`、`finished_at = now`、清空 `next_attempt_at` 与 lease；
  2. 将 `dispatching`/`running` 的活跃 attempt 同事务置为 `failed`，写入同样的
     `deadline_exceeded` 错误与 `finished_at`；
  3. 校验状态机转换；本次同时把 `scheduled -> failed` 与 `retry_wait -> failed`
     补入 `domain.TaskTransitions`，使派发/退避中的任务也能直接到期失败；
  4. 追加 `task.failed` 事件，payload 含 `task_id`、`state`、`code=deadline_exceeded`
     与活跃 attempt 的 `attempt`/`attempt_id`；
  5. 返回更新后的任务与“过期前处于活跃状态”的 attempts，供调度器后台取消 runtime。

任务终态与 attempt 终态在同一事务提交，保证后续 worker 的 `FinishAttempt`
（状态 CAS）或迟到结果上报得到 `ErrConflict/ErrAlreadyFinished`，不会把已过期的
attempt/任务改回运行/成功或再排一次重试。

`queued` 任务仍走调度器既有 `expireQueued` 路径：CAS 将 queued 置为
`failed/deadline_exceeded`，错误消息保留“task deadline passed before dispatch”，
写 `task.failed` 与 `task.expired` 审计，不创建 attempt。

### 2.3 调度器：每轮队列/对账先执行 deadline，再取消活跃 runtime

`internal/scheduler/scheduler.go`：

- 新增 `expireDeadlines(ctx, now)`，在 `queueTick` 开头（`PromoteDueRetries`、
  自动迁移与 claim 之前）及 `reconcileTick` 开头调用。queued 过期任务走
  `expireQueued`；其余过期任务走 `expireActiveTask`：
  - 调用 `Store.ExpireTask` 原子落库；
  - 写审计 `task.expired`（detail 含 `state=failed`、`previous_state`、
    `code=deadline_exceeded`、`deadline`），记录日志并 `signalWake`；
  - 若返回带 `runtime_session_id` 的活跃 attempts，则复用既有
    `cancelRuntimeAsync`：用 `context.WithoutCancel` 在后台并行调用
    `Dispatcher.Cancel`，受 `Options.CancelTimeout`（默认 5s）约束、`Stop` 等待；
    runtime 取消失败或超时按 W-32 语义追加 `cancel_error` 事件，不回滚终态；
  - 只对 `healthy`/`degraded`/`draining` 节点发 runtime 取消；节点不可达时以
    数据库终态为准。
- `claimOne` 对 deadline 的判断统一改用 `domain.Task.DeadlineExceeded`，与存储层
  和结果服务保持同一边界（`now >= deadline`）。
- 并发安全：queue 与 reconcile 两个循环可能同时看到同一过期任务，`expireQueued`
  的版本 CAS 与 `ExpireTask` 事务内终态检查保证只有一个赢家，另一个得到
  `ErrConflict` 并被静默忽略，不重复写 `task.failed` 或重复取消；超过单批 200 条
  的任务在后续轮次继续收敛。

### 2.4 派发器、platoon 与结果服务：deadline 优先于 attempt timeout 与重试/人工等待

`internal/domain/task.go` 新增 `Task.DeadlineExceeded(now)`（`Deadline != nil &&
!now.Before(*Deadline)`），供 store/claim/scheduler/results/dispatcher 共用。

`internal/scheduler/dispatcher.go`（agent-runtime HTTP 派发器）：

- `Dispatch` 在建 runtime 会话前、持久化 session 后、提交 turn 后检查 deadline；
  `Reconcile` 在恢复/查询前检查，并在可用时先取消已持久化的 runtime session；
  `awaitPrecheck`、`pollTurn`、`handleRuntimeEvent` 在轮询/SSE 处理前检查。
- 到期统一走 `failDeadline`：取消 session（如有）并经 `results.Service` 上报
  `AttemptFailed` 独占错误码 `deadline_exceeded`、消息 `task deadline passed`、
  `Retryable=false`；因此任务 deadline 比单 attempt 的 `timeout` 更优先，也不会走
  `task_timeout` 的 `retry_on_timeout` 重试。

`internal/runtime/platoon/dispatcher.go`：

- `Dispatch` 在提交前、`Reconcile` 在恢复前、`housekeeping` 在轮询时检查
  deadline；到期通过 `cancelRemote` 取消 platoon 任务并上报不可重试的
  `deadline_exceeded`。

`internal/results/service.go`：

- `ReportAttempt` 读取任务后若 deadline 已到且任务非终态，直接把上报归一为
  `AttemptFailed/deadline_exceeded`（清空结果，保留 usage），避免迟到成功落成
  attempt succeeded 或被错误分类。
- `aggregateTask` 在冻结结果后增加任务级截止检查：若 `now >= t.Deadline` 且任务
  不是 `awaiting_human`，无论上报的是可重试失败还是迟到成功，均以
  `deadline_exceeded`、`Retryable=false` 失败，不消耗 `infra_failures` 预算、不写
  `task.retry`、不因 `on_exhausted=human` 转入 `awaiting_human`；`evaluateParent`
  在父子汇聚时对已过 deadline 的父任务同样只允许失败。
- `shouldRetry` 使用 `DeadlineExceeded` 拒绝截止后的重试；`PromoteDueRetries` 对
  已过 deadline 的 `retry_wait` 任务不再等待退避，立即提升回 `queued` 以便下一轮
  过期扫描将其失败，不在退避期间滞留。
- `deadline_exceeded` 不属于 `domain.IsInfraFailureCode`，也不计入节点派发失败熔断。

## 3. 测试

- `internal/api/tasks_test.go`
  - `TestCreateTaskDeadlineValidationAndView`：省略 deadline 不返回字段；带非 UTC
    时区的 RFC3339 deadline 创建后存储值与详情/列表返回值等于原时刻并归一化为 UTC；
    过去时间 deadline 被接受并原样持久化；`"tomorrow"`、非法日期、数字、空字符串均
    返回 `400 invalid_request` 且不创建任务。
- `internal/store/deadline_w39_test.go`
  - `TestW39ListExpiredTasksAndExpireTask`：未到 deadline 不列出；到期前
    `ExpireTask` 返回 `ErrConflict`；到期时任务与活跃 attempt 同事务失败为
    `deadline_exceeded`、清 lease/next attempt、返回带 session 的活跃 attempt、
    写含 `attempt_id` 的 `task.failed` 事件；重复过期返回 `ErrConflict`；过期后迟到
    的 `FinishAttempt(succeeded)` 返回 `ErrConflict`，任务/attempt 保持失败。
  - `TestW39ExpireRetryWaitAndQueuedTasks`：`retry_wait` 可经新增转换直接到期失败。
- `internal/results/deadline_w39_test.go`
  - `TestW39ReportAttemptAfterDeadlineFailsWithoutRetry`：deadline 已过时，可重试失败
    与迟到成功都落为 `failed/deadline_exceeded`、非重试、`next_attempt_at=nil`、
    `infra_failures=0`，即使设置 `on_exhausted=human` 也不进入 `awaiting_human`，
    事件流无 `task.retry`。
  - `TestW39ReportAttemptBeforeDeadlineStillRetries`：deadline 未到时正常的可重试
    错误仍进入 `retry_wait`，不误伤正常任务。
- `internal/scheduler/deadline_w39_test.go`
  - `TestW39ExpireDeadlinesFailsActiveTaskAndCancelsRuntime`：驱动
    `expireDeadlines`，活跃任务与 dispatching attempt 一次性失败、事件只写一次、
    `Dispatcher.Cancel` 以原 session 异步调用一次，重复扫描不重复取消/写事件。
  - `TestW39ExpireDeadlinesFailsQueuedTaskWithoutCancel`：queued 过期任务不创建
    attempt，也不发 runtime 取消。
- `internal/runtime/platoon/dispatcher_w39_test.go`
  - `TestW39PlatoonDispatchDeadlineFailsBeforeSubmit`：过期任务在 `Dispatch` 不调用
    platoon submit/get/cancel，直接落 `failed/deadline_exceeded`。
  - `TestW39PlatoonReconcileDeadlineCancelsAndFails`：过期任务在 `Reconcile` 先取消
    platoon 任务（cancel 1 次、无 submit/get），再落 `deadline_exceeded`。
- `internal/e2e/deadline_w39_test.go`（真实 store/registry/results/scheduler/HTTP
  dispatcher/API + fake runtime）
  - `TestE2EW39TaskDeadlineExpiresRunningTask`：running 任务到期后落
    `failed/deadline_exceeded`、仅 1 个 attempt 且非重试、未提交第二次 turn、
    runtime 收到 cancel 且 session 变为 `cancelled`、`GET /v1/tasks/{id}/events`
    回放包含 `task.failed` 与 `deadline_exceeded`、无 `task.retry`。
  - `TestE2EW39TaskDeadlineExpiresQueuedTask`：已过期任务创建后直接失败，不路由、
    不建 attempt、不向 runtime 提交 turn。
  - `TestE2EW39TaskWithFutureDeadlineStillSucceeds`：未来 deadline 不影响正常完成，
    任务成功且返回结果与 deadline。
- `internal/domain/state_test.go` 合法转换用例补充 `scheduled -> failed`、
  `retry_wait -> failed`。

## 4. 兼容性与边界

- 不新增 SQLite 迁移（复用既有 `tasks.deadline` 列），`schema_version` 仍为 9；
  不新增配置项，不改变任何既有 HTTP 路由或响应信封。
- `POST /v1/tasks` 新增可选 `deadline` 字段；未提供时行为不变。请求体严格解码，
  非法时间文本/类型返回 `400 invalid_request`。
- deadline 是任务级绝对边界：`awaiting_human` 属于等待人工处理的终态，不自动过期；
  父任务到期只失败父任务自身，不隐式递归取消子任务；人工 `POST /v1/tasks/{id}/retry`
  不修改已存在的 deadline，若 deadline 仍已过期，任务会在后续队列轮次再次立刻到期
  失败，需要新截止时间时应创建新任务。
- 到期失败只写既有 `task.failed` 事件（payload 带 `code=deadline_exceeded`）与既有
  `task.expired` 审计动作，不新增事件类型；runtime 取消失败沿用 W-32 的
  `cancel_error` 事件与有界后台取消语义。
- 活跃任务过期时 attempt 状态为 `failed`（错误 `deadline_exceeded`），不是
  `cancelled`/`lost`；任务终态为 `failed`，符合 §14.3 “cancel + failed” 的 runtime
  取消与任务失败口径。

## 5. 验证记录

- `gofmt -l internal cmd`：无输出；
- `CGO_ENABLED=0 go build ./...`：PASS；
- `go vet ./...`：PASS；
- `go test ./... -count=1`：PASS（无失败/无 transient rerun；`internal/e2e`
  31.283s、`internal/api` 17.739s、`internal/results` 17.198s、`internal/store`
  17.941s、`internal/scheduler` 11.278s、`internal/runtime/platoon` 10.908s、
  `internal/contract` 11.541s、`internal/migration` 11.261s、`internal/registry`
  11.429s、`cmd/agent-fleet` 11.258s，其余包均 `ok`）。
