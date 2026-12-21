# W-40 任务绝对截止时间 `deadline` 接线与活跃任务到期执行（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §4.3、§5.2、§12.3、§14.3。
> 状态：2026-12-21 实现。编号按本轮指定为 W-40（W-39 由其他分支占用）。

## 1. 背景：模型与 SQL 已有 deadline，只有 queued 过期路径

DESIGN §4.3 的 `Task` 已经包含 `Deadline *time.Time`，§5.2 的状态图与转换表、
§12.3 的任务创建输入都承诺了任务级绝对截止时间，§14.3 的关键验收用例写明：

> deadline：到期 → cancel + failed；不无限重试。

本项开始前，`tasks.deadline` 列、扫描/写入、`taskView.Deadline` 响应字段、
`ClaimTask` 的“deadline 未过才允许 claim”以及 queued 任务的 `expireQueued` 已存在，
但存在三处断点：

1. `POST /v1/tasks` 的严格 JSON 解码请求结构没有 `deadline` 字段，调用方提交
   `deadline` 会得到 `400 invalid_request`（unknown field），无法通过 API 设置截止时间；
2. 调度循环只在认领 queued 任务时检查 deadline，`scheduled`/`dispatching`/`running`/
   `retry_wait`/`aggregating` 等活跃状态的任务即使超过 deadline 也不会自动失败，
   可能继续运行、重试或被自动迁移；
3. 派发器等待 turn 与崩溃对账时只检查单 attempt 的 `timeout`，不会因任务级
   deadline 取消 runtime turn；结果服务虽在 `shouldRetry` 中拒绝 deadline 后的重试，
   但竞态下仍可能把迟到结果记成 `attempts_exhausted` 或 `awaiting_human`。

W-40 补齐这三处断点，让 deadline 从“只能由内部写入的字段”变成可经 API 声明、
对排队与活跃任务都生效、到期后取消 runtime 并稳定落到 `failed/deadline_exceeded`
的完整契约。

## 2. 实现

### 2.1 `POST /v1/tasks` 接受并校验可选 `deadline`

`internal/api/tasks.go`：

- `createTaskRequest` 新增可选字段 `Deadline *time.Time`（JSON 字段 `deadline`），
  沿用现有的严格解码（`DisallowUnknownFields` 与单对象校验）。`encoding/json`
  对 `time.Time` 只接受 RFC3339/RFC3339Nano 字符串，非字符串或非法时间文本返回
  `400 invalid_request`，不会创建任务；`null` 与省略等同未设置 deadline。
- 合法值在创建时归一化为 UTC 后写入 `domain.Task.Deadline`，经既有 `CreateTask`
  持久化到 `tasks.deadline`（毫秒整数列，无需新增迁移）；`taskView.Deadline`
  在详情/列表响应中按既有 `omitempty` 返回 UTC 时间。
- 幂等哈希使用原始请求体 SHA-256，因此相同 `Idempotency-Key` 下修改 `deadline`
  会得到 `409 idempotency_conflict`，相同 body 重放返回原任务（含原 deadline）。
- 接受已过期的时间文本（不额外拒绝过去时间）：任务入队后由调度器按下一节规则
  立即失败为 `failed/deadline_exceeded`，不产生 attempt/runtime 调用。这与
  queued 过期路径的既有语义一致，也避免客户端/协调者时钟偏差导致创建失败。

### 2.2 存储：列出非终态过期任务并原子过期活跃任务

新增 `internal/store/deadline.go`，并在 `store.Store` 接口追加两个方法（仅 `store.DB`
实现，业务模块仍不直接写 SQL）：

- `ListExpiredTasks(ctx, now, limit)`：查询 `deadline IS NOT NULL AND deadline <= now`
  且状态不是 `succeeded/failed/cancelled/awaiting_human` 的任务，按 `deadline, id`
  升序返回，单次上限 200。`awaiting_human` 在 §5.2 中是终态（只能人工 retry），
  因此不参与自动截止失败。
- `ExpireTask(ctx, id, now)`：在一个写事务内重新读取任务，校验非终态且
  `deadline` 已到（否则返回 `domain.ErrConflict`，不会误伤刚完成或尚未到期的任务）；
  随后：
  1. 将任务置为 `failed`、`state_reason/error.code = deadline_exceeded`、
     `Retryable=false`、`finished_at = now`、清空 `next_attempt_at` 与 lease；
  2. 将 `dispatching`/`running` 的活跃 attempt 同事务置为 `failed`，写入同样的
     `deadline_exceeded` 错误与 `finished_at`；
  3. 校验状态机转换（本次同时把 `scheduled -> failed` 与 `retry_wait -> failed`
     补入 `domain.TaskTransitions`，使任务在派发/退避阶段也能直接到期失败）；
  4. 追加 `task.failed` 事件，payload 含 `task_id`、`state`、`code=deadline_exceeded`
     与活跃 attempt 的 `attempt`/`attempt_id`；
  5. 返回更新后的任务与“过期前处于活跃状态”的 attempts，供调度器后台取消 runtime。

同一事务提交任务终态与 attempt 终态，保证后续 worker 的 `FinishAttempt`
（状态 CAS）或迟到结果上报返回 `ErrConflict/ErrAlreadyFinished`，不会把已过期的
attempt/任务改回 running/succeeded 或再排一次重试。

`queued` 任务仍走调度器既有 `expireQueued` 路径：CAS 将 queued 置为
`failed/deadline_exceeded`，错误消息保留“task deadline passed before dispatch”，
写 `task.failed` 与 `task.expired` 审计，不创建 attempt。

### 2.3 调度器：每轮队列/对账先执行 deadline，再取消活跃 runtime

`internal/scheduler/scheduler.go`：

- 新增 `expireDeadlines(ctx, now)`，在 `queueTick` 开头（在 `PromoteDueRetries`、
  自动迁移与 claim 之前）以及 `reconcileTick` 开头调用。queued 过期任务走
  `expireQueued`；其余过期任务走新增 `expireActiveTask`：
  - 调用 `Store.ExpireTask` 原子落库；
  - 写审计 `task.expired`（detail 含 `previous_state`、`state=failed`、
    `code=deadline_exceeded`、`deadline`），记录日志并 `signalWake`；
  - 若返回了带 `runtime_session_id` 的活跃 attempts，则复用既有
    `cancelRuntimeAsync`：用 `context.WithoutCancel` 在后台并行调用
    `Dispatcher.Cancel`，受 `Options.CancelTimeout`（默认 5s）约束、`Stop` 会等待；
    runtime 取消失败或超时按 W-32 语义追加 `cancel_error` 事件，不回滚终态；
  - 一如既往只对 `healthy`/`degraded`/`draining` 节点发 runtime 取消，节点不可达时
    以数据库终态为准。
- 并发安全：queue 与 reconcile 两个循环可能同时看到同一过期任务；`expireQueued`
  的版本 CAS 与 `ExpireTask` 的事务内终态检查保证只有一个赢家，另一个得到
  `ErrConflict` 并被静默忽略，不会重复写 `task.failed` 或重复取消。
- 超过单批 200 条的过期任务在后续轮次继续收敛；最终一致地全部失败。

### 2.4 派发器与结果服务：deadline 优先于 attempt timeout 与重试/人工等待

`internal/scheduler/dispatcher.go`：

- 新增 `deadlinePassed(task, now)`（`Deadline != nil && !now.Before(*Deadline)`），
  `Reconcile` 与 `awaitPrecheck` 在 `timedOut` 之前检查：
  到期即 `cancelSession` 并上报 `AttemptFailed`，错误码
  `deadline_exceeded`、消息 `task deadline passed`、`Retryable=false`。
  因此任务 deadline 比单 attempt 的 `timeout` 更优先，且不会触发
  `task_timeout` 的 `retry_on_timeout` 重试。
- 既有 `awaitPrecheck` 对终态任务的检查、`markRunning` 对 `failed/cancelled/
  succeeded` 的 `errTaskInactive` 检查与 session 取消路径保持不变，已过期的活跃
  worker 最终会退出且不会推进任务状态。

`internal/results/service.go`：

- `aggregateTask` 在冻结结果后增加任务级绝对截止检查：若 `now >= t.Deadline` 且
  任务不是 `awaiting_human`，无论上报的是可重试失败还是迟到成功，都直接以
  `deadline_exceeded`、`Retryable=false` 失败，不消耗 `infra_failures` 预算、不写
  `task.retry`、不因 `on_exhausted=human` 转入 `awaiting_human`。
- 这补齐了“结果上报与调度器过期事务并发/稍后到达”的竞态：调度器先赢则 attempt
  CAS 让上报得到 `ErrAlreadyFinished`；结果服务先读后写时，也会在任务 CAS 冲突后
  重读已终态任务并保持 `failed/deadline_exceeded`。

`deadline_exceeded` 不属于 `domain.IsInfraFailureCode`，也不计入
`IsNodeDispatchFailureCode` 的节点熔断失败，因此任务自身超期不会消耗基础设施
预算或把健康节点降级/隔离。

## 3. 测试

- `internal/api/deadline_test.go`
  - `TestCreateTaskAcceptsDeadline`：带非 UTC 时区的 RFC3339 `deadline` 创建成功后，
    存储值与 `GET /v1/tasks/{id}` 返回值都等于原时刻且归一化为 UTC。
  - `TestCreateTaskRejectsInvalidDeadline`：`"tomorrow"` 与非字符串数字均返回
    `400 invalid_request`，且没有任务落库。
- `internal/store/deadline_test.go`
  - `TestListExpiredTasksAndExpireTask`：未来/未到 deadline 不列出；`ExpireTask`
    在到期前返回 `ErrConflict`；到期时任务与活跃 attempt 同事务失败为
    `deadline_exceeded`、清 lease/next attempt、返回带 session 的活跃 attempt、
    写入含 `attempt_id` 的 `task.failed` 事件；重复过期返回 `ErrConflict`；
    过期后迟到的 `FinishAttempt(succeeded)` 返回 `ErrConflict` 且任务/attempt 保持
    失败与 `deadline_exceeded`，不被覆盖。
- `internal/results/service_test.go`
  - `TestReportAttemptAfterDeadlineFailsWithoutRetry`：deadline 已过时，可重试失败
    与迟到成功都落为 `failed/deadline_exceeded`、非重试、`next_attempt_at=nil`、
    `infra_failures=0`，即使配置了 `on_exhausted=human` 也不进入 `awaiting_human`，
    事件流没有 `task.retry`。
- `internal/scheduler/deadline_test.go`
  - `TestExpireDeadlinesFailsActiveTaskAndCancelsRuntime`：直接驱动调度器
    `expireDeadlines`，活跃任务与 dispatching attempt 在到期后一次性失败、事件只写
    一次、`Dispatcher.Cancel` 以原 session 异步调用一次，重复扫描不重复取消/写事件。
- `internal/e2e/deadline_test.go`（真实 store/registry/results/scheduler/HTTP
  dispatcher/API + fake runtime）
  - `TestE2ETaskDeadlineExpiresRunningTask`：running 任务到期后 `failed`/
    `deadline_exceeded`、仅 1 个 attempt 且非重试、未提交第二次 turn、runtime 收到
    cancel 且 session 变为 `cancelled`、`GET /v1/tasks/{id}/events` 回放包含
    `task.failed` 与 `deadline_exceeded`、无 `task.retry`。
  - `TestE2ETaskDeadlineExpiresQueuedTask`：已过期任务创建后直接失败，不路由、
    不建 attempt、不向 runtime 提交 turn。
  - `TestE2ETaskWithFutureDeadlineStillSucceeds`：未来 deadline 不影响正常完成，
    任务成功且返回结果。
- 既有 `internal/domain/state_test.go` 的合法转换用例补充
  `scheduled -> failed`、`retry_wait -> failed`；全量既有测试保持通过。

## 4. 兼容性与边界

- 不新增 SQLite 迁移（复用既有 `tasks.deadline` 列），`schema_version` 仍为 9；
  不新增配置项，不改变任何既有 HTTP 路由或响应信封。
- `POST /v1/tasks` 新增可选 `deadline` 字段；未提供时行为完全不变。请求体严格
  解码，非法时间文本/类型返回 `400 invalid_request`。
- deadline 是任务级绝对边界：`awaiting_human` 按 §5.2 属于等待人工处理的终态，
  不自动过期；父任务到期只失败父任务自身，子任务按各自 deadline/生命周期独立处理，
  不做隐式递归取消；人工 `POST /v1/tasks/{id}/retry` 不修改已存在的 `deadline`，
  若 deadline 仍已过期，任务会在后续队列轮次再次立刻到期失败，需要新截止时间时应
  创建新任务。
- 到期失败只写现有 `task.failed` 事件（payload 带 `code=deadline_exceeded`）与既有
  `task.expired` 审计动作，不新增事件类型；runtime 取消失败沿用 W-32 的
  `cancel_error` 事件与有界后台取消语义。
- 活跃任务过期时 attempt 状态为 `failed`（错误 `deadline_exceeded`），不是
  `cancelled`/`lost`；任务终态为 `failed`，符合 §14.3“cancel + failed”的 runtime
  取消与任务失败口径。

## 5. 验证记录

- `gofmt -l`（检查 `cmd/agent-fleet` 与 `internal/` 下 Go 文件）：无输出；
- `go build ./...`：PASS；
- `go vet ./...`：PASS；
- `go test ./... -count=1`：rebase 到最新 `origin/main` 后执行；首次在系统 load
  average 3.97/4.00/2.27 下 `internal/e2e` 的
  `TestE2ECancelParentChildCancelsRuntime` 偶发失败（`e2e_test.go:400: runtime session
  status = "running", want cancelled`），按偶发红处理串行重跑一次：在 load average
  12.95/6.33/3.17 下全绿（共 312 个顶层 `Test*`，总耗时 `ok` 各包：
  `cmd/agent-fleet` 3.430s、`internal/api` 12.661s、`internal/e2e` 36.661s、
  `internal/results` 4.121s、`internal/scheduler` 3.386s、`internal/store` 19.488s，
  其余包 `ok`）。
