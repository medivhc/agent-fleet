# W-32 异步有界取消与 cancel_error 事件（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §4.5、§5.4、§8.5、§12.5。
> 状态：2026-12-21 实现。本文件记录 §5.4 取消语义的补全，不改变任何既有
> 工作包编号。

## 1. 背景：文档承诺的取消语义尚未落地

DESIGN §5.4 对 `POST /v1/tasks/{id}/cancel` 的要求是：

1. 事务内先把任务树（先子后父）改成 `cancelled` 并写 `task.cancelled`；
2. 对 active attempt 异步 `POST /v1/sessions/{id}/cancel`，不等待 runtime 真正停止
   （有上限 5s 的后台等待）；
3. 若 runtime 取消失败，记录 `cancel_error` 事件，不影响终态。

W-31 及之前的实现只满足第 1 条。`scheduler.Cancel` 在提交终态后**同步**遍历
收集到的 active attempts，逐个调用 `Dispatcher.Cancel`；`HTTPDispatcher.Cancel`
每次请求超时 15s，因此一个任务树里有 N 个活跃 attempt 时，API 请求（以及 W-31 的
drain `cancel_running`）最多会被拖住 N×15s。失败时也只写日志，没有 `cancel_error`
事件；节点已经 offline/quarantined 时仍会向不可达节点发取消请求。

## 2. 实现

### 2.1 事件类型

- `internal/domain/events.go` 新增稳定事件常量
  `EventTaskCancelError = "cancel_error"`。
- 该事件只追加到 `task_events`，不经过任务状态机、不改变任务/attempt 终态；
  SSE `GET /v1/tasks/{id}/events` 会按普通任务事件自动回放。
- payload 字段：`task_id`、`attempt_id`、`attempt`、`node_id`、`session_id`、
  `error`。`attempt_id` 同时写入事件行的 `attempt_id` 列。

### 2.2 调度器：先落终态，再后台有界取消

- `scheduler.Options` 新增 `CancelTimeout`，零值在 `New` 中回落为 **5s**。
- `scheduler.Cancel` 的顺序改为：
  1. 提交前收集任务树内非终态且带 `runtime_session_id` 的 active attempts
     （保持既有 `collectActiveAttempts` 遍历，含子任务）；
  2. 调用 `Store.CancelTask`：在单个事务里把任务树标为 `cancelled`、将
     `dispatching/running` attempts 标为 `lost`、写 `task.cancelled` 并返回计数；
  3. 立即 `signalWake()` 并返回计数，不再等待任何 runtime 请求；
  4. 仅当 `Dispatcher` 已配置且存在 active attempts 时，调用
     `cancelRuntimeAsync` 启动后台取消。
- `cancelRuntimeAsync` 先用 `context.WithoutCancel(ctx)` 去掉 HTTP 请求取消信号
  （handler 返回后请求 ctx 会被取消，不能影响后台取消），再对每个 attempt：
  - 节点可达性检查 `GetNode`：`healthy`/`degraded`/`draining` 才发 runtime cancel；
    `offline`/`quarantined`/`pending` 或节点缺失则跳过（attempt 已由
    `Store.CancelTask` 标为 `lost`，依赖 runtime 崩溃恢复）。
    `draining` 必须允许取消，否则 W-31 的 `drain {"cancel_running":true}` 会只标
    终态而无法通知 runtime。
  - 每个 attempt 一个 goroutine，用 `context.WithTimeout(base, CancelTimeout)`
    调用 `Dispatcher.Cancel`；各 attempt 并行，整个任务树的取消等待上限仍是
    `CancelTimeout` 而不是 N×超时。
  - 返回错误时 `recordCancelError` 使用独立的 2s 上下文（父上下文此时可能已被
    超时取消）追加 `cancel_error` 事件，并打 Warn 日志；任务和 attempt 终态保持不变。
- 后台 goroutine 通过独立 `bg sync.WaitGroup` 跟踪：仅当调度器处于 `running`
  时在 `s.mu` 下 `Add(1)`，`Stop` 在等待 dispatch workers 后一并等待 `bg`，
  因此优雅关闭会在 shutdown grace 内收尾后台取消，且不会与 `Wait` 发生
  Add 竞态。未 `Start` 的调度器（例如单元测试）不纳入 Stop 等待。

### 2.3 超时口径

DESIGN §5.4 要求后台等待上限 5s，§8.5 的表格仍写“取消 15s”。W-32 的落地口径：

- 调度器路径（API/drain 触发的异步取消）由 `Options.CancelTimeout` 的默认 5s
  作为传给 `Dispatcher.Cancel` 的上下文 deadline，所以有效上限是 5s；
- `HTTPDispatcher.Cancel` 内部原有的 15s `context.WithTimeout` 保留为直接调用或
  没有更短父 deadline 时的兜底，不会放宽调度器传入的 5s。

### 2.4 fake runtime 与 e2e 注入

`testutil.FakeRuntime` 新增 `SetFailCancel(bool)`：为 true 时
`POST /v1/sessions/{id}/cancel` 返回 `500 cancel_failed`，用于覆盖真实
`HTTPDispatcher.Cancel` 错误路径与 `cancel_error` 事件（不会增加 `CancelCalls`）。

## 3. 测试

- `internal/scheduler/cancel_test.go`（真实 SQLite store + 可控 fake dispatcher）
  - `TestCancelReturnsBeforeBackgroundRuntimeCancel`：dispatcher 的 Cancel 阻塞时，
    `scheduler.Cancel` 仍在 300ms 内返回 `(1, nil)`；返回时任务已是 `cancelled`、
    attempt 已是 `lost` 且 `finished_at` 非空；后台最终收到正确 attempt 并成功完成，
    不写 `cancel_error`。
  - `TestCancelRecordsCancelErrorEvent`：dispatcher 返回错误后最终出现
    `cancel_error` 事件，且 `task.cancelled` 在其之前；payload
    `task_id/attempt_id/attempt/node_id/session_id/error` 与事件 `attempt_id` 列正确；
    任务仍为 `cancelled`。
  - `TestCancelTimeoutBoundsBackgroundRuntimeCancel`：dispatcher 等待 `ctx.Done()`
    时用 40ms 的 `CancelTimeout` 得到 `context deadline exceeded` 的
    `cancel_error`，`Cancel` 调用本身不阻塞。
  - `TestCancelSkipsRuntimeCallForUnreachableNodes`：遍历六种节点状态，只有
    `healthy`/`degraded`/`draining` 会触发 `Dispatcher.Cancel`；
    `offline`/`quarantined`/`pending` 不调用、不写 `cancel_error`，attempt 仍为
    `lost`。
- `internal/e2e/cancel_async_test.go`（真实 scheduler + HTTPDispatcher + fake runtime
  + API/SSE）
  - `TestE2ECancelReturnsBeforeRuntimeCancelCompletes`：用包装 dispatcher 卡住
    runtime cancel，`POST /v1/tasks/{id}/cancel` 仍在 600ms 内返回 `202` 与
    `cancelled_tasks:1`，响应返回即任务终态；后台在阻塞点等待，释放后成功完成且
    无 `cancel_error`。
  - `TestE2ECancelRuntimeFailureRecordsCancelError`：fake runtime 返回 500，
    `POST /cancel` 仍 202、任务仍 `cancelled`/attempt 终态；最终写入
    `cancel_error`（payload 含节点、session、错误信息），
    `GET /v1/tasks/{id}/events` 能回放到 `event: task.cancelled` 与
    `event: cancel_error`。
- 既有 `TestE2ECancelParentChildCancelsRuntime`（取消父子任务后 runtime 收到
  cancel）、`TestE2EDrainCancelRunningCancelsRuntime`（draining 节点仍可发起取消）
  保持通过。

## 4. 兼容性与边界

- HTTP API 响应与状态码不变：有任务被取消仍 `202 {"cancelled_tasks":N}`，对已终态
  任务仍 `200` 且不重复计数；`cancelled_tasks` 仍只统计任务状态变化。
- `task.cancelled` 仍在原来同一事务内写入；`cancel_error` 是异步追加事件，顺序在
  `task.cancelled` 之后。客户端若用 `Last-Event-ID` 接着读能正常收到它。
- active attempts 在终态提交时仍标 `lost`（沿用既有 store/结果汇聚语义）；
  runtime 取消只是后台尽力而为，不再影响任务或 attempt 状态。
- 新增配置仅限调度器 `Options.CancelTimeout`（默认 5s，未新增配置文件字段）；
  对 platoon 节点，`Dispatcher.Cancel` 返回 `cancel_unsupported` 时同样记
  `cancel_error`，不影响已提交的终态。
