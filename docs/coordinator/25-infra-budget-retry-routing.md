# W-25 基础设施失败预算与重试路由加固（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §8.6、§9.4、§11.2、§12.3。
> 状态：2026-12-20 实现；补齐任务级独立基础设施失败预算
> `infra_failures`/`max_infra_failures`，并在路由重试时软避让刚失败的节点、
> 对失效会话强制失效引用。

## 1. 背景与问题

W-12 已实现基于 `max_attempts` 的重试与 `attempts_exhausted`，但设计中独立的
基础设施失败预算尚未落库：节点/传输类失败（连接、DNS、5xx、
`create_session_failed` 等）与业务失败共用 attempt 预算，无法在持续换节点或
持续基础设施故障时提前以 `infra_exhausted` 收敛。同时路由未利用任务
`last_error.node_id` 软避让刚失败的节点，重试可能反复命中同一问题节点。

## 2. 实现

### 2.1 持久化字段与 API

- 迁移 `internal/store/migrations/0004_task_infra_failures.sql`：
  `tasks.infra_failures INTEGER NOT NULL DEFAULT 0`、
  `tasks.max_infra_failures INTEGER NOT NULL DEFAULT 5`。
- `domain.Task` 新增 `InfraFailures`/`MaxInfraFailures` 与
  `domain.DefaultMaxInfraFailures = 5`；store 创建、读取、更新、扫描与 CAS
  全部同步，旧数据由默认值兼容。
- `POST /v1/tasks` 接受可选 `max_infra_failures`（校验 `>= 1`，缺省 5）；
  任务视图（详情/列表/创建回放）返回 `infra_failures` 与 `max_infra_failures`。
- `store.RetryTask` 人工重试在 SQL 与返回对象中把 `infra_failures` 重置为 0，
  并继续清空 error/result/session/lease。

### 2.2 预算分类与消费

- `domain.IsInfraFailureCode`（`internal/domain/infra.go`）识别节点/传输类错误码：
  `node_unreachable`、`node_not_found`、`unavailable`、`internal_error`、
  `runtime_client_error`、`create_session_failed`、`rate_limited`、
  `client_quota_exceeded`、`queue_full`、常见网关/连接错误以及 `http_5xx`/`http_429`。
- `results.Service.aggregateTask` 仅对 `retryable=true` 且命中上述分类的失败递增
  `infra_failures`；业务/provider 类可重试失败不消耗该预算。递增计数与状态、
  error、事件在同一 `UpdateTaskWithEvent` CAS 中原子提交，重复回报命中
  `ErrAlreadyFinished` 不会重复计数。
- 计数达到 `max_infra_failures` 时任务进入 `failed`，`last_error.code=infra_exhausted`、
  `retryable=false`，不再等待下一次调度；若 `metadata.on_exhausted=human` 则进入
  `awaiting_human` 等待人工 retry。未耗尽时按既有指数退避进入 `retry_wait`，重试
  事件的 payload 记录 `infra_failures`/`max_infra_failures`。
- 达到 `max_attempts` 仍按原有 `attempts_exhausted` 语义处理，同时持久化当次已
  累计的 `infra_failures`。

### 2.3 重试路由加固

- `routing.Route` 在健康/冷却/能力/容量硬过滤后，若 `task.LastError.NodeID`
  指向本轮候选且存在其他合格候选，则软避让该节点；它是唯一候选时仍回退使用。
- 重试等待调度时，对 `session_not_found`/会话失效及节点丢失/传输类错误
  （`session_not_found`、`session_terminal`、`node_unreachable`、`node_not_found`、
  `create_session_failed`、`runtime_client_error`、`attempt_incomplete`）清空
  `runtime_session_id`/`runtime_turn_id`，强制下一 attempt 新建 session 并避免
  失效亲和；其他可重试业务错误保留会话引用与亲和语义。派发器仍为每个 attempt
  创建新 session，不改变既有 W-15/W-19 行为。

## 3. 测试

- `internal/domain/infra_test.go`：基础设施/业务错误码分类。
- `internal/results/service_test.go`：基础设施失败递增并清空失效会话、重复回报
  不重复计数、`session_not_found` 清会话但不耗预算、业务失败保留会话且不耗预算、
  达到预算 `infra_exhausted`、`on_exhausted=human` 与人工 retry 重置、attempt
  耗尽时持久化计数。
- `internal/store/tasks_test.go`/`migrate_test.go`：迁移数量、默认字段 round-trip、
  `RetryTask` 重置 `infra_failures`。
- `internal/api/tasks_test.go`：缺省/自定义 `max_infra_failures`、非法值 `400`、
  任务视图暴露计数。
- `internal/routing/router_test.go`：存在其他候选时软避让失败节点、唯一候选回退、
  degraded 失败节点场景。
- `internal/e2e/infra_budget_test.go`：真实 runtime 500 下 `max_infra_failures=1`
  提前 `infra_exhausted` 且人工 retry 后可成功；多节点下重试避让刚失败的高权重
  节点且不复用旧 session；`max_infra_failures=2` 跨多次失败累计并持久化。

## 4. 兼容性

- 未设置新字段的旧任务默认 `infra_failures=0`/`max_infra_failures=5`；API 新增字段
  为向后兼容扩展，既有字段与错误码（`attempts_exhausted`、`on_exhausted=human`）
  保持不变。
- 路由软避让仅在存在其他合格候选时生效，单节点或唯一候选环境仍可重试；会话
  失效清理不影响非失效类重试的亲和计算。
