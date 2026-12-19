# W-26 节点熔断联动（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §6.2、§7.2、§7.7、§8.6。
> 状态：2026-12-20 实现；把派发期间的节点/传输基础设施失败与认证失败接入
> `registry` 节点熔断状态机，并将连续失败计数持久化到 `nodes`。

## 1. 背景

W-25 已补齐任务级 `infra_failures` 预算，但 `docs/coordinator/12-results.md`
仍记录“节点熔断联动”未完成：结果服务只处理任务重试，基础设施失败不会影响节点
状态。设计 §7.7 要求连续派发失败达到阈值后节点进入 `degraded`/`quarantined`，
认证错误直接隔离，业务失败不计入，且熔断状态重启后保留。

## 2. 实现

### 2.1 持久化与领域分类

- 迁移 `internal/store/migrations/0005_node_dispatch_failures.sql`：为 `nodes`
  新增 `dispatch_failures INTEGER NOT NULL DEFAULT 0`，独立于探测失败计数
  `failure_count`，避免一次成功的 `/healthz` 探测清空派发熔断历史。
- `domain.Node`/`domain.NodeHealth` 新增 `DispatchFailures`；store 的 node
  SELECT/INSERT/UPSERT/`UpdateNodeHealth`/扫描同步该列，重启后计数与状态保留。
- `domain.IsNodeDispatchFailureCode`：节点/传输类可重试错误（`node_unreachable`、
  `node_not_found`、`unavailable`、`internal_error`、`runtime_client_error`、
  `create_session_failed`、5xx、`task_timeout`/`timeout` 等）计入节点失败；
  `domain.IsNodeAuthFailureCode` 识别 `node_auth`。`provider_overloaded`、
  `tool_*`、`result_invalid`、`session_not_found` 等业务/会话错误不计入节点失败。

### 2.2 registry 熔断状态机

- `registry.Deps` 新增 `DegradeThreshold`（默认 3）；复用 `QuarantineThreshold`
  （默认 5）。`registry.DispatchRecorder` 暴露
  `RecordDispatchSuccess`/`RecordDispatchFailure`，由具体 registry 实现，保持既有
  `Registry` 接口对轻量 fake 的兼容。
- 连续派发基础设施失败 `>=3` → `degraded`（路由 `health=0` 降权）；`>=5` 或
  `node_auth` → `quarantined` 并写入指数退避 `cooldown_until`（默认 30s→5m），
  同时写 `node.degraded`/`node.quarantined` 审计与 `fleet_node_healthy` 指标。
- 派发成功清零 `dispatch_failures`/`failure_count`，`degraded` 恢复为 `healthy`；
  成功不会自动解除 `quarantined`（需人工 resume）。成功探测不清零
  `dispatch_failures`，`degraded` 节点在探测成功后仍保持降权直到派发成功。
- `Mark(NodePending)`（人工 resume）同时清零 `failure_count`/`dispatch_failures`/
  `cooldown_until`；运行中 `draining`/`quarantined` 等运维状态保持粘性。
- registry 内部用互斥锁串行化探测、人工操作与并发 worker 的读改写，避免并发
  派发失败丢计数。

### 2.3 调度器接线

- `scheduler.runWorker` 与 `reconcileTick` 在派发/对账返回后读取 attempt 的持久
  终态与错误（`Store.GetAttempt`），通过可选 `registry.DispatchRecorder` 上报：
  成功调用 `RecordDispatchSuccess`；`failed`/`lost` 且带错误时调用
  `RecordDispatchFailure`；取消或未终态不上报。业务失败由 registry 分类忽略。

## 3. 测试

- `internal/domain/node_failure_test.go`：节点基础设施错误与业务错误分类、
  `node_auth` 识别。
- `internal/store/nodes_test.go`/`migrate_test.go`：迁移计数与
  `dispatch_failures` round-trip/health 更新。
- `internal/registry/registry_test.go`：
  `TestDispatchFailureCircuitBreaker`（业务失败忽略、3 次 degraded、5 次
  quarantined、成功恢复 degraded、探测不清空、隔离粘性、resume 清零、审计事件）、
  `TestDispatchAuthFailureQuarantinesImmediately`、
  `TestDispatchFailureConcurrentIncrement`（并发计数不丢失）。
- `internal/e2e/node_circuit_breaker_test.go`：真实 dispatcher 下
  `provider_overloaded` 不计入；5 次 create-session 500 依次触发 degraded/
  quarantined 并持久化；人工 resume + 健康探测后恢复成功派发。

## 4. 兼容性

- 新增列有默认值 0，旧数据库迁移后计数为 0；`nodes` API 新增
  `dispatch_failures` 字段，既有字段与状态枚举不变。
- 探测状态机、`Registry` 接口与既有 W-10/W-18/W-24 行为保持兼容；没有实现
  `DispatchRecorder` 的自定义 registry fake 调度器会跳过熔断上报。
