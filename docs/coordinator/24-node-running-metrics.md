# W-24 节点运行计数、负载与 fleet_node_running 指标（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §4.2、§6.4、§7.2、§12.2、§13.3。
> 状态：2026-12-20 实现；把节点 `Running`/`Load` 与 `fleet_node_running` 从
> 预留守恒 0 改为按持久化 `task_attempts` 真实统计，并修复同一 claim 批次内
> 节点并发上限未随新 claim 更新的问题。

## 1. 背景与问题

W-17/W-23 已把 `fleet_node_running{node=...}` 规范化为 gauge，但 W-23 文档仍
明确标注它是“预留守恒 0，真正 running 计数需后续按节点统计”。同时：

- `registry.Snapshot` 直接返回 `nodes` 表里持久化的 `running/queued/load`，这些
  列从未被刷新，`GET /v1/nodes` 看到的 running/queued/load 始终为 0；
- 调度器 `nodeSnapshot` 只用本进程内存 `active` map 临时加 running，协调者重启后
  已存在但等待对账的 attempts 不计入路由负载；
- `queueTick` 在一个 tick 内多次 `claimOne` 时复用同一份节点快照，后续 claim 看不到
  前一次 claim 增加的 running，可能越过节点 `max_concurrent` 超卖；
- `registry.recordTransition` 在审计未配置时直接返回，导致指标不更新，并且每次
  状态迁移把 `fleet_node_running` 重置为 0，覆盖真实运行计数。

## 2. 实现

### 2.1 持久化统计

- `domain.NodeAttemptCounts{Running, Queued}` 与 `(*Node).ApplyAttemptCounts`：
  写入 running/queued 并按 `min(1, (Running+Queued)/MaxConcurrent)` 计算 `Load`。
- `store.Store.ListNodeAttemptCounts(ctx)`（`internal/store/nodes.go`）：按
  `node_id` 聚合 `task_attempts.state IN ('dispatching','running')` 的数量。
  `dispatching` 和 `running` 都计入 `Running`（与 DESIGN §6.4 一致）。
  当前 schema 没有独立的“已选中该节点但尚未提交”的持久化状态，因此 `Queued`
  为 0，等待后续节点队列状态引入。
- `registry.Snapshot` 在 `ListNodes` 后批量填充每个节点的 `Running`/`Queued`/
  `Load`，因此 `/v1/nodes`、路由输入与调度器快照使用同一份真实计数。

### 2.2 调度与并发上限

- `scheduler.nodeSnapshot` 使用 registry 快照（无 registry 时回退到 store 并应用
  `ListNodeAttemptCounts`）；不再把内存 `active` map 与持久化计数相加。
  这样重启后尚未终结、等待对账的 attempts 也计入节点负载与容量过滤。
- `claimOne` 成功 claim 后立即更新本 tick 的节点切片（`Running+1` 并重算
  `Load`），使同一批后续 claim 的 `Router.Route` 看到最新容量，避免越过
  `max_concurrent` 超卖。
- `active` map 仍保留为 worker slot 生命周期与 `MaxRunningTasks` 计数。

### 2.3 指标

- `scheduler.publishNodeMetrics` 在 queue tick 取得节点快照后为每个节点发布
  `fleet_node_healthy`（healthy/degraded=1）与 `fleet_node_running`
  （`node.Running`）；claim 成功后立即再发布该节点 running。
- `runWorker` 退出时在释放 active 后重新查询 `ListNodeAttemptCounts`，立即刷新该
  节点的 `fleet_node_running` 并唤醒 queue tick；取消/对账结束也会在下个 tick
  或下一次刷新收敛到真实值。
- `registry` 在 Register/Heartbeat/Mark 状态变化时发布 `fleet_node_healthy`，
  独立于 Audit 是否配置；不再在每次状态迁移时写死 `fleet_node_running=0`。

## 3. 测试

- `internal/store/nodes_test.go`：`TestListNodeAttemptCounts` 验证
  dispatching/running 按节点累计，终态（succeeded/lost）不计入。
- `internal/registry/registry_test.go`：
  - `TestSnapshotComputesRunningAndLoad`：两个活动 attempt 使 node-a
    `Running=2`、`Load=0.5`（`max_concurrent=4`），无活动 attempt 的 node-b 为 0；
  - `TestRegistryMetricsPublishWithoutAudit`：未配置 Audit 时 healthy 指标仍随
    Heartbeat/Mark 更新。
- `internal/e2e/node_running_metrics_test.go`：
  - `TestE2ENodeRunningLoadAndGauge`：任务运行时 `/v1/nodes` 返回 `running=1`、
    `load=0.25`，`/v1/metrics` 输出 `fleet_node_running{node="node-a"} 1`；完成后
    回落到 0；
  - `TestE2EClaimBatchRespectsNodeMaxConcurrent`：单节点 `max_concurrent=1` 时两个
    排队任务不会在同一批被同时提交，首个完成释放容量后才提交第二个。

## 4. 兼容性与后续

- 指标名称/标签不变，仅把 `fleet_node_running` 从占位 0 改为真实活动 attempt
  数量；`/v1/nodes` 的 `running/queued/load` 开始返回实际值（此前恒 0）。
- 节点级 `Queued` 仍为 0（无独立持久化节点队列状态）；路由容量约束仍使用
  `Running + Queued < MaxConcurrent`，当前等价于活动 attempt 数小于并发上限。
- 物理迁移（workspace/runtime session export/import）与真机 Termux 回归仍按
  README 所列后续工作项推进。
