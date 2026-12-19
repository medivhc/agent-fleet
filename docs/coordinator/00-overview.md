# agent-fleet 协调者总览
阶段0：W-01 设计（节点注册/任务模型/路由策略）→W-02 骨架。
阶段1：W-10 节点注册与心跳（nexus .internal 发现）；W-11 任务模型与路由（能力标签/负载）；W-12 结果汇聚与重试；W-13 会话迁移/续跑；W-14 与 platoon 互通（复用验收链）；W-15 e2e。
D1：仅编排不执行（执行归 agent-runtime）；D2：nexus 网内通信优先；D3：MVP 单协调者 + SQLite（不做多协调者共识/HA）。
进度：W-01/W-02/W-10/W-11/W-12/W-13/W-14/W-15 已实现。
W-13 已交付逻辑会话迁移、`session_migrations` 仓储与人工 handoff API（自动触发仍待接入对账链路）。
W-14 已实现：platoon 适配器（提交/轮询退避/取消与 `cancel_unsupported`/状态与结果映射，验收链留在 platoon 内）、`source=platoon` 创建任务与 platoon 精简轮询视图（不暴露 attempt/节点细节）；实现说明见 `docs/coordinator/14-platoon.md`。
W-15 已实现：真实 runtime HTTP 派发/对账（`internal/scheduler`）、`ClaimTask` 原子路由事务、`coordinator.lock` 跨平台进程锁（`internal/coordlock`：Unix `flock` / Windows `LockFileEx`）、`agentruntime` 完整端点（turn/turns/events/complete/usage）、coord 自动装配调度器与取消/重试接线、多节点故障/并发幂等/取消/崩溃恢复/父子汇聚/platoon e2e（`internal/e2e`），以及跨平台 CI 矩阵与 `docs/PLATFORMS.md`；实现说明见 `docs/coordinator/15-e2e.md`。
