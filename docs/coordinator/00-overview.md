# agent-fleet 协调者总览
阶段0：W-01 设计（节点注册/任务模型/路由策略）→W-02 骨架。
阶段1：W-10 节点注册与心跳（nexus .internal 发现）；W-11 任务模型与路由（能力标签/负载）；W-12 结果汇聚与重试；W-13 会话迁移/续跑；W-14 与 platoon 互通（复用验收链）；W-15 e2e。
D1：仅编排不执行（执行归 agent-runtime）；D2：nexus 网内通信优先；D3：MVP 单协调者 + SQLite（不做多协调者共识/HA）。
进度：W-01/W-02/W-10/W-11/W-12/W-13 已实现；W-13 交付逻辑会话迁移、`session_migrations` 仓储与人工 handoff API（自动触发待调度/对账接线）。
W-14 已实现：platoon 适配器（提交/轮询退避/取消与 `cancel_unsupported`/状态与结果映射，验收链留在 platoon 内）、`source=platoon` 创建任务与 platoon 精简轮询视图（不暴露 attempt/节点细节）；实现说明见 `docs/coordinator/14-platoon.md`。
