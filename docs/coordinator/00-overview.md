# agent-fleet 协调者总览
阶段0：W-01 设计（节点注册/任务模型/路由策略）→W-02 骨架。
阶段1：W-10 节点注册与心跳（nexus .internal 发现）；W-11 任务模型与路由（能力标签/负载）；W-12 结果汇聚与重试；W-13 会话迁移/续跑；W-14 与 platoon 互通（复用验收链）；W-15 e2e。
D1：仅编排不执行（执行归 agent-runtime）；D2：nexus 网内通信优先；D3：MVP 单协调者 + SQLite（不做多协调者共识/HA）。
