# agent-fleet 协调者总览
阶段0：W-01 设计（节点注册/任务模型/路由策略）→W-02 骨架。
阶段1：W-10 节点注册与心跳（nexus .internal 发现）；W-11 任务模型与路由（能力标签/负载）；W-12 结果汇聚与重试；W-13 会话迁移/续跑；W-14 与 platoon 互通（复用验收链）；W-15 e2e；W-16 控制面安全与审计；W-17 可观测性与健康检查；W-18 自动逻辑迁移与迁移运维可见性。
D1：仅编排不执行（执行归 agent-runtime）；D2：nexus 网内通信优先；D3：MVP 单协调者 + SQLite（不做多协调者共识/HA）。
进度：W-01/W-02/W-10/W-11/W-12/W-13/W-14/W-15/W-16/W-17/W-18 已实现。
W-13 已交付逻辑会话迁移、`session_migrations` 仓储与人工 handoff API（自动触发由 W-18 补齐）。
W-14 已实现：platoon 适配器（提交/轮询退避/取消与 `cancel_unsupported`/状态与结果映射，验收链留在 platoon 内）、`source=platoon` 创建任务与 platoon 精简轮询视图（不暴露 attempt/节点细节）；实现说明见 `docs/coordinator/14-platoon.md`。
W-15 已实现：真实 runtime HTTP 派发/对账（`internal/scheduler`）、`ClaimTask` 原子路由事务、`coordinator.lock` 跨平台进程锁（`internal/coordlock`：Unix `flock` / Windows `LockFileEx`）、`agentruntime` 完整端点（turn/turns/events/complete/usage）、coord 自动装配调度器与取消/重试接线、多节点故障/并发幂等/取消/崩溃恢复/父子汇聚/platoon e2e（`internal/e2e`），以及跨平台 CI 矩阵与 `docs/PLATFORMS.md`；实现说明见 `docs/coordinator/15-e2e.md`。
W-16 已实现：HTTP Bearer 鉴权（`api_token_file` 缺失时首次生成 32 字节 `0600` token，`healthz`/`version` 豁免，非 loopback 仅配置 token 后允许监听）、`X-Request-ID` 与无敏感值请求日志、追加式审计哈希链（`audit_events` append-only 触发器、篡改可定位断点）、`GET /v1/audit/verify` 与 `/v1/audit/events`、任务/节点动作审计接线、`coordinator_lease` 持久租约、`max_queue` 原子上限（`503 queue_full`）；实现说明见 `docs/coordinator/16-security-audit.md`。
W-17 已实现：Prometheus 文本指标（`/v1/metrics`，`fleet_tasks_total`、`fleet_tasks_inflight`、`fleet_queue_depth`、`fleet_node_healthy`、`fleet_node_running`、`fleet_dispatch_latency_seconds`、`fleet_retry_total`、`fleet_retry_promoted_total`、`fleet_dispatch_total`、`fleet_migration_total`）、`/v1/healthz` 就绪/starting/draining 状态与节点/队列摘要、`obs.NewPrometheusMetrics` sink；实现说明见 `docs/coordinator/17-observability.md`。
W-18 已实现：调度/对账链路自动逻辑迁移（节点 offline/quarantined 活跃 attempt、lost 重试 attempt、`session_not_found` 自动 handoff；`migration=never|manual` 禁用自动迁移并走普通重试；能力/健康过滤与幂等去重）、迁移失败退避（默认 5s）且阻止冷重试抢跑、连续失败达到上限（默认 3 次）转 `awaiting_human` 并支持人工 retry、`GET /v1/tasks/{id}/migrations` 迁移历史 API、迁移事件/审计/指标接线；实现说明见 `docs/coordinator/18-auto-migration.md`。
