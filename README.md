# agent-fleet
**agent-runtime 集群层（Go）。** 多设备 agent 编排：任务路由（按能力/负载）、结果汇聚、会话迁移；platoon 思想的 agent 版。节点跑 agent-runtime，本层做指挥。

## 当前状态

W-02 骨架 + W-10 节点注册与心跳 + W-11 任务模型与路由 + W-12 结果汇聚与重试 +
W-13 会话迁移/续跑 + W-14 platoon 互通 + W-15 e2e/跨平台 + W-16 控制面安全与审计 +
W-17 可观测性/健康检查 + W-18 自动逻辑迁移 + W-19 派发器 SSE 流式订阅 +
W-20 运行时配置接线 + W-21 混合执行器与 platoon 虚拟节点路由 +
W-22 多 platoon 上游与虚拟节点池路由 + W-23 Prometheus 指标语义与直方图规范化 +
W-25 基础设施失败预算与重试路由加固已完成：
包布局、领域类型与接口、
SQLite 迁移、节点 Repository、Registry 状态机（pending/healthy/degraded/draining/offline/quarantined）、
主动探测、静态发现、节点 API、任务 CRUD/幂等/取消/重试/事件流、纯路由选择器、
原子 claim 事务、有界 worker 调度循环、真实 agent-runtime HTTP 派发与对账
（建 session、确定性幂等键提交 turn、轮询/恢复采用已有 turn、最终 assistant 消息与 usage 提取）、
attempt 结果回报、任务级结果/usage 汇聚、父子任务策略、指数退避重试与到期重新入队、
逻辑会话迁移（摘要提取/新 session handoff turn/attempt 切换）、`session_migrations` 记录、
人工 handoff API、platoon HTTP 客户端/适配器（状态映射、轮询退避、取消映射、验收链复用）、
platoon 来源任务与精简轮询视图、协调者进程锁（Unix `flock` / Windows `LockFileEx`）、
`doctor` 探测、多节点/故障/崩溃恢复/父子汇聚/platoon e2e 测试与跨平台 CI 矩阵，
以及 HTTP Bearer 鉴权/token 引导、`X-Request-ID` 与请求日志、审计哈希链（`/v1/audit/verify`）、
`coordinator_lease` 持久租约、`max_queue` 队列上限（`503 queue_full`），以及 Prometheus
指标（`/v1/metrics`）与 `/v1/healthz` 就绪/starting/draining 状态，节点故障/quarantined/
`session_not_found` 自动逻辑会话迁移、失败退避与连续失败转 `awaiting_human`，迁移历史 API
（`GET /v1/tasks/{id}/migrations`），以及 dispatcher 的 agent-runtime SSE 流式订阅
（进度事件节流、断线 `Last-Event-ID` 重连、静默重连、`X-SSE-Replay-Truncated` 时
messages 补齐、定期 `GetTurn` 与无 SSE 时轮询兜底），以及 dispatcher/自动迁移
运行时参数配置、platoon 出站执行器配置与调度器适配（`dispatcher.mode=platoon`），
以及混合执行器 `dispatcher.mode=hybrid`：虚拟 platoon 节点参与能力/负载路由，
`NodeDispatcher` 按节点选择 `HTTPDispatcher` 或 `platoon.Dispatcher`，
支持重启对账与取消；以及 hybrid 模式多 platoon 上游 `platoon.upstreams[]`：
每个上游独立 endpoint/token/default_to/timeout/poll 与虚拟节点，按能力池路由并
由 `NodeDispatcher` 对账/取消到对应上游；以及 Prometheus 指标语义规范化：
counter/gauge/histogram 分离渲染（gauge 为单值）、直方图累计有限桶 +
`le="+Inf"`/sum/count、`# TYPE` 声明与标签转义；节点运行计数真实化：
按持久化 `task_attempts` 统计节点 `running/load` 并输出 `fleet_node_running`，
`/v1/nodes` 返回真实负载，同一 claim 批次遵守 `max_concurrent`；以及任务级
基础设施失败预算：`infra_failures`/`max_infra_failures` 持久化计数与
`infra_exhausted` 收敛（尊重 `on_exhausted=human`，人工 retry 重置），重试路由
软避让刚失败节点并在 `session_not_found`/节点失联时失效旧 session。

仍需后续工作项补齐的部分包括：物理迁移（workspace/runtime session）、
真机 Termux 回归。接口与约束以 [`docs/DESIGN.md`](docs/DESIGN.md) 为准，
平台说明见 [`docs/PLATFORMS.md`](docs/PLATFORMS.md)。

```bash
make build vet test        # CGO_ENABLED=0 构建/静态检查/测试
make race                  # 需要本机 C 工具链
make cross no-cgo          # windows/linux/android 多目标交叉编译与无 cgo 检查

go run ./cmd/agent-fleet version
go run ./cmd/agent-fleet doctor --config ./config.example.json
go run ./cmd/agent-fleet migrate --config ./config.example.json
go run ./cmd/agent-fleet coord --config ./config.example.json
```

`coord` 启动时获取 `<data_dir>/coordinator.lock`（已被占用时退出码 `3`）与
`coordinator_lease` 租约，提供 `/v1/healthz`、`/v1/version`、`/v1/nodes` 节点管理、
`/v1/tasks` 任务/事件/取消/重试/结果回报/`handoff`/`migrations`/`artifacts` 与 `/v1/audit/verify`、`/v1/audit/events`
审计 API，并自动运行心跳探测、调度派发、自动逻辑迁移与对账循环。配置 `api_token_file` 后除
`/v1/healthz`、`/v1/version` 外的 API 都要求 `Authorization: Bearer <token>`；
非 loopback 监听必须配置该文件。

实现说明见 [`docs/coordinator/10-nodes.md`](docs/coordinator/10-nodes.md)、
[`docs/coordinator/11-tasks.md`](docs/coordinator/11-tasks.md)、
[`docs/coordinator/12-results.md`](docs/coordinator/12-results.md)、
[`docs/coordinator/13-migration.md`](docs/coordinator/13-migration.md)、
[`docs/coordinator/14-platoon.md`](docs/coordinator/14-platoon.md)、
[`docs/coordinator/15-e2e.md`](docs/coordinator/15-e2e.md)、
[`docs/coordinator/16-security-audit.md`](docs/coordinator/16-security-audit.md)、
[`docs/coordinator/17-observability.md`](docs/coordinator/17-observability.md)、
[`docs/coordinator/18-auto-migration.md`](docs/coordinator/18-auto-migration.md)、
[`docs/coordinator/19-sse-streaming.md`](docs/coordinator/19-sse-streaming.md)、
[`docs/coordinator/20-runtime-config.md`](docs/coordinator/20-runtime-config.md)、
[`docs/coordinator/21-hybrid-platoon-routing.md`](docs/coordinator/21-hybrid-platoon-routing.md)、
[`docs/coordinator/22-multi-platoon-upstreams.md`](docs/coordinator/22-multi-platoon-upstreams.md)、
[`docs/coordinator/23-prometheus-metrics.md`](docs/coordinator/23-prometheus-metrics.md)、
[`docs/coordinator/24-node-running-metrics.md`](docs/coordinator/24-node-running-metrics.md) 与
[`docs/coordinator/25-infra-budget-retry-routing.md`](docs/coordinator/25-infra-budget-retry-routing.md)。

## W-26 补记

W-26 节点熔断联动已完成：新增持久化 `nodes.dispatch_failures` 连续派发基础设施
失败计数；连续失败 3 次转 `degraded`、5 次或 `node_auth` 转 `quarantined`（业务
provider 失败不计入），派发成功恢复降级状态，人工 resume 清零计数与冷却；调度器
派发/对账终态接线到 `registry.DispatchRecorder`。实现说明见
[`docs/coordinator/26-node-circuit-breaker.md`](docs/coordinator/26-node-circuit-breaker.md)。

## W-27 补记

W-27 背压、公平与优先级老化已完成：调度器 claim 按有效优先级
`priority DESC, created_at ASC` 排序，等待超过 5 分钟临时 +1（上限 10）；
新增 `issuer_max_running`（默认 8）限制单 issuer 活跃任务并让其他 issuer
使用空闲容量；无候选节点/超限排队写 `no_capacity`/`issuer_max_running` 原因与
去重 `task.queued` 事件。实现说明见
[`docs/coordinator/27-backpressure-fairness-priority.md`](docs/coordinator/27-backpressure-fairness-priority.md)。

## W-28 补记

W-28 存储保留、清理、完整性与在线备份已完成：新增 `storage.*` 配置
（清理/幂等清理间隔、事件 90 天与终态任务 180 天默认保留期、批大小 ≤1000、
WAL checkpoint、完整性模式、归档目录）；`coord` 启动执行 `PRAGMA quick_check`
/ `integrity_check`（损坏拒绝启动并输出 DB 路径）与 `wal_checkpoint(TRUNCATE)`，
并启动低频维护 goroutine 分批清理过期 `task_events`/`idempotency_keys`、将旧终态
任务连同 attempts/events/migrations/artifacts 归档为 JSONL 后级联删除（不删除
活跃任务与 `audit_events`，`awaiting_human` 与有活跃子任务的父任务保留）；
新增 `agent-fleet backup --config ... --out ...` 通过 `VACUUM INTO` 生成 0600
一致性在线快照。实现说明见
[`docs/coordinator/28-storage-retention-backup.md`](docs/coordinator/28-storage-retention-backup.md)。

## W-29 补记

W-29 物理会话迁移已完成：`internal/runtime` 定义版本化 `SessionBundle`/
`WorkspaceBundle` 与可选 `SessionTransfer`（export/import），`agentruntime`
客户端实现 `GET /v1/sessions/{id}/export` 与幂等 `POST /v1/sessions/import`，
`Migrator` 支持 `migration.mode=physical` 及 handoff `mode` 覆盖：导出旧会话、
尽力冻结、目标原子导入、提交继续 turn 并复用原子迁移事务落库（记录
`migration_mode=physical` 与旧/新 session）；运行时未实现导出/导入时自动回退
逻辑迁移，`doctor` 显示 `physical_migration=unsupported`。实现说明见
[`docs/coordinator/29-physical-migration.md`](docs/coordinator/29-physical-migration.md)。

## W-30 补记

W-30 结果 artifact 引用持久化已完成：`artifacts` 表自 W-02 起只有 schema 与
W-28 归档读取、没有任何写入路径，声明引用只留在 `result_json` 里。现在
`store.PutArtifacts`/`ListArtifacts` 提供确定性 `art_` id（`sha256(attempt+uri)`）、
`INSERT OR IGNORE` 幂等写入与按任务读取，迁移 `0006` 增加
`(attempt_id, uri)` 唯一索引兜底；`results.ReportAttempt` 用 `FinishAttemptWithArtifacts` 在同一事务里
落 attempt 终态与允许列表过滤后的引用（`ftp://` 等不落库、重复上报不新增行、
`verified` 恒 false），新增只读端点 `GET /v1/tasks/{id}/artifacts`。实现说明见
[`docs/coordinator/30-artifacts.md`](docs/coordinator/30-artifacts.md)。

## W-31 补记

W-31 控制面读接口与 drain 语义补齐已完成：§12 里几处“文档写了、实现没跟上”的
地方现在都对齐了。`GET /v1/tasks/{id}` 新增 `children`/`children_truncated`，
与父任务 `result.children` 共用 `aggregate.SummarizeChildren`（`(created_at,
task_id)` 排序、summary 截断 1 KiB、直接子任务上限 200 条，完整列表仍走
`GET /v1/tasks?parent_id=`）；`GET /v1/version` 输出 `commit`/`build_date`/
`schema_version`（新增 `store.SchemaVersion` 读 `schema_migrations` 最大版本，
不写死常量）；`/v1/healthz` 输出 `coordinator_id`/`schema_version` 与
`queue:{queued,running}`（`running` 按 `scheduled+dispatching+running` 任务数，
与 `fleet_tasks_inflight` 同口径）；`POST /v1/nodes/{id}/drain` 支持可选
`{"cancel_running":true}`，经 `store.ListNodeActiveTaskIDs` 找该节点活跃任务并逐个
调用 `scheduler.Cancel`（取消 runtime session、写事件、审计、指标），请求体严格
解码、取消失败返回 `500 cancel_running_failed`。实现说明见
[`docs/coordinator/32-control-plane-read-surface.md`](docs/coordinator/32-control-plane-read-surface.md)。

W-31 artifact 列表分页与声明上限已完成：W-30 的 `GET /v1/tasks/{id}/artifacts`
一次返回整份列表、声明没有条数与长度上限、§9.2 允许列表在 results 与 platoon
适配器各有一份复制实现，且迁移 `0006` 直接建唯一索引会让带历史重复行的老库升级
失败。现在 §9.2 过滤收敛为 `domain.SanitizeArtifacts`（scheme 大小写不敏感、空白
与控制字符/超长 URI 与 `kind`/超限 metadata 整条丢弃而不截断、空 `kind` 归一
`file`、同 URI 去重、单 attempt 最多 64 条），`store.ListArtifactsPage` 提供
`(created_at, id)` 游标分页，端点支持 `limit`（默认 50/上限 200）/`after`/
`next_after` 并对非法游标返回 `400 invalid_cursor`；迁移 `0006` 改为先按
`(created_at, id)` 保留最早行去重再建唯一索引，新增迁移 `0007` 分页覆盖索引
`idx_artifacts_task_page`；`artifacts` 不单独清理（`task_id` 级联删除、
`attempt_id` SET NULL 后引用保留）。实现说明见
[`docs/coordinator/31-artifacts-pagination.md`](docs/coordinator/31-artifacts-pagination.md)。

## W-32 补记

W-32 异步有界取消与 `cancel_error` 事件已完成：补齐 DESIGN §5.4 的取消语义。
`scheduler.Cancel` 在 `Store.CancelTask` 提交任务树终态与 active attempts `lost`
后立即返回，不再同步逐个等待 runtime cancel；每个带 session 的 active attempt 在
后台 goroutine 中用独立于 HTTP 请求的上下文调用 `Dispatcher.Cancel`，受
`scheduler.Options.CancelTimeout`（默认 5s）约束并并行执行。仅
`healthy`/`degraded`/`draining` 节点发 runtime 取消（离线/隔离/待定节点维持
`lost`；`draining` 允许取消以支撑 W-31 `drain cancel_running`）。runtime 取消失败
或超时会追加稳定事件 `cancel_error`（payload 含 task/attempt/node/session/error），
不改变任务/attempt 终态且可通过 `GET /v1/tasks/{id}/events` 回放；`Stop` 在
shutdown grace 内等待后台取消 goroutine。fake runtime 新增 `SetFailCancel` 故障
注入，新增 scheduler 单元测试与 HTTP/SSE e2e。实现说明见
[`docs/coordinator/33-async-cancel-error.md`](docs/coordinator/33-async-cancel-error.md)。

## W-33 补记

W-33 任务输入引用 `inputs` 接线已完成：`domain.Task.Inputs`、`tasks.inputs_json`、
`taskView.Inputs` 与 dispatcher 的输入段早已存在，但 `POST /v1/tasks` 严格解码且
没有 `inputs` 字段，调用方无法提交输入引用。现在创建请求接受可选
`inputs: []ArtifactRef`，经 `domain.NormalizeInputArtifacts` 严格校验（只允许
`http(s)://`/`file://`、拒绝空白/控制字符与非法 UTF-8、限制 URI/kind/metadata
长度与 64 条上限、拒绝重复 URI、空 kind 归一 `file`），非法返回
`400 invalid_request`；合法引用持久化并在任务详情/列表返回，dispatcher 在首次
派发和重试 turn input 中携带这些 URI。存储 schema 无需变更。实现说明见
[`docs/coordinator/34-task-inputs.md`](docs/coordinator/34-task-inputs.md)。

## W-34 补记

W-34 SSE 事件回放截断水位已完成：新增迁移 `0008` 的
`task_event_state(task_id, pruned_through_seq)` 记录每个任务被保留策略删除过的
最大事件 seq（随任务级联删除）；`store.PruneTaskEvents` 在删除批次的事务内推进
水位，新增 `store.TaskEventPrunedThroughSeq` 读取水位；`insertEventTx`/
`AppendTaskEvent` 用 `max(剩余 MAX(seq), 水位) + 1` 分配 seq，全部历史事件被清理
后序号仍保持单调而不回退到 1；`GET /v1/tasks/{id}/events` 在
`pruned_through_seq > after`（`Last-Event-ID` 或 `after`）时、写出 `200` 之前设置
`X-Fleet-Replay-Truncated: true`，客户端按 §12.5 用 `GET /v1/tasks/{id}` 重建。
实现说明见
[`docs/coordinator/35-sse-replay-truncation.md`](docs/coordinator/35-sse-replay-truncation.md)。

## W-35 补记

W-35 审计链启动校验与离线验证已完成（§3.3/§13.2/§13.3）：`coord` 在迁移与
WAL checkpoint 之后、获取 `coordinator_lease` 之前全链校验 `audit_events`，
链断裂或校验失败时 fail-closed 拒绝启动，错误给出数据库路径、首个断点 seq 与
原因（不输出事件 detail），完整时发布 `fleet_audit_chain_ok 1` 并记录
`audit chain verified` 日志（events/head_hash）；新增离线子命令
`agent-fleet audit --config ...`（完整输出 `audit: ok (events=N head_hash=...)`，
断链退出非零），`GET /v1/audit/verify` 每次校验同步刷新
`fleet_audit_chain_ok`（ok=1/断链=0）。不新增迁移或配置项。实现说明见
[`docs/coordinator/36-audit-startup-verification.md`](docs/coordinator/36-audit-startup-verification.md)。


## W-36 补记

W-36 任务级 usage 汇总口径与读面已完成（§9.3/§12.2/§12.4）：`GET /v1/tasks/{id}`、
`GET /v1/tasks` 与结果回报响应中的 `task` 新增始终输出的 `usage_total`（所有
attempt 求和，计费口径）与 `usage_winning`（结果口径）；`results.usageTotals` 的
winning 选择改为与 `aggregate.Aggregate` 一致（最后 succeeded，否则最后 attempt），
并在 `succeeded`/`failed`/`awaiting_human`/`retry_wait` 路径同时写入两个字段，
终态任务满足 `usage_winning == result.usage`。不新增迁移/配置/路由。实现说明见
[`docs/coordinator/37-task-usage-read-surface.md`](docs/coordinator/37-task-usage-read-surface.md)。


## W-38 补记

W-38 任务级 `min_runtime_version` 版本兼容硬过滤已完成（§7.2 #5/§11.2/§12.3）：
`POST /v1/tasks` 新增可选 `min_runtime_version`（`[v]major[.minor[.patch]]`，经
`domain.NormalizeMinRuntimeVersion` 规范化为 `major.minor.patch`，非法返回
`400 invalid_request`），持久化到迁移 `0009` 新增的 `tasks.min_runtime_version`
（`schema_version` 变为 9），并在详情/列表/结果响应的 `task` 中按设置返回；
`routing.Route` 与 handoff 迁移的目标校验使用 `domain.RuntimeVersionAtLeast`
按数值核心比较节点 `version`，不满足的任务不会派发到低版本节点（无候选保持
`queued`/`no_capacity`），handoff 目标不满足返回 `409 version_mismatch`。空约束
任务与旧库升级保持原有行为。实现说明见
[`docs/coordinator/38-task-min-runtime-version.md`](docs/coordinator/38-task-min-runtime-version.md)。

## W-40 补记

W-40 任务级 `deadline` 接线与活跃任务到期执行已完成：`POST /v1/tasks` 现接受可选
RFC3339 字符串 `deadline`（非法返回 `400 invalid_request`），归一化为 UTC 后写入
既有 `tasks.deadline` 列并通过任务详情/列表返回；调度器在每轮队列与对账开头先
过期到期任务：queued 任务直接 `failed/deadline_exceeded` 不派发，`scheduled`/
`dispatching`/`running`/`retry_wait`/`aggregating` 经 `Store.ExpireTask`
单事务将任务与活跃 attempt 置为 `failed/deadline_exceeded`（非重试、清 lease/
next_attempt_at、写 `task.failed` 与 `task.expired` 审计），再复用后台有界取消
（默认 5s，失败写 `cancel_error`）向 runtime 发 cancel；dispatcher 的
`Reconcile`/`awaitPrecheck` 与 results 的聚合都把任务 deadline 置于 attempt
timeout、重试与 `on_exhausted=human` 之前，迟到结果/成功上报不会覆盖已过期终态，
也不会消耗 `infra_failures` 或把健康节点降级。`awaiting_human` 属终态不自动过期；
不新增迁移、配置或 HTTP 路由，`schema_version` 仍为 9。实现说明见
[`docs/coordinator/40-task-deadline.md`](docs/coordinator/40-task-deadline.md)。

## W-39 补记

W-39 任务绝对截止时间 `deadline` 接线与活跃任务到期执行已完成（§4.3/§5.2/§9.4/§12.3/§14.3）：
`POST /v1/tasks` 新增可选 `deadline`（RFC3339 时间文本，非法/非字符串 `400 invalid_request`，
归一化为 UTC 落库并在详情/列表返回；过去时间同样接受并走 queued 过期路径）；新增
`store.ListExpiredTasks`/`ExpireTask` 与 `domain.Task.DeadlineExceeded`，补入
`scheduled→failed`、`retry_wait→failed` 转换，调度器在队列/对账轮次先过期 queued 任务，
并将活跃任务与 `dispatching`/`running` attempt 同事务失败为 `deadline_exceeded`、后台异步
取消 runtime session，不重复取消/写事件；HTTP 与 platoon 派发器/对账/轮询以及结果服务
（上报归一、汇聚、重试提升与 `shouldRetry`）均阻止 deadline 后的重试、迟到成功或
`awaiting_human`。不新增迁移/配置/路由。实现说明见
[`docs/coordinator/39-task-deadline.md`](docs/coordinator/39-task-deadline.md)。
