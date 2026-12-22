# W-11 任务模型与路由（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §4.5、§5、§7、§12。
> 状态：2026-12-14 实现；任务 CRUD、幂等、取消/重试、事件流与纯路由选择器已就位。
> 自动 claim/派发循环按设计归属 W-12（见 §7）。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| tasks / task_attempts / task_events 事务仓储 | `internal/store/tasks.go` |
| 取消任务树 + 重试 | `internal/store/task_ops.go` |
| 纯路由选择器（§7.2/§7.3/§7.4） | `internal/routing/router.go` |
| 任务 API（创建/列表/详情/attempt/事件/取消/重试） | `internal/api/tasks.go` |
| 节点权重持久化 | `migrations/0002_node_weight.sql` |
| 路由单测 | `internal/routing/router_test.go` |
| 仓储/API 单测 | `internal/store/tasks_test.go`、`internal/api/tasks_test.go` |

## 2. 任务仓储

- `CreateTask` 在**同一事务**内写 task、`task.created` 事件与
  `idempotency_keys`；同 key + 同请求 hash 返回原 task（`created=false`），
  不同 hash 返回 `domain.ErrIdempotencyConflict`。
- `UpdateTask` 用 `version` 做 CAS，并在写入前校验 §5.2 状态转换表。
- `CancelTask` 在一个事务内深度优先后序取消整棵子树（先子后父），
  只跳过 `succeeded/failed/cancelled`；`awaiting_human` 仍可取消。
  `dispatching/running` attempt 直接置 `lost`；runtime 侧取消由 W-12 派发器负责。
- `RetryTask` 仅接受 `failed/awaiting_human`，回到 `queued`、清 error/result/
  session/lease 并重置 `infra_failures=0`；attempt 预算耗尽时把 `max_attempts`
  提升到 `attempts+1`，保持 `attempt_no` 单调且不撞 `UNIQUE(task_id, attempt_no)`。
- 任务持久化 `infra_failures`/`max_infra_failures`（默认 0/5）；创建 API 可选
  `max_infra_failures >= 1`，任务视图返回两字段。
- 列表分页使用 `(created_at, id)` 游标，`after` 不存在返回 `domain.ErrNotFound`。

## 3. 路由

`routing.Route` 无副作用，只依赖 domain：

1. **硬过滤**：`healthy/degraded`；`cooldown_until` 未到淘汰；
   Required 能力集合匹配；`running+queued < max_concurrent`。
2. **打分**（§7.3）：
   `0.45*capacity + 0.20*health + 0.15*latency + 0.10*affinity + 0.10*preference`，
   再乘 `0.5 + 0.5*weight`；`degraded` 的 health 记 0。
3. **确定性平局**：FNV-1a(`task_id:attempt`) 取模 10000，最后按 node id。
4. 无候选返回 `domain.ErrNoCandidate`。

能力值按逗号拆分为集合；Required 的 `*` 只要求 key 存在。会话亲和仅在
`runtime_session_id` + `assigned_node` 同时存在且未设置 `metadata.new_session=true`
时生效；`metadata.zone` 命中 node `labels.zone` 得 0.5。重试时若
`task.LastError.NodeID` 有值，在其他合格候选存在时软避让其刚失败的节点，唯一
候选仍回退使用（W-25）。

## 4. HTTP API

| 方法 | 路径 | 行为 |
|---|---|---|
| POST | `/v1/tasks` | `201`；`Idempotency-Key` 命中 `200`；冲突 `409 idempotency_conflict` |
| GET | `/v1/tasks` | `state`/`parent_id`/`issuer`/`limit`/`after`，返回 `next_after` |
| GET | `/v1/tasks/{id}` | task + attempts（不含 transcript） |
| GET | `/v1/tasks/{id}/attempts` | attempt 历史 |
| GET | `/v1/tasks/{id}/events` | SSE；`Last-Event-ID`（或 `after`）回放，终态后关闭 |
| GET | `/v1/tasks/{id}/migrations` | 迁移历史（人工 handoff 与 W-18 自动迁移） |
| POST | `/v1/tasks/{id}/cancel` | `202 {"cancelled_tasks":N}`；已终态 `200` |
| POST | `/v1/tasks/{id}/retry` | `202`；仅 failed/awaiting_human，否则 `409 invalid_transition` |

- 请求体上限 1 MiB，goal+acceptance 上限 256 KiB，未知字段严格拒绝。
- `issuer` 取 `X-Fleet-Issuer`，缺省 `api`；body 里的 `metadata.issuer` 被忽略。
- 错误体沿用 §12.1 形状；错误码新增 `parent_not_found`、`invalid_cursor`、
  `invalid_transition`、`queue_full`（预留）、`task_service_unavailable`。
- SSE 每 15s 发 `: keepalive`；`Last-Event-ID` 非整数返回 `400 invalid_request`。

## 5. 数据模型补充

W-02 DDL 没有 `nodes.weight`，而 §7.3 需要权重；`0002_node_weight.sql`
新增 `weight REAL NOT NULL DEFAULT 1`。`UpsertNode` 会刷新静态字段
（endpoint/capabilities/labels/max_concurrent/weight/token_ref），但保留
运行时健康状态，重启不会把所有节点打回 `pending`。

## 6. 测试

- `go test ./internal/store/...`：创建/幂等 replay+conflict、游标分页、版本 CAS、
  合法/非法状态转换、attempt CAS、事件序号、取消子树、人工重试。
- `go test ./internal/routing/...`：容量、能力硬过滤、`*`、满载、会话/zone 亲和、
  `new_session`、preference、weight、degraded、平局确定性。
- `go test ./internal/api/...`：创建/读取/列表、幂等、严格解码、取消、重试、
  SSE 回放与 cursor、父任务校验。

## 7. 未完成 / 后续

- **自动路由与 claim 循环**：W-15 已实现 `Store.ClaimTask` 原子事务与
  `scheduler` claim/dispatch/reconcile 循环；API 创建任务后自动唤醒调度。
- **runtime 取消**：W-15 的 `Scheduler.Cancel` 在递归落库取消后对 active session
  调用 runtime `POST /cancel`；`CancelTask` 仍保持纯存储语义。
- **HTTP 认证**：仍只有 loopback 允许启动 `coord`；bearer token 与
  `X-Request-ID` 中间件留待认证工作项（W-10 已记录）。
- **队列上限**：`queue_full` 错误路径已在 API 映射，但 `MaxQueue` 计数尚未接入
  `CreateTask`，等 claim 循环确定背压位置后一起实现。
- **事件保留/截断**：SSE 已支持 cursor，但 `X-Fleet-Replay-Truncated` 需要事件清理
  策略（W-12/W-15）。

## 8. W-27 补记：队列排序、公平背压与原因事件

- scheduler claim 改用 `Store.ListQueuedForClaim`：按有效优先级
  `priority DESC, created_at ASC, id ASC` 取 `queued` 任务；等待超过 5 分钟
  临时 +1（最高 10），持久化 `priority` 不变。
- 配置 `issuer_max_running`（默认 8）经 `scheduler.Options.IssuerMaxRunning`
  接线；`Store.CountActiveTasksByIssuer` 统计
  `scheduled/dispatching/running`，达上限的 issuer 任务继续排队并让其他
  issuer 占用空闲容量。
- 无候选节点记 `state_reason=no_capacity`，单 issuer 超限记
  `issuer_max_running`；同一原因只追加一次 `task.queued`（payload 含
  `reason`），claim 成功清空原因，容量释放 `Wake()` 唤醒。
- 实现与测试见 [`27-backpressure-fairness-priority.md`](27-backpressure-fairness-priority.md)。

## 9. W-28 补记：事件与终态任务保留/归档

- `task_events` 默认保留 90 天，由维护循环按 `created_at` 分批（≤1000）删除；
  概要 SSE 回放遇到已清理事件时沿用既有 `X-Fleet-Replay-Truncated` 语义。
- `succeeded/failed/cancelled` 任务默认保留 180 天，先将其 `task_attempts`/
  `task_events`/`session_migrations`/`artifacts` 一起写成一行任务的 JSONL 归档，
  再删除 task 触发级联；非终态任务（含 `awaiting_human`）与仍有非终态直接子任务
  的父任务不删除；`audit_events` 不自动删除。
- 实现与测试见
  [`28-storage-retention-backup.md`](28-storage-retention-backup.md)。

## 10. W-33 补记：任务输入引用 `inputs`

- `POST /v1/tasks` 新增可选 `inputs: []ArtifactRef`，由
  `domain.NormalizeInputArtifacts` 严格校验：允许 `http(s)://`/`file://`，
  拒绝空白/控制字符、非法 UTF-8、超长 URI/kind/metadata、重复 URI 与超过 64 条，
  空 `kind` 归一 `file`；非法请求返回 `400 invalid_request`（不像结果 artifacts
  那样静默丢弃调用方数据）。
- 归一化结果写入 `tasks.inputs_json` 并通过 `taskView.Inputs` 在详情/列表返回；
  dispatcher 的 turn input 在首次派发和重试 attempt 中都会带上这些 URI。
- 实现与测试见 [`34-task-inputs.md`](34-task-inputs.md)。

## 11. W-34 补记：SSE 回放截断头与清理后的 seq 连续性

- 迁移 `0008` 新增 `task_event_state(task_id PRIMARY KEY REFERENCES tasks ON DELETE
  CASCADE, pruned_through_seq)`，记录该任务被保留策略删除过的最大事件 seq；
  `store.PruneTaskEvents` 在同一事务里删除批次并推进水位，`store.TaskEventPrunedThroughSeq`
  读取水位（从未清理为 0）。
- 事件 seq 仍从 1 开始，`insertEventTx`/`AppendTaskEvent` 现有行最大值与清理水位
  共同决定下一条 seq，任务事件全被清理后继续递增而不会重排回 1。
- `GET /v1/tasks/{id}/events` 在 `pruned_through_seq > after` 时（`Last-Event-ID`
  或查询参数 `after` 均可）返回响应头 `X-Fleet-Replay-Truncated: true`，客户端应
  通过 `GET /v1/tasks/{id}` 重建状态；水位等于或小于 cursor 时不发该头，回放
  保持完整。响应头只在开流时判定一次，`200` 状态码与 SSE 事件格式不变。
- 实现与测试见 [`35-sse-replay-truncation.md`](35-sse-replay-truncation.md)。

## 12. W-38 补记：任务级 `min_runtime_version`

- 任务新增可选 `min_runtime_version`（迁移 `0009` 添加
  `tasks.min_runtime_version TEXT NOT NULL DEFAULT ''`）；`POST /v1/tasks` 接受
  `[v]major[.minor[.patch]]` 形式的输入并规范化为 `major.minor.patch` 落库，非法
  格式 `400 invalid_request`；详情/列表/结果响应中的 `task` 仅在设置时输出该字段。
- 路由硬约束第 5 条落地：节点版本与任务下限按数值核心逐段比较，空任务下限不
  约束任何节点；设置下限后空/不可解析的节点版本（如 `fake`）被淘汰，无候选时
  任务保持 `queued` 并记 `no_capacity`，不创建 attempt。
- 人工 handoff 的 `Plan`/`Execute` 同样校验目标节点版本，不满足返回
  `ErrVersionMismatch`，API 映射 `409 version_mismatch`。
- 实现与测试见 [`38-task-min-runtime-version.md`](38-task-min-runtime-version.md)。

## 13. W-40 补记：任务级 `deadline`

- `POST /v1/tasks` 接受可选 RFC3339 `deadline`（非法文本/类型返回
  `400 invalid_request` 且不创建任务），合法值归一化为 UTC 后写入既有
  `tasks.deadline` 列，并通过任务详情/列表的 `deadline` 字段返回；未提供时行为
  不变，幂等哈希使用原始请求体自然区分不同 deadline。
- 调度器在每轮队列与对账开头先处理到期任务：queued 任务走既有 `expireQueued`，
  不创建 attempt；`scheduled`/`dispatching`/`running`/`retry_wait`/`aggregating`
  经 `Store.ExpireTask` 单事务将任务与活跃 attempt 置为
  `failed/deadline_exceeded`（`Retryable=false`、清 lease/`next_attempt_at`、
  `finished_at=now`、写 `task.failed` 事件与 `task.expired` 审计），随后后台有界
  取消 runtime session（失败写 `cancel_error`）；`awaiting_human` 属终态不自动过期。
- dispatcher 的 `Reconcile`/`awaitPrecheck` 与 results 的聚合把任务 deadline
  置于 attempt timeout、重试与 `on_exhausted=human` 之前；到期后迟到结果或成功
  上报不能覆盖已过期终态，也不计入 `infra_failures`/节点熔断。
- 实现与测试见 [`40-task-deadline.md`](40-task-deadline.md)。

## 13. W-39 补记：任务级 `deadline`

- `POST /v1/tasks` 新增可选 `deadline`（RFC3339/RFC3339Nano 字符串，省略或 `null`
  表示未设置；非法时间文本/数字/空字符串返回 `400 invalid_request` 且不落库）；
  创建时归一化为 UTC 写入既有 `tasks.deadline`，详情/列表/结果响应的 `task` 在设置
  时输出该字段，未设置时省略；过去时间同样接受，避免客户端/协调者时钟偏差拒绝。
- 新增 `store.ListExpiredTasks`/`store.ExpireTask`：后者在单事务内校验任务非终态且
  deadline 已到，任务与 `dispatching`/`running` 活跃 attempt 同置
  `failed/deadline_exceeded`（清 lease/next_attempt_at，写 `task.failed` 事件），
  返回活跃 attempt 供后台取消；补入 `scheduled→failed`、`retry_wait→failed` 转换。
- 调度器在队列/对账轮次先扫描过期任务：queued 走既有 `expireQueued`（不建
  attempt/runtime 调用）；其余活跃状态走 `ExpireTask`，写 `task.expired` 审计并复用
  `cancelRuntimeAsync` 后台取消 runtime（失败追加 `cancel_error`，不重复写事件/取消）。
- HTTP/platoon 派发器、对账与轮询在 deadline 到期时优先于 attempt timeout 取消并
  上报不可重试 `deadline_exceeded`；结果服务对迟到上报归一失败，汇聚/重试提升/
  `shouldRetry` 均阻止 deadline 后再重试、迟到成功或进入 `awaiting_human`。
- 实现与测试见 [`39-task-deadline.md`](39-task-deadline.md)。
