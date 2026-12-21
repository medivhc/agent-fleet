# W-16 控制面安全与审计（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §3.3、§11.4、§12.1、§13.2。
> 状态：2026-12-19 实现；补齐 HTTP Bearer 鉴权、审计哈希链与验链端点、
> `coordinator_lease` 持久租约、队列上限与请求 ID。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| API bearer token 中间件（healthz/version 豁免、常量时间比较、401 错误体） | `internal/api/auth.go`、`internal/api/server.go` |
| API token 文件首次生成（32 字节随机 hex、`0600`、已存在文件权限校验） | `internal/config/token.go` |
| 审计追加式哈希链、分页查询、全链校验 | `internal/store/audit.go`、`internal/audit/audit.go` |
| `audit_events` append-only 触发器与迁移语句切分（支持 `BEGIN...END`） | `internal/store/migrations/0003_audit_append_only.sql`、`internal/store/migrate.go` |
| 审计 HTTP 端点：`GET /v1/audit/verify`、`GET /v1/audit/events` | `internal/api/audit.go` |
| 任务/节点控制面动作审计接线 | `internal/api/tasks.go`、`internal/api/handoff.go`、`internal/registry/registry.go`、`internal/scheduler/scheduler.go` |
| `coordinator_lease` 获取/续租/释放与 `coord` 生命周期接线 | `internal/store/lease.go`、`cmd/agent-fleet/main.go` |
| 原子队列上限 `CreateTaskWithQueueLimit` → `503 queue_full` | `internal/store/tasks.go`、`internal/api/tasks.go` |
| 所有响应 `X-Request-ID`（透传或生成） | `internal/api/auth.go` |
| 请求日志（method/path/status/latency/request id，不记 query/body/token） | `internal/api/requestlog.go`、`internal/api/server.go` |

## 2. HTTP 认证

- 配置 `api_token_file` 非空时 `coord` 加载 token；文件不存在时首次启动生成
  32 字节随机 token（64 位 hex + 换行）并写入该路径。非 Windows 上创建为
  `0600`，已有文件若组/其他用户可读写则拒绝启动；Windows 依赖数据目录 ACL
  （见 [`docs/PLATFORMS.md`](../PLATFORMS.md)）。
- 非 loopback 监听仍要求配置 `api_token_file`（`config.Validate` 校验）；
  `coord` 不再一律拒绝非 loopback，只要 token 已配置即可启动。
- 认证规则（§12.1）：
  - `/v1/healthz`、`/v1/version` 无需鉴权；
  - 其余 `/v1/*` 请求必须带 `Authorization: Bearer <token>`；
  - 缺失/错误 token 返回 `401 {"error":{"code":"unauthorized",...}}`，
    `WWW-Authenticate: Bearer realm="agent-fleet"`；
  - token 比较使用 `crypto/subtle.ConstantTimeCompare`，不记录 token 值。
- `api_token_file` 为空且监听 loopback 时保持开发模式（不启用鉴权）；
  直接构造 `api.Deps{AuthToken:""}` 的既有单测也不受影响。
- 所有响应带 `X-Request-ID`：客户端提供则原样回显，否则生成随机/单调 ID。
- 请求日志经 `slog` 记录 `request_id`、`method`、`path`、`status`、`latency_ms`，
  不记录 query、body、Authorization 或 token 值（`Logger` 未注入时关闭日志）。

## 3. 审计哈希链

### 3.1 存储与触发器

- 审计行只通过 `Store.AppendAuditEvent` 写入。写入在 SQLite 写事务内完成：
  读取当前最大 `seq`/`hash` 作为链头，下一行 `seq = max+1`、`prev_hash = 链头 hash`，
  计算 `hash` 后插入；单写连接保证并发追加串行且链不分叉。
- 迁移 `0003_audit_append_only.sql` 创建 `audit_no_update` / `audit_no_delete`
  触发器，拒绝任何 `UPDATE`/`DELETE audit_events`；迁移执行器的语句切分器现在
  识别 `CREATE TRIGGER ... BEGIN ... END;`，不会把触发器体内的分号切断。
- `Detail` 写入前规范化：必须是单个合法 JSON 值，按 Go `encoding/json`
  对 map 键排序后的紧凑 JSON 存储（空 detail 规范为 `{}`）；非法 JSON 被拒绝。

### 3.2 哈希定义

```
canonical = JSON({
  "seq":     <int64>,
  "ts":      <unix_ms>,
  "actor":   <string>,
  "action":  <string>,
  "task_id": <string>,
  "node_id": <string>,
  "detail":  <canonical detail JSON>
})
hash = hex(SHA256(prev_hash || canonical))
```

首行 `prev_hash` 为空字符串。`VerifyAuditChain` 按 `seq` 升序检查序号连续、
`prev_hash` 等于上一行 `hash`、且每行重算 hash 与存储值一致；发现第一个断点时
返回 `ok=false`、`broken_seq` 与原因。

### 3.3 HTTP 端点

- `GET /v1/audit/verify`（需鉴权）：返回
  `{"ok":bool,"events":N,"head_hash":"...","broken_seq":N,"reason":"..."}`；
  断链仍返回 `200`，便于调用方读取断点；未配置审计记录器返回 `503 audit_unavailable`。
- `GET /v1/audit/events?after=<seq>&limit=<n>`：按 `seq` 升序分页列出审计事件，
  返回 `next_after`，用于运维排查。

### 3.4 已接入的控制面动作

| 动作 | Actor | 触发点 | Detail 摘要 |
|---|---|---|---|
| `task.create` | issuer | 任务首次创建成功 | source、goal/acceptance 字节数、goal SHA-256（不记正文） |
| `task.cancel` | issuer/API actor | 取消命令成功 | `cancelled_tasks` |
| `task.retry` | issuer/API actor | 人工重试成功 | 新状态 |
| `task.handoff` | issuer/API actor | 逻辑迁移执行成功 | from/to、mode、migration_id、new_attempt、reused |
| `task.expired` | scheduler | queued 任务超期失败 | code=`deadline_exceeded` |
| `node.registered` | registry | 注册/配置刷新节点 | endpoint、max_concurrent |
| `node.healthy/offline/quarantined/...` | registry | 心跳状态发生转换 | from/to |
| `node.drain/resume/quarantine` | api/registry | 人工节点操作 | from/to、reason |

审计写入失败不会回滚已经完成的状态变更（与 §13 的“审计用于运维/安全历史”
定位一致），但验链端点会暴露链是否完整。

## 4. `coordinator_lease`

- 启动顺序按 §3.3：加载配置 → 数据目录 → 进程级 `coordinator.lock` →
  加载/生成 API token → 打开 SQLite 并迁移 → 获取 `coordinator_lease` →
  注册节点/探测 → 启动 HTTP、prober、scheduler。
- `Store` 新增：
  - `AcquireCoordinatorLease(ctx, owner, ttl, now)`：租约不存在/已过期/同 owner
    时写入并返回 `true`；未过期且属于其他 owner 返回 `false`。`coord` 拿不到
    持久租约时拒绝启动。
  - `RenewCoordinatorLease(ctx, owner, ttl, now)`：仅允许仍在有效期内且 owner
    匹配时续期，否则 `domain.ErrLeaseLost`。
  - `ReleaseCoordinatorLease(ctx, owner)`、`GetCoordinatorLease(ctx)`。
- `coord` 使用 `<coordinator_id>/<pid>` 作为 owner，后台以 `lease_ttl/3`
  周期续租，退出时在关闭 DB 前释放租约；若续租失败记录 warn 并触发协调者优雅退出。
- 进程级文件锁仍是第一道互斥；租约行提供 DB 可见性与重启后的过期接管。

## 5. 队列上限

- `Store.CreateTaskWithQueueLimit(ctx, task, rec, maxQueue)` 在创建任务的同一
  `BEGIN IMMEDIATE` 事务内先检查幂等键（命中则按原逻辑回放/冲突），再统计
  `state='queued'` 任务数；达到 `maxQueue` 返回 `domain.ErrQueueFull`，不插入任务。
- API `Deps.MaxQueue` 由 `cfg.MaxQueue` 注入；队列满返回 `503 queue_full`
  且 `retryable=true`、`Retry-After: 5`。幂等重放不受队列满影响。
- `MaxQueue=0` 表示不限制；既有直接调用 `Store.CreateTask` 的测试/路径保持无限队列。

## 6. 测试

- `internal/config/token_test.go`：首次生成长度/`0600`、重载一致、空文件与
  宽松权限文件被拒绝。
- `internal/store/audit_test.go`：链顺序/`prev_hash`/规范化 detail、分页、
  `UPDATE/DELETE` 触发器拒绝、篡改后验链定位 `broken_seq`、并发追加一致性。
- `internal/store/lease_test.go`（包含在 `audit_test.go`）：获取、竞争失败、
  续租、过期接管、释放与错误 owner 不误删。
- `internal/store/queue_test.go`：队列上限、幂等重放、取消后释放容量。
- `internal/audit/audit_test.go`：Recorder 追加/查询/验链。
- `internal/api/auth_audit_test.go`：Bearer 鉴权、豁免路径、`X-Request-ID`、
  请求日志不泄漏 token/query、`503 queue_full`、审计端点与任务动作审计（不泄漏 goal 正文）。
- `internal/registry/registry_test.go`：节点生命周期审计。
- `internal/e2e/e2e_test.go`：真实 store/scheduler/API 下端到端创建、取消、
  `GET /v1/audit/verify` 与事件列表。

## 7. 未完成 / 后续

- dispatcher 的 runtime SSE 流式订阅（当前仍用 `GetTurn`/`ListMessages` 轮询对账）；
- 节点 offline/quarantined 自动触发逻辑迁移（当前仍需人工 handoff）；
- platoon 适配器的运行时配置接线（已由 W-20 完成，见 [`20-runtime-config.md`](20-runtime-config.md)）；
- dispatcher 自身的 runtime `GET /v1/sessions/{id}/events` 断线补齐接入；
- 真机 Termux 回归；
- 指标聚合已由 W-23 规范化为真正独立的 gauge 与累计 histogram（含 `+Inf` 桶、
  `# TYPE` 与标签转义），见 [`23-prometheus-metrics.md`](23-prometheus-metrics.md)。

## 8. W-35 补记（启动校验与离线验证）

W-16 只提供了主动调用 `GET /v1/audit/verify` 时的验链能力；W-35 按 §13.2
“启动时校验链”补齐：`coord` 启动时在迁移/WAL checkpoint 后、获取租约前全链
校验，断链或校验失败拒绝启动（错误含 DB 路径、断点 seq 与原因，不含 detail）；
新增 `agent-fleet audit --config ...` 离线验链子命令；新增 gauge
`fleet_audit_chain_ok` 并在启动校验与 `/v1/audit/verify` 调用时刷新。详见
[`36-audit-startup-verification.md`](36-audit-startup-verification.md)。
