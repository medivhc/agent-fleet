# W-29 物理会话迁移（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §10.3（V2 物理迁移）、§11.2
> `session_migrations`、§12。前置工作包：W-13 逻辑迁移（
> [`13-migration.md`](13-migration.md)）、W-18 自动迁移、W-28 存储维护。
> 状态：2026-12-20 实现。fleet 侧契约、agent-runtime HTTP 客户端、Migrator 物理路径、
> 配置/doctor/API 与 fake runtime 已就位；在节点未实现 export/import 时自动回退逻辑迁移。

## 1. 范围与原则

物理迁移把旧节点上的 agent-runtime 会话（会话元数据、消息、回合、usage、工作区引用）
作为一个不透明 bundle 交给目标节点原子导入，而不是在 fleet 里重建对话摘要。

- **D1**：fleet 不写 agent-runtime 的 SQLite、不执行模型/工具、不解压工作区归档。
- **原子性**：导入必须由 agent-runtime 在本地事务中完成；fleet 只传 bundle 引用与
  `Idempotency-Key`。
- **工作区**：节点生成/校验归档，fleet 只传递 `workspace.mode/ref/sha256`。
- **兼容**：agent-runtime 未实现 export/import 时，Migrator 保持逻辑迁移，
  `doctor` 显示 `physical_migration=unsupported`。

## 2. SessionBundle 契约

`internal/runtime` 定义 fleet 侧接口（字段与 agent-runtime 协商，版本化）：

```json
{
  "version": 1,
  "task_id": "tsk_...",
  "source_node": "node-a",
  "session": {"id": "ses_...", "provider": "openai", "model": "gpt-x", "workspace": "/ws"},
  "messages": [{"id": "msg_...", "turn_id": "trn_...", "seq": 1, "role": "user", "content": "..."}],
  "turns": [{"id": "trn_...", "seq": 1, "status": "completed"}],
  "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
  "workspace": {"mode": "shared|archive|none", "ref": "...", "sha256": "..."}
}
```

- `SessionBundleVersion=1`；导出方版本 `<1` 或高于 fleet 支持版本会被拒绝。
- `workspace.mode=shared` 表示节点间共享存储；`archive` 表示节点提供的归档引用
  （`workspace_moved=true`）；`none` 表示只迁移会话。
- `SessionTransfer` 是可选接口（`ExportSession`/`ImportSession`）；
  `RuntimeClient` 本身不增加方法，platoon 等适配器不受影响。
- 缺少端点/能力时客户端返回 `runtime.ErrPhysicalUnsupported`（包装
  `HTTPError`）：`404` 仅在没有 `session_not_found` 等会话级错误码时视为“路由不存在”，
  `405`/`501`/`not_implemented`/`unsupported` 直接视为不支持。

## 3. agent-runtime 客户端

`internal/runtime/agentruntime/physical.go`：

| 方法 | HTTP | 说明 |
|---|---|---|
| `ExportSession(ctx, sessionID)` | `GET /v1/sessions/{id}/export` | 返回并校验 `SessionBundle` |
| `ImportSession(ctx, bundle, key)` | `POST /v1/sessions/import` | 发送 `Idempotency-Key`，接受 `{"id":...}`、`{"session":{...}}` 或裸 session 响应；缺省字段以 bundle 的会话元数据为底 |

导入响应只有 `id` 时，客户端用 bundle 的 provider/model/workspace/usage 补齐，
避免迁移后丢失会话元数据。

## 4. Migrator 物理路径

`migration.Options.Mode`（配置 `migration.mode`，默认 `logical`）决定 Plan 的默认模式；
人工 handoff 可用请求体 `mode` 覆盖。

`Execute` 对 `mode=physical`：

1. **Extract**：从源节点 `ExportSession` 取 bundle；补 `task_id`/`source_node`。
   导出后尽力 `POST /cancel` 冻结旧会话（旧节点可能已失联）。
2. **Seed**：在目标节点 `ImportSession`，幂等键 `<task>:<attempt_no>:migrate:import`；
   随后提交一个简短的继续 turn（`<task>:<attempt_no>:migrate`），因为 bundle 已带完整上下文。
3. **Verify**：导入返回非空 session id，继续 turn 非 `failed/cancelled`。
4. **Commit**：复用 `store.CommitMigration` 单事务：旧 attempt → `lost`，新 attempt 绑定
   导入的 session/turn，任务切换节点/session，迁移记录 `completed`，写
   `task.migrating`/`task.migrated`。
   - `session_migrations.mode=physical`，`bundle_ref` 形如
     `physical:session:<old>-><new>:workspace=<mode>[:sha256=<前12位>]`。
   - 任务 metadata 追加 `migration_mode=physical`、
     `migrated_session_from=<old>`、`migrated_session_to=<new>`。

**回退语义**：仅当运行时明确不支持 export/import（`ErrPhysicalUnsupported`）时，
同一迁移记录回退为逻辑迁移并继续；网络/导入校验等真实失败保持失败并记录
`last_error`，任务与旧 attempt 不变。回退发生在导出之后时，旧会话可能已被 cancel，
但逻辑提取仍可读取既有消息。

## 5. API、配置与 doctor

- `POST /v1/tasks/{id}/handoff` 新增可选 `mode`：`logical|physical`；非法值
  `400 invalid_request`。响应 `mode` 反映实际执行模式（回退时为 `logical`）。
- `migration.mode` 配置：`logical`（默认）或 `physical`，见 `config.example.json`。
- `doctor` 输出：

```
migration: mode=logical physical_migration=unsupported
```

  `mode=physical` 时显示 `physical_migration=requested (runtime export/import required)`。

## 6. 保证与限制

- 物理迁移要求源节点可达以导出；源不可达时失败（不会静默降级为逻辑）。
- 不保证工具副作用恰好一次；导入后的继续 turn 仍提示不要重复已完成副作用。
- 工作区归档只传引用；fleet 不校验归档内容，`sha256` 由节点提供并记录在 bundle_ref。
- 旧 session 不删除，保留审计；旧 attempt 标记 `lost`，由任务/attempt CAS 阻止旧节点继续写。
- 迁移期间旧节点被 cancel 是尽力而为；若节点已失联，目标导入的仍是导出快照。

## 7. 测试

- `internal/runtime/agentruntime/physical_test.go`：导出/导入往返、导入幂等、
  不支持映射 `ErrPhysicalUnsupported`、缺失会话仍是 `session_not_found`、
  多种导入响应形状、拒绝更高 bundle 版本。
- `internal/migration/migrator_test.go`：物理迁移成功（导出一次、旧会话 cancel、
  导入的 session/turn 落库、任务 metadata 与 bundle_ref）、运行时缺少能力时回退逻辑、
  导入失败保留任务/旧 attempt 并记录 `failed`。
- `internal/api/handoff_test.go`：`mode=physical` 成功、非法 mode、能力缺失回退逻辑。
- `internal/config/config_test.go`：默认/大小写归一化/非法 `migration.mode`。
