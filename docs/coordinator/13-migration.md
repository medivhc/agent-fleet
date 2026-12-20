# W-13 会话迁移与续跑（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §10、§11.2、§12。
> 状态：2026-12-19 实现；MVP 逻辑迁移（Plan/Extract/Seed/Verify/Commit）、
> `session_migrations` 仓储与人工 handoff API 已就位；自动触发由 W-18 接入调度/对账
> 链路（见 [`18-auto-migration.md`](18-auto-migration.md)）。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| `session_migrations` 仓储与原子 handoff 事务 | `internal/store/migrations.go` |
| 逻辑迁移 Plan/Execute（提取摘要、建新会话、提交 handoff turn、切换 attempt） | `internal/migration/migrator.go` |
| 人工 handoff API | `internal/api/handoff.go` |
| agent-runtime 会话/回合/消息/取消客户端 | `internal/runtime/agentruntime/client.go` |
| 可编程 fake runtime（会话/回合/消息/幂等/故障注入） | `internal/testutil/fakeruntime.go` |
| 迁移单测与 API 集成测试 | `internal/migration`、`internal/store`、`internal/api` |
| `coord` 注入 migrator | `cmd/agent-fleet/main.go` |

## 2. 逻辑迁移流程

`migration.Migrator` 只依赖 `store` 与 `runtime`，不直接写 SQL、不重新执行模型/工具。

1. **Plan**（只读）：
   - 校验任务状态（`queued/scheduled/dispatching/running/retry_wait` 可迁移；
     终态、`awaiting_human`、`aggregating` 拒绝）、`metadata.migration=never`
     拒绝、源/目标节点非同一节点、目标节点 `healthy`；
   - 校验目标节点 Required 能力（§6.3 逗号集合匹配、`*` 通配），以及任务
     `metadata.model` 被节点 `models` 能力允许；
   - 读取最新 attempt 作为迁移源；终态 attempt（除 `lost`）拒绝；
   - 生成 `mig_...` 迁移 ID，不做任何运行时调用。
2. **Extract**（尽力而为）：
   - 通过旧节点 `GET /v1/sessions/{id}` 与分页 `GET /v1/sessions/{id}/messages?after_seq=`
     读取会话与消息；丢弃 `system` 消息；
   - `selectRecent` 只保留能放进 256 KiB 预算的最近消息全文，其余以条数标注省略；
   - 旧节点可达时尽力 `POST /v1/sessions/{id}/cancel` 停止旧 turn；
   - 旧节点不可达/读取失败不阻塞迁移：摘要退化为任务目标、验收标准、最近错误
     与“原节点不可达”提示，bundle 标记 `old-unreachable`。
3. **Seed**：
   - 在目标节点 `POST /v1/sessions` 建新会话；`provider/model` 依次取旧会话、
     任务 metadata、节点 labels/capabilities 与默认值，`workspace` 优先目标节点
     labels（模板重建），不会复用旧节点本地路径；
   - 提交 handoff turn，提示消息包含任务目标、验收标准、来源/目标节点、最近错误、
     旧的对话摘要以及“不要重复已完成的副作用”；
   - turn 的 `Idempotency-Key` 为 `<task_id>:<new_attempt_no>:migrate`。
4. **Verify**：
   - 目标返回 session/turn ID 且 turn 不是 `failed/cancelled`；
   - 校验失败只记录迁移 `failed`，不切换任务。
5. **Commit**（`store.CommitMigration` 单事务）：
   - 旧 attempt（非终态）置 `lost` 并补 `finished_at`；
   - 插入新 attempt（`attempt_no` 单调 +1、状态 `running`、绑定新 session/turn/
     idempotency key）；
   - 任务 CAS（`version`）切换到 `assigned_node=to`、新 session/turn、
     `attempts=new_attempt_no`，清空 `last_error/next_attempt_at`，写入
     `metadata.migrated_from/migrated_at`；
   - 更新 `session_migrations` 为 `completed` 并写 `task.migrated` 事件；
   - 任一步版本冲突或非法转换都整体回滚。
   - 迁移前若任务仍在 `queued/scheduled/dispatching/retry_wait`，会沿合法转换
     推进到 `running` 并写对应事件，避免非法跳转。
   - `Execute` 提交阶段遇到并发任务版本变化（例如旧节点回报 attempt lost）时，会按
     最新任务快照重新归一化状态并重试 CAS；只有任务已不再满足迁移条件时才失败。
6. **事件**：迁移过程写 `task.migrating`（含 migration/from/to/旧 attempt 序号）
   与 `task.migrated`（含 migration/from/to/新 session/turn）。

## 3. 幂等与失败语义

- 迁移记录状态沿 `planned → extracting → seeding → verifying → completed|failed`
  落库，失败时记录 `last_error` 并保留记录供审计。
- 同一旧 attempt 已有 `completed` 迁移时，`Execute` 直接返回原迁移与新
  attempt/session/turn（`Result.Reused=true`），不会在目标节点创建第二个 session。
- 同一 `Plan.MigrationID` 失败后重试会更新原记录并继续，不会撞主键或产生重复行。
- 重复的人工 handoff 请求：任务已切到目标节点后，再向同一目标请求因
  `from==to` 返回 `400 same_node`，不产生新 session/migration。
- 校验失败（目标不健康/能力不匹配/`migration=never`/无 attempt）不会创建迁移记录；
  目标节点运行时调用失败会留下 `failed` 迁移记录，任务与旧 attempt 保持原状。

## 4. 人工 handoff API

`POST /v1/tasks/{id}/handoff`

```json
{"to_node": "node-b", "from_node": "node-a"}
```

- `to_node` 必填；`from_node` 可选，缺省取任务当前 `assigned_node`，否则取最新
  attempt 的节点。
- 成功返回 `202 Accepted`：

```json
{
  "task_id": "tsk_...",
  "migration_id": "mig_...",
  "mode": "logical",
  "from_node": "node-a",
  "to_node": "node-b",
  "new_attempt_id": "att_...",
  "new_attempt_no": 2,
  "new_session_id": "ses_...",
  "new_turn_id": "trn_...",
  "workspace_moved": false,
  "reused": false,
  "links": {"self": "/v1/tasks/tsk_...", "events": "/v1/tasks/tsk_.../events", "attempts": "/v1/tasks/tsk_.../attempts"}
}
```

错误映射：

| HTTP | 错误码 | 场景 |
|---|---|---|
| 400 | `invalid_request` | 请求体非法/未知字段/`to_node` 为空 |
| 400 | `same_node` | 源与目标相同 |
| 404 | `task_not_found` / `target_node_not_found` / `source_node_not_found` | 对象不存在 |
| 409 | `target_unhealthy` | 目标节点非 `healthy` |
| 409 | `capability_mismatch` | 目标能力或 `models` 不满足 |
| 409 | `migration_disabled` | 任务 `metadata.migration=never` |
| 409 | `no_source_node` / `no_attempt` / `invalid_transition` | 无源节点/attempt 或任务/attempt 状态不允许 |
| 409 | `conflict` | 并发版本冲突或迁移已完成 |
| 502 | `migration_failed` | 目标节点会话/回合调用失败或 Verify 失败 |
| 503 | `migration_service_unavailable` | 未配置 Store/Migrator |

## 5. 保证与限制

- 只保证**任务上下文连续**（目标、验收、最近对话摘要），不保证 token 级/消息级一致。
- **不迁移 workspace / 文件变更**；`workspace_moved=false`，文件变更留在旧节点，
  依赖共享存储或节点模板重建。
- 工具副作用可能重复，handoff 提示明确要求避免，交付语义仍是 at-least-once。
- 旧 session 不删除，保留审计；旧 attempt 标记 `lost`，fleet 以 `assigned_node`
  与 attempt/task CAS 拒绝旧节点继续写同一 task。
- 迁移计为一次新 attempt；失败后的任务级重试/`awaiting_human` 仍由 W-12
  结果服务与后续调度/对账链路决定。

## 6. 测试

- `internal/store/migrations_test.go`：迁移 CRUD/列表/NotFound、`CommitMigration`
  版本冲突回滚、非法转换回滚、旧 attempt→`lost`、新 attempt、事件与
  `FindCompletedMigration`。
- `internal/migration/migrator_test.go`：Plan 校验（同节点、不健康、能力/模型、
  `never`、终态、无/失败 attempt）、Execute 摘录/取消旧 turn/新 session/turn/
  幂等键/任务与 attempt 切换/事件、同 plan 重放 `Reused`、摘要 256 KiB 上限与
  system 过滤、旧节点不可达降级、创建失败记录与按迁移 ID 续跑、Verify 失败回滚。
- `internal/api/handoff_test.go`：202 响应与任务切换、重复 handoff 不重复建
  session/migration、400/404/409/502 错误映射。

## 7. 未完成 / 后续

- **自动触发**：已由 W-18 补齐（`docs/coordinator/18-auto-migration.md`）：
  调度器在 offline/quarantined 活跃 attempt 与 lost 重试 attempt
  （含 `session_not_found`）上自动调用 `migrator.Plan/Execute`，迁移失败退避，
  连续失败达到上限转 `awaiting_human`。
- **容量与版本校验**：Plan 当前检查健康与能力，未硬校验 `max_concurrent` 余量
  与节点版本兼容矩阵（由人工 handoff 与后续调度补足）。
- **旧 session 未完成 tool call**：设计中的“等 cancel 落盘或补合成结果”尚未做
  专门检测；当前依赖旧节点 cancel 与摘要提示。
- **Verify 深化**：当前以提交成功且 turn 非终态失败作为验证；订阅
  `turn.started` SSE 需随 scheduler SSE 对账一起接入。
- **V2 物理迁移**：workspace 归档/导入与会话 export/import 未实现，
  `Migrator` 只支持 `logical`。

## 7. W-29 补记：V2 物理迁移

§10.3 的 fleet 侧物理迁移已实现（W-29）：`SessionBundle`/`WorkspaceBundle` 契约、
agent-runtime export/import 客户端、`migration.mode=physical` 配置与 handoff
`mode` 覆盖、Migrator 物理执行路径（导出→冻结→导入→继续 turn→原子提交），
运行时缺少 export/import 时回退本文的逻辑迁移。实现说明见
[`29-physical-migration.md`](29-physical-migration.md)。
