# W-18 自动逻辑迁移与迁移运维可见性（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §5.2、§9.6、§10.2、§10.4、§12.2、§13。
> 状态：2026-12-19 实现；在 W-13 人工 handoff 与 W-15 调度/对账循环之上补齐
> 节点故障自动逻辑迁移、迁移失败退避与 `awaiting_human` 收口，以及任务迁移历史 API。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| 自动迁移扫描（offline/quarantined 活跃 attempt、lost 重试 attempt） | `internal/scheduler/scheduler.go` (`autoMigrateTick` / `autoMigrateTask`) |
| 自动迁移选择健康且满足能力的异节点目标 | `Router.Route` + `Migrator.Plan` |
| 迁移失败退避期间阻止冷重试抢跑 | `deferRetryWait` + `queueTick` 共享 `tickNow` |
| 连续失败达到上限转 `awaiting_human` | `holdTaskForHuman` |
| `coord` 向调度器注入 `Migrator` | `cmd/agent-fleet/main.go` |
| 任务迁移记录查询 API | `internal/api/migrations.go`、`GET /v1/tasks/{id}/migrations` |
| 人工 handoff 失败也计入迁移指标 | `internal/api/handoff.go` |
| 自动迁移审计与指标 | `task.auto_migrated`、`task.auto_migration_failed`、`task.auto_migration_exhausted`、`fleet_migration_total` |
| 提交 CAS 冲突重试（旧节点回报竞态不误记失败） | `internal/migration/migrator.go`（`commitHandoff`） |
| e2e / API 测试 | `internal/e2e/auto_migration_test.go`、`internal/api/migrations_test.go` |

## 2. 自动触发规则（§10.4）

| 场景 | 行为 |
|---|---|
| 节点 `offline`/`quarantined`，task 处于 `scheduled/dispatching/running` 且最新 attempt 未终态 | 自动逻辑迁移到健康且满足任务的节点 |
| attempt 已 `lost`（`node_unreachable`、`session_not_found`、`attempt_incomplete`、`interrupted` 等），task 在 `retry_wait` 或已晋升 `queued` | 在冷重试前自动逻辑迁移上下文 |
| 目标选择 | 排除源节点，只从 `healthy` 节点中按 `Router` 能力/模型/容量/评分选择；`Migrator.Plan` 再次校验 `healthy` 与能力 |
| 无健康/能力匹配目标 | 不创建迁移记录、不在目标建 session；保持等待/正常重试并由 deadline 兜底 |
| 任务 `metadata.migration=never` | 禁用自动迁移与 handoff，按普通重试/失败路径处理 |
| 任务 `metadata.migration=manual` | 禁用自动迁移，只允许人工 `POST /v1/tasks/{id}/handoff`；节点故障走普通重试 |
| 源节点 `draining`/`degraded`/健康 | 不主动迁移运行中的 attempt（draining 等待完成） |
| 已存在 `completed` 迁移或进行中的迁移记录 | 不重复建 session/迁移；新 tick 不会产生第二个 handoff |

迁移仍复用 `migration.Migrator.Plan/Execute`：提取旧会话摘要（旧节点不可达时降级为
目标/验收/最近错误提示）、在目标节点建新 session、提交幂等键
`<task_id>:<new_attempt_no>:migrate` 的 handoff turn，并在单事务中切换 task/attempt、
写 `session_migrations` 与 `task.migrated`。旧 attempt 标记 `lost`，旧节点后续回报会因
attempt 终态/版本 CAS 被幂等拒绝。提交前若旧节点 dispatcher 恰好回报该 attempt 丢失
导致任务版本变化，`commitHandoff` 会按最新任务快照重试状态归一化与 CAS 提交，避免把
这种正常竞态误记为迁移失败；若期间任务已终态/切片已切换，则保留原状态并使迁移失败。

## 3. 失败、退避与人工介入

调度器选项（`scheduler.Options`）：

- `AutoMigrateBackoff`：同一 attempt 迁移失败后的重试退避，默认 `5s`；
- `AutoMigrateMaxFailures`：连续失败上限，默认 `3`；
- 进行中的迁移记录超过 `30s` 未更新视为陈旧，后续 tick 允许重新规划。

行为：

1. `Migrator.Execute` 失败会落 `session_migrations.state=failed`，调度器：
   - 记 `fleet_migration_total{mode="logical",result="failed"}`；
   - 写审计 `task.auto_migration_failed`；
   - 在退避窗口内调用 `deferRetryWait` 把 `retry_wait` 的 `next_attempt_at` 推后，
     避免 `PromoteDueRetries` 在迁移重试前派发一次丢失上下文的冷 attempt；
     `queueTick` 以同一 `tickNow` 执行自动迁移与 claim，避免已晋升 `queued` 的
     任务在退避截止边界被冷派发（W-19 顺带修复）；
   - 到达失败上限时写 `task.awaiting_human` 事件与审计
     `task.auto_migration_exhausted`，任务转 `awaiting_human`，`last_error.code=migration_failed`。
2. `holdTaskForHuman` 会将仍活跃的源 attempt 落为 `lost`，并在任务 metadata 记录
   `auto_migration_exhausted_attempt=<attempt_id>`；人工 retry 把任务放回 `queued` 后，
   调度器不会再被旧 attempt 的失败历史立即打回 `awaiting_human`，而是允许新的冷 attempt。
3. `awaiting_human` 仍可由 `POST /v1/tasks/{id}/retry` 人工重试；重试成功后继续正常路由。
4. 状态机补充了迁移耗尽收口所需的合法转换：`queued/scheduled/dispatching/running/
   retry_wait -> awaiting_human`（原 `aggregating -> awaiting_human` 保留）。

## 4. 迁移历史 API

`GET /v1/tasks/{id}/migrations`

- 返回 `task_id` 与按时间升序的 `migrations` 数组：
  `id/task_id/attempt_id/from_node/to_node/mode/state/bundle_ref/last_error/
  created_at/updated_at/completed_at`；
- `404 task_not_found`：任务不存在；`503 task_service_unavailable`：未配置 store；
- 同时覆盖人工 handoff 与自动迁移记录，供运维排查失败原因与目标节点；
- 路由位于 `internal/api/server.go`，与其他 `/v1/tasks/*` 端点一样受 bearer auth 保护。

## 5. 事件、审计与指标

- task events：迁移沿用 `task.migrating`/`task.migrated`；耗尽写 `task.awaiting_human`。
- audit：`task.auto_migrated`、`task.auto_migration_failed`、`task.auto_migration_exhausted`。
- metrics：`fleet_migration_total{mode,result}` 同时统计自动迁移与人工 handoff 的成功/失败。
- 日志：自动迁移成功/失败/耗尽均带 `task_id`、`attempt_id`、`from`/`to`、`err` 字段。

## 6. 测试

- `internal/e2e/auto_migration_test.go`：
  - 节点故障后自动迁移到健康节点，handoff 提示/幂等键/目标 metadata/attempt 切换/
    事件子序列正确，重复 tick 不重复建 session 或迁移行，HTTP `/migrations` 可查；
  - 目标建 session 失败时退避期内只保留一次失败迁移且不冷启动新 attempt；
  - 连续失败达到上限转 `awaiting_human`（`migration_failed`、audit/event），
    清除故障后人工 retry 可在目标节点以新 attempt 成功；
  - `migration=manual` 不触发自动迁移，走普通冷重试且无迁移记录；
  - `session_not_found` 的 lost attempt 自动迁移上下文；
  - 唯一存活节点不满足能力要求时不建迁移/目标 session；
  - 旧节点恢复并补报旧 turn 成功时被 attempt lost/CAS 拒绝，不覆盖已迁移任务，
    且不产生额外迁移；
- `internal/api/migrations_test.go`：人工 handoff 后查询迁移历史、404/503。
- `internal/domain/state_test.go`：新增的 `-> awaiting_human` 迁移耗尽转换。
- `internal/e2e/e2e_test.go`：W-15 普通节点失败重试用例改用 `migration=never`，
  验证禁用自动迁移时无迁移记录且仍走冷重试。

## 7. 未完成 / 后续

- 物理迁移（workspace/文件归档、runtime session export/import）仍为 V2；
- `AutoMigrateBackoff`/`AutoMigrateMaxFailures` 已由 W-20 暴露到 `config` JSON
  （`auto_migration.backoff`/`max_failures`），见 [`20-runtime-config.md`](20-runtime-config.md)；
- 旧节点恢复后的强制取消/对账仍以 attempt 终态与 CAS 为主，未做旧 session 物理清理；
- stale 迁移记录目前不主动标记失败，只允许后续 tick 重新 Plan。
