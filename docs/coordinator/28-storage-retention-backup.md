# W-28 存储保留、清理、完整性与在线备份（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §3.2、§11.5、§11.6。
> 状态：2026-12-20 实现；补齐 SQLite 启动完整性检查、启动/定时
> `wal_checkpoint(TRUNCATE)`、分批保留清理（事件/幂等键/终态任务归档）与
> `VACUUM INTO` 在线备份 CLI。

## 1. 背景

设计 §11.5/§11.6 规定了数据保留与数据库维护要求：

- 清理任务使用单独低频 goroutine，每批 ≤1000 行，不删除
  `running/dispatching` 等非终态任务；
- `task_events` 保留 90 天按 `created_at` 批量删除；
- `idempotency_keys` 24h TTL，每 10 分钟清理过期记录；
- 终态 `tasks`（`succeeded/failed/cancelled`）保留 180 天（可配置），
  先归档到 JSONL 再删除；`task_attempts`/`task_events`/
  `session_migrations`/`artifacts` 随 task 归档/级联；
- `audit_events` 保留 1 年但不自动删除（人工归档）；
- WAL 启动与定时 `wal_checkpoint(TRUNCATE)`；
- 启动执行 `PRAGMA integrity_check`（可配置快速检查），损坏时拒绝启动并输出
  DB 路径；备份使用 `VACUUM INTO` 或 SQLite 在线备份 API，不直接复制热 DB。

W-27 之前仓库没有上述维护循环、完整性检查或备份命令。

## 2. 实现

### 2.1 存储维护配置

`config.Config` 新增 `storage` 块（默认值见 `config.Default()`）：

```json
{
  "storage": {
    "cleanup_interval": "10m",
    "idempotency_sweep_interval": "10m",
    "task_event_retention": "2160h",
    "terminal_task_retention": "4320h",
    "cleanup_batch_size": 1000,
    "wal_checkpoint_interval": "5m",
    "integrity_check": "quick",
    "archive_dir": ""
  }
}
```

- `task_event_retention` 默认 2160h（90 天），`terminal_task_retention`
  默认 4320h（180 天）；
- `cleanup_batch_size` 必须位于 `[1,1000]`，运行时会再次钳制到 1000；
- `integrity_check` 为 `off`/`quick`/`full`，大小写归一化，默认 `quick`；
- `archive_dir` 支持 `~` 展开，留空使用 `EffectiveArchiveDir()` =
  `<data_dir>/archive`；
- 所有时长必须 `> 0`；`config.example.json` 与 `doctor` 输出同步更新。

### 2.2 启动完整性与 WAL checkpoint

- `store.Open` 打开失败的错误信息带数据库路径；`coord` 打开后先按配置运行
  `DB.CheckIntegrity(ctx, quick)`（`PRAGMA quick_check` 或 `integrity_check`），
  非 `ok` 行收集后返回包含 DB 路径的错误并拒绝启动，且发生在
  `Migrate`/注册节点/监听 HTTP 之前。
- 启动迁移后执行一次 `DB.CheckpointWAL(ctx)`（`PRAGMA wal_checkpoint(TRUNCATE)`），
  busy 或错误只记录 warning，不阻止启动。
- `store.Open`/`chmod`/`ping`/`integrity` 的错误均包含数据库路径，便于损坏时
  定位。

### 2.3 低频维护循环与批量限制

新增 `internal/maintenance` 包：

- `Runner.Run(ctx)` 在独立 goroutine 中按 `cleanup_interval`、
  `idempotency_sweep_interval`、`wal_checkpoint_interval` 三个 ticker 运行；
  `coord` 在 scheduler 启动后启动循环，随进程 context 取消退出。
- `Runner.RunOnce(ctx)` 执行完整一轮并返回 `CleanupReport`
  （事件删除、幂等键删除、归档/删除任务数、归档文件列表、WAL 结果）；
  单步失败不阻止其他步骤，返回首个错误。
- 所有删除循环按 `batch_size <= 1000` 反复调用 store 原语直到返回行数小于批大小；
  每批是独立 SQLite 事务，不持有长事务。
- 错误仅记录 warning，下个 tick 重试，不终止协调者。

### 2.4 Store 清理与归档原语

`internal/store/maintenance.go` 新增（`*store.DB`）：

- `CheckIntegrity(ctx, quick)`、`CheckpointWAL(ctx)`；
- `PruneTaskEvents(ctx, cutoff, limit)`：按 `created_at` 索引删除旧
  `task_events`，SQL 内 `LIMIT` 钳制到 1000；
- `DeleteExpiredIdempotencyKeys(ctx, now, limit)`：删除 `expires_at <= now`
  的幂等记录，同样按批限制；
- `ArchiveAndDeleteTerminalTasks(ctx, cutoff, archiveDir, limit)`：
  - 只选择 `succeeded/failed/cancelled` 且
    `COALESCE(finished_at, updated_at) < cutoff` 的任务；
  - 额外排除仍有非终态直接子任务的父任务，避免删除父任务触发
    `parent_id ON DELETE SET NULL` 破坏活跃父子关系；`queued`/
    `awaiting_human` 等非终态任务永不删除；
  - 在一个 immediate 写事务内读取任务、attempts、events、migrations、artifacts，
    写成一行一个任务的 JSONL：`{archived_at, task, attempts, events,
    migrations, artifacts}`；JSONL 先写同目录临时文件、`fsync`、`chmod 0600`
    后 rename 为 `tasks-*.jsonl`，再删除 tasks（子表级联删除）；
  - 文件写入/同步/重命名失败回滚删除；提交失败会移除刚写出的归档文件，避免
    归档与库状态不一致（崩溃窗口内可能留下额外归档文件，重试保持至少一次归档）。

`Store` 接口未增加维护方法；维护循环使用其最小接口，测试可直接驱动
`*store.DB` 或 fake。

### 2.5 在线备份命令

新增 `agent-fleet backup --config <path> --out <file>`：

- 源 DB 路径固定为 `<data_dir>/agent.db`，打开后按 `integrity_check` 检查
  （`off` 时跳过）；
- `DB.Backup(ctx, dest)` 使用 `VACUUM INTO` 写入同目录临时文件，成功后
  `chmod 0600` 并 rename 到目标；目标已存在时拒绝覆盖；
- 父目录自动创建（0700）；源 DB 无需停止写入，备份是一致性在线快照，
  不使用热文件 `cp`。

## 3. 配置与 CLI

- 配置：`storage.*` 见 §2.1；`doctor` 输出
  `storage: cleanup=... idem_sweep=... event_retention=... task_retention=...
  batch=... wal_checkpoint=... integrity=... archive_dir=...`。
- CLI 新增 `backup`：
  `agent-fleet backup --config ./config.json --out /path/backup.db`。
- 未修改 HTTP API、任务 schema 或迁移版本（仍为 5 个迁移）。

## 4. 测试

- `internal/store/maintenance_test.go`：
  - `TestCheckIntegrityCheckpointAndBackup`：quick/full 检查、WAL checkpoint、
    `VACUUM INTO` 目标权限 0600、备份库可打开且含原任务、拒绝覆盖已有目标；
  - `TestPruneTaskEventsAndIdempotencyKeys`：按批删除旧事件/过期幂等键、保留新记录；
  - `TestArchiveAndDeleteTerminalTasks`：仅归档旧终态任务、JSONL 内容含
    attempts/events/migrations/artifacts、级联清空、归档文件 0600、活跃/最近/
    有活跃子任务的父任务保留、第二次归档为空。
- `internal/maintenance/maintenance_test.go`：
  - 批次循环与汇总报告；单步失败后其余步骤继续；周期 ticker 可按 context 停止。
- `internal/config/config_test.go`：新增 `TestStorageConfigDefaultsOverridesAndValidation`
  （默认值、覆盖、`~` 展开、`EffectiveArchiveDir`、非法时长/批大小/完整性模式）。
- `cmd/agent-fleet/main_test.go`：
  - `TestBackupCommandCreatesOnlineSnapshot`：CLI 生成 0600 备份、可打开校验、
    拒绝覆盖与缺失 `--out`；
  - `TestCoordRefusesCorruptDatabaseWithPath`：损坏 DB 拒绝启动且错误包含 DB 路径。

## 5. 兼容性与后续

- 无数据库 schema 迁移；旧配置未设置 `storage` 时采用默认值。
- `audit_events` 保持 append-only 不自动删除；`task_events` 清理可能让极老任务的
  SSE 回放触发既有截断语义，但设计保留期即 90 天。
- 终态任务归档 JSONL 是 task 及其子表快照，不包含 `audit_events`（按设计单独
  人工归档）；`awaiting_human` 视为需人工介入，不自动归档删除。
- 物理迁移（workspace/runtime session export/import）与真机 Termux 回归仍按
  README 后续工作项推进。

## 6. W-34 补记：事件清理水位

- W-34 为 `PruneTaskEvents` 增加同事务水位更新：迁移 `0008` 的
  `task_event_state.pruned_through_seq` 记录每任务曾删除的最大事件 seq（任务
  删除级联清理）。这使 SSE 端点能在 `pruned_through_seq > after` 时返回
  `X-Fleet-Replay-Truncated: true`（§12.5 契约补齐），并让事件 seq 在全部事件被
  清理后仍继续递增。
- 清理触发条件、保留期、批大小上限与归档语义未改变；详见
  [`35-sse-replay-truncation.md`](35-sse-replay-truncation.md)。
