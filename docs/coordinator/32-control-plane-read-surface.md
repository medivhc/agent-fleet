# W-31 控制面读接口补齐：task detail 子任务摘要、version/schema、healthz 与 drain cancel_running（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §5.5、§9.5、§12.2、§12.4、§12.6、§12.7。
> 状态：2026-12-20 实现。本文件覆盖“控制面读接口与 drain 语义”这一批。
> 编号说明：main 当时最大编号为 `30-artifacts.md`，同轮另一条并行分支已占用 `31-`，
> 本文件取 `32-` 以免两条分支合并时编号互相覆盖；既有文件编号未做任何改动。

## 1. 背景：DESIGN 写了、实现没跟上

逐条核对 §12 的端点语义后，发现四处“文档承诺但实现缺失”：

| 位置 | DESIGN 承诺 | W-30 及之前的实现 |
|---|---|---|
| §12.4 | `GET /v1/tasks/{id}` 返回 task + attempt + result + **children 摘要** | 只返回 task + attempts，子任务要另开 `/v1/tasks?parent_id=` 才知道 |
| §12.2 | `GET /v1/version` 返回 version/**commit/build_date/schema_version** | 只返回 `{"version": ...}`，运维无法确认库版本是否落后 |
| §12.7 | `/v1/healthz` 含 `coordinator_id`、`schema_version`、`queue:{queued,running}` | 只有 `status/time/version/nodes/queue.queued` |
| §12.6 | `POST /v1/nodes/{id}/drain` 可选 `{"cancel_running":true}` | 忽略请求体，永远只把节点标 draining |

这四处都不是“再加个字段”那么简单，各自有语义选择：

- children 摘要必须和 §9.5 的结果投影**同一份形状**，否则运维看到的子任务
  摘要和父任务 `result.children` 会不一致；
- `schema_version` 需要一个**真实来源**（`schema_migrations` 的最大版本），
  不能写死常量，否则迁移新增后健康检查会撒谎；
- `healthz.queue.running` 要按“占用执行容量的任务”计，和
  `CountActiveTasksByIssuer`、`fleet_tasks_inflight` 口径一致，不能按 attempt 行数；
- `cancel_running` 属于**写操作**，必须走 scheduler 的取消路径（取消 runtime
  session、写 `task.cancelled` 事件、审计、指标），handler 不能直接改任务状态。

## 2. 实现

### 2.1 task detail 子任务摘要（§12.4 / §9.5）

- `aggregate.SummarizeChildren` 导出既有 `summarizeChildren`：按
  `(created_at, task_id)` 排序、summary 截断到 1 KiB、带子任务 `error`。
  API 与结果汇聚因此共用同一实现，不会出现两套摘要口径。
- `taskDetailResponse` 新增 `children`（`omitempty`）与 `children_truncated`。
- `Server.childSummaries` 分页读取直接子任务（每页 200），累计到
  `maxDetailChildren = 200` 即停止并置 `children_truncated=true`；
  完整列表仍可用 `GET /v1/tasks?parent_id=<id>` 翻页取全，detail 响应不会
  随扇出规模线性膨胀。
- 叶子任务不输出 `children` 键（`omitempty`），保持既有响应兼容。

### 2.2 version 与 schema_version（§12.2）

- `store.Store` 新增 `SchemaVersion(ctx)`；`(*DB).SchemaVersion` 读
  `SELECT COALESCE(MAX(version), 0) FROM schema_migrations`，空库返回 0。
- `GET /v1/version` 改为结构化响应
  `{version, commit?, build_date?, schema_version}`：`commit`/`build_date`
  来自 `-ldflags -X main.commit/main.buildDate`，未注入时省略；`version`
  为空时仍回落 `dev`；未配置 store 时 `schema_version` 为 0。
- 读 schema 失败返回 `500 internal_error`，而不是给出一个可能过期的数字。

### 2.3 healthz（§12.7）

- 新增 `api.Deps.CoordinatorID`（`coord` 传入 `cfg.CoordinatorID`）。
- 响应新增 `coordinator_id`（空则省略）与 `schema_version`（仅 store 可用时）。
- `queue` 现在同时给出 `queued` 与 `running`；`running` 为
  `scheduled + dispatching + running` 三个状态的任务数之和，与
  `store.CountActiveTasksByIssuer` 的“占用执行容量”口径一致。
- 仍然不输出节点 token、DB 路径、任务正文。

### 2.4 drain cancel_running（§12.6）

- `POST /v1/nodes/{id}/drain` 接受可选 `{"cancel_running":true}`：
  - 空 body / 空对象 → 只标 `draining`（既有行为，运行中的 attempt 自然跑完）；
  - `cancel_running=true` → 先 `registry.Mark(draining)`，再取该节点上
    `dispatching/running` 的 attempt 对应的去重 task 列表
    （`store.ListNodeActiveTaskIDs`），逐个调用 `scheduler.Cancel`。
- 取消复用 scheduler 路径：递归取消子树、尽力取消 runtime session、写事件、
  计指标；handler 不直接改任务状态。
- 响应 `202` 带 `node_id`/`status`，并在请求取消时附
  `cancel_running/cancelled_tasks/task_ids`；`store` 可用时附刷新后的 `node`。
- 请求体严格解码（未知字段 → `400 invalid_request`），避免
  `cancel_runnig` 之类拼写错误静默放过运行中的任务。
- 取消阶段失败返回 `500 cancel_running_failed`：节点已进入 draining，
  运维可重试取消；不会假装成功。

## 3. 测试

- `internal/api/task_children_test.go`
  - `TestTaskDetailIncludesChildrenSummary`：两个子任务（一个已成功带 summary、
    一个 queued）出现在 detail 的 `children`，状态/摘要正确；叶子任务无
    `children`、`children_truncated` 为 false。
  - `TestTaskDetailChildrenSummaryIsBounded`：205 个子任务时 `children` 恰好
    200 条且 `children_truncated=true`；`GET /v1/tasks?parent_id=...` 仍能翻页取全。
- `internal/api/server_test.go`
  - `TestVersion`：commit/build_date 透出，无 store 时 `schema_version=0`。
  - `TestVersionReportsSchemaVersion`：接真 store 时 `schema_version>0`。
- `internal/store/migrate_test.go`
  - `TestSchemaVersionTracksHighestMigration`：`SchemaVersion` 等于嵌入迁移文件的
    最大版本号（从 `migrationsFS` 现算，避免写死常量），并等于
    `MAX(schema_migrations.version)`。
- `internal/api/health_test.go`
  - `TestHealthzReportsCoordinatorAndSchema`：`coordinator_id`/`schema_version`/`time`。
  - `TestHealthzQueueRunningCountsActiveTasks`：queued=1、running=1，终态任务不计入。
  - `TestHealthzOmitsEmptyCoordinatorID`：未配置时字段省略而非输出空串。
- `internal/api/nodes_drain_test.go`
  - `TestDrainNodeWithoutBodyLeavesRunningTasks`：无 body 不取消任何任务。
  - `TestDrainNodeCancelRunningCancelsActiveTasks`：只取消该节点上活跃的任务，
    响应计数与 scheduler 调用一致。
  - `TestDrainNodeRejectsUnknownBodyFields`：未知字段 `400 invalid_request`。
  - `TestDrainNodeCancelRunningRequiresScheduler`：无 scheduler 时
    `500 cancel_running_failed`。
- `internal/store/nodes_test.go`
  - `TestListNodeActiveTaskIDs`：去重、只取活跃状态、按节点隔离、未知节点返回空。

## 4. 兼容性

- `GET /v1/tasks/{id}` 只在有子任务时多出 `children`；无子任务响应与之前逐字节兼容。
- `GET /v1/version` 由 `map[string]string` 改为结构体，`version` 字段名与含义不变，
  新增字段均为追加。
- `/v1/healthz` 的 `status`/`nodes`/`queue.queued` 语义不变，`queue.running` 为新增键。
- drain 不带 body 时行为与 W-10 完全一致；带 body 才走取消分支。
