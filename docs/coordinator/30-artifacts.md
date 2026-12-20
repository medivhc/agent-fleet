# W-30 结果 artifact 引用持久化与查询（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §9.2（结果提取/artifacts 允许列表）、
> §11.2 `artifacts` 表、§12（HTTP API）。前置工作包：W-12 结果汇聚
> （[`12-results.md`](12-results.md)）、W-28 存储归档
> （[`28-storage-retention-backup.md`](28-storage-retention-backup.md)）。
> 状态：2026-12-20 实现。W-12 只在内存里校验并返回 `result.artifacts`，
> `artifacts` 表自 W-02 起就没有任何写入/读取路径；W-30 补齐持久化与查询。

## 1. 背景与缺口

W-12 的 `results.sanitizeArtifacts` 已按 §9.2 做允许列表过滤
（只接受 `http(s)://`、`file://`，并标 `unverified=true`），但过滤后的引用
只随 `TaskResult` 落进 `tasks.result_json` / `task_attempts.result_json`：

- `artifacts` 表（§11.2）始终为空，W-28 的归档逻辑里那段 `artifacts` 查询
  永远读不到行；
- 没有按任务列出引用的 API，运维/下游无法在不解析 `result_json` 的情况下
  枚举某个任务产出的文件/diff/URL；
- 重复上报同一次 attempt 时引用没有稳定主键，无法保证“同一引用只落一行”。

## 2. 实现

### 2.1 store 层

`internal/store/artifacts.go`：

```go
type ArtifactRecord struct {
    ID, TaskID, AttemptID, Kind, URI, SHA256, Size, Verified, Metadata, CreatedAt
}

func ArtifactID(attemptID domain.AttemptID, uri string) string
func (d *DB) PutArtifacts(ctx, taskID, attemptID, refs []domain.ArtifactRef) (int, error)
func (d *DB) ListArtifacts(ctx, taskID) ([]ArtifactRecord, error)
```

- `ArtifactID` = `art_` + `sha256(attempt_id + "\x00" + uri)[:16]`：同一次 attempt
  的同一 URI 永远映射到同一主键，重复上报不会产生第二行；
- `PutArtifacts` 用 `INSERT OR IGNORE`，返回真正插入的行数（重放返回 0）；
- 空 `task_id`/`attempt_id`/`uri` 直接报错，不写任何行；
- `Verified` 恒为 0：fleet 只记录引用，不抓取、不校验内容（与 §9.2 一致）；
- `metadata_json` 保留 `unverified=true` 等标记；`created_at` 用 Unix 毫秒
  （与其它表一致）。

迁移 `0006_artifact_attempt_unique.sql` 增加

```sql
CREATE UNIQUE INDEX IF NOT EXISTS idx_artifacts_attempt_uri
    ON artifacts(attempt_id, uri) WHERE attempt_id IS NOT NULL;
```

作为 `ArtifactID` 之外的持久化兜底：即使调用方手写 id，同一 attempt 的同一
URI 也只能有一行。

### 2.2 results 服务

`results.ReportAttempt` 用 `store.FinishAttemptWithArtifacts` 在**同一个事务**里
完成 attempt 终态落库与 `result.Artifacts` 写入：

- 原子性：先 CAS 更新 attempt 状态，再写引用行，任一失败整体回滚；不会出现
  “attempt 已终态但引用被静默丢掉”（若拆成两步，写引用失败后重放只会拿到
  `ErrAlreadyFinished`，引用永久丢失）；
- 写入发生在允许列表过滤之后，所以 `ftp://` 等非法 URI 不会落库；
- 重复上报在 CAS 处就失败并返回 `ErrAlreadyFinished`，不会新增行；
- 同一次上报里重复的 URI 由 `INSERT OR IGNORE` + `(attempt_id, uri)` 唯一索引去重；
- `store.FinishAttempt` 保留为无引用的便捷包装（`refs=nil`）。

platoon 适配器通过同一个 `results.ReportAttempt` 上报，因此 platoon 结果里声明的
artifacts 也自动持久化，无需额外接线。

### 2.3 HTTP API

新增只读端点：

```http
GET /v1/tasks/{id}/artifacts
```

```json
{
  "task_id": "tsk_...",
  "artifacts": [
    {
      "id": "art_...",
      "task_id": "tsk_...",
      "attempt_id": "att_...",
      "kind": "file",
      "uri": "file:///tmp/out.json",
      "sha256": "abc",
      "size": 11,
      "verified": false,
      "metadata": {"unverified": "true"},
      "created_at": "2026-12-20T10:00:00Z"
    }
  ],
  "links": {"self": "...", "task": "...", "events": "..."}
}
```

- 未知任务 `404 task_not_found`；store 未配置 `503 task_service_unavailable`；
- 只返回引用，不代理/下载内容（fleet 不访问 URI）。

## 3. 保证与限制

- **只记录不验证**：`verified` 目前恒为 false；将来若加校验，应是独立工作项并
  只把结果写回同一行。
- **at-least-once 语义不变**：重试/迁移会产生新的 attempt，从而产生新的引用行，
  历史引用保留用于审计。
- **归档**：W-28 的终态任务归档会把这些行写进 JSONL 并随任务级联删除，W-30 之后
  归档里终于会有真实的 artifact 记录。
- **大小/数量**：仍受 `POST .../result` 的 1 MiB 请求体上限约束，未额外加条数上限
  （一次 attempt 的声明引用通常很少）。

## 4. 测试

- `internal/store/artifacts_test.go`：写入/读回字段、`Verified=false`、
  确定性 id、重复写入幂等（第二次插入 0 行）、空 uri/空 task/空 attempt 拒绝、
  未知任务空列表，绕过 `ArtifactID` 手写 id 时 `(attempt_id, uri)` 唯一索引仍然
  拒绝重复行，以及 `FinishAttemptWithArtifacts` 的原子性（非法引用时 attempt
  保持非终态、重放不新增行、同报内重复 URI 去重）。
- `internal/results/service_test.go`：终态上报后落库 2 条（`ftp://` 被过滤）、
  attempt 绑定正确、重复上报不新增行。
- `internal/api/artifacts_test.go`：空列表、上报后列出、`ftp://` 不出现、
  `404`/`503` 错误路径、`links` 自引用。
- `internal/runtime/platoon/dispatcher_test.go`：platoon 执行器快照里声明的引用
  经适配器允许列表过滤后由同一 results 路径落库（`ftp://` 丢弃、绑定 attempt）。
- `internal/e2e/artifacts_test.go`：真实 dispatcher → 假 agent-runtime HTTP →
  results → store → API 全链路，最终 JSON 声明的引用可在 `GET .../artifacts`
  读回且与 store 行一致。
- `internal/store/migrate_test.go`：迁移计数随 `0006` 更新为 6。

## 5. W-31 补记：列表分页与声明上限（覆盖本文 §2.3 的整份返回）

本文 §2.3 描述的 `GET /v1/tasks/{id}/artifacts` 是**一次返回整份列表**的早期形态，
且 §2.1 的 `PutArtifacts` 没有条数/长度上限。W-31 已改为：

- 端点按 `(created_at, id)` 游标分页（`limit` 默认 50/上限 200、`after`/`next_after`、
  非法游标 `400 invalid_cursor`），响应因此多一个**总是出现**的 `next_after` 字段；
- §9.2 过滤收敛为 `domain.SanitizeArtifacts`（大小写不敏感 scheme、空白/控制字符与
  超长 URI/`kind`/metadata 整条丢弃而不截断、空 `kind` 归一 `file`、同 URI 去重、
  单 attempt 最多 64 条），`store` 层对非允许列表/超长 URI/超条数批次同样直接报错；
- 迁移 `0006` 先按 `(created_at, id)` 保留最早行去重再建唯一索引（带历史重复行的
  老库可升级），并新增迁移 `0007` 的分页覆盖索引 `idx_artifacts_task_page`；
- `artifacts` 不单独清理：`task_id` 级联删除，`attempt_id` SET NULL 后引用保留为
  任务级记录。

细节与测试清单见 [`31-artifacts-pagination.md`](31-artifacts-pagination.md)。
