# W-31 artifact 列表分页与声明上限（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §9.2（结果提取/artifacts 允许列表）、
> §11.2 `artifacts` 表、§11.5 保留与清理、§12.1（分页语义）、§12.2（端点总览）。
> 前置工作包：W-30 结果 artifact 引用持久化与查询
> （[`30-artifacts.md`](30-artifacts.md)）。
> 状态：2026-12-20 实现。

## 1. 背景与缺口

W-30 让 `artifacts` 表第一次有真实数据，并加了 `GET /v1/tasks/{id}/artifacts`。
上线口径下暴露出三个契约缺口：

- **列表不分页**：W-30 的端点一次返回某个任务的全部引用，与 §12.1「分页：`limit`
  默认 50、最大 200、`after` 为上一页最后一个 ID、响应带 `next_after`」不一致。
  一个跑了多次 attempt、每次都声明几十个引用的任务会把整个列表塞进一个响应。
- **声明没有上限**：§9.2 只说了允许列表（`http(s)://`、`file://`）与
  `unverified=true`，没有约束条数、URI 长度、`kind` 长度与 metadata 大小。请求体
  1 MiB 的上限只能挡住单次上报的总字节，挡不住把 `artifacts` 表当倾倒场。
- **允许列表有两份实现**：`results.sanitizeArtifacts` 与
  `runtime/platoon/adapter.sanitizeArtifacts` 是逐行复制的两份代码。两条写路径
  各改各的，会出现「platoon 结果和直连结果接受不同的 URI」这种不可解释的差异。
- **老库升级会失败**：W-30 的迁移 `0006` 直接 `CREATE UNIQUE INDEX`。如果某个库
  在 W-30 之前已经写入了重复的 `(attempt_id, uri)`（当时只有确定性 id 兜底，
  调用方可以自选 id），建索引会因 `UNIQUE constraint failed` 失败；由于整个迁移
  在一个事务里，协调者会直接起不来。

W-31 补齐这四点，并把「孤儿 artifact 不单独清理」这个 W-30 隐含决定写清楚。

## 2. 实现

### 2.1 统一允许列表：`domain.SanitizeArtifacts`

新增 `internal/domain/artifact.go`，把 §9.2 的过滤规则收敛成**唯一一份**契约：

```go
const (
    MaxArtifactsPerAttempt        = 64
    MaxArtifactURILength          = 2048
    MaxArtifactKindLength         = 32
    MaxArtifactMetadataEntries    = 16
    MaxArtifactMetadataValueLength = 256
    ArtifactUnverifiedKey         = "unverified"
)

func ArtifactURIAllowed(uri string) bool
func SanitizeArtifacts(in []ArtifactRef) []ArtifactRef
```

规则（顺序即实现顺序）：

1. **允许列表**：URI 必须以 `http://`、`https://` 或 `file://` 开头，**大小写不敏感**
   （URI scheme 本身不区分大小写，W-30 的 `HasPrefix` 会把 `HTTP://` 当非法丢掉）。
   其余（`ftp://`、`javascript:`、`data:`、空串）一律丢弃。
2. **空白与控制字符**：首尾带空格、内部含空格/制表/换行/NUL 的 URI 丢弃。这种值
   通常是 agent 把散文或 shell 片段当 URI 粘进来，存下来也无法使用。
3. **长度**：URI 超过 2048、`kind` 超过 32 的引用**整条丢弃，不截断**——截断后的
   URI 指向另一个位置，比不记录更危险。
4. **`kind` 缺省**：空 `kind` 归一为 `file`（`artifacts.kind` 是 `NOT NULL`）。
5. **metadata**：超过 16 个键或单值超过 256 字节的引用整条丢弃；通过后复制成新
   map 再写 `unverified=true`，**不改调用方入参**（避免上层的 `TaskResult` 被就地
   改写）。
6. **去重**：同一 URI 只保留第一次声明（与 store 的 `(attempt_id, uri)` 唯一索引
   一致），顺序按声明顺序。
7. **条数**：最多 64 条，按声明顺序截断。
8. 全部被过滤时返回 `nil`（不是空切片），保证 JSON 里不会出现
   `"artifacts": []` 这种「声明过但为空」的歧义。

`results.Service.ReportAttempt` 与 `runtime/platoon.Adapter` 都改成调用它，两份
本地实现删除。platoon 适配器仍在**自己的边界**上过滤一次，因此 platoon 上游返回
的非法引用在进入 fleet 之前就消失，不会先落进 attempt 结果再被 results 过滤。

### 2.2 store：分页查询

`internal/store/artifacts.go`：

```go
type ArtifactPage struct {
    Records   []ArtifactRecord
    NextAfter string
}

func (d *DB) ListArtifactsPage(ctx, taskID, after string, limit int) (ArtifactPage, error)
func (d *DB) ListArtifacts(ctx, taskID) ([]ArtifactRecord, error) // = Page(…, "", 0).Records
```

- 排序与游标都是 `(created_at, id)`，与 §12.1 一致：同一毫秒写入的多条引用靠 id
  打破平局，翻页不会重复或漏行。
- `after` 必须是**该任务**的 artifact id；查不到返回 `domain.ErrNotFound`，由 API
  翻译成 `400 invalid_cursor`（与 `GET /v1/tasks` 的游标错误一致）。用别的任务的
  id 当游标同样算非法，防止跨任务探测。
- `limit<=0` 表示「整份列表」，只给内部调用方（`ListArtifacts`、归档、测试）用；
  API 永远传正数。`limit>200` 截到 200。
- 取 `limit+1` 行判断是否还有下一页，`NextAfter` 取本页最后一行的 id；满页但没有
  多余行时 `NextAfter` 为空，客户端不会多打一次空请求。

`Store` 接口新增 `ListArtifactsPage`。

### 2.3 迁移 `0007`：分页覆盖索引

```sql
CREATE INDEX IF NOT EXISTS idx_artifacts_task_page
    ON artifacts(task_id, created_at, id);
```

W-02 的 `idx_artifacts_task(task_id, created_at)` 能定位任务，但 `ORDER BY` 的 id
平局项仍要临时 B 树排序。新索引让分页查询走索引顺序（`internal/store` 里有
`EXPLAIN QUERY PLAN` 断言：必须出现 `idx_artifacts_task_page` 且**不能**出现
`TEMP B-TREE`）。

### 2.4 迁移 `0006` 改为可升级

`0006_artifact_attempt_unique.sql` 在 `CREATE UNIQUE INDEX` 之前先删历史重复行：

```sql
DELETE FROM artifacts
WHERE attempt_id IS NOT NULL
  AND EXISTS (
      SELECT 1 FROM artifacts AS keep
      WHERE keep.attempt_id = artifacts.attempt_id
        AND keep.uri = artifacts.uri
        AND (keep.created_at < artifacts.created_at
             OR (keep.created_at = artifacts.created_at AND keep.id < artifacts.id))
  );
```

每个 `(attempt_id, uri)` 只保留 `(created_at, id)` 最小的那一行——也就是最先记录
的引用，与 W-30「首次上报即定稿」的语义一致。`attempt_id IS NULL` 的行不参与
（`ON DELETE SET NULL` 之后的行本来就允许同 URI 重复），与部分唯一索引的
`WHERE attempt_id IS NOT NULL` 对齐。

`internal/store/legacy_migrate_test.go` 真的按 0001→0005 顺序建出 W-30 之前的库、
写入两行重复引用，再跑 `Migrate`，断言迁移成功、只剩最早那一行、且新索引此后
仍然拒绝重复。

### 2.5 HTTP API

```http
GET /v1/tasks/{id}/artifacts?limit=50&after=art_...
```

```json
{
  "task_id": "tsk_...",
  "artifacts": [ { "id": "art_...", "uri": "file:///tmp/out.json", "...": "..." } ],
  "next_after": "art_...",
  "links": {"self": "...", "task": "...", "events": "..."}
}
```

- `limit` 缺省 50、上限 200、非正整数 `400 invalid_request`（与其它列表端点同一个
  `parseLimit`）。
- `after` 非法 → `400 invalid_cursor`（`{"error":{"code":"invalid_cursor",...}}`）。
- `next_after` 为空串表示没有下一页；字段总是出现，客户端不需要区分「缺字段」和
  「到底了」。
- 未知任务 `404 task_not_found`、store 未配置 `503 task_service_unavailable`
  保持不变。
- 仍然只返回引用，不代理/下载内容，`verified` 恒 false。

### 2.6 孤儿 artifact 的口径

DESIGN §5.6 的对账清单里有一句「清理孤儿 artifact」。W-30 之后的口径是：

- `artifacts.task_id` 是 `ON DELETE CASCADE`：任务归档/删除时引用一起消失，这是
  唯一会删引用的路径。
- `artifacts.attempt_id` 是 `ON DELETE SET NULL`：attempt 历史被清理后引用**保留**
  为任务级记录，只是失去 attempt 归属。这是有意的——引用是任务的产出，不是
  attempt 的私有字段；删 attempt 顺手删产出会让审计断档。
- 因此「孤儿 artifact」在当前 schema 下只有一种：`task_id` 指向已不存在的任务，
  而外键让这种行不可能存在。所以 W-31 **不新增**独立的 artifact 清理任务，保留
  策略仍由 §11.5 的「随 task 归档 + 级联删除」承担。

## 3. 保证与限制

- **只记录不验证**：`verified` 恒 false；上限只约束「记录什么」，不校验内容。
- **上限是拒绝而非截断**：超长 URI/`kind`/metadata 整条丢弃。想要记录更长的值，
  需要先扩展 `domain` 里的常量并同步文档，而不是让某一层偷偷截断。
- **大小写不敏感只在 scheme 上**：`FILE:///tmp/x` 会被接受并**原样**存储，fleet
  不规范化 URI（规范化可能改变语义，例如 `file://localhost` 与空 host）。
- **at-least-once 不变**：重试/迁移产生新 attempt，因此同一 URI 在不同 attempt 下
  是两行，`next_after` 会把它们都列出来。
- **分页是快照语义的弱保证**：翻页期间若有新的终态上报插入，可能落到已翻过的位置
  之后（不会重复）。这与其它列表端点一致，未做快照隔离。

## 4. 测试

- `internal/domain/artifact_test.go`：允许列表（含 `HTTP://` 大小写）、
  非法 scheme、首尾/内部空白与控制字符、URI 恰好等于上限（边界不差一）、超长
  URI/kind、metadata 条数与单值上限、空 `kind` 归一、同 URI 去重、64 条上限与
  声明顺序、入参不被就地改写且输出 metadata 不与入参共享 map。
- `internal/store/artifacts_test.go`：分页按 `(created_at, id)` 走完 3 行且顺序与
  整份列表一致、同毫秒多行不重复不漏、未知/跨任务游标返回 `ErrNotFound`、
  `limit<=0` 返回整份、`limit>200` 截到 200、缺任务写入整体回滚、attempt 删除后
  引用保留且 `attempt_id` 变 nil、第二个 attempt 可再次记录同一 URI、跨任务
  `FinishAttemptWithArtifacts` 被拒绝且两边的表都没有脏行。
- `internal/store/legacy_migrate_test.go`：W-30 之前的老库带重复行仍能升级、
  只保留最早一行、升级后唯一索引仍生效；`EXPLAIN QUERY PLAN` 断言分页查询使用
  `idx_artifacts_task_page` 且无临时排序。
- `internal/store/migrate_test.go`：迁移计数随 `0007` 更新为 7。
- `internal/results/service_test.go`：全部引用被过滤时任务仍成功、结果与表里都没有
  artifact；单 attempt 声明 69 条只落 64 条且无重复 URI。
- `internal/api/artifacts_test.go`：`limit=2` 两页走完、页间不重叠、`next_after`
  与页尾 id 一致、非法游标 `400 invalid_cursor`、`limit=0` 被拒。
- `internal/e2e/artifacts_test.go`：真实 dispatcher → 假 agent-runtime →
  results → store → HTTP 全链路下 `limit=1` 翻页无重复、非法游标 `400`。

## 5. 顺带修复：e2e 派发顺序 flake

跑全量 `go test ./...` 时 `internal/e2e` 的 `TestE2EIssuerFairnessCapAndDedupe`
偶发失败（`submitted[0] = "goal-b1", want "goal-a1"`）。先在 `origin/main`
（`3a236ca`）上以 `-count=40` 复现 4 次，确认**不是**本工作项引入：

- 根因：`issuer_max_running=1`、节点 `max_concurrent=2` 时，幸存的两个任务
  （alice 的 a1、bob 的 b1）在同一个 `queueTick` 里被连续 claim，各自起一个
  worker goroutine 并发提交到 fake runtime；到达顺序取决于 goroutine 调度，
  而测试按位置断言 `submitted[0]` 必须是 a1。
- 真实契约是「a1 与 b1 拿到两个槽位，a2 因 issuer 上限继续排队」，与谁先到达
  runtime 无关。
- 修法：新增 `waitForSubmittedSet`，等 fake runtime 收到 2 条后按 goal 建映射，
  断言集合恰好是 `{goal-a1, goal-b1}`；仍保留 `SubmittedTurns()==2` 与 a2 的
  `issuer_max_running` 原因/事件断言。`-count=30` 稳定通过。
- 记录在 [`27-backpressure-fairness-priority.md`](27-backpressure-fairness-priority.md)
  的测试小节。
