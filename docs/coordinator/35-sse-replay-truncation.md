# W-34 SSE 事件回放截断水位与 `X-Fleet-Replay-Truncated`（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §11.5、§12.5。
> 状态：2026-12-21 实现。编号接续 main 最大编号 `34-task-inputs.md`；本文件
> 补齐 W-28 事件清理与 SSE 回放之间的最后一段契约，也就是 W-33 并行契约验收
> 文档里明确留下的“尚未实现 `X-Fleet-Replay-Truncated`”缺口。

## 1. 背景：清理会抹掉“回放是否完整”的证据

DESIGN §12.5 对 `GET /v1/tasks/{id}/events` 的要求是：

1. `Last-Event-ID`（或查询参数 `after`）是 task event seq，服务端回放 `seq > after`
   的持久化事件；
2. 事件受 §11.5 保留策略约束（W-28 按 `created_at` 分批删除 90 天前的
   `task_events`）；
3. 如果请求的 seq 太旧、其后的部分事件已被清理，响应必须带
   `X-Fleet-Replay-Truncated: true`，客户端用 `GET /v1/tasks/{id}` 重建状态。

W-28 把清理做进了存储维护循环，W-33 之前的 SSE handler 也已经支持 cursor 回放，
但 handler 从未发出过截断响应头。`task_events` 行被删除后，`ListTaskEvents(after)`
只会安静地返回剩余行，订阅方无法区分“没有新事件”和“中间有事件被清理掉了”。

同时还有一个耦合的序列问题：`insertEventTx` 与 `AppendTaskEvent` 用
`SELECT COALESCE(MAX(seq), 0) + 1 FROM task_events WHERE task_id = ?` 分配下一个
seq。对活跃任务来说，如果它的事件全部被清理，下一次写事件会把 seq 重新从 1
开始，既违反“任务事件 seq 单调递增”的隐含契约，也会让带旧 `Last-Event-ID` 的
客户端把新事件误当成旧序号而漏读。两个问题都可以用同一个“清理水位”解决。

## 2. 实现

### 2.1 迁移 `0008`：每任务持久化清理水位

新增 `internal/store/migrations/0008_task_event_state.sql`：

```sql
CREATE TABLE IF NOT EXISTS task_event_state (
    task_id            TEXT PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    pruned_through_seq INTEGER NOT NULL DEFAULT 0,
    CHECK (pruned_through_seq >= 0)
);
```

- `pruned_through_seq` 是该任务**曾经被保留策略删除过的最大 seq**；没有行等价于
  0（从未清理）；
- 主键是 `task_id`，任务归档删除时随 `ON DELETE CASCADE` 一起清掉，不产生孤儿行；
- 只记录“删过的最大 seq”，不记录区间列表：判断“cursor `after` 之后是否有事件
  丢失”恰好等价于 `pruned_through_seq > after`——若删过的最大 seq 都 ≤ `after`，
  所有被删事件都在 cursor 及其之前；若最大 seq > `after`，则至少有一条
  `seq > after` 的事件确实被删了。

### 2.2 `PruneTaskEvents`：删除与水位更新同一事务

`internal/store/maintenance.go` 的 `PruneTaskEvents` 不再是一条裸 `DELETE`：

1. 在写连接事务里按既有顺序（`created_at ASC, rowid ASC LIMIT ?`）选出本批
   （≤1000）要删的 `rowid, task_id, seq`；
2. 空批直接返回 0；
3. 按 `rowid IN (...)` 删除本批行；
4. 对本批涉及的每个任务执行
   `INSERT ... ON CONFLICT(task_id) DO UPDATE SET pruned_through_seq =
   MAX(pruned_through_seq, excluded.pruned_through_seq)`，把水位推进到该批曾删过
   的最大 seq；
5. 提交事务；任一步失败整体回滚，不会出现“行删了但水位没记”的半状态。

保留策略本身（按创建时间、批大小上限 1000、调用方循环）没有变化。

### 2.3 事件 seq 在清理后保持单调

`internal/store/task_ops.go` 新增事务内 helper `nextTaskEventSeqTx`，同时读取：

- 当前剩余事件的最大 seq（`MAX(seq)`，无行时为 0）；
- `task_event_state.pruned_through_seq`（无行时为 0）。

返回 `max(remainingMax, prunedThrough) + 1`。`insertEventTx`（状态变更同事务写事件）
与 `AppendTaskEvent`（独立追加事件）都改用该 helper；`AppendTaskEvent` 的显式
`e.Seq` 覆盖保持原样。这样即使任务的全部事件都被清理，下一条事件仍从原
`last_seq+1` 继续，旧的 `Last-Event-ID` 不会与新事件序号冲突。

### 2.4 Store 读接口

`store.Store` 新增：

```go
TaskEventPrunedThroughSeq(ctx context.Context, id domain.TaskID) (int64, error)
```

`(*DB).TaskEventPrunedThroughSeq` 从读连接池查询 `task_event_state`，无行返回 0；
不存在的任务同样返回 0（事件端点在此之前已经先校验任务存在性）。

### 2.5 SSE 端点响应头

`internal/api/tasks.go` 的 `handleTaskEvents` 在解析 cursor 之后、写响应头之前：

1. 调用 `TaskEventPrunedThroughSeq`，查询失败返回正常的 `500 internal_error`
   （此时尚未进入流式 200）；
2. 仅当 `pruned > after` 时设置 `X-Fleet-Replay-Truncated: true`，随后写出
   `Content-Type: text/event-stream` 与 `200`。

语义表：

| 请求 cursor `after` | 任务清理水位 `pruned` | 响应头 | 含义 |
|---|---|---|---|
| 0（未带 cursor） | 0 | 不设置 | 事件 1..N 完整，从头回放 |
| 0 | 2 | `true` | 事件 1、2 已清理，回放不完整 |
| 1 | 2 | `true` | 事件 2 在 cursor 之后被清理 |
| 2 | 2 | 不设置 | 水位之后无丢失，可从 3 继续 |
| 5 | 2 | 不设置 | cursor 已在清理范围之后，仅回放剩余/新事件 |

`Last-Event-ID` 与 `?after=` 共用同一解析逻辑，因此两种写法口径一致。HTTP
响应头只能发送一次，所以截断标记是“打开流时对当前水位的判定”，不会在长连接
中途变化；这与 W-19 runtime SSE 的 `X-SSE-Replay-Truncated` 消费方式一致。客户端
看到 `true` 后应按设计调用 `GET /v1/tasks/{id}` 取当前任务/attempt/状态重建，
再决定是否从新 cursor 继续订阅。

## 3. 测试

- `internal/store/maintenance_test.go`
  - `TestTaskEventPrunedThroughSeqAndSequenceContinuity`：新建任务水位为 0；
    仅清理 seq 1 后水位为 1、剩余事件为 2/3；继续追加得到 seq 4；再清理全部剩余
    事件后水位推进到 4、剩余为空，继续追加得到 seq 5（不会重置为 1）；另一未清理
    任务水位保持 0 且事件不受影响；删除任务后 `task_event_state` 行级联消失。
  - 既有 `TestPruneTaskEventsAndIdempotencyKeys` 保持通过，确认批删除语义未变。
- `internal/api/tasks_test.go`
  - `TestTaskEventsSSEReplayTruncatedHeader`：创建并取消任务产生 seq 1/2，未清理时
    `Last-Event-ID: 0` 无截断头且回放完整；用 `db.PruneTaskEvents` 删除旧事件后通过
    `db.AppendTaskEvent` 追加得到 seq 3；`Last-Event-ID` 为 0 或 1 时响应头为
    `X-Fleet-Replay-Truncated: true` 且 body 只含 `id: 3`；cursor 正好等于水位 2 时
    不设置该头、仍能收到 `id: 3`。
- 既有 `TestTaskEventsSSEReplaysAndCloses`、W-32 的 SSE/Web 取消 e2e 与各契约测试
  不变，继续覆盖常规回放、终态关闭与 `cancel_error` 回放。

## 4. 兼容性与边界

- 迁移 `0008` 只新建 `task_event_state` 一张表，不修改既有表/索引；`/v1/version`
  与 `/v1/healthz` 的 `schema_version` 自动从 `schema_migrations` 读到 8。
- 从 0007 及更早升级的库：升级前已经被 W-28 清理掉的历史事件无法追溯，水位从 0
  开始；从本版本起的每一次 `PruneTaskEvents` 都会记录水位。若某活跃任务在升级前
  事件已被全部清空，升级后它的下一条事件仍可能有一次从 1 开始——这是历史信息缺失
  的边界，不做猜测/回填。
- 清理逻辑仍由 `maintenance.Runner` 调用，配置项、批大小、保留期与归档行为均未
  改变；终态任务归档删除时 `task_event_state` 随任务级联删除。
- 新增响应头只在截断时出现（值为 `"true"`），完整回放保持原响应头集合，不改变
  既有客户端行为；`X-Fleet-Replay-Truncated` 不进入错误信封，也不改变 `200` 状态码。
