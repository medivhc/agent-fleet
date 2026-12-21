# W-12 结果汇聚与重试（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §8.4、§8.6、§9.1–§9.6。
> 状态：2026-12-14 实现；节点/派发器回报结果后，协调者负责 attempt 落库、
> 任务级结果提取、usage 汇总、父任务汇聚、指数退避重试与到期重新入队。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| 结果提取、winning attempt、usage、子任务摘要 | `internal/aggregate/aggregate.go` |
| 任务级状态推进、重试决策、父任务汇聚 | `internal/results/service.go` |
| attempt 终态 CAS（只接受一次） | `internal/store/attempts.go` |
| 任务状态 + 事件同事务 | `internal/store/task_ops.go` `UpdateTaskWithEvent` |
| 节点/派发器结果回报 API | `internal/api/result.go` |
| 周期重试到期提升 | `cmd/agent-fleet/main.go` |
| 单元/集成测试 | `internal/aggregate`、`internal/results`、`internal/store`、`internal/api` |

## 2. 结果回报

`POST /v1/tasks/{id}/attempts/{attempt_id}/result`

```json
{
  "status": "succeeded",
  "summary": "最终回答",
  "output": {"ok": true},
  "artifacts": [{"kind": "file", "uri": "file:///tmp/out"}],
  "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120, "cost_usd": 0.01},
  "session_id": "ses_...",
  "turn_id": "turn_...",
  "error": null
}
```

- `status`：`succeeded|failed|cancelled|lost`；失败时 `error.code/message/retryable`
  决定是否重试。
- 成功响应 `200 {"task": ..., "result": ...}`；重复回报同一 attempt 返回当前
  task 快照，**不会**再次推进状态或再次安排重试。
- 错误：未知 task/attempt `404 attempt_not_found`，非法状态 `400 invalid_request`，
  非法任务状态转换 `409 invalid_transition`。

## 3. 结果提取与任务状态

`aggregate.Aggregate`：

- winning attempt = 最后一个 `succeeded` attempt；没有则最后一个 attempt。
- `TaskResult.Summary` 取 winning attempt 的最终文本，截断 64 KiB（UTF-8 安全）。
- `TaskResult.Usage` 只取 winning attempt；任务另存：
  - `usage_total`：所有 attempt 求和（计费口径）；
  - `usage_winning`：winning attempt（展示口径）。
- `output` 原样透传；`result_format=json` 时必须是合法 JSON，否则该 attempt 记为
  `failed result_invalid`（不静默半解析）。
- `artifacts` 只接受 `http://`、`https://`、`file://` URI，记录时标
  `metadata.unverified=true`；不下载、不执行、不猜测文件内容。
- 摘要被截断时 `TaskResult.Truncated=true`（§9.2）。
- 直接子任务按 `(created_at, task_id)` 排序，摘要截断 1 KiB。

任务状态推进遵守 §5.2：

```text
dispatching → running → aggregating → succeeded
dispatching/running → retry_wait
dispatching/running/aggregating → failed / awaiting_human
```

每次推进都写对应事件（`task.running`、`task.progress`、`task.succeeded`、
`task.failed`、`task.awaiting_human`、`task.retry`）。

## 4. 重试策略

- `max_attempts` 来自任务，默认 3，硬上限 10。
- 失败错误 `retryable=false`、任务已取消/超时、attempt 预算耗尽时不重试。
- `task_timeout` 默认不重试；任务 `metadata.retry_on_timeout=true` 可覆盖。
- 退避（§9.4）：

```text
backoff(n) = min(max_backoff, base_backoff * 2^(n-1))
delay = backoff(n) * (1 - jitter + jitter * rand[0,1))
```

  `jitter=1` 为 full jitter，`jitter=0` 用于确定性测试。
- 进入 `retry_wait` 后由 `PromoteDueRetries` 周期（`reconcile_interval`）扫描；
  到期才 `retry_wait → queued`，并清空 `next_attempt_at`/lease/assigned_node。
- **防重复派发**：
  - attempt 终态写入用 `WHERE state IN ('dispatching','running')` CAS，重复回报
    返回 `ErrAlreadyFinished`；
  - 重试提升用 task `version` CAS，多个 reconciler 并发时只有一个能把
    `retry_wait` 改为 `queued`；
  - 派发器只 claim `queued`，不会重复拾取 `retry_wait`。
- 预算耗尽：默认 `failed` 且 `error.code=attempts_exhausted`；
  `metadata.on_exhausted=human` 时进入 `awaiting_human`，可人工 retry。
- 基础设施失败预算（W-25）：可重试的节点/传输类失败（连接/DNS/5xx、
  `create_session_failed`、`queue_full`、`rate_limited` 等）单独累计
  `infra_failures`；达到 `max_infra_failures`（默认 5，创建时校验 `>=1`）时任务
  默认 `failed` 且 `error.code=infra_exhausted`，`on_exhausted=human` 时进入
  `awaiting_human`；人工 retry 重置 `infra_failures=0`。业务类可重试失败不消耗
  该预算。重试路由软避让刚失败节点（唯一候选回退），`session_not_found`/节点
  失联类错误清空旧 session/turn 强制新 session。

## 5. 父子任务汇聚

- `aggregation=none`：父任务只用自己的 attempt，子结果仅随 `result.children` 展示。
- `aggregation=all_success`：父任务 attempt 成功后进入 `aggregating`；全部直接
  子任务 `succeeded` 才成功；任一 `failed/cancelled` → `failed child_failed`；
  任一 `awaiting_human` → `awaiting_human`。
- `any_success`：任一子任务成功即成功，全部终态且无成功则失败。
- `quorum`：`metadata.quorum` 指定阈值，缺省为过半。
- 子任务终态提交后自动向上评估父任务；已完成子树可在一次调用内收敛。

## 6. 测试

- `internal/aggregate/aggregate_test.go`：winning attempt、usage、UTF-8 截断、
  子任务排序、`none/all_success/any_success/quorum` 策略。
- `internal/results/service_test.go`：成功落库、重试退避、重复回报不重复重试、
  预算耗尽、`on_exhausted=human`、到期提升、父任务 all_success、backoff；
  基础设施失败预算递增/耗尽、会话失效清理与人工 retry 重置。
- `internal/store/tasks_test.go`：`FinishAttempt` 只成功一次、
  `UpdateTaskWithEvent` 版本 CAS/非法转换/事件序号。
- `internal/api/tasks_test.go`：结果回报 API、幂等重放、非法状态、缺失 attempt。

## 7. 未完成 / 后续

- **派发与对账**：W-15 已实现 `scheduler` claim/dispatch worker、turn 轮询对账、
  `GET /messages` 最终消息拉取与 usage 提取；dispatcher 的 runtime SSE 订阅仍未接入
  （客户端 `Events` 已实现并测试）。
- **节点熔断联动**：结果服务只处理任务重试；把基础设施失败计入节点
  `degraded/quarantined` 需要 dispatch worker 接线。
- **artifacts 校验**：仅存储声明引用，不做 sha256/大小验证（设计允许 MVP 为空）。
- **审计**：人工 retry 已写 `task.retry` 事件；独立 audit 链仍待接入。

## 8. W-26 补记：节点熔断联动

- W-25 的任务级基础设施预算之外，W-26 已把派发基础设施失败接入节点熔断：
  `nodes.dispatch_failures` 持久化连续失败计数，3 次 `degraded`、5 次或
  `node_auth` `quarantined`，业务/provider 失败不计入；派发成功恢复降级节点，
  人工 resume 清零。
- 调度器 `runWorker`/`reconcileTick` 通过 `registry.DispatchRecorder` 上报终态，
  审计写 `node.degraded`/`node.quarantined` 并同步 `fleet_node_healthy` 指标；
  实现说明见 [`26-node-circuit-breaker.md`](26-node-circuit-breaker.md)。

## 9. W-30 补记：artifact 引用持久化

- W-30 起 `results.ReportAttempt` 用 `store.FinishAttemptWithArtifacts` 在同一事务里
  落 attempt 终态与允许列表过滤后的 `result.artifacts`（`artifacts` 表），
  重复上报不新增行、写引用失败不会留下已终态却丢引用的 attempt；
  该表此前只有 schema 与归档读取、没有任何写入路径。
- 新增只读端点 `GET /v1/tasks/{id}/artifacts` 按任务枚举引用；
  `verified` 恒为 false（只记录不抓取）。
- 实现说明见 [`30-artifacts.md`](30-artifacts.md)。

## 10. W-31 补记：artifact 列表分页与声明上限

- §9.2 允许列表收敛为唯一实现 `domain.SanitizeArtifacts`，`results.ReportAttempt`
  与 platoon 适配器共用：scheme 大小写不敏感，空白/控制字符、超长 URI（>2048）、
  超长 `kind`（>32）、超限 metadata（>16 键或单值 >256B）整条丢弃而不截断，空
  `kind` 归一为 `file`，同 URI 去重，单 attempt 最多 64 条，全部被过滤时结果为
  `nil`（不写空数组）。
- `GET /v1/tasks/{id}/artifacts` 改为 `(created_at, id)` 游标分页：`limit` 默认 50、
  上限 200、`after` 为上一页最后一个 artifact id、响应带 `next_after`（空串表示
  到底），非法游标 `400 invalid_cursor`。
- 实现说明见 [`31-artifacts-pagination.md`](31-artifacts-pagination.md)。


## 11. W-36 补记：任务级 usage 读面与口径统一

- `results.usageTotals` 的 `winning` 改为与 `aggregate.Aggregate` 相同口径（最后
  succeeded attempt，否则最后一个 attempt），不再只认 succeeded；`finalizeFailed`/
  `finalizeAwaiting`/`scheduleRetry` 同步写入 `UsageWinning`，终态任务满足
  `UsageWinning == Result.Usage`。
- `api.taskView` 新增始终输出的 `usage_total` 与 `usage_winning`，覆盖任务详情、
  任务列表与结果回报响应中的 `task` 快照。
- 实现说明见 [`37-task-usage-read-surface.md`](37-task-usage-read-surface.md)。
