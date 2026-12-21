# W-35 并行线：任务输入/派发/取消/结果/分页全链路产品验收

- **分支**：`w35-par-acceptance`
- **基线**：`origin/main` @ `38e29345616b38ce500fe5df0f3c57d541f93541`（已包含 W-34 的
  全链路验收文档、SSE 回放截断水位与 `X-Fleet-Replay-Truncated`）
- **验收日期**：2026-12-21
- **环境**：Linux x86_64（`5.15.0-139-generic`）；`go1.23.1 linux/amd64`；
  `uptime` 13 days 23:23，load average 4.43/6.98/6.73（全量门禁运行时）
- **结论**：**通过**。基于最新 `origin/main` 重新走查任务提交（`inputs`/幂等）、
  调度派发（含重试时输入保留）、取消（终态提交、后台 runtime 取消、迟到结果幂等）、
  结果回传（JSON 提取、artifacts 清洗/归属、usage/attempt 历史）与分页
  （tasks/artifacts/audit 及 SSE 回放截断）全链路；新增 2 个顶层 e2e 验收测试，
  独立锁定 W-34 刚落地的 **SSE 清理水位/`X-Fleet-Replay-Truncated`** 在真实
  “运行中任务事件被清理 → 取消追加 `task.cancelled` → SSE 回放”链路上的行为。
  本轮未发现新的产品代码缺陷，未改动生产代码。

本验收只覆盖控制面 HTTP/SQLite/调度器/保留清理与本地 fake agent-runtime 的真实
HTTP 链路；不包含真实节点、真实模型 runtime、platoon 网络互通或性能压测。

## 1. 范围与依据

依据 `docs/DESIGN.md` 与既有实现说明：

- §4.4 / §8.3 / `docs/coordinator/34-task-inputs.md`：任务 `inputs` 严格校验
  （允许列表、空白/控制字符/重复 URI 拒绝、长度与条数限制）、空 `kind` 归一
  `file`、持久化并在首次与重试派发的 turn 输入中携带；
- §5.2 / §5.4 / `docs/coordinator/33-async-cancel-error.md`：取消先提交任务树
  终态、active attempts 标 `lost`、后台 runtime 取消、重复取消 200、
  已取消任务拒绝 retry；
- §8.4 / §9.1–§9.4 / `docs/coordinator/12-results.md`：`result_format=json`
  提取、重试 attempt 的 `provider_overloaded` 失败与成功 attempt 归属、
  winning attempt/`TaskResult.Attempt`、artifacts 允许列表与 `verified=false`、
  `metadata.unverified=true`；
- §11.2 / §11.5 / `docs/coordinator/35-sse-replay-truncation.md`：迁移 `0008`
  的每任务 `pruned_through_seq` 水位；`PruneTaskEvents` 删除全部历史事件后，
  取消写事件必须沿用 `watermark+1` 而不从 1 重排；SSE 对
  `Last-Event-ID`/`after` 低于水位时返回 `X-Fleet-Replay-Truncated: true`，
  等于/高于水位及未清理任务不返回该头；
- §12.1 / §12.2 / §12.3 / §12.5 / §12.9 与 `docs/coordinator/31-artifacts-pagination.md`：
  tasks/artifacts 的 `limit`、`after`/`next_after`、过滤、非法游标/`limit`
  错误码，以及终态任务 SSE 回放关闭。

## 2. 全链路走查结果

新增 `internal/e2e/acceptance_w35_test.go`（提交 `03c721d`），使用真实 API handler、
调度器、SQLite store、生产 HTTP 客户端与 fake runtime，不绕过 HTTP 层伪造响应。
既有 W-34 验收测试 `internal/e2e/acceptance_test.go` 保持通过，继续覆盖成功结果
回调、artifacts/usage 与取消 `cancel_error` 路径。

| 链路环节 | 覆盖端点/动作 | 实测结果 |
| --- | --- | --- |
| 任务输入与幂等 | `POST /v1/tasks` 带 `inputs` + `Idempotency-Key` + `X-Fleet-Issuer` | 非法 inputs（`ftp://`、内部空格、重复 URI、空 URI、超长 kind）均 `400 invalid_request` 且不落任务行；合法请求 `201`/`queued`/issuer 正确，同 key 同 body `200` 返回同 id，同 key 不同 body `409 idempotency_conflict`；`inputs` 空 `kind` 归一 `file`，metadata/sha256/size 保留，body `metadata.issuer` 不生效 |
| 派发与重试 | scheduler claim → HTTP dispatcher → fake runtime | 首次 turn 幂等键 `fleet-<task>-attempt-1-turn`，turn 输入含 `输入：` 段和两个输入 URI；首个 turn `provider_overloaded` 失败后重试到 attempt 2，幂等键为 `fleet-<task>-attempt-2-turn`，重试 turn 输入仍含同一组输入 URI，任务详情 input 声明未被改写 |
| 运行态读取 | `GET /v1/tasks/{id}`、`GET /v1/tasks/{id}/attempts` | 运行中任务 `running`、`assigned_node=node-a`、attempt 1 条 `running` 且 runtime session/turn id 非空；重试结束后 attempt 列表 2 条，依次为 `failed`（`provider_overloaded`）与 `succeeded` |
| 取消（清理水位之后） | 运行中任务历史事件被 `PruneTaskEvents` 删除后 `POST /v1/tasks/{id}/cancel` | 首取消 `202 {"cancelled_tasks":1}`，任务立即 `cancelled`，attempt `lost` 且 `finished_at` 非空；后台 runtime session 变 `cancelled`；新 `task.cancelled` 事件 seq = 清理水位 + 1，不从 1 重排；重复取消 `200 {"cancelled_tasks":0}`；迟到结果回报 `200` 且状态/version 不变；已取消任务 retry `409 invalid_transition` |
| 结果回传与重试汇聚 | runtime turn 终态 → dispatcher → results → `GET /v1/tasks/{id}` | 重试成功后任务 `succeeded`，`result.attempt=2`、`status=succeeded`，`result.output` 为合法 JSON 且含声明 URI；artifacts 仅归属 winning attempt，`ftp://` 被过滤，`verified=false`、`metadata.unverified=true` |
| artifacts 分页 | `GET /v1/tasks/{id}/artifacts?limit=&after=` | 全量 2 条且 `next_after=""` 字段存在；`limit=1` + `after` 两页无重复、无遗漏、末页空游标；非法 `after=art_missing` `400 invalid_cursor`；`limit=0` `400 invalid_request` |
| tasks 分页 | `GET /v1/tasks?issuer=&state=&limit=&after=` | 4 个同 issuer queued 任务按 `limit=2` 两页恰好 4 条无重复；过滤不泄漏；未知 `after` `400 invalid_cursor`；未知 `state` 与 `limit=0` 均 `400 invalid_request` |
| SSE 回放截断 | `GET /v1/tasks/{id}/events`（无 cursor / `?after=` / `Last-Event-ID`） | 水位前 cursor `0`、`?after=1` 均返回 `X-Fleet-Replay-Truncated: true` 且仅回放 `task.cancelled`（id 为水位+1），不泄露已清理事件；cursor 等于水位、等于最后事件、`Last-Event-ID` 覆盖 `?after=` 时均不返回截断头；非法负值/非数值 cursor `400 invalid_request`；另一未清理任务水位 0，完整回放 `id: 1`/`task.created`/`task.cancelled` 且无截断头 |
| 审计链 | `GET /v1/audit/verify` | 全流程后 `ok=true` 且 `events > 0` |

## 3. 发现与说明

- 本轮**未发现新的产品缺陷**，未修改生产代码；新增提交仅为验收测试
  `internal/e2e/acceptance_w35_test.go` 与本验收文档/索引。
- 特别复核了 W-34 新功能的完整产品写路径耦合点：清理全部事件后，通过真实
  `POST /v1/tasks/{id}/cancel`（而非测试专用 `AppendTaskEvent`）写入的新事件确实
  从 `watermark+1` 续号；SSE 响应头在 `200` 流式响应前设置，且 `Last-Event-ID`
  与 `?after=` 两种 cursor 解析口径一致。
- 既有的 W-33/W-34 记录项保持原状，未在本轮改动：tasks 列表末页省略空
  `next_after`（`omitempty`），artifacts 始终输出 `""`；`result` 侧仍有既有
  `internal/results`/`internal/e2e` 测试覆盖更细的错误矩阵（如 `result_invalid`、
  `cancel_error` 事件、迁移等），本轮验收未重复造这些用例。

## 4. 实测结果

新增验收测试（2026-12-21，worktree `/work/wt-w28`，提交 `03c721d`）：

```text
go test ./internal/e2e -run 'TestE2EAcceptanceW35' -count=1 -v
--- PASS: TestE2EAcceptanceW35SSEReplayTruncationAndCancelChain (1.99s)
--- PASS: TestE2EAcceptanceW35InputValidationRetryResultAndPagination (0.21s)
ok  github.com/medivhc/agent-fleet/internal/e2e  2.212s
```

稳定性补充（同一测试集合串行 `-count=3`）：

```text
go test ./internal/e2e -run 'TestE2EAcceptanceW35' -count=3
ok  github.com/medivhc/agent-fleet/internal/e2e  0.332s
```

全量门禁（2026-12-21 00:34 UTC，worktree `/work/wt-w28`；`uptime` 显示
13 days 23:23，load average 4.43/6.98/6.73）：

| 门禁 | 命令 | 结果 |
| --- | --- | --- |
| 格式 | `gofmt -l internal/e2e/acceptance_w35_test.go` | 无输出 |
| 构建 | `go build ./...` | PASS |
| 静态检查 | `go vet ./...` | PASS |
| 全量测试 | `go test ./... -count=1` | PASS（全部包 `ok`，无 FAIL；`internal/e2e` 8.011s） |
| 新增验收测试 | `go test ./internal/e2e -run 'TestE2EAcceptanceW35' -count=1 -v` | PASS |

全量测试首轮即全绿，未触发 perf gate 或时序 flake 重跑。

## 5. 复现

```bash
cd /work/wt-w28
git rev-parse origin/main   # 38e29345616b38ce500fe5df0f3c57d541f93541
git branch --show-current   # w35-par-acceptance

gofmt -l internal/e2e/acceptance_w35_test.go
go build ./...
go vet ./...
go test ./... -count=1
go test ./internal/e2e -run 'TestE2EAcceptanceW35' -count=1 -v
```

## 6. 遗留与说明

- 保留清理由 `maintenance.Runner` 周期调用；本轮验收在真实链路上用同一
  `store.DB.PruneTaskEvents` 入口触发清理，以确定性验证水位推进与后续事件续号，
  未等待真实 90 天保留期或长周期调度器 tick。
- SSE 截断标记是打开流时对当前水位的快照，长连接中途水位变化不会改已发送响应头；
  这与 `docs/coordinator/35-sse-replay-truncation.md` 的既定语义一致。
- 本轮未新增依赖、未改 SQLite schema 或配置默认值；未验证真实网络/多协调者并发，
  并发幂等由既有 e2e/contract/store 测试覆盖。
