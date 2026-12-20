# W-34 并行线：任务全链路产品验收

- **分支**：`w34-par-acceptance`
- **基线**：`origin/main` @ `22de1e916162a091fbe2bc86b9125d45f8c3667e`（已包含 W-33 并行契约线）
- **验收日期**：2026-12-21
- **环境**：Linux `5.15.0-139-generic` x86_64；`go1.23.1 linux/amd64`
- **结论**：**通过**。基于最新 `origin/main` 走查了任务提交（`inputs`/幂等）、
  调度派发、取消（含运行时取消失败 `cancel_error`）、结果回传（artifacts/usage/
  幂等重放）与列表分页 API 的全链路；新增 2 个顶层 e2e 验收测试（含 1 个子测试），
  发现并修复 1 个真实错误映射问题：**跨任务错配 `attempt_id` 的结果回报原返回
  `500 internal_error` 且 `retryable=true`、错误信息泄漏 attempt 所属任务 id**，
  修复后按 `docs/coordinator/12-results.md` 约定返回 `404 attempt_not_found`
  （`retryable=false`）且不改变任何任务状态。

本验收只覆盖控制面 HTTP/SQLite/调度器与本地 fake agent-runtime 的真实 HTTP 链路；
不包含真实节点、真实模型 runtime、platoon 网络互通或性能压测。

## 1. 范围与依据

依据 `docs/DESIGN.md` 与既有实现说明：

- §4.4 / §8.3 / §12.3 与 `docs/coordinator/34-task-inputs.md`：任务输入 `inputs`
  严格校验、归一化、持久化并随派发 turn 输入携带；
- §5.2 / §5.4 / §12.2 与 `docs/coordinator/33-async-cancel-error.md`：任务/attempt
  状态机、`POST /v1/tasks/{id}/cancel` 立即提交终态、后台运行时取消与
  `cancel_error` 事件；
- §8.4 / §9.2 / §9.3 / `docs/coordinator/12-results.md`：结果回报 API
  `POST /v1/tasks/{id}/attempts/{attempt_id}/result` 的成功响应、重复回报幂等、
  artifacts 过滤与 `verified=false`、usage 汇总，以及未知 task/attempt
  `404 attempt_not_found` / 非法状态 `400 invalid_request`；
- §12.1 / §12.2 / §12.9 与 `docs/coordinator/31-artifacts-pagination.md`：
  tasks / artifacts / audit events 的 `limit` 默认 50/上限 200、`after`/`next_after`、
  非法 `limit` `400 invalid_request`、ID 游标非法 `400 invalid_cursor`、audit 数值游标
  非法 `400 invalid_request`，以及 artifacts 响应始终带 `next_after`；
- §12.5：任务事件 SSE `GET /v1/tasks/{id}/events` 回放顺序与终态关闭。

## 2. 全链路走查结果

新增 `internal/e2e/acceptance_test.go`，使用真实 API handler、调度器、SQLite store、
真实 HTTP 客户端与 fake runtime，不绕过 HTTP 层读取内部状态做断言（仅用 store 辅助
读取已提交状态与测试等待）。

| 链路环节 | 覆盖端点/动作 | 实测结果 |
| --- | --- | --- |
| 任务输入与幂等 | `POST /v1/tasks` 带 `inputs` + `Idempotency-Key` + `X-Fleet-Issuer` | 首次 `201`（`queued`、issuer 正确、链接字段齐全）；同 key 同 body `200` 返回同 id；同 key 不同 body `409 idempotency_conflict`；`inputs` 空 `kind` 归一 `file`，metadata/sha256/size 保留；body 内 `metadata.issuer` 不生效 |
| 详情读取 | `GET /v1/tasks/{id}`、`GET /v1/tasks/{id}/attempts` | 详情返回归一化 `inputs`；派发后 attempt 列表为 1 条 `running`，节点、session id 与真实 runtime 一致 |
| 调度派发 | scheduler claim → HTTP dispatcher → fake runtime | turn 幂等键为 `fleet-<task>-attempt-1-turn`；turn 输入包含任务目标、验收标准、`输入：` 段与两个输入 URI |
| 结果回传 | `POST /v1/tasks/{id}/attempts/{attempt_id}/result` | `200` 返回 `{task,result}`：任务 `succeeded`、摘要/usage 正确；合法 artifacts 落库，`ftp://` 被过滤，重复 URI 去重，`verified=false`、`metadata.unverified=true`；重复回报 `200` 且任务 version 不变；非法状态 `400 invalid_request`；未知 attempt `404 attempt_not_found`；错配到另一任务的 attempt（见 F1）修复后 `404 attempt_not_found` 且目标任务不被修改 |
| 取消成功路径 | `POST /v1/tasks/{id}/cancel`（运行中） | 首次 `202 {"cancelled_tasks":1}`，任务立即 `cancelled`，attempt `lost` 且 `finished_at` 非空；重复取消 `200 {"cancelled_tasks":0}`；后台 runtime 收到 cancel、session 变 `cancelled`；对已 lost attempt 的迟到结果回报 `200` 且不改变 `cancelled` 任务/version；SSE 含 `task.cancelled` 且无 `cancel_error`；未知任务 `404 task_not_found` |
| 取消失败路径 | fake runtime `POST /cancel` 返回 500 | `POST /cancel` 仍 `202`、任务仍 `cancelled`；后台追加 `cancel_error` 事件，payload 含 `task_id`/`attempt_id`/`node_id`/`session_id`/`error`；SSE 回放 `task.cancelled` 与 `cancel_error` |
| artifacts 分页 | `GET /v1/tasks/{id}/artifacts` | 默认页返回清洗后的 2 条引用且 `next_after=""` 字段始终存在；`limit=1` + `after` 翻页无重复、末页空游标；`after=art_missing` `400 invalid_cursor`；`limit=0` `400 invalid_request` |
| tasks 分页 | `GET /v1/tasks?issuer=&state=&limit=&after=` | 4 个同 issuer queued 任务按 `limit=2` 翻两页恰好 4 条、无重复；过滤条件无泄漏；未知 `after` `400 invalid_cursor`；未知 `state` 与 `limit=0` 均 `400 invalid_request` |
| audit 与审计链 | `GET /v1/audit/verify`、`GET /v1/audit/events?limit=&after=` | 审计链 `ok=true` 且事件数 > 0；按 `limit=2` 数值游标翻页 seq 严格递增、覆盖 `task.create`；`after=abc` `400 invalid_request` |
| 任务 SSE | `GET /v1/tasks/{id}/events` | 终态任务回放 `task.created → task.routed → task.dispatched → task.running → task.succeeded`，顺序正确并关闭 |

## 3. 发现并修复的问题

**F1（中）跨任务错配 attempt 的结果回报返回 500 且泄漏所属任务**

- 修复前：`results.Service.ReportAttempt` 在 `a.TaskID != taskID` 时返回普通
  `fmt.Errorf("attempt %s belongs to %s", ...)`，API `handleAttemptResult` 的
  `switch` 未识别该错误，落入默认分支 `500 {"code":"internal_error",
  "message":"... belongs to ...","retryable":true}`。这违反
  `docs/coordinator/12-results.md` 的“未知 task/attempt `404 attempt_not_found`”，
  还会把另一个任务的 id 泄漏给调用方，并用 `retryable=true` 诱导节点重复回报。
- 修复（提交 `af91431`）：`internal/results/service.go` 对错配 attempt 返回
  `fmt.Errorf("... attempt %s for task %s: %w", ..., domain.ErrNotFound)`，由既有
  API 分支统一映射为 `404 attempt_not_found`（固定文案 “task or attempt not found”，
  `retryable=false`），且不改变任务快照。与“attempt/task 根本不存在”的错误语义一致，
  不再暴露 attempt 实际所属任务 id。
- 回归锁定：`TestE2EAcceptanceInputDispatchResultAndPagination` 创建第二个任务，用
  第一个任务的 `attempt_id` 回报，断言 `404 attempt_not_found`，并确认第二个任务仍
  未成功且 `result == nil`。

## 4. 实测结果

```text
ok  github.com/medivhc/agent-fleet/internal/e2e  3.613s
```

新增验收测试（2026-12-21，worktree `/work/wt-w26`，提交 `af91431`）：

```text
go test ./internal/e2e -run 'TestE2EAcceptance' -count=1 -v
--- PASS: TestE2EAcceptanceInputDispatchResultAndPagination (1.88s)
--- PASS: TestE2EAcceptanceCancelChain (1.73s)
    --- PASS: TestE2EAcceptanceCancelChain/runtime_cancel_succeeds (1.64s)
    --- PASS: TestE2EAcceptanceCancelChain/runtime_cancel_failure_records_cancel_error (0.09s)
```

全量门禁（2026-12-21，worktree `/work/wt-w26`；运行时 `uptime` 显示 13 天 21:29，
load average 31.46/27.87/19.59）：

| 门禁 | 命令 | 结果 |
| --- | --- | --- |
| 格式 | `gofmt -l internal/e2e/acceptance_test.go internal/results/service.go` | 无输出 |
| 构建 | `go build ./...` | PASS |
| 静态检查 | `go vet ./...` | PASS |
| 全量测试 | `go test ./... -count=1` | PASS（全部包 `ok`，无 FAIL；`internal/e2e` 20.200s） |
| 新增验收测试 | `go test ./internal/e2e -run 'TestE2EAcceptance' -count=1 -v` | PASS |

## 5. 复现

```bash
cd /work/wt-w26
git rev-parse origin/main   # 22de1e916162a091fbe2bc86b9125d45f8c3667e
git branch --show-current   # w34-par-acceptance

gofmt -l internal/e2e/acceptance_test.go internal/results/service.go
go build ./...
go vet ./...
go test ./... -count=1
go test ./internal/e2e -run 'TestE2EAcceptance' -count=1 -v
```

## 6. 遗留与说明

- 任务列表 `next_after` 仍复用 `omitempty`（末页省略该键），artifacts 末页固定输出
  `""`，audit 输出数值游标；这是 W-33 已记录的既有差异，本轮验收按各端点现有文档
  语义锁定，未改动响应结构。
- 本轮只在本地 fake runtime 上验证了取消的 runtime 调用成功/失败与 `cancel_error`
  事件；真实网络超时与 `Stop` 关闭等待窗口仍由既有 scheduler/e2e 测试覆盖。
- 结果回报测试覆盖 `text` 结果、artifacts 过滤、重复回报与错误映射；`result_format=json`
  非法输出转 `result_invalid`、失败重试退避等路径继续由既有
  `internal/results`/`internal/e2e` 测试覆盖，本轮未重复造用例。
- 未新增依赖、未改 SQLite schema 或配置默认值；全量测试首轮即全绿，未触发 perf gate
  或时序 flake 重跑。
