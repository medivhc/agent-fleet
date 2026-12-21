# W-38 并行线：任务输入/派发/重试/取消/结果/分页/审计链与任务 usage 读面全链路验收

- **分支**：`w38-par-acceptance`
- **基线**：`origin/main` @ `72f6e6a3025c3785cdcfa47ce0adb44ea701a050`（已包含
  W-36 任务级 usage 汇总口径与 `usage_total`/`usage_winning` 读面，以及
  W-33/W-34/W-35/W-36 全链路验收与审计链启动校验）
- **验收日期**：2026-12-21
- **环境**：Linux x86_64（`5.15.0-139-generic`）；`go1.23.1 linux/amd64`；
  `uptime` 显示 15:36 up 6:02，load average 8.11/14.03/13.88（构建与全量门禁时）
- **结论**：**通过**。基于最新 `origin/main` 重新走查任务输入/幂等、调度派发、
  失败重试与首次失败 usage 快照、runtime `/usage` 提取与成功汇聚、失败耗尽后
  `usage_winning == result.usage == 最后 attempt usage`、排队/取消任务始终输出
  全零 usage 对象、artifacts/tasks 分页、终态 SSE 回放，以及审计链健康/篡改
  可见性与 `fleet_audit_chain_ok` 指标联动；新增 1 个顶层 e2e 验收测试，覆盖
  W-36 的 `usage_total`/`usage_winning` 在详情、列表与结果回报响应 `task` 快照
  中的读面与口径。本轮未发现新的产品缺陷，未改动生产代码。

本验收只覆盖控制面 HTTP/SQLite/调度器/保留清理与本地 fake agent-runtime 的真实
HTTP 链路；不包含真实节点、真实模型 runtime、platoon 网络互通或性能压测。

## 1. 范围与依据

依据 `docs/DESIGN.md` 与既有实现说明：

- §4.4 / §8.3 / `docs/coordinator/34-task-inputs.md`：任务 `inputs` 严格校验、
  空 `kind` 归一 `file`、metadata/sha256/size 保留、持久化并在首次与重试派发的
  turn 输入中携带；
- §5.2 / §5.4 / `docs/coordinator/33-async-cancel-error.md`：取消先提交任务树
  终态、active attempts 标 `lost`、后台 runtime 取消、重复取消 200、迟到结果
  幂等、已取消任务拒绝 retry；
- §8.4 / §9.1–§9.4 / `docs/coordinator/12-results.md`：`result_format=json`
  提取、重试 attempt 的 `provider_overloaded` 失败与成功 attempt 归属、
  winning attempt/`TaskResult.Attempt`、artifacts 允许列表与 `verified=false`、
  `metadata.unverified=true`；
- §9.3 / §12.2 / §12.4 / `docs/coordinator/37-task-usage-read-surface.md`：
  `Task.UsageTotal` 为所有 attempt usage 逐项求和（计费口径），`UsageWinning` 与
  `aggregate.Aggregate` 一致（最后 succeeded，否则最后 attempt）；`GET /v1/tasks/{id}`、
  `GET /v1/tasks` 与结果回报响应中的 `task` 始终输出 `usage_total`/`usage_winning`
  对象（新任务/排队/取消为零值），终态任务 `usage_winning == result.usage`；
- §12.1 / §12.2 / §12.3 / §12.5 与 `docs/coordinator/31-artifacts-pagination.md`：
  tasks/artifacts 的 `limit`、`after`/`next_after`、过滤，以及终态任务 SSE 回放；
- §13.2 / §13.3 / `docs/coordinator/36-audit-startup-verification.md`：审计链
  校验、`GET /v1/audit/verify` 与 `fleet_audit_chain_ok 1/0` 指标口径。

## 2. 全链路走查结果

新增 `internal/e2e/acceptance_w38_test.go`（提交 `e7954b3`），使用真实 API
handler、调度器、SQLite store、真实 HTTP 客户端、fake runtime 与真实
Prometheus metrics sink，不绕过 HTTP 层伪造响应。

| 链路环节 | 覆盖端点/动作 | 实测结果 |
| --- | --- | --- |
| 任务输入与幂等 | `POST /v1/tasks` 带 `inputs` + `Idempotency-Key` + `X-Fleet-Issuer` | 首次 `201`/`queued`/issuer `w38-ci`；同 key 同 body `200` 返回同 id；同 key 不同 body `409 idempotency_conflict`；详情 `inputs` 归一（空 `kind`→`file`，metadata/sha256/size 保留），body `metadata.issuer` 不泄漏 |
| 首次派发与失败上报 | scheduler claim → HTTP dispatcher → fake runtime；`POST /v1/tasks/{id}/attempts/{attempt_id}/result` | 首次 turn 幂等键 `fleet-<task>-attempt-1-turn`，turn 输入含 `输入：` 段与两个输入 URI；运行中任务详情 `usage_total`/`usage_winning` 键存在且为全零；上报失败 `provider_overloaded` + usage `{2,3,5,0.125}` 后响应 `task` 为 `retry_wait`、`result=null`、`usage_total=usage_winning={2,3,5,0.125}` |
| 重试派发与 runtime 成功汇聚 | 重试 turn → fake runtime `/v1/sessions/{id}/usage` → dispatcher → results | 第 2 次 turn 幂等键 `fleet-<task>-attempt-2-turn`，turn 输入仍含同一组输入 URI；session usage `{7,3,10,0.25}` 经真实 `/usage` 拉取后任务 `succeeded`，`result.attempt=2`、`result.usage={7,3,10,0.25}`、`usage_total={9,6,15,0.375}`、`usage_winning={7,3,10,0.25}`；attempts 为 `failed`(`provider_overloaded`, usage 5) 与 `succeeded`(usage 10) |
| 失败耗尽口径 | `max_attempts=2`，两次失败回调 usage 分别 `{1,1,2,0.0625}`、`{4,6,10,0.1875}` | retry_wait 快照 `usage_total=usage_winning={1,1,2,0.0625}`；第二次失败后终态 `failed`、`result.attempt=2`、`result.usage={4,6,10,0.1875}`、`usage_total={5,7,12,0.25}`、`usage_winning={4,6,10,0.1875}`，详情与回调响应一致且两个 usage 键始终存在 |
| 任务列表读面与分页 | `GET /v1/tasks?issuer=w38-ci&limit=1` / `GET /v1/tasks?issuer=w38-zero&state=queued` | 同 issuer 两个终态任务按 `limit=1` 两页恰好各 1 条、无重复、逐项携带与详情一致的 `usage_total`/`usage_winning`；排队任务详情与列表均输出全零 usage 对象且四个子键齐全 |
| artifacts 分页 | `GET /v1/tasks/{id}/artifacts?limit=&after=` | 全量 2 条、`next_after=""` 字段存在、仅归属 winning attempt、`ftp://` 被过滤、`verified=false`、`metadata.unverified=true`；`limit=1` 两页无重复、末页空游标 |
| 取消链路 | `POST /v1/tasks/{id}/cancel`、重复取消、迟到结果、retry | 首返 `202 {"cancelled_tasks":1}`，任务立即 `cancelled`、attempt `lost` 且 `finished_at` 非空、后台 runtime session 变 `cancelled`，任务 `usage_total`/`usage_winning` 仍为全零；已 lost attempt 迟到成功结果 `200` 且状态/version/usage 不变；重复取消 `200 {"cancelled_tasks":0}`；已取消任务 retry `409 invalid_transition` |
| 任务 SSE | `GET /v1/tasks/{id}/events` | 终态成功任务按顺序回放 `task.created → task.running → task.succeeded` 并关闭 |
| 审计链健康与篡改可见性 | `GET /v1/audit/verify`、`GET /v1/metrics`、`GET /v1/audit/events?after=abc`、外部 SQLite 篡改 seq 2 | 全链后 `ok=true`、`events > 0`、`head_hash` 非空，metrics 含 `fleet_audit_chain_ok 1`；`after=abc` 返回 `400 invalid_request`；删除 `audit_no_update` 并改写 seq 2 后 verify 仍 `200` 但 `ok=false`、`broken_seq=2`、`reason="hash mismatch"` 且不泄漏篡改 detail，metrics 翻为 `fleet_audit_chain_ok 0` 且不再含 `1` |

## 3. 发现与说明

- 本轮**未发现新的产品缺陷**，未修改生产代码；新增提交仅为验收测试、本验收
  文档与索引追加。
- W-36 的 usage 读面在三种返回位置联动一致：结果回报响应的 `task` 快照、
  `GET /v1/tasks/{id}` 详情、`GET /v1/tasks` 列表项；`usage_total`/`usage_winning`
  键不使用 `omitempty`，排队与取消任务也稳定输出全零四字段对象。
- 本轮通过真实 runtime `/v1/sessions/{id}/usage` 验证成功 attempt 的 usage 拉取与
  汇聚；失败 attempt 的 usage 通过既有节点/调度器结果回报接口
  `POST /v1/tasks/{id}/attempts/{attempt_id}/result` 上报，验证失败/重试/耗尽路径
  的求和与 winning 口径。调度器本地识别 runtime turn `failed` 的既有路径仍上报
  零 usage（`d.fail` 行为，本轮未改动）；需要失败 attempt 计费明细时由上报方在
  结果回调中携带 usage，本轮按该契约覆盖，不将其误记为 W-36 回归。
- 审计链健康与篡改可见性继续沿用 W-36 的真实 SQLite/HTTP 口径（测试内临时删除
  触发器并改写 seq 2），不修改生产 schema 或审计触发器；W-36 的启动 fail-closed
  与离线 `audit` 子命令由既有 `cmd/agent-fleet` 测试在本次全量门禁中继续通过。
- 既有 W-33/W-34/W-35/W-36 验收测试全部继续通过；本轮新增测试不替代既有测试，
  只补充最新基线上的全链路与 usage 读面联合验收。

## 4. 实测结果

新增验收测试（2026-12-21，worktree `/work/wt-w34`，提交 `e7954b3`）：

```text
go test ./internal/e2e -run 'TestE2EAcceptanceW38' -count=1 -v
--- PASS: TestE2EAcceptanceW38FullChainAndUsageReadSurface (0.11s)
ok  github.com/medivhc/agent-fleet/internal/e2e  0.110s
```

稳定性补充（同一测试串行 `-count=3`）：

```text
--- PASS: TestE2EAcceptanceW38FullChainAndUsageReadSurface (0.10s)
--- PASS: TestE2EAcceptanceW38FullChainAndUsageReadSurface (0.10s)
--- PASS: TestE2EAcceptanceW38FullChainAndUsageReadSurface (0.12s)
PASS
ok  github.com/medivhc/agent-fleet/internal/e2e  0.335s
```

全量门禁（2026-12-21 15:36 本地 / 07:40 UTC，worktree `/work/wt-w34`；
`uptime` 显示 up 6:02，load average 8.11/14.03/13.88）：

| 门禁 | 命令 | 结果 |
| --- | --- | --- |
| 格式 | `gofmt -l internal/e2e/acceptance_w38_test.go` | 无输出 |
| 构建 | `go build ./...` | PASS |
| 静态检查 | `go vet ./...` | PASS |
| 全量测试 | `go test ./... -count=1` | PASS（全部包 `ok`，无 FAIL；`internal/e2e` 10.572s、`internal/api` 7.221s、`internal/store` 7.625s、`internal/results` 4.073s） |
| 新增验收测试 | `go test ./internal/e2e -run 'TestE2EAcceptanceW38' -count=1 -v` | PASS |

全量测试首轮即全绿，未触发重跑。

## 5. 复现

```bash
cd /work/wt-w34
git rev-parse origin/main   # 72f6e6a3025c3785cdcfa47ce0adb44ea701a050
git branch --show-current   # w38-par-acceptance

gofmt -l internal/e2e/acceptance_w38_test.go
go build ./...
go vet ./...
go test ./... -count=1
go test ./internal/e2e -run 'TestE2EAcceptanceW38' -count=1 -v
```

## 6. 遗留与说明

- 篡改模拟通过独立 SQLite 连接删除 `audit_no_update` 触发器并改写 seq 2，与既有
  `cmd/agent-fleet`/`internal/store` 篡改测试口径一致；不改生产触发器与 schema。
- 本轮未新增依赖、未改 SQLite schema、配置默认值或生产路由；未验证真实网络、
  多协调者并发或性能阈值，并发幂等与跨节点行为由既有 e2e/contract/store 测试覆盖。
- 新任务/排队/取消任务的 usage 零值对象为稳定响应形状；历史库不回填，旧任务按
  已持久化列原样返回，与 `docs/coordinator/37-task-usage-read-surface.md` 边界一致。
