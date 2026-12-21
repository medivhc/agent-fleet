# W-36 并行线：任务输入/派发/取消/结果/分页与审计链健康全链路产品验收

- **分支**：`w36-par-acceptance`
- **基线**：`origin/main` @ `852a4192075258aa50f6b037ff002b293244d831`（已包含
  W-35 审计链启动校验/离线 `audit` 子命令/`fleet_audit_chain_ok` 指标与 W-35
  全链路验收文档）
- **验收日期**：2026-12-21
- **环境**：Linux x86_64（`5.15.0-139-generic`）；`go1.23.1 linux/amd64`；
  `uptime` 显示 1:15，load average 5.03/4.20/2.58（全量门禁运行时）
- **结论**：**通过**。基于最新 `origin/main` 重新走查任务输入（`inputs`/幂等）、
  调度派发与重试、异步取消、结果回传（JSON 提取/artifacts/usage）、
  tasks/artifacts/audit 分页与 SSE 回放，并把 W-35 新增的审计链健康能力
  （`GET /v1/audit/verify` 发布 `fleet_audit_chain_ok`、离线 `audit` 子命令、
  启动 fail-closed 校验）纳入同一条真实 HTTP/SQLite/调度器链路复验；新增 1 个
  顶层 e2e 验收测试，覆盖审计链健康→篡改→`ok=false`+指标翻 0→后续写入仍可读。
  本轮未发现新的产品缺陷，未改动生产代码。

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
- §12.1 / §12.2 / §12.3 / §12.5 / §12.9 与
  `docs/coordinator/31-artifacts-pagination.md`：tasks/artifacts/audit 的 `limit`、
  `after`/`next_after`、过滤、非法游标/`limit` 错误码，以及终态任务 SSE 回放；
- §13.2 / §13.3 / `docs/coordinator/36-audit-startup-verification.md`：启动
  fail-closed 校验审计哈希链、离线 `agent-fleet audit --config`、以及
  `GET /v1/audit/verify` 按 `ok` 发布 `fleet_audit_chain_ok 1/0`。

## 2. 全链路走查结果

新增 `internal/e2e/acceptance_w36_test.go`（提交 `055de66`），使用真实 API
handler、调度器、SQLite store、真实 HTTP 客户端、fake runtime 与真实
Prometheus metrics sink，不绕过 HTTP 层伪造响应。

| 链路环节 | 覆盖端点/动作 | 实测结果 |
| --- | --- | --- |
| 任务输入与幂等 | `POST /v1/tasks` 带 `inputs` + `Idempotency-Key` + `X-Fleet-Issuer` | 首次 `201`/`queued`/issuer 正确；同 key 同 body `200` 返回同 id；同 key 不同 body `409 idempotency_conflict`；详情 `inputs` 归一（空 `kind`→`file`，metadata/sha256/size 保留），body `metadata.issuer` 不生效 |
| 派发与取消 | scheduler claim → HTTP dispatcher → fake runtime；`POST /v1/tasks/{id}/cancel` | 首次 turn 幂等键 `fleet-<task>-attempt-1-turn`，turn 输入含 `输入：` 段与两个输入 URI；取消首返 `202 {"cancelled_tasks":1}`，任务立即 `cancelled`、attempt `lost` 且 `finished_at` 非空、后台 runtime session 变 `cancelled`；重复取消 `200 {"cancelled_tasks":0}`；已 lost attempt 迟到结果 `200` 且任务状态/version 不变；已取消任务 retry `409 invalid_transition` |
| 派发重试与结果汇聚 | runtime turn 终态 → dispatcher → results → `GET /v1/tasks/{id}` | 首个 turn `provider_overloaded` 失败后重试到 attempt 2，幂等键 `fleet-<task>-attempt-2-turn`，重试 turn 输入仍含同一组输入 URI；成功后任务 `succeeded`、`result.attempt=2`、`result.status=succeeded`、output 为合法 JSON 且含声明 URI；详情 attempt 列表 2 条依次 `failed`（`provider_overloaded`）与 `succeeded` |
| artifacts 分页 | `GET /v1/tasks/{id}/artifacts?limit=&after=` | 全量 2 条且 `next_after=""` 字段存在；仅归属 winning attempt，`ftp://` 被过滤，`verified=false`、`metadata.unverified=true`；`limit=1` + `after` 两页无重复、末页空游标；用另一任务的 artifact id 做 `after` 返回 `400 invalid_cursor`；`limit=0` `400 invalid_request` |
| tasks 分页 | `GET /v1/tasks?issuer=&state=&limit=&after=` | 4 个同 issuer queued 任务按 `limit=2` 两页恰好 4 条无重复、过滤不泄漏；未知 `after` `400 invalid_cursor`；未知 `state` 与 `limit=0` 均 `400 invalid_request` |
| 任务 SSE | `GET /v1/tasks/{id}/events` | 终态任务按顺序回放 `task.created → task.running → task.cancelled` 并关闭 |
| 审计链健康 | `GET /v1/audit/verify`、`GET /v1/metrics`、`GET /v1/audit/events?limit=&after=` | 全链路后 `ok=true`、`events > 0`、`head_hash` 非空；metrics 渲染 `fleet_audit_chain_ok 1`；audit 按 `limit=2` 数值游标递增翻页，覆盖 `node.registered`/`task.create`/`task.cancel`；`after=abc` 与 `limit=0` 均 `400 invalid_request` |
| 审计链篡改可见性 | 外部 SQLite 连接 `DROP TRIGGER audit_no_update` + 改写 seq 2 `detail_json` 后调用验链/metrics | `GET /v1/audit/verify` 仍 `200` 但 `ok=false`、`broken_seq=2`、`reason="hash mismatch"`，响应不泄漏被改 detail；metrics 翻为 `fleet_audit_chain_ok 0` 且不再含 `1`；`/v1/healthz` 仍 `200`，篡改后新建任务 `201`、随后验链仍报告 seq 2 断点 |
| 启动 fail-closed 与离线审计 | `cmd/agent-fleet` 既有真实测试（`TestVerifyAuditChainAtStartup`、`TestCoordRefusesBrokenAuditChain`、`TestAuditCommandVerifiesChainOffline`） | 健康链启动校验通过并发布 `fleet_audit_chain_ok 1`；篡改链时 `coord` 在服务前拒绝启动且错误含路径/断点序号/原因；离线 `audit` 健康时打印 `audit: ok (events=2 head_hash=...)`，断链时返回含 `seq 2`/`hash mismatch` 的错误 |

## 3. 发现与说明

- 本轮**未发现新的产品缺陷**，未修改生产代码；新增提交仅为验收测试、本验收
  文档与索引。
- 审计链端点在 W-35 之前只由 `cmd/agent-fleet` 单测与 `internal/api` 桩记录器覆盖；
  本轮首次在同一真实 e2e 控制面中把 `node.registered`/`task.create`/`task.cancel`
  写入的真实 SQLite 链，经 `GET /v1/audit/verify` 发布到 `/v1/metrics`，再验证
  外带篡改会把 gauge 从 1 翻成 0，且不泄漏被篡改的 `detail_json`。
- 启动阶段 fail-closed 拒绝断链与离线 `audit` 子命令由既有 `cmd/agent-fleet` 测试
  在真实 SQLite 文件上覆盖（需独立进程入口，e2e 包不重复拉起二进制）；本轮已重跑
  确认继续通过。
- 既有 W-34/W-35 记录项保持原状：tasks 列表末页省略空 `next_after`（`omitempty`）、
  artifacts 始终输出 `""`；SSE 截断响应头为打开流时快照，清理水位/续号细节由
  W-35 验收测试继续覆盖，本轮未重复造用例。
- 审计链校验只覆盖调用时刻：运行期由 `GET /v1/audit/verify` 周期性触发检查并刷新
  gauge；本轮未新增后台定时全链扫描，也不改变既有断链后仍可读/可写的行为约定
  （启动校验负责拒绝在断链库上启动）。

## 4. 实测结果

新增验收测试（2026-12-21，worktree `/work/wt-w28`，提交 `055de66`）：

```text
go test ./internal/e2e -run 'TestE2EAcceptanceW36' -count=1 -v
--- PASS: TestE2EAcceptanceW36FullChainAndAuditHealth (0.14s)
ok  github.com/medivhc/agent-fleet/internal/e2e  0.145s
```

稳定性补充（同一测试串行 `-count=3`）：

```text
go test ./internal/e2e -run 'TestE2EAcceptanceW36' -count=3
ok  github.com/medivhc/agent-fleet/internal/e2e  0.448s
```

审计启动/离线子命令既有测试复验：

```text
go test ./cmd/agent-fleet -run 'TestVerifyAuditChainAtStartup|TestCoordRefusesBrokenAuditChain|TestAuditCommandVerifiesChainOffline' -count=1 -v
--- PASS: TestVerifyAuditChainAtStartup (0.12s)
--- PASS: TestCoordRefusesBrokenAuditChain (0.07s)
audit: ok (events=2 head_hash=8f28a87219223c757e9c38bbb3da0d2579be6456f0b46b22ff0f1383a884d0f4)
--- PASS: TestAuditCommandVerifiesChainOffline (0.11s)
ok  github.com/medivhc/agent-fleet/cmd/agent-fleet  0.304s
```

全量门禁（2026-12-21 02:49 UTC，worktree `/work/wt-w28`；`uptime` 显示 1:15，
load average 5.03/4.20/2.58）：

| 门禁 | 命令 | 结果 |
| --- | --- | --- |
| 格式 | `gofmt -l internal/e2e/acceptance_w36_test.go` | 无输出 |
| 构建 | `go build ./...` | PASS |
| 静态检查 | `go vet ./...` | PASS |
| 全量测试 | `go test ./... -count=1` | PASS（全部包 `ok`，无 FAIL；`internal/e2e` 18.018s） |
| 新增验收测试 | `go test ./internal/e2e -run 'TestE2EAcceptanceW36' -count=1 -v` | PASS |

全量测试首轮即全绿，未触发重跑。

## 5. 复现

```bash
cd /work/wt-w28
git rev-parse origin/main   # 852a4192075258aa50f6b037ff002b293244d831
git branch --show-current   # w36-par-acceptance

gofmt -l internal/e2e/acceptance_w36_test.go
go build ./...
go vet ./...
go test ./... -count=1
go test ./internal/e2e -run 'TestE2EAcceptanceW36' -count=1 -v
go test ./cmd/agent-fleet -run 'TestVerifyAuditChainAtStartup|TestCoordRefusesBrokenAuditChain|TestAuditCommandVerifiesChainOffline' -count=1 -v
```

## 6. 遗留与说明

- 篡改模拟通过独立 SQLite 连接删除 `audit_no_update` 触发器并改写 seq 2，与
  `cmd/agent-fleet`/`internal/store` 的篡改测试口径一致；不改生产触发器与 schema。
- 本轮未新增依赖、未改 SQLite schema（`schema_version` 仍为 8）或配置默认值；
  未验证真实网络/多协调者并发，并发幂等由既有 e2e/contract/store 测试覆盖。
- 既有 W-33/W-34/W-35 验收测试继续全量通过；本轮不是替代，而是补充 W-35 审计链
  健康能力与整条任务链在同一真实控制面上的联动验证。
