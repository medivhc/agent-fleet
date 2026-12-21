# W-39 并行线：`min_runtime_version` 版本兼容硬过滤与全链路验收

- **分支**：`w39-par-acceptance`
- **基线**：`origin/main` @ `2295f552bfb728c299c0484997ad64fc7c2d9148`
  （已包含 `2bdac2d` 的 W-38 `min_runtime_version` 能力与文档，以及 W-38
  任务 usage 读面验收与 W-33/W-34/W-35/W-36 全链路验收）
- **验收日期**：2026-12-21
- **环境**：Linux x86_64；`go1.23.1 linux/amd64`；`uptime` 显示 17:59:33 up 8:25，
  load average 7.20/4.79/2.59（最终全量门禁时）
- **结论**：**通过**。基于最新 `origin/main` 走查 `/v1/version` schema 版本、
  非法 `min_runtime_version` 校验、任务输入与幂等、低版本节点路由硬过滤、
  失败 attempt 回调与重试派发、向低版本节点 handoff 的 `version_mismatch`
  拒绝、runtime 成功 usage 汇聚、详情/列表/结果回报读面、artifacts 分页、
  终态 SSE 回放、无满足版本节点时保持 `queued`/`no_capacity`，以及审计链
  健康/篡改可见性与 `fleet_audit_chain_ok` 指标联动。新增 1 个顶层 e2e 验收
  测试；本轮未发现新的产品缺陷，未改动生产代码。

本验收只覆盖控制面 HTTP/SQLite/调度器/迁移器与本地 fake agent-runtime 的真实
HTTP 链路；不包含真实节点、真实模型 runtime、platoon 网络互通或性能压测。

## 1. 范围与依据

依据 `docs/DESIGN.md` 与既有实现说明：

- §7.2 硬约束第 5 条 / `docs/coordinator/38-task-min-runtime-version.md`：
  任务可选 `min_runtime_version` 归一化为 `major.minor.patch`，非法格式返回
  `400 invalid_request`；路由按节点 `version` 数值核心硬过滤；handoff 目标
  版本不满足时返回 `409 version_mismatch`；未设置约束的任务保持原行为；
- `internal/store/migrations/0009_task_min_runtime_version.sql`：`schema_version`
  由 8 变为 9，`domain.Task.MinRuntimeVersion` 持久化并在详情/列表/结果快照
  读面返回规范化值（未设置时键省略）；
- §4.4 / §8.3 / §8.4 / `docs/coordinator/34-task-inputs.md`、`12-results.md`：
  `inputs` 归一与 turn 输入携带、`result_format=json` 提取、重试 attempt 归属、
  artifacts 允许列表与 `verified=false`；
- §9.3 / `docs/coordinator/37-task-usage-read-surface.md`：`usage_total` 为所有
  attempt 求和、`usage_winning` 为最后 succeeded（否则最后 attempt），终态任务
  `usage_winning == result.usage`，排队任务输出全零四字段对象；
- §12.1 / §12.3 / §12.5：artifacts/tasks 分页与终态任务 SSE 回放；
- §13.2 / §13.3 / `docs/coordinator/36-audit-startup-verification.md`：审计链
  校验、`GET /v1/audit/verify` 与 `fleet_audit_chain_ok 1/0` 指标口径。

## 2. 全链路走查结果

新增 `internal/e2e/acceptance_w39_test.go`（提交 `014e14a`），使用真实 API
handler、调度器、SQLite store、真实 HTTP 客户端、fake runtime 与真实
Prometheus metrics sink，不绕过 HTTP 层伪造响应。

| 链路环节 | 覆盖端点/动作 | 实测结果 |
| --- | --- | --- |
| 版本与 schema 读面 | `GET /v1/version` | `version=e2e`、`schema_version=9`（含 `0009_task_min_runtime_version.sql`） |
| 非法版本下限校验 | `POST /v1/tasks` 分别携带 `dev`/`fake`/`1.2.3.4`/`1.2-rc1`/`-1`/`1.x` | 全部 `400 invalid_request`，未向任何 runtime 派发 |
| 任务输入与幂等 | `POST /v1/tasks` 带 `min_runtime_version: " v0.9 "` + `inputs` + `Idempotency-Key` + `X-Fleet-Issuer` | 首次 `201`/`queued`/issuer `w39-ci`；同 key 同 body `200` 返回同 id；同 key 不同 body `409 idempotency_conflict` |
| 版本硬过滤与首次派发 | scheduler claim → HTTP dispatcher → fake runtime；两节点版本 `0.8.0` 与 `agent-runtime/v0.9.1-rc.1` | 仅 `node-new` 收到 turn，`node-old` 0 条；turn 幂等键 `fleet-<task>-attempt-1-turn`，输入含 `输入：` 段与两个输入 URI；详情 `min_runtime_version=0.9.0`、inputs 归一且 metadata/sha256/size 保留、usage 为全零四字段对象、attempt1 归属 `node-new` |
| handoff 版本拒绝 | `POST /v1/tasks/{id}/handoff` 指向 `node-old`（`0.8.0` < `0.9.0`） | `409 version_mismatch`；`node-old` 仍 0 条 turn，attempts 仍仅 1 个 running，任务未切换节点 |
| 首次失败回调与重试 | `POST /v1/tasks/{id}/attempts/{attempt_id}/result` 上报 `provider_overloaded` + usage `{3,4,7,0.125}` | 响应 `task` 为 `retry_wait`、`result=null`、`usage_total=usage_winning={3,4,7,0.125}`、`min_runtime_version=0.9.0`；重试 turn 幂等键 `fleet-<task>-attempt-2-turn`，输入仍含同一组 URI，仍只派发到 `node-new` |
| runtime 成功与 usage 汇聚 | 重试 turn → fake runtime `/v1/sessions/{id}/usage` → dispatcher → results；usage `{8,5,13,0.375}` | 任务 `succeeded`，`result.attempt=2`、`result.usage={8,5,13,0.375}`、`usage_total={11,9,20,0.5}`、`usage_winning={8,5,13,0.375}`，`assigned_node=node-new`；attempts 为 failed(`provider_overloaded`, usage 7) 与 succeeded(usage 13) |
| 任务列表读面 | `GET /v1/tasks?issuer=w39-ci&limit=10` | 返回 1 条，携带 `min_runtime_version=0.9.0` 与和详情一致的 `usage_total`/`usage_winning` |
| artifacts 分页 | `GET /v1/tasks/{id}/artifacts?limit=&after=` | 全量 2 条、`next_after=""` 字段存在、仅归属 winning attempt、`ftp://` 被过滤、`verified=false`、`metadata.unverified=true`；`limit=1` 两页各 1 条无重复、末页空游标 |
| 任务 SSE | `GET /v1/tasks/{id}/events` | 终态成功任务按顺序回放 `task.created → task.running → task.succeeded` 并关闭 |
| 无满足节点下限 | `POST /v1/tasks` 带 `min_runtime_version=2.0.0`；`GET /v1/tasks/{id}` 与 `GET /v1/tasks?issuer=w39-queued&state=queued` | 任务保持 `queued`/`no_capacity`、attempts 为 0、两 runtime 均无额外提交；详情与列表均带 `min_runtime_version=2.0.0` 且输出全零 usage 四字段对象 |
| 审计链健康与篡改可见性 | `GET /v1/audit/verify`、`GET /v1/metrics`、外部 SQLite 篡改 seq 2 | 全链后 `ok=true`、`events > 0`、`head_hash` 非空，metrics 含 `fleet_audit_chain_ok 1`；删除 `audit_no_update` 并改写 seq 2 后 verify 仍 `200` 但 `ok=false`、`broken_seq=2`、`reason="hash mismatch"` 且不泄漏篡改 detail，metrics 翻为 `fleet_audit_chain_ok 0` 且不再含 `1` |

## 3. 发现与说明

- 本轮**未发现新的产品缺陷**，未修改生产代码；新增提交仅为验收测试、本验收
  文档与索引追加。
- W-38 的版本兼容能力在真实 HTTP 全链路中符合实现说明：`v0.9`/` v0.9 ` 归一
  为 `0.9.0`；节点版本 `agent-runtime/v0.9.1-rc.1` 按数值核心 `0.9.1` 满足
  `0.9.0` 下限；低版本 `0.8.0` 节点既不参与路由也不接受 handoff；无满足节点
  时任务保持排队且不创建 attempt。
- 版本拒绝发生在迁移器 `Plan` 阶段，handoff 返回 `409 version_mismatch` 前未对
  目标 runtime 创建 session 或提交 turn，既有 attempt 与任务归属不变。
- W-36 的 usage 读面与 W-38 的 `min_runtime_version` 读面在结果回报响应 `task`、
  任务详情与任务列表三处联动一致；排队任务仍稳定输出全零四字段 usage 对象。
- 既有 W-33/W-34/W-35/W-36/W-38 验收测试与 `min_runtime_version` 专项 e2e/API/
  routing/migration/store/domain 测试均继续通过；本轮新增测试不替代既有测试。

## 4. 实测结果

新增验收测试（2026-12-21，worktree `/work/wt-w34`，提交 `014e14a`）：

```text
go test ./internal/e2e -run 'TestE2EAcceptanceW39' -count=1 -v
=== RUN   TestE2EAcceptanceW39FullChainMinRuntimeVersion
--- PASS: TestE2EAcceptanceW39FullChainMinRuntimeVersion (2.59s)
PASS
ok  	github.com/medivhc/agent-fleet/internal/e2e	2.597s
```

稳定性补充（同一测试串行 `-count=3`，2026-12-21 09:59:33 UTC）：

```text
=== RUN   TestE2EAcceptanceW39FullChainMinRuntimeVersion
--- PASS: TestE2EAcceptanceW39FullChainMinRuntimeVersion (3.35s)
=== RUN   TestE2EAcceptanceW39FullChainMinRuntimeVersion
--- PASS: TestE2EAcceptanceW39FullChainMinRuntimeVersion (1.80s)
=== RUN   TestE2EAcceptanceW39FullChainMinRuntimeVersion
--- PASS: TestE2EAcceptanceW39FullChainMinRuntimeVersion (0.16s)
PASS
ok  	github.com/medivhc/agent-fleet/internal/e2e	5.316s
```

全量门禁（2026-12-21 17:59 本地 / 09:59 UTC，worktree `/work/wt-w34`；
`uptime` 显示 up 8:25，load average 7.20/4.79/2.59）：

| 门禁 | 命令 | 结果 |
| --- | --- | --- |
| 格式 | `gofmt -l internal/e2e/acceptance_w39_test.go` | 无输出 |
| 构建 | `go build ./...` | PASS |
| 静态检查 | `go vet ./...` | PASS |
| 全量测试 | `go test ./... -count=1` | PASS（全部包 `ok`，无 FAIL；`internal/e2e` 25.512s、`internal/api` 10.714s、`internal/store` 10.805s、`internal/results` 9.969s） |
| 新增验收测试 | `go test ./internal/e2e -run 'TestE2EAcceptanceW39' -count=1 -v` | PASS |

基线（提交 `014e14a` 之前，同一工作树）另跑过一次全量 `go test ./... -count=1`
亦全绿；新增测试纳入后的最终门禁首轮即全绿，未触发重跑。

## 5. 复现

```bash
cd /work/wt-w34
git rev-parse origin/main   # 2295f552bfb728c299c0484997ad64fc7c2d9148
git branch --show-current   # w39-par-acceptance

gofmt -l internal/e2e/acceptance_w39_test.go
go build ./...
go vet ./...
go test ./... -count=1
go test ./internal/e2e -run 'TestE2EAcceptanceW39' -count=1 -v
```

## 6. 遗留与说明

- 篡改模拟通过独立 SQLite 连接删除 `audit_no_update` 触发器并改写 seq 2，与既有
  `cmd/agent-fleet`/`internal/store` 篡改测试口径一致；不改生产触发器与 schema。
- 本轮未新增依赖、未改 SQLite schema、配置默认值或生产路由；未验证真实网络、
  多协调者并发或性能阈值，并发幂等与跨节点行为由既有 e2e/contract/store 测试覆盖。
- 版本比较只使用三段数值核心，预发布/构建后缀不参与排序；不可解析节点版本
  （如默认 fake 的 `fake`）不满足任何非空最低版本，需版本约束的任务应由可解析
  版本节点承接，与 `docs/coordinator/38-task-min-runtime-version.md` 边界一致。
