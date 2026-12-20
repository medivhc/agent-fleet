# W-33 并行线：契约与一致性测试验收

- **分支**：`w33-par-contract`
- **基线**：`origin/main` @ `bffd48a`（`bffd48acbe721348055a783249e521339f26d841`，已包含 W-31/W-32）
- **验收日期**：2026-12-21
- **环境**：Linux x86_64（`5.15.0-139-generic`）；`go1.23.1 linux/amd64`
- **结论**：**通过**。新增独立黑盒契约包 `internal/contract`（16 个顶层测试），
  覆盖 HTTP 鉴权/错误信封、请求体上限与严格解码、三类列表分页口径、示例配置与
  默认值、healthz/version 与持久层 schema 一致性；并修复一个真实的跨端点不一致：
  `POST /v1/tasks/{id}/attempts/{attempt_id}/result`、`POST /v1/tasks/{id}/handoff`
  与 `POST /v1/nodes/{id}/drain` 在大请求体下未统一返回 `413 payload_too_large`。

本验收只覆盖本仓库内控制面 HTTP/SQLite 契约与文档化默认值；不包含真实节点、
runtime、platoon 网络互通，也不替代既有 e2e/调度/迁移测试。

## 1. 范围与依据

依据 `docs/DESIGN.md`：

- §3.1 配置 JSON、默认值、`~` 展开与环境变量覆盖；
- §12.1 通用语义：Bearer 鉴权（`/v1/healthz`、`/v1/version` 豁免）、1 MiB 请求体上限、
  任务 `goal + acceptance` 256 KiB 上限、严格解码 `400 invalid_request`、分页
  `limit` 默认 50/上限 200、`after` 游标、`next_after`、错误信封与 `X-Request-ID`；
- §12.2 端点总览与未知路由；
- §12.3 `POST /v1/tasks`；
- §12.6 节点 drain/resume；
- §12.7 `GET /v1/healthz` 字段、就绪状态与不泄漏敏感信息；
- §12.9 `GET /v1/tasks/{id}/artifacts` 分页与 `next_after` 始终出现的约定。

测试放在新包 `internal/contract`，只通过 `api.New`、`store.Open`、`config.Load`
等导出入口构造真实依赖，不复制或依赖 `internal/api` 的未导出 helper：

| 文件 | 覆盖内容 |
| --- | --- |
| `helpers_test.go` | 真实 SQLite（WAL、迁移 0001–0007）环境、stub registry/migrator、统一请求/错误信封断言 |
| `http_envelope_test.go` | 全部已注册路由鉴权矩阵、公开端点、catch-all 401/501、`X-Request-ID` 回显/生成、7 类错误状态码信封、JSON Content-Type |
| `body_contract_test.go` | 4 个写端点 1 MiB 上限（+1 与 +4096 均 413）、256 KiB goal+acceptance 精确边界与合并计数、未知字段/错类型/尾随 JSON/畸形/数组体严格解码 |
| `pagination_contract_test.go` | tasks/artifacts/audit 三端点 `limit` 非法值一致拒绝、205 任务默认 50/上限 200、256 artifacts 默认 50/上限 200、audit 205 事件默认 50/上限 200/数值游标、ID 游标 `invalid_cursor` 与 audit `after` `invalid_request`、空列表保持 `[]` |
| `config_contract_test.go` | `config.Default()` 与 §3.1 文档默认值一致、`config.example.json` 可加载/校验、路径展开、无内联 token/secret/password/api_key、示例核心旋钮不漂移 |
| `read_surface_contract_test.go` | `GET /v1/version`、`GET /v1/healthz` 与 `store.SchemaVersion` 一致、healthz 字段/queue/nodes、starting/draining 503 状态词、不泄漏 token/DB 路径/任务内容 |

## 2. 发现并修复的问题

**F1（中）写端点 1 MiB 请求体超限语义不一致**

- 修复前：
  - `POST /v1/tasks` 读取 `io.LimitReader(r.Body, 1MiB+1)`，超限稳定返回
    `413 payload_too_large`；
  - result/handoff 使用 `http.MaxBytesReader(w, r.Body, 1MiB+1)`，只读一个小溢出
    时返回 413，但更大的 body 会提前触发读错误并被映射为 `400 invalid_request`；
  - drain 无论超出多少都映射为 `400 invalid_request`。
- 修复（提交 `d868471`）：
  - `internal/api/result.go`、`internal/api/handoff.go` 改为
    `io.ReadAll(io.LimitReader(r.Body, maxTaskBody+1))`，统一判断 `len(raw) > maxTaskBody`
    → `413 payload_too_large`；
  - `internal/api/nodes.go` 的 `decodeDrainRequest` 同样按 `LimitReader(maxTaskBody+1)`
    读取，返回哨兵 `errRequestBodyTooLarge`，handler 映射为 `413 payload_too_large`；
  - 不改变 1 MiB 及以下请求的解码路径与错误文案。
- 回归锁定：`TestOversizedBodiesMapTo413AcrossWriteEndpoints` 对 4 个写端点分别验证
  `1 MiB` 不误报 413、`1 MiB+1` 与 `1 MiB+4096` 均为 `413 payload_too_large`。

## 3. 实测结果

```text
ok  github.com/medivhc/agent-fleet/internal/contract  0.868s
```

门禁（2026-12-21，worktree `/tmp/wt-w26`）：

| 门禁 | 命令 | 结果 |
| --- | --- | --- |
| 格式 | `gofmt -l internal/contract internal/api` | 无输出 |
| 构建 | `go build ./...` | PASS |
| 静态检查 | `go vet ./...` | PASS |
| 全量测试 | `go test ./... -count=1` | PASS（所有包，无 FAIL/SKIP 失败） |
| 新契约包 | `go test ./internal/contract -count=1` | PASS（16 个顶层测试） |

全量门禁第一次运行时，`internal/e2e` 的 `TestE2EClaimBatchRespectsNodeMaxConcurrent`
在 3s 等待窗口内未观察到任务终态（`uptime` 显示 13 天、load average 2.83/4.51/5.40）；
未改生产代码，串行重跑 `go test ./... -count=1` 后全绿（`internal/e2e` 7.755s），
记为调度/时序偶发 flake，不影响本契约线结论。

## 4. 复现

```bash
cd /tmp/wt-w26
git rev-parse origin/main   # bffd48acbe721348055a783249e521339f26d841
git branch --show-current   # w33-par-contract

gofmt -l internal/contract internal/api
go build ./...
go vet ./...
go test ./... -count=1
go test ./internal/contract -count=1 -v
```

## 5. 遗留与说明

- `GET /v1/tasks/{id}/events` 尚未实现 DESIGN §12.5 的 `X-Fleet-Replay-Truncated: true`
  响应头；它依赖事件清理策略记录可回放窗口下界（`docs/coordinator/11-tasks.md` §8
  已记录），本工作项未改动 SSE 行为，也未用测试锁定未实现头。
- 空结果时 `GET /v1/tasks/{id}/artifacts` 的 `next_after` 始终为 `""`（§12.9/31 文档），
  而任务列表复用 `omitempty` 省略空 `next_after`；两者文档约定不同，当前均保持原状，
  契约测试只锁定各自已有文档语义。
- `config.Default().APITokenFile` 为空（loopback 开发模式，不启用鉴权），与 §3.1
  示例文件显式写出的 `api_token_file` 路径不同；示例配置加载后路径会展开，测试未把
  默认空值改成路径，避免改变现有启动安全语义。
- 本次未新增对真实网络、并发竞态（`-race` 依赖 CGO/外部环境）或性能门禁的验收；
  既有 e2e/scheduler/store 测试仍全量通过。
