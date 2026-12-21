# W-35 审计链启动校验、离线 `audit` 子命令与链状态指标（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §3.3、§13.2、§13.3、§12.2。
> 状态：2026-12-21 实现。编号接续 main 最大编号 `35-sse-replay-truncation.md`。

## 1. 背景：DESIGN 要求启动校验链，但 `coord` 从未校验

DESIGN §13.2 对控制面审计的要求写得很明确：

- `audit_events` 是追加式哈希链：`hash = SHA256(prev_hash || canonical_json(event))`；
- **启动时校验链**；
- `GET /v1/audit/verify` 返回断点。

W-16 已经实现了哈希链、`audit_no_update`/`audit_no_delete` 触发器、`store.VerifyAuditChain`
与 HTTP 验链端点，但校验只发生在调用方主动访问 `GET /v1/audit/verify` 时。
`coord` 启动流程（§3.3）在迁移、WAL checkpoint 之后直接获取租约、注册节点并开始
服务，没有任何位置调用 `Verify`。也就是说：

- 如果有人绕过触发器篡改了 `audit_events`（例如外部工具 `DROP TRIGGER` 后改行），
  协调者仍会正常启动，并继续把新事件追加到已断裂的链尾，掩盖/扩大断点；
- 运维缺少一个在协调者无法启动时也能查看断点的离线入口；
- §13.3 把“审计链断”列为关键告警项，但 Prometheus 输出里没有任何审计链健康指标。

W-35 补齐这三处缺口，让“启动时校验链”真正生效并可运维。

## 2. 实现

### 2.1 `coord` 启动 fail-closed 校验

`cmd/agent-fleet/main.go` 的 `runCoord` 在迁移与启动 `WAL checkpoint` 之后、获取
`coordinator_lease` 之前调用 `verifyAuditChainAtStartup`：

1. 用既有 `audit.New(db, clock.System{})` 构造 recorder 并调用 `Verify(ctx)`；
2. 存储读取/校验出错 → 返回 `coord: verify audit chain in <db> : ...`，拒绝启动；
3. 链断裂（`ok=false`）→ 返回
   `coord: audit chain broken in <db> at seq <N>: <reason>`，拒绝启动；
   错误只包含路径、首个断点序号与原因，不输出事件 `detail`/任务内容；
4. 链完整 → 发布 gauge `fleet_audit_chain_ok 1`，记录
   `audit chain verified` 日志（`events`、`head_hash` 两个字段，不含正文）。

选择 fail-closed（拒绝启动）而不是“记录日志后继续”的原因：

- 启动校验位于迁移之后、获取租约与注册节点之前，不会产生新的任务/节点审计写入；
- 与 §11.6 数据库损坏拒绝启动的安全姿态一致：控制面不应在可信历史已被破坏时
  继续对外接受操作；
- 断链原因与序号直接进入启动错误信息；离线可用 `agent-fleet audit` 查看完整结果，
  修复/恢复后再启动。既有 `GET /v1/audit/verify` 语义不变（断链仍返回 `200 ok=false`）。

校验使用 `context.Background()`（与迁移、checkpoint 相同），不设人为超时，避免
大链在慢盘上被误判为启动失败。空库（0 条审计事件）校验结果为 `ok=true, events=0`，
协调者正常启动，不影响全新部署与既有测试。

### 2.2 离线 `agent-fleet audit` 子命令

新增子命令 `agent-fleet audit --config <path>`（也可用 `AGENT_FLEET_CONFIG`）：

- 要求 `data_dir/agent.db` 已存在（不会顺手创建空库），否则报
  `audit: database <path>: ...`；
- 以普通 `store.Open` 打开数据库（WAL 下可与运行中的协调者并存），调用
  `audit.Recorder.Verify` 全链校验；
- 完整时标准输出 `audit: ok (events=N head_hash=<hex>)` 并退出 0；
- 断裂时返回错误 `audit: chain broken in <db> at seq <N>: <reason>` 并退出 1，
  便于脚本/巡检在 `coord` 因断链拒绝启动时定位断点。

`usage()` 同步列出 `audit`。

### 2.3 HTTP 验链端点发布链状态指标

`internal/api/audit.go` 的 `handleAuditVerify` 在拿到校验结果后更新 gauge：

- `res.OK == true` → `fleet_audit_chain_ok 1`；
- `res.OK == false` → `fleet_audit_chain_ok 0`；
- store 读取错误仍返回既有 `500 internal_error`，不猜测链状态、不改写 gauge。

配合启动时的初始值 1，外部 Prometheus 采集既能确认启动校验通过，也能在运行期
通过定期调用 `GET /v1/audit/verify` 触发对当前链的重新检查并采到 0 告警
（§13.3“审计链断”）。指标名沿用 `fleet_` 前缀，语义为 gauge 单值。

## 3. 测试

- `cmd/agent-fleet/main_test.go`
  - `TestVerifyAuditChainAtStartup`：两条真实哈希链事件通过 `Verify`，启动 helper
    返回 nil、日志含 `audit chain verified`/`events=2`、metrics 渲染
    `fleet_audit_chain_ok 1`；另建 DB 后 `DROP TRIGGER audit_no_update` 并改写 seq 2，
    helper 报错且同时包含 `audit chain broken`、数据库路径、`seq 2`、`hash mismatch`，
    且不泄漏被篡改的 detail 内容。
  - `TestCoordRefusesBrokenAuditChain`：直接调用 `runCoord` 指向的被篡改数据目录，
    断言协调者在获取租约/服务之前拒绝启动并给出断点信息。
  - `TestAuditCommandVerifiesChainOffline`：完整链 `runAudit` 返回 nil；篡改链返回含
    `chain broken`/`seq 2`/`hash mismatch` 的错误；数据库不存在时报 `database` 错误。
- `internal/api/audit_metrics_test.go`
  - `TestAuditVerifyPublishesChainGauge`：用 stub `audit.Recorder` 驱动
    `GET /v1/audit/verify` 的正常与断链分支，断言响应仍为 `200` 且 `ok=false`
    带 `broken_seq`/`reason` 时，metrics 分别渲染 `fleet_audit_chain_ok 1` 与 `0`。
- 既有 `internal/store/audit_test.go`（篡改定位）、`internal/audit/audit_test.go`、
  `internal/api/auth_audit_test.go` 与 `internal/e2e` 审计链用例保持不变并继续通过。

## 4. 兼容性与边界

- 不新增 SQLite 迁移，`schema_version` 仍为 8；不新增配置项，不改变任何现有 HTTP
  路由、错误信封或 `GET /v1/audit/verify` 响应结构。
- 行为变化只有两处新入口：`coord` 在启动时对断链/校验失败 fail-closed；新增
  `agent-fleet audit` 子命令。正常库（含全新空库）启动路径不变。
- 指标 `fleet_audit_chain_ok` 是新增指标名；`/v1/metrics` 输出集合因此多一个 gauge，
  既有指标格式与测试不受影响。
- 启动校验只覆盖启动时刻的链；运行期若需持续确认，由外部监控周期性调用
  `GET /v1/audit/verify`（每次调用会刷新 gauge），或重启协调者重新执行启动校验。
  本轮不新增后台定时全链扫描，避免在长链上引入未设计的周期 I/O。
- 离线 `audit` 需要读权限打开数据库；与运行中的协调者并存时只读查询，不写
  `audit_events`，不会与协调者租约/进程锁冲突（不加进程锁）。

## 5. 验证记录

- `gofmt -l cmd/agent-fleet internal/api`：无输出；
- `go build ./...`：PASS；
- `go vet ./...`：PASS；
- `go test ./... -count=1`：首次在系统 load average 4.84/6.82/6.69（uptime 13 天）
  下 `internal/e2e` 的既有 `TestE2EClaimBatchRespectsNodeMaxConcurrent` 3s 等待窗口
  超时（W-33 验收已记录过的同一时序 flake）；未改生产代码串行重跑
  `go test ./... -count=1` 全绿（所有包 `ok`，`internal/api` 6.880s、
  `internal/e2e` 9.644s、`cmd/agent-fleet` 5.752s）。
