# W-20 运行时配置接线（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §3.1、§8.4、§10.4、§12.8、§13.1。
> 状态：2026-12-19 实现；把此前仅存在于结构体默认值的 dispatcher/自动迁移参数
> 暴露到 JSON 配置，并把 platoon 出站执行器从库形态接到 `coord` 启动装配与调度器。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| dispatcher 配置（模式、轮询间隔、SSE 静默/兜底/节流） | `internal/config/config.go`、`config.example.json` |
| 自动迁移配置（`backoff`、`max_failures`） | `internal/config/config.go`、`cmd/agent-fleet/main.go` |
| platoon 配置（endpoint/token_file/default_to/http_timeout/poll 退避） | `internal/config/config.go` |
| platoon 调度器适配（提交/轮询/状态落库/终态上报/取消/崩溃对账） | `internal/runtime/platoon/dispatcher.go` |
| `coord` 装配：按 `dispatcher.mode` 选择 HTTPDispatcher 或 platoon Dispatcher；`doctor` 校验并输出配置摘要 | `cmd/agent-fleet/main.go` |
| 配置/装配/适配器测试 | `internal/config/config_test.go`、`cmd/agent-fleet/main_test.go`、`internal/runtime/platoon/dispatcher_test.go` |

## 2. 配置结构

`config.Load` 仍以 `Default()` 为底再解析 JSON，因此部分配置只覆盖出现的字段。
新增配置块与默认值：

```json
{
  "dispatcher": {
    "mode": "agent-runtime",
    "poll_interval": "50ms",
    "sse_silence_timeout": "90s",
    "fallback_poll_interval": "15s",
    "progress_throttle": "1s"
  },
  "auto_migration": {
    "backoff": "5s",
    "max_failures": 3
  },
  "platoon": {
    "endpoint": "http://platoon.internal:7430",
    "token_file": "~/.agent-fleet/tokens/platoon.token",
    "default_to": "agent-qa",
    "http_timeout": "10s",
    "poll": {
      "initial_delay": "250ms",
      "max_delay": "5s",
      "multiplier": 2,
      "jitter": 0.2
    }
  }
}
```

校验规则：

- `dispatcher.mode` 只允许 `agent-runtime`（默认）或 `platoon`；
- `dispatcher.*` 时长必须 `> 0`；
- `auto_migration.backoff > 0` 且 `max_failures >= 1`；
- `platoon.http_timeout > 0`，`poll.initial_delay > 0`，
  `poll.max_delay >= poll.initial_delay`，`poll.multiplier >= 1`，`poll.jitter ∈ [0,1]`；
- `platoon.endpoint` 非空时必须是带 host 的 `http(s)` URL；`dispatcher.mode=platoon`
  时必须提供 `platoon.endpoint`；`platoon.token_file` 支持 `~` 展开；
- 环境变量覆盖新增 `AGENT_FLEET_PLATOON_ENDPOINT`、`AGENT_FLEET_PLATOON_TOKEN_FILE`；
  token 值只从 `token_file` 读取，不进入数据库/日志/API。

## 3. dispatcher 与自动迁移接线

`coord` 构造 `scheduler.HTTPDispatcher` 时把以下配置直接传给 `DispatcherDeps`：

- `PollInterval`：取消/超时检查与 SSE 重试等待间隔；
- `SSESilenceTimeout`：SSE 静默多久后对账并重连（不直接失败）；
- `FallbackPollInterval`：SSE 正常时的定期 `GetTurn` 兜底间隔；
- `ProgressThrottle`：`message.delta` 写入 `task.progress` 的最小间隔。

`dispatcher.mode=agent-runtime` 时行为与 W-19 相同，只是参数来自配置。
`scheduler.Options` 的 `AutoMigrateBackoff`/`AutoMigrateMaxFailures` 同样由
`auto_migration` 注入，替代此前固定默认值（5s/3 次）。

## 4. platoon 出站执行器

`dispatcher.mode=platoon` 时，`coord` 读取 `platoon.token_file`（仅内存持有），
构造 `platoon.Client`（BaseURL/Token/`http_timeout`）、`platoon.Adapter`
（`default_to` 与 `poll` 退避）和 `platoon.Dispatcher`。节点列表/路由仍用于
任务路由与 attempt 归属/租约记录；实际执行提交给 platoon，验收链由 platoon 完成。

`platoon.Dispatcher` 实现调度器 `Dispatcher` 接口：

1. **Dispatch**：调用 `Adapter.Submit` 创建 platoon task，把 platoon task id 写入
   `Attempt.RuntimeSessionID`，推进任务 `scheduled → dispatching → running` 并写
   `task.dispatched`/`task.running` 事件；随后按 `poll` 退避轮询
   `GET /tasks/{id}`，把 `running/delivered` 等非终态快照持续落库。
2. **终态**：`succeeded/failed/cancelled` 通过 `results.ReportAttempt` 一次提交，
   result/usage/error 与 `delivered` 非终态语义沿用 W-14 映射。
3. **错误分类**：提交/轮询的瞬态错误（连接失败、408/429/5xx、retryable envelope）
   继续退避；不可重试错误（4xx、解码/映射失败等）立即以 platoon 错误码上报失败。
4. **取消**：`Cancel` 调用 `POST /tasks/{id}/cancel`；若 platoon 不支持取消，
   记录 `task.progress` 事件 `{kind:"cancel_unsupported", marker:"cancel_unsupported"}`，
   返回 `ErrCancelUnsupported` 供调度器记录日志。
5. **超时**：按任务 `timeout`（默认 30m）检查；超时先尽力取消 platoon task，再上报
   `task_timeout`，`retry_on_timeout=true` 时允许重试。
6. **崩溃恢复**：`Reconcile` 对已持久化 platoon task id 的遗留 attempt 做一次
   `GET /tasks/{id}` 对账并收敛；若协调者在提交前崩溃导致无 task id，则上报
   `attempt_incomplete` 可重试失败，避免重复创建 platoon task。

`doctor` 会输出 dispatcher/自动迁移摘要；platoon 模式下额外输出 endpoint、
default_to、是否配置 token，并检查 `token_file` 存在性（不输出 token 内容）。

## 5. 测试

- `internal/config/config_test.go`：新配置块的默认值/覆盖/`~` 展开、环境变量覆盖、
  各校验失败分支（模式、时长、自动迁移、platoon URL/poll）。
- `cmd/agent-fleet/main_test.go`：`buildDispatcher` 按 mode 返回
  `*scheduler.HTTPDispatcher` 或 `*platoon.Dispatcher`，非法 platoon endpoint 报错。
- `internal/runtime/platoon/dispatcher_test.go`：
  - 提交/轮询/状态落库/终态结果与 usage/事件顺序/Bearer token 与 `default_to`；
  - platoon 不支持取消时写 `cancel_unsupported` 标记且调度等待可被任务取消终止；
  - 重启后 `Reconcile` 仅 GET 不重复 POST 并收敛终态；
  - 提交被 400 拒绝时按不可重试错误使任务失败。

## 6. 未完成 / 后续

- 物理迁移（workspace/runtime session export/import）仍为 V2；
- 真机 Termux 回归仍需 Android 设备或 self-hosted runner；
- platoon 模式下的路由目标目前仍复用配置的 fleet 节点（作为逻辑路由/租约目标）；
  按任务动态选择 agent-runtime/platoon 双执行器的 `hybrid` 模式与虚拟 platoon 节点
  已由 W-21 补齐，见 [`21-hybrid-platoon-routing.md`](21-hybrid-platoon-routing.md)；
  多 platoon 上游路由已由 W-22 补齐（`platoon.upstreams[]`），见
  [`22-multi-platoon-upstreams.md`](22-multi-platoon-upstreams.md)；
- Prometheus gauge/histogram 语义已由 W-23 规范化（gauge 单值、histogram 累计桶 +
  `+Inf` + `# TYPE` + 标签转义），见
  [`23-prometheus-metrics.md`](23-prometheus-metrics.md)。

## 7. W-27 补记：issuer 公平上限配置

- 顶层配置新增 `issuer_max_running`（默认 8，必须 `> 0`），`config.example.json`
  同步示例；`coord` 注入 `scheduler.Options.IssuerMaxRunning`，`doctor` 输出
  `backpressure: max_running=... max_queue=... issuer_max_running=...`。
- 其余优先级/老化/原因事件实现见
  [`27-backpressure-fairness-priority.md`](27-backpressure-fairness-priority.md)。

## 8. W-28 补记：存储维护配置

- 配置新增 `storage` 块：`cleanup_interval`（默认 10m）、
  `idempotency_sweep_interval`（10m）、`task_event_retention`（2160h/90 天）、
  `terminal_task_retention`（4320h/180 天）、`cleanup_batch_size`（默认/上限
  1000）、`wal_checkpoint_interval`（5m）、`integrity_check`（`off|quick|full`，
  默认 `quick`）、`archive_dir`（支持 `~`，留空默认 `<data_dir>/archive`）。
- `coord` 接线启动完整性检查、启动 WAL checkpoint 与 `internal/maintenance`
  周期清理；`doctor` 输出 `storage:` 摘要；CLI 新增 `backup --out`。
- 实现说明见
  [`28-storage-retention-backup.md`](28-storage-retention-backup.md)。
