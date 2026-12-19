# W-19 派发器 SSE 流式订阅与对账补齐（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §8.4、§8.5、§14.4。
> 状态：2026-12-19 实现；在 W-15 真实 HTTP 派发/对账链路上，把 agent-runtime
> SSE 事件流接入 dispatcher 主等待路径，并保留轮询兜底、重连、静默重连与截断补齐。
> 同时顺手修复 `TestE2EAutoMigrationIgnoresOldNodeRecovery` 的 2s 负载假红。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| 运行时 SSE 流元数据接口（`EventStream` / `EventStreamer`，`X-SSE-Replay-Truncated`） | `internal/runtime/client.go`、`internal/runtime/agentruntime/client.go` |
| dispatcher SSE 主循环（事件解析、进度事件、节流、终端收敛；兼容扁平/嵌套 `data` 与 `turn` 载荷） | `internal/scheduler/dispatcher.go` |
| SSE 断线 `Last-Event-ID` 重连、静默重连、定期 `GetTurn` 兜底 | `internal/scheduler/dispatcher.go`（`await` / `consumeEventStream`） |
| SSE 截断时通过 `GET /messages` 补齐，并以 messages 作为结果来源 | `catchUpAfterTruncation` + 既有 `extractResult` |
| 运行时无 SSE 时自动降级为 `GetTurn` 轮询 | `await` 的 `sseEnabled` 分支 |
| fake runtime SSE（历史保留 256 条、进度/终端事件、断流/暂停/不支持注入） | `internal/testutil/fakeruntime.go` |
| SSE 单元与 e2e 测试 | `internal/runtime/agentruntime/client_endpoints_test.go`、`internal/e2e/sse_streaming_test.go` |
| 负载下测试截止可配 + 失败诊断 | `internal/e2e/harness_test.go`、`internal/e2e/auto_migration_test.go` |

## 2. 派发器事件流（§8.4）

`HTTPDispatcher.Dispatch` 在创建 session、提交 turn 并落库 `task.running` 后进入
`await`：

1. **订阅**：优先调用 `agentruntime.Client.StreamEvents(ctx, sessionID, afterEventID)`
   打开 `GET /v1/sessions/{id}/events`，携带 `after_event_id` 与
   `Last-Event-ID`；支持流元数据时读取 `X-SSE-Replay-Truncated`。
   对只实现基础 `RuntimeClient.Events` 的客户端仍可通过类型断言降级使用。
2. **事件处理**（仅处理当前 turn 的事件，忽略无关/心跳事件）：
   - `turn.started`：不重复写 `task.running`（提交 turn 时已落库）；
   - `message.delta`：按 `ProgressThrottle`（默认 1s）节流写入
     `task.progress`，payload 为 `{kind, turn_id, text}`，文本截断 512 字节；
   - `tool.started` / `tool.finished`：写入 `task.progress`（`tool` / `status`）；
   - `turn.finished`（以及兼容别名 `turn.completed` / `turn.failed` /
     `turn.cancelled` / `turn.interrupted`）：归一化终态后走既有 `settle`
     路径，结果仍从 messages 提取，usage 从 usage/session 读取。
3. **断线与静默**：
   - 流关闭：先 `GetTurn` 对账一次，再用 `Last-Event-ID` 重连；
   - 静默超时 `SSESilenceTimeout`（默认 90s）：关闭旧连接、对账并重连，
     **不直接把 attempt 判失败**；
   - 重连等待/退避期间使用正常轮询间隔检查，避免忙等。
4. **兜底轮询**：即使 SSE 正常，每 `FallbackPollInterval`（默认 15s）仍执行
   `GetTurn` 对账；任务取消/终态与 attempt 超时检查继续按 `PollInterval`
   进行，超时仍先 cancel runtime session 再报 `task_timeout`。
5. **截断补齐**：若新流响应头 `X-SSE-Replay-Truncated: true`，先调用
   `GET /messages` 分页拉取补齐，并写一条 `task.progress`
   `{kind:"messages_catchup", reason:"sse_replay_truncated", messages:N}`；
   turn 终态后的最终结果仍以 messages 为准。
6. **不可用降级**：`/events` 返回 404/405/501 时关闭 SSE 并切回原有
   `GetTurn` 轮询循环；其他临时打开失败先 `GetTurn` 对账，再按轮询间隔重试
   SSE，不误判 attempt 失败。
7. **幂等**：收到终态事件后立即关闭流并结束等待，不重复处理同一 turn；
   重复/迟到事件或旧节点回报仍由既有 attempt 终态与 CAS 幂等拒绝。

`Reconcile` 仍保持非阻塞单步 `GetTurn` 对账（协调者重启/无活跃 worker 的场景），
与 dispatcher 的 SSE 主路径互补。

## 3. fake runtime 扩展

`testutil.FakeRuntime` 新增：

- `GET /v1/sessions/{id}/events`：回放保留窗口内事件（按 `retention=256` 截断，
  必要时返回 `X-SSE-Replay-Truncated: true`），并持续推送新事件；
- 提交 turn 自动产生 `turn.started`；`CompleteTurn` 自动产生 `turn.finished`
  （含 `status` / `error_code` / `error_message`）；
- `PublishEvent` 注入 `message.delta` / `tool.*` 等进度事件；
- `DropEventStreams` / `SetSSEPaused` / `SetSSEUnsupported` 注入断流、暂停与
  不支持 SSE；
- `SSEConnections` / `SSEAfterIDs` / `LastEventID` 供测试断言重连游标；
- `Close` 先终止活跃 SSE 流再关闭 `httptest.Server`，避免长连接阻塞测试清理。

## 4. 测试

- `internal/runtime/agentruntime/client_endpoints_test.go`：
  `TestStreamEventsReplayTruncatedHeader` 验证 `StreamEvents` 传递
  `after_event_id`/`Last-Event-ID` 并解析 `X-SSE-Replay-Truncated`。
- `internal/e2e/sse_streaming_test.go`：
  - `TestE2ESSEDispatchProgressAndThrottle`：SSE 事件驱动完成、`tool.*` 进度、
    `message.delta` 节流窗口与窗口后再次写入；
  - `TestE2ESSEReconnectUsesLastEventID`：断流后以最后事件 ID 重连，后续进度
    与终态正常收敛且不重复建 session/turn；
  - `TestE2ESSESilenceReconnectsWithoutFailing`：静默触发重连而非失败；
  - `TestE2ESSEFallbackPollingWhenUnsupported`：SSE 501 时自动降级轮询；
  - `TestE2ESSETruncatedReplayCatchesUpMessages`：超过 256 条保留窗口重连后
    触发 messages 补齐并正确完成；
  - `TestE2ESSEEnvelopeTurnFailure`：`{"type":...,"data":{...}}` 嵌套载荷的
    `turn.failed` 别名能正确映射 `error_code` 与非重试分类。

## 5. 测试稳定性修复

- `envOptions.waitTimeout` 可配置（默认 5s，env 上为 `env.waitTimeout`）；
- `TestE2EAutoMigrationIgnoresOldNodeRecovery` 的所有阶段等待改用
  `env.waitTimeout`（5s），不再使用容易在并发负载下假红的 2s 截止；
- `env.waitTask` 改为带截止轮询，超时失败时输出最后观察到的 task、
  `GetTask` 错误与 attempts 列表，避免只看 `condition not met` 掩盖真实原因；
- 未吞掉任何错误：条件不满足仍以 `t.Fatalf` 失败，只是截止更宽裕、诊断信息更完整；
- 顺带消除自动迁移退避与冷重试的时间边界竞争：`queueTick` 现在用同一个
  `tickNow` 调用 `autoMigrateTickAt` 与 `claimOne`，不会出现迁移检查时退避尚未
  到期、紧接的 claim 却因时间跨过截止而冷派发 attempt 的情况（SSE 让失联检测
  更快后该窗口更容易暴露）。

## 6. 未完成 / 后续

- `coord` 配置已由 W-20 暴露 `SSESilenceTimeout` / `FallbackPollInterval` /
  `ProgressThrottle`（`dispatcher.*`），并与 platoon endpoint/token 配置一起接线，
  见 [`20-runtime-config.md`](20-runtime-config.md)；
- `Reconcile` 的崩溃恢复路径仍按 reconcile tick 轮询 `GetTurn`，未为每个
  遗留 attempt 常驻 SSE 连接（避免协调者重启后连接数不可控）；
- 物理迁移、真机 Termux 回归仍按 README 所列后续工作项推进。
