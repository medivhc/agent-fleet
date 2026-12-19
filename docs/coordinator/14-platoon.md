# W-14 与 platoon 互通（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §12.8（并遵循 §8.6 错误分类、§9.4 退避、§9.2 artifacts）。
> 状态：2026-12-19 实现；platoon 作为执行器（fleet 提交/轮询/取消映射）与 fleet
> 作为 platoon 执行器（`source=platoon` + 精简轮询视图）双向就位。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| platoon 状态映射（accepted/running/delivered/succeeded/failed/cancelled） | `internal/domain/platoon.go` |
| platoon HTTP 客户端（submit/get/cancel、错误分类、大小上限） | `internal/runtime/platoon/client.go` |
| 适配器（状态应用、轮询退避、cancel_unsupported 等待终态） | `internal/runtime/platoon/adapter.go` |
| fleet → platoon 精简快照投影（仅 id/status/result/error） | `internal/runtime/platoon/facade.go` |
| platoon 来源任务 `source=platoon`、`to` 落 metadata | `internal/api/tasks.go` |
| platoon 面向的精简任务视图 | `internal/api/platoon.go`、`GET /v1/tasks/{id}/platoon` |
| 单元/集成/双向回环测试 | `internal/domain`、`internal/runtime/platoon`、`internal/api` |

## 2. platoon 作为 fleet 的执行器

### 2.1 HTTP 约定

`platoon.Client`（`New(Options{BaseURL, Token, HTTPClient})`）：

- `POST /tasks`，请求 `{"goal","acceptance","to"}`，期望 `202` + task snapshot；
- `GET /tasks/{id}`，轮询状态；
- `POST /tasks/{id}/cancel`，尽力取消（platoon 无该端点时返回 405/501 或错误码
  `cancel_unsupported` / `not_implemented` / `method_not_allowed`）；
- 认证使用 `Authorization: Bearer <token>`（token 仅在内存中，不落盘、不打印）；
- 请求体上限 1 MiB，响应体上限 4 MiB；响应可为顶层 snapshot 或 `{"task": ...}`；
- 非 2xx 解码错误 envelope `{"error":{"code","message","retryable"}}` 为 `*HTTPError`，
  是否重试由调用方通过 `IsRetryable` 决定；连接/传输错误、HTTP
  408/429/5xx、或 envelope `retryable=true` 视为可重试；本地解码/映射错误、
  4xx（除 408/429）与 context 取消不可重试。

### 2.2 状态映射

| platoon status | fleet attempt | fleet task | terminal | 说明 |
|---|---|---|---|---|
| `accepted` | `dispatching` | `queued` | 否 | 已受理，尚未执行 |
| `running` | `running` | `running` | 否 | 设置 attempt `started_at` |
| `delivered` | `running` | `running` | **否** | 交付物已产出，验收链（pm/qa accept/reject）仍在 platoon 内进行 |
| `succeeded` | `succeeded` | `succeeded` | 是 | 验收链通过；fleet 不重复验收 |
| `failed` | `failed` | `failed` | 是 | 映射 `error.code/message/retryable`（缺省 `platoon_failed`） |
| `cancelled` | `cancelled` | `cancelled` | 是 | 缺省错误码 `platoon_cancelled` |

未知状态直接报错，不猜测终态；`accepted` 的 stale 快照不会把已 `running` 的
attempt 回退到 `dispatching`。终态快照填充 `Result`（`status/summary/output/
usage/finished_at`）与 `Error`；artifacts 仅保留 `http://`、`https://`、`file://`
URI 并标记 `metadata.unverified=true`（§9.2）。

### 2.3 轮询与退避

platoon 无回调，fleet 使用 `Adapter.Wait` 轮询 `GET /tasks/{id}`：

- 指数退避：`initial=250ms`、`max=5s`、`multiplier=2`、`jitter=0.2`（可注入
  `PollOptions.Sleep/Rand` 做确定性测试），遇到可重试错误继续轮询同一任务；
- 不可重试错误（400/401/403/404、状态映射失败等）立即停止；
- `delivered` 不终止轮询，直到 platoon 给出 `succeeded/failed/cancelled`；
- `MaxPolls` 可限制轮询预算，context 取消立即退出；
- `Adapter.Dispatch` 提交后把 platoon task id 存入 `Attempt.RuntimeSessionID`；
  已有该引用的 attempt 再次派发走 `Reconcile`/`GET`，不会重复 `POST /tasks`。

### 2.4 取消与超时

- `Adapter.CancelTask`/`CancelAndWait`：调用 `POST /tasks/{id}/cancel`；
- 若 platoon 不支持取消：返回 `Unsupported=true`、`Marker="cancel_unsupported"`
  且 error 为 nil，由调用方在 attempt/事件上记录该标记；`CancelAndWait`
  随后继续轮询直到终态（`Adapter.Cancel` 则返回包装 `ErrCancelUnsupported` 的错误）；
- 若取消成功并直接返回终态快照，不再额外轮询。

## 3. fleet 作为 platoon 的执行器

### 3.1 创建任务

`POST /v1/tasks` 在 `X-Fleet-Issuer: platoon` 时：

- 任务 `issuer=platoon`、`source=platoon`（普通 API 流量仍 `source=api`）；
- 请求体可带 `to`（≤1024 字节，否则 `400 invalid_request`），保存到
  `metadata.platoon_to` 并作为 `Attempt.RuntimeSessionID` 的提交目标 hint 复用；
- 其余幂等/父任务/能力/优先级/元数据语义与 W-11 相同。

### 3.2 精简轮询视图

platoon 侧轮询 fleet 的 task state/result/error 时，不暴露 attempt、节点、
lease、session/turn 等内部控制面细节：

- `GET /v1/tasks/{id}/platoon`：始终返回精简快照；
- `GET /v1/tasks/{id}` 携带 `X-Fleet-Issuer: platoon` 或 `?view=platoon` 时同样返回精简快照；
- 其余请求仍返回原有 `{task, attempts}` 运维详情，保持兼容。

精简快照 JSON 只包含：

```json
{
  "id": "tsk_...",
  "status": "accepted|running|succeeded|failed|cancelled",
  "updated_at": "...",
  "result": {"status": "succeeded", "summary": "...", "output": {}, "artifacts": [], "usage": {}, "finished_at": "..."},
  "error": {"code": "...", "message": "...", "retryable": false}
}
```

fleet 内部任务状态到 platoon 状态的投影：

| fleet task state | platoon status |
|---|---|
| `queued/scheduled/dispatching/retry_wait` | `accepted` |
| `running/aggregating` | `running` |
| `succeeded` | `succeeded` |
| `failed/awaiting_human` | `failed`（`awaiting_human` 缺省 `error.code=awaiting_human`） |
| `cancelled` | `cancelled` |

任务不存在返回 `404 task_not_found`；未配置持久化返回 `503 task_service_unavailable`。

## 4. 测试

- `internal/domain/platoon_test.go`：platoon/fleet 双向状态映射、`delivered`
  非终态、未知状态拒绝。
- `internal/runtime/platoon/client_test.go`：submit/get/cancel、Bearer 认证、
  错误 envelope、`cancel_unsupported` 判定、输入校验与请求不发散。
- `internal/runtime/platoon/adapter_test.go`：提交目标解析、轮询退避序列
  （10/20/40ms）、瞬态错误重试、400 立即停止、`delivered` 等待、失败/取消
  结果与错误映射、取消不可用后等待终态、幂等派发、参数校验。
- `internal/runtime/platoon/facade_test.go`：精简快照不泄漏 attempt/node/
  session/metadata 等字段，状态投影与缺省错误。
- `internal/api/platoon_test.go`：`source=platoon`、`to` 持久化、幂等冲突、
  三个精简视图入口、失败/人工等待/取消结果、503/404。
- `internal/runtime/platoon/roundtrip_test.go`：fleet→platoon→fleet 全链路，
  platoon 轮询 fleet 精简视图并映射结果，以及 `cancel_unsupported`。

## 5. 未完成 / 后续

- **调度器通用链路**：W-15 已实现 `scheduler` 的 claim/dispatch/reconcile 循环与
  agent-runtime 派发器；W-20 以 `platoon.Dispatcher` 将 `Adapter` 接入调度器
  Dispatcher 接口（状态落库、终态上报、取消与崩溃对账），见
  [`20-runtime-config.md`](20-runtime-config.md)。
- **配置项**：已由 W-20 补齐（`platoon.endpoint/token_file/default_to/http_timeout/poll`
  与 `dispatcher.mode=platoon`，`coord` 装配 `platoon.Dispatcher`），见
  [`20-runtime-config.md`](20-runtime-config.md)。
- **webhook/回调**：按 MVP 范围不做，platoon 侧仍轮询 fleet 精简视图。
