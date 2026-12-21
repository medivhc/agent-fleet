# W-36 任务级 usage 汇总口径与 API 读面（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §9.3、§12.2、§12.4。
> 状态：2026-12-21 实现。编号接续 main 最大编号 `36-audit-startup-verification.md`；
> 补齐“usage 已落库但 API 不返回、失败/重试路径下 `usage_winning` 与
> `result.usage` 不一致”的读面与汇口径缺口。

## 1. 背景：字段已持久化，但读面与口径不一致

DESIGN §9.3 明确要求：

- `winning_attempt` = 最后一个 `succeeded` attempt；没有 succeeded 则取最后一个
  attempt；
- `TaskResult.Usage` = winning attempt 的 usage；
- `Task` 另存 `usage_total`（所有 attempt 之和，计费口径）与 `usage_winning`
  （winning attempt，结果口径），“API 返回两者，避免财务/展示混淆”。

但 W-12 之后的状态是：

1. `tasks.usage_total_json` / `usage_winning_json` 已有列与 store 读写，e2e 也直接
   断言过 `domain.Task` 上的值，但 `internal/api/tasks.go` 的 `taskView` 从未包含
   这两个字段。调用方只能看到单个 attempt 的 usage 与 `result.usage`，无法通过
   `GET /v1/tasks/{id}`、`GET /v1/tasks` 或 `POST .../result` 的 `task` 快照读到
   任务级总额与 winning 口径。
2. `results.usageTotals` 只在 `AttemptSucceeded` 时填 `winning`，而
   `aggregate.Aggregate` 在没有 succeeded attempt 时会把最后一个 attempt 作为
   winning。因此失败任务的 `result.usage` 是最后一次 attempt 的 usage，
   `task.UsageWinning` 却保持零值；不一致。
3. `finalizeFailed` / `finalizeAwaiting` / `scheduleRetry` 只写入 `UsageTotal`，
   没有写 `UsageWinning`，即使之后的任务快照暴露该字段也会是陈旧/零值。

W-36 不新增表或迁移，只修正汇总语义并把既有字段接入读面。

## 2. 实现

### 2.1 winning 口径与 `Aggregate` 对齐

`internal/results/service.go` 的 `usageTotals` 改为一次扫描同时计算：

- `UsageTotal`：所有 attempt 的 `prompt_tokens`/`completion_tokens`/`total_tokens`/
  `cost_usd` 逐项求和（含失败、取消、lost attempts）；
- `UsageWinning`：按 attempt 序号选择最后成功者；若没有任何成功 attempt，则选择
  序号最大的 attempt；无 attempt 时为零值。与
  `aggregate.Aggregate`（last succeeded, else last）完全一致。

四个状态写入点统一赋值 `UsageTotal` 与 `UsageWinning`：

| 路径 | 任务状态 | `usage_total` | `usage_winning` |
|---|---|---|---|
| `finalizeSuccess` | `succeeded` | 全部 attempt 之和 | 最后 succeeded attempt |
| `finalizeFailed` | `failed` | 全部 attempt 之和 | 最后 succeeded，否则最后一个 attempt |
| `finalizeAwaiting` | `awaiting_human` | 全部 attempt 之和 | 同上 |
| `scheduleRetry` | `retry_wait`（等待重试） | 当前全部 attempt 之和 | 同上（便于重试窗口读取） |

因此终态任务满足 `task.usage_winning == task.result.usage`，且
`task.usage_total` 在手动 retry 保留历史 attempt 时仍累计全部 attempt。

### 2.2 `taskView` 暴露 `usage_total` / `usage_winning`

`internal/api/tasks.go` 的 `taskView` 新增：

```json
{
  "usage_total":   {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cost_usd": 0},
  "usage_winning": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cost_usd": 0}
}
```

- 两个键始终存在（新建任务为全零对象，不使用 `omitempty`），客户端可稳定读取；
- 经 `newTaskView` 自动覆盖 `GET /v1/tasks/{id}`、`GET /v1/tasks`、
  `POST /v1/tasks/{id}/attempts/{attempt_id}/result` 响应中的 `task` 快照；
- 与既有 `result.usage`（winning attempt）及 `attempts[].usage`（单个 attempt）
  并存，分别对应结果口径、计费口径与明细口径；不改变任何已有字段含义。

### 2.3 不改变的部分

- 不新增 HTTP 路由、查询参数、错误码、SQLite 迁移或配置项；`schema_version`
  仍为 8。
- `result.usage` 仍由 `aggregate.Aggregate` 取 winning attempt，语义不变。
- 父子任务的 `usage` 仍只统计各自 attempt（§9.5）；platoon 精简视图仍只返回
  task/result/error，不暴露 `usage_total` 等内部计费明细。
- 历史数据库不需要回填：所有新终态/重试任务由 `results` 路径写入一致值；旧任务
  在 API 中按已持久化列原样返回（可能为零值，不猜测历史 attempt 汇总）。

## 3. 测试

- `internal/results/service_test.go`
  - `TestReportFailureSchedulesRetryOnce`：首次可重试失败进入 `retry_wait` 后
    `usage_total` 与 `usage_winning` 均为该 attempt 的 usage。
  - `TestTaskUsageTotalsAndWinningAcrossAttempts`：
    - 失败（usage 5 tokens）→ 重试 → 成功（usage 10 tokens）：终态
      `usage_total=15`、`usage_winning=10`、`result.usage=10`；
    - 两次可重试失败耗尽 attempt 预算：终态 `failed`、
      `usage_total=15`、`usage_winning=最后 attempt 的 10`、`result.usage=10`；
    - `on_exhausted=human` 的可重试失败进入 `awaiting_human`：
      `usage_total=usage_winning=result.usage=该 attempt usage`。
- `internal/api/tasks_test.go`
  - `TestReportAttemptResult`：成功结果回报响应中的 `task`、任务详情与任务列表
    都返回 `usage_total`/`usage_winning`（12 tokens）。
  - `TestTaskViewsExposeUsageTotals`：新建任务详情仍输出两个全零 usage 对象（键
    始终存在）；写入不同 total/winning 后详情与列表返回相同值。
- 既有 `internal/e2e` 中对 `domain.Task.UsageTotal/UsageWinning` 的断言、
  `internal/aggregate`、`internal/contract` 与 artifacts/result 测试保持不变。

## 4. 兼容性与边界

- 任务 JSON 只新增两个字段，已有字段、状态码、错误信封与分页结构不变；旧客户端
  忽略未知字段即可。
- 失败/等待人工/重试窗口任务的 `usage_winning` 从零值变为与 `result.usage` 一致
  的非零值（有 usage 时），属于对 §9.3 既定口径的修正。
- `usage_total` 为纯算术累加，不做币种/精度舍入；`cost_usd` 沿用 runtime 上报的
  浮点值求和（与既有 `usageTotals` 相同）。
- 仅覆盖 fleet 侧持久化 usage；不调用 agent-runtime 补拉或重新计费。
