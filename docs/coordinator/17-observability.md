# W-17 可观测性与健康检查（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §12.2、§13.1、§13.3。
> 状态：2026-12-19 实现；补齐 Prometheus 文本指标、`/v1/healthz` 就绪状态与
> `/v1/metrics` 端点。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| Prometheus 文本 sink（counter/gauge/histogram 渲染） | `internal/obs/prometheus.go` |
| `/v1/metrics` 端点 | `internal/api/metrics.go`、`internal/api/server.go` |
| `/v1/healthz` starting/ready/draining + 节点/队列摘要 | `internal/api/health.go` |
| 调度器/结果服务/节点注册/迁移指标接线 | `internal/scheduler/scheduler.go`、`internal/results/service.go`、`internal/registry/registry.go`、`internal/api/handoff.go` |

## 2. 指标

| 指标 | 类型 | 说明 |
|---|---|---|
| `fleet_tasks_total{state=...}` | counter | 任务终态计数（succeeded/failed/cancelled） |
| `fleet_tasks_inflight` | gauge | 当前 in-flight attempt 数（`Metrics.Gauge`） |
| `fleet_queue_depth` | gauge | 当前 queued 任务数（`Metrics.Gauge`） |
| `fleet_node_healthy{node=...}` | gauge | 节点健康状态（1=healthy/degraded，0=其他） |
| `fleet_node_running{node=...}` | gauge | 节点活动 attempt 数（`dispatching`+`running`） |
| `fleet_dispatch_latency_seconds` | histogram | 单次 dispatch 耗时（累计有限桶 + `+Inf` + sum/count） |
| `fleet_retry_total{reason=...}` | counter | 手动/调度重试计数 |
| `fleet_retry_promoted_total` | counter | 退避到期晋升计数 |
| `fleet_dispatch_total` | counter | 已启动 dispatch 计数 |
| `fleet_migration_total{mode,result}` | counter | 迁移计数（人工 handoff 与 W-18 自动迁移的成功/失败） |

## 3. 健康检查

- `/v1/healthz`：
  - starting/draining → `503`，body `{"status":"starting|draining",...}`；
  - ready → `200 {"status":"ok",...}`，附带 `nodes` 状态计数与 `queue.queued`。
- `coord` 启动时先设 `HealthStarting`，初始探测完成、HTTP 服务启动前设 `HealthReady`；
  收到退出信号后设 `HealthDraining` 并进入优雅关闭。

## 4. 测试

- `internal/obs/prometheus_test.go`：counter/gauge/histogram 渲染、累计桶与
  `+Inf`、标签转义/分离、并发安全。
- `internal/api/metrics_test.go`：`/v1/metrics` 渲染（含 gauge 与 histogram）、
  未配置 503、healthz 状态码。

W-23 已把 gauge 从 `Observe` 拆分为独立 `Metrics.Gauge`，并为直方图补齐
`le="+Inf"` 桶、`# TYPE` 声明和标签转义，详见
[`23-prometheus-metrics.md`](23-prometheus-metrics.md)。

W-24 已把 `fleet_node_running` 改为按持久化 `task_attempts` 真实统计，并让
`/v1/nodes` 与路由快照返回真实 `running/queued/load`，详见
[`24-node-running-metrics.md`](24-node-running-metrics.md)。

迁移运维可见性（`GET /v1/tasks/{id}/migrations`、自动迁移事件/审计/指标）见
[`18-auto-migration.md`](18-auto-migration.md)。
