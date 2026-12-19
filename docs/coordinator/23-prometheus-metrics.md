# W-23 Prometheus 指标语义与直方图规范化（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §12.2、§13.3。
> 状态：2026-12-19 实现；修正 W-17 指标 sink 中 gauge 与 histogram 混用、
> 直方图缺少 `+Inf` 桶、标签未转义以及缺少 `# TYPE` 声明的问题，保持既有指标
> 名称与调用方兼容。

## 1. 背景与问题

W-17 的 `obs.Metrics` 只有 `Inc`/`Observe`/`Since`：

- `fleet_tasks_inflight`、`fleet_queue_depth`、`fleet_node_healthy`、
  `fleet_node_running` 在文档中定义为 gauge，却通过 `Observe` 记录，渲染为
  `_bucket`/`_count`/`_sum` 直方图序列，Prometheus 侧无法当作 gauge 查询/告警；
- `fleet_dispatch_latency_seconds` 的有限桶已经是累计计数，但缺少必需的
  `le="+Inf"` 桶（应等于 `_count`），大于最大桶（10s）的观测只能从 `_count` 推断；
- 标签 key 使用 `k=v` 以逗号拼接，标签值包含逗号/等号时可能产生错误序列或碰撞，
  渲染标签值也未转义引号、反斜杠与换行；
- 输出缺少 `# TYPE <name> <counter|gauge|histogram>` 声明。

## 2. 实现

### 2.1 Metrics 接口

`internal/obs/obs.go` 增加 gauge 方法：

```go
type Metrics interface {
	Inc(name string, labels map[string]string)
	Gauge(name string, value float64, labels map[string]string)
	Observe(name string, value float64, labels map[string]string)
	Since(name string, start time.Time, labels map[string]string)
	Render(w io.Writer)
}
```

`noopMetrics` 同步实现 `Gauge`。调度器 queue tick 的 `fleet_queue_depth`/
`fleet_tasks_inflight` 与节点注册/状态迁移的 `fleet_node_healthy`/
`fleet_node_running` 改用 `Gauge`；dispatch 耗时继续用 `Since`/`Observe` 直方图。

### 2.2 Prometheus 文本格式

`internal/obs/prometheus.go`：

- 分为 `counters`、`gauges`、`hists` 三个存储；`Gauge` 对每个 `(name, labels)`
  覆盖保存最新值，渲染为单行 `<name>{labels} <value>`，不再产生 `_bucket` 等后缀；
- counter 沿用 `Inc` 累加并渲染为 `<name>{labels} <value>`；
- histogram 对每个观测累加 `count`/`sum`，有限桶按 `value <= le` 累计计数，并额外
  渲染 `le="+Inf"` 桶（值等于 `count`），随后输出 `_count` 与 `_sum`；
  `formatLE` 支持 `+Inf`/`-Inf`/`NaN` 与无多余小数点的桶边界；
- 每个指标名按字典序输出一条 `# TYPE <name> counter|gauge|histogram`，样本按
  标签 key 字典序稳定渲染；
- 内部标签 key 改为可逆的 JSON 编码（避免逗号/等号/引号值碰撞），渲染时排序并
  按 Prometheus 规则转义标签值中的 `\`、`"`、换行（`\\`、`\"`、`\n`）。

## 3. 指标类型对照

| 指标 | 输出类型 | 渲染形态 |
|---|---|---|
| `fleet_tasks_total{state=...}` | counter | `fleet_tasks_total{state="..."} N` |
| `fleet_retry_total{reason=...}` | counter | 单值计数 |
| `fleet_retry_promoted_total` | counter | 单值计数 |
| `fleet_dispatch_total` | counter | 单值计数 |
| `fleet_migration_total{mode,result}` | counter | 单值计数 |
| `fleet_tasks_inflight` | gauge | `fleet_tasks_inflight N` |
| `fleet_queue_depth` | gauge | `fleet_queue_depth N` |
| `fleet_node_healthy{node=...}` | gauge | 每节点 0/1 |
| `fleet_node_running{node=...}` | gauge | 节点活动 attempt 数（W-24 起为真实值） |
| `fleet_dispatch_latency_seconds` | histogram | 有限桶 + `le="+Inf"` + `_count` + `_sum` |

## 4. 测试

- `internal/obs/prometheus_test.go`：
  - `TestPrometheusRender`：counter/gauge/histogram 类型、`Gauge` 覆盖语义、
    gauge 无 histogram 后缀、`+Inf`/count/sum；
  - `TestPrometheusHistogramCumulativeBuckets`：0.003/0.02/0.2/7.5/20 五组观测的
    有限桶累计值（含超过最大桶仍计入 `+Inf`）、`+Inf == count`、sum、输出顺序；
  - `TestPrometheusLabelEscapingAndSeparation`：引号/逗号/等号/换行/反斜杠标签值
    转义，相似标签不碰撞；
  - `TestPrometheusConcurrency`：并发 `Inc`/`Gauge`/`Observe` 后计数正确。
- `internal/api/metrics_test.go`：`/v1/metrics` 渲染 gauge 单值、
  `le="+Inf"` 桶且 gauge 不出现 `_bucket`。
- 完整 `go build ./...` / `go vet ./...` / `go test -count=1 ./...` 覆盖调度器、
  注册表、API 与 e2e 调用方回归。

## 5. 兼容性与后续

- 指标名称和标签不变；修复后 gauge 直接暴露为 `<name>`，histogram 增加 `+Inf` 桶、
  `# TYPE` 行与规范化转义；
- `fleet_node_running` 的真实按节点统计已由 W-24 补齐，见
  [`24-node-running-metrics.md`](24-node-running-metrics.md)；
- 物理迁移（workspace/runtime session export/import）与真机 Termux 回归仍按
  README 所列后续工作项推进。
