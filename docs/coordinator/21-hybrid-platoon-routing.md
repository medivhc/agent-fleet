# W-21 混合执行器与 platoon 虚拟节点（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §3.1、§4.2、§12.8。
> 状态：2026-12-19 实现；在 W-20 配置接线之上补齐 platoon 虚拟节点，并支持
> 同一协调者按任务能力在 agent-runtime 与 platoon 两个执行面之间动态路由。

## 1. 背景

W-20 的 `dispatcher.mode=platoon` 是全局单执行器模式：所有任务都提交给 platoon，
节点列表只作为逻辑路由/租约目标。协调者尚不能在保留 agent-runtime 节点的同时，
按任务把部分工作路由到 platoon 验收链。W-21 新增 `dispatcher.mode=hybrid`：

- 配置的 `nodes` 继续由协调者主动探测并按 `HTTPDispatcher` 派发到 agent-runtime；
- 额外的 **虚拟 platoon 节点**（`platoon.node`）注册进同一节点表与路由快照，
  参与能力过滤、容量、权重和确定性打分；
- 任务路由到虚拟节点时由 `platoon.Dispatcher` 提交/轮询/落库；
- 调度器对账与取消按 attempt 记录的 `node_id` 选择对应执行器，协调者重启后
  仍能把 platoon attempt 收敛到正确后端。

## 2. 配置

`config.example.json` 与 `config.Default()` 新增 `platoon.node` 块，默认值：

```json
{
  "dispatcher": { "mode": "hybrid" },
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
    },
    "node": {
      "id": "platoon",
      "capabilities": { "executor": "platoon" },
      "labels": { "executor": "platoon" },
      "max_concurrent": 4,
      "weight": 1.0
    }
  },
  "nodes": [
    {
      "id": "node-a",
      "endpoint": "http://node-a.internal:7419",
      "max_concurrent": 4,
      "weight": 1.0,
      "capabilities": { "executor": "agent-runtime", "os": "linux" }
    }
  ]
}
```

规则：

- `dispatcher.mode` 支持 `agent-runtime`（默认）、`platoon`（W-20 全局模式，
  保持兼容）与 `hybrid`；
- `hybrid` 与 `platoon` 一样要求 `platoon.endpoint` 为带 host 的 `http(s)` URL；
- `platoon.node.id` 默认 `platoon`，不得为空且不能与 `nodes[].id` 冲突；
- `platoon.node.max_concurrent > 0`、`platoon.node.weight > 0`；缺省能力/标签为
  `executor=platoon`，配置中给出 `capabilities`/`labels` 时在默认 map 上合并并覆盖
  同名键；
- 任务通过 `capabilities.required` 选择执行面，例如
  `{"executor":"platoon"}` 只匹配虚拟节点，
  `{"executor":"agent-runtime"}` 只匹配声明了该能力的 runtime 节点；
  不声明 `executor` 约束时两类节点同时参与加权路由。

## 3. 虚拟节点与探针

- 虚拟节点以 `domain.PlatoonVirtualEndpoint`（`platoon://virtual`）注册；
- `registry.Register` 对虚拟节点直接记为 `healthy`，不经过 pending/探测握手；
- `Prober.ProbeOnce` 跳过虚拟节点，不会因为其没有 HTTP endpoint 而将其标记
  offline/quarantined；
- `/v1/nodes` 与 `/v1/healthz` 的节点快照中可见虚拟节点及其能力/标签/容量；
- 自动逻辑迁移不会把虚拟 platoon 节点作为迁移目标（platoon 没有 agent-runtime
  会话可导出），也不会在虚拟节点失败时尝试向 agent-runtime handoff；platoon
  task 的重试仍走正常重新派发。

## 4. 执行器选择

`internal/scheduler/multi_dispatcher.go` 新增 `NodeDispatcher`：

| 调用 | 选择依据 |
|---|---|
| `Dispatch(t, n, a)` | `n.ID`（路由选中的节点） |
| `Reconcile(t, a)` | `a.NodeID`（attempt 落库的节点） |
| `Cancel(a)` | `a.NodeID` |

`hybrid` 模式下 `buildDispatcher` 返回：

```text
NodeDispatcher{
  default: HTTPDispatcher
  byNode: {
    <platoon.node.id>: platoon.Dispatcher
  }
}
```

因此普通节点继续使用既有 SSE/SSE 对账/超时/取消链路；虚拟节点使用
`platoon.Dispatcher` 的提交/轮询退避/终态上报/`cancel_unsupported`/超时/崩溃对账
语义。`dispatcher.mode=platoon` 仍返回单个 `*platoon.Dispatcher`，保持 W-20 行为。

## 5. 可观测性

- `doctor` 在 `platoon`/`hybrid` 模式输出 platoon endpoint/default_to/token 配置，
  `hybrid` 额外输出虚拟节点 id、并发、权重、能力与标签；并检查 token 文件存在性；
- 虚拟节点注册/健康事件沿用节点表与审计记录；
- 任务事件、attempt 的 `node_id` 与 platoon task id（`runtime_session_id`）沿用
  W-14/W-20 语义，不新增字段。

## 6. 测试

- `internal/config/config_test.go`：默认虚拟节点、`hybrid` 配置加载、endpoint
  必需、节点 id 冲突与容量/权重校验。
- `internal/registry/registry_test.go`：虚拟节点注册即 healthy、探针跳过且长时间
  不老化。
- `internal/scheduler/multi_dispatcher_test.go`：按节点路由 Dispatch/Reconcile/Cancel、
  默认回退、缺失配置错误与 nil 接收者保护。
- `cmd/agent-fleet/main_test.go`：`hybrid` 构建 `NodeDispatcher` 并映射虚拟节点；
  `nodeSpecs` 仅在 hybrid 模式追加虚拟节点。
- `internal/e2e/hybrid_test.go`：同时启动 fake agent-runtime 与 fake platoon，
  能力路由分别落到 `node-a` 与虚拟 `platoon` 节点，校验结果/usage/attempt 归属、
  platoon 请求内容与 agent-runtime 未被误用。

## 7. 未完成 / 后续

- 物理迁移（workspace/runtime session export/import）仍为 V2；
- 真机 Termux 回归仍需 Android 设备或 self-hosted runner；
- 多 platoon 上游/多租户路由已由 W-22 补齐（`platoon.upstreams[]`），见
  [`22-multi-platoon-upstreams.md`](22-multi-platoon-upstreams.md)；
- Prometheus gauge/histogram 语义已由 W-23 规范化（gauge 单值、histogram 累计桶 +
  `+Inf` + `# TYPE` + 标签转义），见
  [`23-prometheus-metrics.md`](23-prometheus-metrics.md)。
