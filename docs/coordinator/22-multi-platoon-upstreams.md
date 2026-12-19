# W-22 多 platoon 上游路由（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §3.1、§4.2、§12.8。
> 状态：2026-12-19 实现；在 W-21 混合执行器与虚拟 platoon 节点之上，支持同一
> 协调者配置多个 platoon 上游，并让每个上游作为独立虚拟节点参与能力/负载路由。

## 1. 背景

W-21 的 `dispatcher.mode=hybrid` 只从顶层 `platoon` 配置合成一个虚拟节点
（`platoon.node`）。当任务需要按验收池、团队或环境拆分到多个 platoon 时，单个
上游无法同时满足路由隔离与独立凭据/超时/轮询策略。W-22 新增
`platoon.upstreams[]`：

- 每个 upstream 拥有独立的 `endpoint`、`token_file`、`default_to`、
  `http_timeout`、`poll` 与虚拟节点 `node` 配置；
- 每个 upstream 的虚拟节点仍以 `platoon://virtual` 注册，参与能力/容量/权重/
  确定性打分路由，注册即 `healthy` 且被探针跳过；
- `scheduler.NodeDispatcher` 为每个虚拟节点映射一个独立的 `platoon.Dispatcher`
  （独立 HTTP 客户端/适配器/轮询退避），按路由节点或 attempt 的 `node_id` 选择；
- 未配置 `upstreams`（或为空）时完全保持 W-21 的单虚拟节点行为。

## 2. 配置

`config.example.json` 保留顶层 `platoon.node`（单上游兼容）并新增空的
`"upstreams": []`。多上游示例：

```json
{
  "dispatcher": { "mode": "hybrid" },
  "platoon": {
    "endpoint": "http://platoon-default.internal:7430",
    "token_file": "~/.agent-fleet/tokens/platoon.token",
    "default_to": "agent-default",
    "http_timeout": "10s",
    "poll": {
      "initial_delay": "250ms",
      "max_delay": "5s",
      "multiplier": 2,
      "jitter": 0.2
    },
    "upstreams": [
      {
        "endpoint": "http://platoon-a.internal:7430",
        "token_file": "~/.agent-fleet/tokens/platoon-a.token",
        "default_to": "agent-alpha",
        "http_timeout": "4s",
        "poll": {
          "initial_delay": "50ms",
          "max_delay": "2s",
          "multiplier": 3,
          "jitter": 0.1
        },
        "node": {
          "id": "platoon-a",
          "capabilities": { "executor": "platoon", "pool": "alpha" },
          "labels": { "pool": "alpha" },
          "max_concurrent": 4,
          "weight": 1.0
        }
      },
      {
        "endpoint": "http://platoon-b.internal:7430",
        "token_file": "~/.agent-fleet/tokens/platoon-b.token",
        "default_to": "agent-beta",
        "node": {
          "id": "platoon-b",
          "capabilities": { "executor": "platoon", "pool": "beta" },
          "labels": { "pool": "beta" },
          "max_concurrent": 2,
          "weight": 1.5
        }
      }
    ]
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

- `platoon.upstreams` 仅允许与 `dispatcher.mode=hybrid` 一起使用；在
  `agent-runtime` 或 `platoon` 模式下出现会校验失败；
- `upstreams` 为空/省略时，由顶层 `platoon.node` 与顶层 endpoint/token/
  `default_to`/timeout/poll 合成一个上游（W-21 兼容）；
- `upstreams` 非空时，顶层 `platoon.node` 不再注册；每个 upstream 的
  `node.id` 必须显式非空且在所有 upstream 与静态 `nodes[].id` 中唯一；
- 每个 upstream 的 `node` 省略字段沿用 W-21 默认值（`capabilities`/`labels`
  默认 `executor=platoon`，给出时在默认 map 上合并并覆盖同名键；
  `max_concurrent` 默认 4、`weight` 默认 1，且均须 > 0）；
- upstream 未填 `endpoint` 时继承顶层 `platoon.endpoint`；最终 endpoint 必须是带
  host 的 `http(s)` URL。使用 `upstreams` 时顶层 endpoint 可以为空，只要每个
  upstream 都提供自己的 endpoint；
- 未填 `token_file`/`default_to`/`http_timeout` 时继承顶层值；未填 `poll` 时继承
  顶层 `poll`。显式给出的 `http_timeout`/`poll` 不再回退顶层，必须满足原有校验
  （timeout > 0、initial/max/multiplier/jitter 约束）；`~` 路径在启动时展开；
- 任务通过 `capabilities.required` 选择上游池，例如
  `{"executor":"platoon","pool":"alpha"}` 只匹配 `platoon-a`，
  `{"executor":"platoon"}` 可匹配全部虚拟节点并按权重/负载打分，
  `{"executor":"agent-runtime"}` 仍匹配 agent-runtime 节点；
- token 只从文件读入内存，不写 DB/日志/API。

## 3. 实现

- `config.Config.EffectivePlatoonUpstreams()` 在读取时完成字段继承并返回生效的
  上游列表；`Config.Validate` 校验 upstream 数量模式、node id 唯一性/冲突、
  endpoint、timeout、poll 与容量/权重；
- `nodeSpecs` 在 hybrid 模式下为每个生效 upstream 追加一个虚拟节点 spec
  （`platoon://virtual`），真实 runtime 节点保持不变；registry/prober/自动逻辑
  迁移对虚拟节点的既有行为自动适用于全部上游节点；
- `buildDispatcher` 在 hybrid 模式下构造默认 `HTTPDispatcher` 与
  `map[domain.NodeID]scheduler.Dispatcher`，为每个 upstream 创建带独立
  endpoint/token/timeout/default_to/poll 的 `platoon.Dispatcher`，注入
  `scheduler.NodeDispatcher`；
- `Dispatch` 按路由选中的 `node.ID`、`Reconcile`/`Cancel` 按 attempt 记录的
  `NodeID` 命中对应上游 dispatcher；重启对账与取消不会串到其他上游，普通
  runtime 节点继续落到默认 `HTTPDispatcher`；
- 重复的 upstream node id 在配置校验与 `buildDispatcher` 中都会被拒绝。

## 4. 可观测性

- `doctor` 在 hybrid 模式输出 `platoon` 顶层摘要；单上游时继续输出
  `platoon.node: ...`，多上游时逐个输出：

  ```text
  platoon.upstream[0]: id=platoon-a endpoint=http://platoon-a.internal:7430 default_to=agent-alpha token=true max_concurrent=4 weight=1.00 capabilities=map[executor:platoon pool:alpha] labels=map[pool:alpha]
  ```

  并逐个检查生效 upstream 的 `token_file` 是否存在，缺失时计入 `doctor` 失败；
- `/v1/nodes`、`/v1/healthz` 中每个 upstream 节点各自展示能力/标签/容量/权重；
- attempt 的 `node_id` 与 `runtime_session_id`（platoon task id）沿用既有语义，
  通过 `node_id` 即可判断结果来自哪个上游。

## 5. 测试

- `internal/config/config_test.go`：多 upstream 加载、传输字段继承/显式 poll
  覆盖、`~` token 路径展开、仅 upstream 提供 endpoint、重复 node id/静态节点
  冲突/非 hybrid 模式/非法 endpoint/timeout/poll/容量/权重校验；
- `cmd/agent-fleet/main_test.go`：hybrid 多 upstream 构造 `NodeDispatcher` 并映射
  全部虚拟节点、`nodeSpecs` 为每个 upstream 生成虚拟 spec、重复 id 报错；
- `internal/e2e/hybrid_upstreams_test.go`：同时启动 fake agent-runtime 与两个 fake
  platoon 服务，按 `pool=alpha`/`pool=beta` 能力分别路由到两个虚拟节点，校验
  请求只到达对应上游（含各自 `default_to`）、结果/usage/attempt 归属正确、节点
  快照全部 healthy；
- 既有 W-21 单上游 e2e/单元测试保持通过。

## 6. 未完成 / 后续

- 物理迁移（workspace/runtime session export/import）仍为 V2；
- 真机 Termux 回归仍需 Android 设备或 self-hosted runner；
- Prometheus gauge/histogram 语义已由 W-23 规范化（gauge 单值、histogram 累计桶 +
  `+Inf` + `# TYPE` + 标签转义），见
  [`23-prometheus-metrics.md`](23-prometheus-metrics.md)。
