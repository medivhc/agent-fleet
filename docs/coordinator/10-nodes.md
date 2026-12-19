# W-10 节点注册与心跳（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §3、§4.2、§4.5、§6、§12.6。
> 状态：2026-12-13 实现完成；任务调度于 W-15 接入（见 `docs/coordinator/15-e2e.md`）。

## 1. 已实现

| 能力 | 位置 |
|---|---|
| 节点持久化（upsert / get / list / health） | `internal/store/nodes.go` |
| 配置 → 静态发现 | `cmd/agent-fleet/main.go` `nodeSpecs` |
| Registry 状态机 | `internal/registry/registry.go` |
| 主动探测循环 | `internal/registry/prober.go` |
| agent-runtime `/healthz`、`/version` 客户端 | `internal/runtime/agentruntime/client.go` |
| 按节点构建 runtime 客户端 | `internal/runtime/agentruntime/factory.go` |
| 节点 API | `internal/api/server.go` |
| `doctor` 节点探测 | `cmd/agent-fleet/main.go` |

## 2. 启动顺序

1. 加载配置、创建数据目录并获取 `coordinator.lock`、打开 SQLite、执行迁移。
2. 把 `nodes[]` 转成 `discovery.Spec`，逐个 `Registry.Register`；首次注册为
   `pending`，重启保留已有状态。
3. 做一次探测 sweep（上限 5s），失败只记日志，不阻塞启动。
4. 启动 HTTP server、周期 prober（`heartbeat_interval`，单次探测上限 2s）与
   scheduler/reconciler 循环。
5. 退出时取消 prober、等待 scheduler worker，并释放文件锁/数据库。

## 3. 状态机

```text
pending ──probe ok──▶ healthy ──probe fail / TTL──▶ offline
   │                     │  ▲                         │
   │                     │  └──── probe ok ───────────┘
   │                     └── failure≥5 ──▶ quarantined
   └── auth failure ─────────────────────▶ quarantined
draining ──probe ok/fail──▶ draining（需人工 resume）
quarantined ──probe ok──▶ quarantined（需人工 resume）
```

- 成功探测：`failure_count=0`，推进 `last_heartbeat`，按 EWMA
  `latency = 0.8*latency + 0.2*sample` 更新延迟。
- 失败探测：`failure_count+1`；达到 5 次或认证失败 → `quarantined`；
  距最后一次成功心跳超过 `node_ttl`（默认 35s）→ `offline`。
- 隔离退避：`30s → 60s → … → 5m`，写入 `nodes.cooldown_until`，prober 在
  `cooldown_until` 之前跳过该节点。
- 运维状态优先：`draining`、`quarantined` 不会被成功探测自动清除。

## 4. HTTP API

| 方法 | 路径 | 行为 |
|---|---|---|
| GET | `/v1/nodes` | `{"nodes":[...]}`；不返回 token |
| POST | `/v1/nodes/{id}/drain` | `202`，置 `draining` |
| POST | `/v1/nodes/{id}/resume` | `202`，置 `pending`，清失败计数与退避 |

错误体与设计 §12.1 一致；节点不存在返回 `404 node_not_found`。

## 5. 测试

- `internal/store/nodes_test.go`：upsert 保留运行时状态、时间/JSON 往返、
  health 更新、`ErrNotFound`。
- `internal/registry/registry_test.go`：pending→healthy、EWMA、TTL→offline、
  连续失败→quarantined、退避翻倍、drain/resume、隔离粘性。
- `internal/registry/prober_test.go`：健康/故障节点探测、TTL 后 offline、
  401 直接隔离。
- `internal/runtime/agentruntime/client_test.go`：health/version、Bearer 头、
  错误信封映射。
- `internal/api/nodes_test.go`：节点列表、drain/resume、404、无 Registry 503。

## 6. 未覆盖（后续工作项）

- 任务/attempt 存储与调度已由 W-11/W-15 补齐（`internal/scheduler`）。
- 真实 HTTP 派发/对账与结果汇聚已由 W-12/W-15 补齐；dispatcher 当前轮询对账，
  runtime SSE 流式订阅（`Events` 客户端已实现）待接入。
- 协调者进程锁已由 W-15 补齐（`internal/coordlock`）；`coordinator_lease` 与
  HTTP API 鉴权已在 W-16 接入（见 `docs/coordinator/16-security-audit.md`）。
- 动态注册（V2）与 nexus 发现实现（V2）。

## 7. W-26 补记：派发失败熔断

- `nodes.dispatch_failures` 独立持久化连续派发基础设施失败，避免健康探测刷新
  清空熔断历史；连续 3 次基础设施失败（连接/5xx/超时等）转 `degraded`，5 次或
  `node_auth` 转 `quarantined` 并设置指数退避冷却；业务/provider 失败不计入。
- 派发成功清零计数并把 `degraded` 恢复为 `healthy`，但不自动解除 `quarantined`；
  人工 resume（`pending`）清零失败计数与冷却，下一次健康探测恢复。
- 调度器派发与对账终态上报接入 `registry.DispatchRecorder`；实现与测试见
  [`26-node-circuit-breaker.md`](26-node-circuit-breaker.md)。
