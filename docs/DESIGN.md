# agent-fleet 总体设计（W-01 定稿草案）

> 状态：2026-12-12 W-01 设计评审产出，作为 W-02 骨架与 W-10～W-15 的实现依据。
> 对应 issue：<https://github.com/medivhc/agent-fleet/issues/1>
>
> 本文是**实现设计**，不是对外契约。对外行为以 issue、本文件的接口/HTTP 章节和后续 e2e 为准。
> 实现若偏离本文，必须在同一个 PR 里说明理由并更新本文。总览见
> [`docs/coordinator/00-overview.md`](coordinator/00-overview.md)。

---

## 0. 结论摘要

1. **agent-fleet 是控制面，不是执行面。** MVP 只有**一个协调者进程**（`agent-fleet coord`）
   和若干 **agent-runtime 节点**。协调者负责任务排队、路由、派发、汇聚、重试与
   会话迁移；模型调用、工具执行、沙箱、工作区、凭据都在 agent-runtime 内完成（D1）。
2. **单进程、单二进制、SQLite 持久化。** Go 1.22+，`modernc.org/sqlite` 纯 Go 驱动，
   `CGO_ENABLED=0` 可交叉编译。不引入 broker、消息队列、Redis、外部数据库或容器运行时。
3. **MVP 单协调者（单活）。** 不做 Raft/多协调者选主；用 SQLite 租约 + 进程锁保证
   同一时刻只有一个协调者写库。协调者重启后从 `tasks`/`task_attempts` 对账恢复（D3）。
4. **节点注册采用“配置 + 主动探测”，不新增节点侧守护进程。** 协调者从
   `nodes.json` 读取节点清单，通过 nexus `.internal` 地址周期探测 agent-runtime 的
   `/v1/healthz` 与 `/v1/version`；节点能力、标签、并发上限由配置声明。动态加入/
   自动发现是 V2 的扩展点，MVP 预留 `Discovery`/`Registrar` 接口。
5. **派发协议直接复用 agent-runtime HTTP API。** 创建 session → 提交 turn →
   订阅 SSE + 轮询 `messages` 兜底；`Idempotency-Key` 防重复入队；不复制 agent-runtime
   的 SQLite，不直接调用其内部包。协调者只保存 `runtime_session_id`/`runtime_turn_id`
   等引用。
6. **任务模型是“可重试的派发单元”。** 一个 task 有 0..N 个 attempt；同一时刻最多
   一个 active attempt；状态机、取消递归、父子汇聚、租约和幂等键都在协调者侧定稿。
7. **路由 = 硬约束过滤 + 可解释打分 + 确定性平局。** 硬约束包括节点健康、能力、
   容量、 draining/quarantine；打分考虑剩余容量、最近失败率、延迟、会话亲和性和
   配置权重；平局用 `hash(task_id, attempt_no)` + `node_id` 决定，保证测试可复现。
8. **结果汇聚以 agent-runtime 的最终 assistant 消息为准。** 汇总 usage、attempt
   历史、子任务结果；失败按错误分类重试；节点失联时区分“任务失败”和“基础设施失败”。
9. **W-13 的会话迁移 MVP 是逻辑迁移。** agent-runtime 目前没有 export/import 接口，
   MVP 用 `GET /messages` 拉取会话、在新节点建新 session、提交带交接摘要的 turn；
   物理迁移（session bundle 导入、工作区快照）作为 V2，`Migrator` 接口现在定好。
10. **交付语义是 at-least-once，不是 exactly-once。** 工具副作用由任务/工具自身保证
    幂等；协调者通过 attempt 幂等键和“先查后重试”尽量避免重复，但不承诺跨节点
    工具调用恰好一次。
11. **测试与 CI 三平台矩阵**：Linux/amd64（完整单测+竞态+集成+真 agent-runtime e2e）、
    Windows/amd64（build/vet/test + 交叉编译）、Android/arm64（`GOOS=android`
    交叉编译 + Termux/linux-arm64 冒烟）。详见 §14。
12. **D1/D2 维持，D3 新增并维持**：D1 仅编排；D2 nexus 网内通信优先；D3 单协调者 +
    SQLite，不做分布式共识。详见 §15。

---

## 1. 目标、非目标与威胁模型

### 1.1 目标

- 把一组运行 agent-runtime 的设备组织成一个可查询、可重试、可迁移的 agent 集群。
- 按能力标签、节点负载、会话亲和性和健康度把任务派到合适节点。
- 统一收口任务状态：提交、排队、派发、运行、结果汇聚、失败重试、取消。
- 节点失联或运行时重启后，任务不丢；能续跑或迁移到其他节点。
- 与 platoon 互通，复用 platoon 的验收链，而不是在 fleet 里再实现一套验收。
- 控制面可审计、可观测、可单机部署、可交叉编译到 Windows 与 Android/Termux。

### 1.2 非目标（MVP）

- **不执行任务**：不调用模型、不运行工具、不碰用户工作区、不管理凭据。
- 不做目标拆解/规划：拆解由 platoon 或 agent 自己完成；fleet 只路由已提交的任务。
- 不做多协调者高可用、Raft、跨机房共识、全局分布式锁。
- 不做公网暴露：默认只监听 loopback；跨设备只走 nexus `.internal`。
- 不做通用工作流 DSL、DAG 引擎、事件溯源平台。
- 不做节点侧自动安装 agent-runtime、容器编排、Kubernetes Operator。
- 不做跨版本 SQLite 复制；不直接读写 agent-runtime 的数据库文件。
- 不承诺 exactly-once 工具副作用；只承诺任务状态可重试、可对账。

### 1.3 角色与信任边界

```
人类 / CI / platoon / nexus
        │  HTTP JSON + SSE（loopback 或 nexus .internal，Bearer token）
        ▼
┌──────────────────────────────┐
│ agent-fleet coord            │  控制面：任务、节点、路由、重试、迁移
│  - SQLite（控制库）          │
│  - 调度器 / worker           │
└──────────────┬───────────────┘
               │  agent-runtime HTTP API（nexus .internal，Bearer token）
               │  POST /v1/sessions, /turns; GET /events, /messages ...
               ▼
┌──────────────────────────────┐
│ agent-runtime node A/B/...   │  执行面：模型、工具、沙箱、工作区、凭据
│  - 本地 SQLite              │
│  - 本地 workspace           │
└──────────────────────────────┘
```

**要防的：**

- 未授权客户端提交任务、取消任务、读取任务内容或节点信息。
- 节点 token 泄露后被用于横向调用其他 agent-runtime。
- 重试/重连导致重复入队、重复产生工具副作用。
- 节点失联后任务永久卡在 `running`。
- 恶意/错误节点返回超大响应、伪造 turn 状态、拖延 SSE。
- 协调者崩溃后任务状态与 agent-runtime 实际状态不一致。
- 会话迁移时把旧节点的敏感内容发送到不该去的节点。

**MVP 不承诺防的：**

- 已经拿到协调者主机 root/同 UID 代码执行权的攻击者。
- nexus 覆盖网络本身被攻破；fleet 依赖 nexus 的链路信任。
- 恶意 agent-runtime 节点伪造“任务成功”；节点是受信执行者，结果需要人工/platoon
  验收链复核。
- 公网 DDoS、跨租户强隔离、多协调者拜占庭容错。

### 1.4 部署建议

- 协调者跑在独立低权限账户；数据目录 `0700`，控制库 `0600`，token 文件 `0600`。
- 节点上的 agent-runtime 以专用账户运行；只监听 nexus `.internal` 地址或通过
  nexus 隧道暴露；不要让公网直接访问 `7419`。
- 协调者 API 默认 `127.0.0.1:7420`；需要跨设备访问时显式绑定 nexus 地址并配置 token。
- 所有节点与协调者使用**独立的 fleet client token**；不要复用人类 token。
- 生产环境建议给协调者做 systemd/Windows 服务/ Termux:Boot 守护；崩溃后自动重启，
  由启动对账恢复。

---

## 2. 总体架构

### 2.1 运行形态

MVP 只有一种常驻进程：

```text
agent-fleet coord --config /etc/agent-fleet/config.json
```

可选子命令：

```text
agent-fleet coord     # 启动协调者（HTTP API + 调度器 + 心跳探测）
agent-fleet doctor    # 检查配置、DB、迁移、token、节点连通性
agent-fleet version   # 版本/commit/build_date
agent-fleet migrate   # 只跑 DB 迁移（给部署脚本用）
```

**不提供 `agent-fleet node` 常驻进程。** 节点侧就是 agent-runtime 本身；协调者通过
HTTP 访问它。未来若需要节点主动注册/上报 CPU/内存，可新增 `node` 子命令作为
可选 sidecar，但它仍然只做控制面上报，不执行任务。

### 2.2 进程内并发模型

一个协调者进程内包含以下 goroutine 组：

| 组件 | 并发 | 职责 |
|---|---|---|
| HTTP server | `net/http` | 任务/节点 API、SSE、健康检查、metrics |
| Scheduler | 1 个主循环 | 扫描可运行任务、选节点、创建 attempt、写入队事件 |
| Dispatch workers | 有界池（默认 8） | 创建 session、提交 turn、订阅 SSE、对账 |
| Heartbeat prober | 有界池（默认 8） | 周期探测节点 `/healthz`、`/version` |
| Reconciler | 1 个低频循环 | 扫描 `dispatching/running` 超时、节点失联、迁移 |
| DB writer | SQLite 单写连接 | 所有写事务串行化；读可用单独连接 |
| Event hub | 进程内 | 把 task event 推给 SSE 订阅者；不持久化在内存 |

关键约束：

- **只有 scheduler/reconciler 改任务状态。** HTTP handler 只做校验、入队和查询；
  避免多处写状态导致竞态。
- 每个 task 同一时刻最多一个 active attempt；attempt 的 SSE goroutine 通过
  `attempt_id` 做所有权校验，过期 goroutine 写库会被拒绝。
- SQLite 写使用 `BEGIN IMMEDIATE` + `busy_timeout`；WAL 允许读并发。
- 进程退出时：停止接受新任务 → 取消心跳 → 等待 in-flight dispatch 落库（有上限）
  → 关闭 HTTP/DB。running attempt 不主动标记成功，留给下次启动对账。

### 2.3 包布局

```text
agent-fleet/
  cmd/agent-fleet/main.go          # coord / doctor / migrate / version
  internal/
    config/                        # JSON 配置、默认值、校验、token 文件
    domain/                        # 纯领域类型与状态机，无外部依赖
    id/                            # ID 生成（可注入，测试确定性）
    clock/                         # Clock 接口
    store/                         # SQLite open/migrate/tx + repository
      migrations/0001_init.sql
    registry/                      # 节点注册、心跳、健康状态、drain
    discovery/                     # 静态清单 + nexus .internal 发现接口
    routing/                       # 能力匹配、过滤、打分、确定性平局
    scheduler/                     # 队列、租约、worker、取消、恢复
    runtime/                       # agent-runtime HTTP/SSE 客户端
      agentruntime/                # 具体实现
      platoon/                     # W-14：platoon HTTP 适配器
    aggregate/                     # attempt/子任务结果汇聚
    migration/                     # W-13：逻辑迁移 + V2 物理迁移接口
    api/                           # HTTP handlers、SSE、鉴权、错误体
    audit/                         # 控制面审计事件（追加式哈希链）
    obs/                           # 结构化日志、metrics、trace 适配
  docs/
    DESIGN.md
    PLATFORMS.md                   # W-02/W-15 补
```

**依赖方向（只允许向下）：**

```text
cmd → config, store, scheduler, api, obs
api → scheduler, store, registry, aggregate, audit, domain
scheduler → routing, registry, runtime, store, aggregate, migration, audit, domain
routing → domain
registry → discovery, runtime, store, domain
runtime → domain
aggregate → domain
migration → runtime, store, domain
store → domain
audit → store, domain
domain → (stdlib only)
```

禁止：`runtime → scheduler`、`store → 业务模块`、`routing → store`、`api → runtime`。
api 不直接派发；它只把命令交给 scheduler。registry 不直接改 task 状态；节点失联由
scheduler/reconciler 消费节点事件后决策。

### 2.4 一次任务的生命周期（时序）

```text
POST /v1/tasks
  └─ api: 校验 + 幂等键 + 写 tasks(state=queued) + task_event(created)
       └─ scheduler: 扫描 queued，过滤节点，打分
            ├─ 有候选：写 attempt(state=dispatching), tasks(state=scheduled)
            │    └─ dispatch worker:
            │         ├─ POST /v1/sessions（或复用已有 session）
            │         ├─ POST /v1/sessions/{id}/turns（Idempotency-Key）
            │         ├─ GET /v1/sessions/{id}/events（SSE）
            │         ├─ 断开/超时 → GET /messages?after_seq= 补齐
            │         └─ turn.finished → 拉最终消息 + usage
            ├─ 无候选：tasks(state=queued, reason=no_capacity)，等心跳/容量事件
            └─ 超过 deadline：tasks(state=failed, error=deadline_exceeded)
       └─ aggregate: 写 result、usage、events；父任务检查子任务
            └─ tasks(state=succeeded|failed|cancelled)
```

---

## 3. 配置、目录与启动

### 3.1 配置文件（JSON，stdlib 解析）

MVP 不引入 YAML 依赖；配置用 JSON，支持环境变量覆盖和 `~` 展开。

```json
{
  "coordinator_id": "fleet-a",
  "listen": "127.0.0.1:7420",
  "data_dir": "~/.agent-fleet",
  "api_token_file": "~/.agent-fleet/api-token",
  "max_running_tasks": 32,
  "max_queue": 1024,
  "lease_ttl": "30s",
  "heartbeat_interval": "10s",
  "node_ttl": "35s",
  "reconcile_interval": "5s",
  "dispatch_workers": 8,
  "default_max_attempts": 3,
  "retry": {
    "base_backoff": "1s",
    "max_backoff": "60s",
    "jitter": 1.0
  },
  "routing": {
    "weight_capacity": 0.45,
    "weight_health": 0.20,
    "weight_latency": 0.15,
    "weight_affinity": 0.10,
    "weight_preference": 0.10,
    "latency_cap_ms": 2000
  },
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
    "endpoint": "",
    "token_file": "~/.agent-fleet/tokens/platoon.token",
    "default_to": "agent-qa",
    "http_timeout": "10s",
    "poll": {
      "initial_delay": "250ms",
      "max_delay": "5s",
      "multiplier": 2,
      "jitter": 0.2
    }
  },
  "nodes": [
    {
      "id": "node-a",
      "endpoint": "http://node-a.internal:7419",
      "token_file": "/etc/agent-fleet/tokens/node-a.token",
      "max_concurrent": 4,
      "weight": 1.0,
      "capabilities": {
        "os": "linux",
        "arch": "amd64",
        "models": "gpt-5.6-terra",
        "tools": "read_file,write_file,run_tests",
        "zone": "lan"
      },
      "labels": {"tier": "fast"}
    }
  ],
  "nexus": {
    "home": "~/.nexus",
    "discovery": "static",
    "suffix": ".internal"
  }
}
```

配置规则：

- `listen` 默认 `127.0.0.1:7420`。非 loopback 必须显式配置 `api_token_file`，否则启动失败。
- `data_dir` 默认 `~/.agent-fleet`，权限 `0700`；`agent.db` 权限 `0600`。
- `api_token_file` 缺失时首次启动生成 32 字节随机 token；文件必须 `0600`（Windows 用 ACL）。
- `nodes[].endpoint` 必须是 `http://` 或 `https://`；MVP 推荐 nexus `.internal` 主机名。
  禁止公网地址；启动时 `doctor` 会提示。
- `nodes[].token_file` 指向该节点的 agent-runtime bearer token；协调者只读文件，
  不把 token 值写入 DB/日志/API。DB 只存 `token_ref`（配置中的节点 ID 或文件路径的
  hash，不存明文）。
- `nodes[].max_concurrent` 必须 ≤ agent-runtime 的 `limits.max_concurrent_sessions`；
  协调者是第二层背压，不能假设 runtime 会无限排队。
- `capabilities` 是字符串 map；多值用逗号分隔（见 §6.3）。
- 环境变量覆盖：`AGENT_FLEET_LISTEN`、`AGENT_FLEET_DATA_DIR`、`AGENT_FLEET_API_TOKEN_FILE`、
  `AGENT_FLEET_NODES_FILE`（可选，替代内嵌 nodes）、
  `AGENT_FLEET_PLATOON_ENDPOINT`、`AGENT_FLEET_PLATOON_TOKEN_FILE`；
  敏感值只从文件读，不从环境打印。
- `dispatcher.mode` 默认 `agent-runtime`；设为 `platoon` 时必须配置 `platoon.endpoint`，
  由 platoon 承担执行与验收链，fleet 只做路由/租约记录与状态映射（W-20）。
  设为 `hybrid` 时同时启用 agent-runtime 节点与 `platoon.node` 虚拟节点（W-21），
  并可用 `platoon.upstreams[]` 配置多个 platoon 上游/虚拟节点（W-22）；任务按能力
  路由到对应执行器。`dispatcher.*` 调 SSE 静默/兜底/节流与轮询间隔，
  `auto_migration.*` 调自动迁移退避与连续失败上限（默认 5s/3 次）。
- `platoon.token_file` 仅保存 bearer token 文件路径，`~` 可展开；token 只读入内存，
  不写 DB/日志/API。`platoon.poll.*` 控制出站轮询退避（默认 250ms→5s、倍率 2、jitter 0.2）。
- `platoon.node` 配置 hybrid 模式下的虚拟节点（`id` 默认 `platoon`、
  `capabilities`/`labels` 默认 `executor=platoon`、`max_concurrent` 默认 4、`weight`
  默认 1）；该节点以 `platoon://virtual` 注册为 healthy 且不被探针探测。
- `platoon.upstreams[]`（仅 `dispatcher.mode=hybrid`）为每个上游配置独立
  `endpoint`/`token_file`/`default_to`/`http_timeout`/`poll` 与 `node`；缺失传输
  字段继承顶层 `platoon` 值，每个 upstream 注册独立虚拟节点并映射独立
  `platoon.Dispatcher`；node id 必须唯一且不与静态 `nodes[]` 冲突，全部 upstream
  都提供 endpoint 时顶层 `platoon.endpoint` 可为空；未配置 upstreams 时保持
  W-21 单虚拟节点行为。
- 实现说明：W-20 已接线上述配置与 `platoon.Dispatcher`，见
  [`docs/coordinator/20-runtime-config.md`](coordinator/20-runtime-config.md)；
  W-21 混合执行器与虚拟节点见
  [`docs/coordinator/21-hybrid-platoon-routing.md`](coordinator/21-hybrid-platoon-routing.md)；
  W-22 多上游路由见
  [`docs/coordinator/22-multi-platoon-upstreams.md`](coordinator/22-multi-platoon-upstreams.md)。

### 3.2 数据目录

| 路径 | 用途 | 权限 |
|---|---|---|
| `$AGENT_FLEET_HOME`（默认 `~/.agent-fleet`） | 数据根目录 | `0700` |
| `<home>/agent.db` | 控制库 SQLite | `0600` |
| `<home>/api-token` | 协调者 API bearer token | `0600` |
| `<home>/agent.db-wal`、`-shm` | WAL 附属文件 | 随 DB |
| `~/.nexus/daemon.json` | 只读：nexus control_addr（可选） | nexus 管理 |
| `~/.nexus/control-token` | 只读：nexus loopback token（可选） | `0600` |

### 3.3 启动与退出

启动顺序：

1. 加载配置、校验路径/权限、展开 `~`。
2. 获取进程级文件锁 `<home>/coordinator.lock`（Windows 用 `LockFileEx` 等价实现）；
   拿不到锁说明已有协调者在跑，退出码 `3`。
3. 打开 SQLite、设置 PRAGMA、执行迁移。
4. 获取/续租 `coordinator_lease`；写 `started_at`。
5. 注册配置中的节点（`nodes` upsert），状态先 `pending`。
6. 启动 HTTP server、heartbeat prober、scheduler、reconciler。
7. `GET /v1/healthz` 返回 `ok` 之前完成一次节点探测和 DB 对账（有超时）。

退出顺序：

1. `/v1/healthz` 进入 `draining`（可选 `--grace`）。
2. 停止 scheduler 接新任务；等待 in-flight dispatch 落库，上限 `shutdown_grace`（默认 15s）。
3. 取消心跳、关闭 SSE 连接、关闭 HTTP。
4. 释放 `coordinator_lease`、文件锁、DB。
5. 不把 running attempt 标记成功/失败；下次启动按 §5.6 对账。

---

## 4. 领域模型与 Go 接口草案

> 以下是**接口草案**，W-02 可按编译需要调整命名/拆分，但状态机、幂等键、租约、
> 依赖方向不得改变。所有时间用 UTC；DB 存 Unix 毫秒。为便于阅读，下面代码块省略
> 包名前缀：`NodeSpec`/`Heartbeat`/`Registry` 归 `internal/registry`，`RuntimeClient`
> 等归 `internal/runtime`，其余类型归 `internal/domain`；W-02 按 §2.3 落包。

### 4.1 ID 与基础类型

```go
package domain

type (
    NodeID    string // nod_...
    TaskID    string // tsk_...
    AttemptID string // att_...
    EventID   int64  // per-task 单调 seq
)

const (
    PrefixNode    = "nod_"
    PrefixTask    = "tsk_"
    PrefixAttempt = "att_"
    PrefixMigrate = "mig_"
)

// ID 生成必须可注入；测试用递增 fake，生产用 crypto/rand + 前缀。
type IDGenerator interface {
    New(prefix string) string
}

type Clock interface {
    Now() time.Time
}
```

- 不用 UUID 作为任务主键；`tsk_` + 16 字节随机/递增 ID，便于日志检索。
- 任务事件 seq 在 task 内从 1 递增；SSE `Last-Event-ID` 直接用该 seq。
- 所有对外时间用 RFC3339Nano UTC；DB 用毫秒整数，避免时区/精度歧义。

### 4.2 节点

```go
type NodeStatus string

const (
    NodePending     NodeStatus = "pending"
    NodeHealthy     NodeStatus = "healthy"
    NodeDegraded    NodeStatus = "degraded"    // 心跳成功但最近失败率高
    NodeDraining    NodeStatus = "draining"    // 不再接新任务，等待 running 结束
    NodeOffline     NodeStatus = "offline"     // 心跳超时
    NodeQuarantined NodeStatus = "quarantined" // 连续失败/人工隔离
)

type Node struct {
    ID           NodeID            `json:"id"`
    Endpoint     string            `json:"endpoint"`
    Status       NodeStatus        `json:"status"`
    Version      string            `json:"version,omitempty"`
    Platform     string            `json:"platform,omitempty"` // linux/amd64
    Capabilities map[string]string `json:"capabilities"`
    Labels       map[string]string `json:"labels"`
    MaxConcurrent int              `json:"max_concurrent"`
    Running      int               `json:"running"`
    Queued       int               `json:"queued"`
    Load         float64           `json:"load"`          // 0..1，协调者侧计算
    LatencyMS    float64           `json:"latency_ms"`    // EWMA
    FailureCount int               `json:"failure_count"`
    CooldownUntil *time.Time       `json:"cooldown_until,omitempty"`
    LastHeartbeat time.Time        `json:"last_heartbeat"`
    RegisteredAt  time.Time        `json:"registered_at"`
    UpdatedAt     time.Time        `json:"updated_at"`
    TokenRef      string           `json:"-"` // 只存配置引用，不序列化
}
```

- `Running`/`Queued` 由协调者按 `task_attempts` 统计，不依赖 agent-runtime 暴露指标
  （W-24 已实现 store 聚合 + registry 快照填充，见
  [`docs/coordinator/24-node-running-metrics.md`](coordinator/24-node-running-metrics.md)）。
- `Load = min(1, (Running+Queued)/MaxConcurrent)`；后续可叠加 CPU/内存字段。
- `Platform` 从 `/v1/version` 的 `goos/goarch`（若返回）或配置推断；不假设存在。

### 4.3 任务与 attempt

```go
type TaskState string

const (
    TaskQueued      TaskState = "queued"       // 等待路由；含无容量阻塞
    TaskScheduled   TaskState = "scheduled"    // 已选节点，准备派发
    TaskDispatching TaskState = "dispatching"  // 正在建 session/提交 turn
    TaskRunning     TaskState = "running"      // turn 已提交并在执行
    TaskAggregating TaskState = "aggregating"  // 收集结果/子任务
    TaskRetryWait   TaskState = "retry_wait"   // 等待退避后重试
    TaskSucceeded   TaskState = "succeeded"    // 终态
    TaskFailed      TaskState = "failed"       // 终态
    TaskCancelled   TaskState = "cancelled"    // 终态
    TaskAwaitingHuman TaskState = "awaiting_human" // 终态（可人工重试）
)

type AttemptState string

const (
    AttemptDispatching AttemptState = "dispatching"
    AttemptRunning     AttemptState = "running"
    AttemptSucceeded   AttemptState = "succeeded"
    AttemptFailed      AttemptState = "failed"
    AttemptCancelled   AttemptState = "cancelled"
    AttemptLost        AttemptState = "lost" // 节点失联/会话 404
)

type CapabilityRequest struct {
    Required  map[string]string `json:"required,omitempty"`
    Preferred map[string]string `json:"preferred,omitempty"`
}

type Task struct {
    ID            TaskID
    ParentID      *TaskID
    RootID        TaskID
    Issuer        string   // human / platoon / nexus / ci / node id
    Source        string   // api / platoon / cli
    IdempotencyKey string
    Goal          string
    Acceptance    string
    Capabilities  CapabilityRequest
    Inputs        []ArtifactRef
    Priority      int
    State         TaskState
    StateReason   string
    Attempts      int
    MaxAttempts   int
    Timeout       time.Duration // 单次 attempt 墙钟上限
    ResultFormat  string        // text|json
    Aggregation   string        // none|all_success|...
    AssignedNode  *NodeID
    RuntimeSessionID string
    RuntimeTurnID    string
    Result        *TaskResult
    UsageTotal    Usage // 所有 attempt 之和（计费口径）
    UsageWinning  Usage // winning attempt（结果口径）
    LastError     *TaskError
    Deadline      *time.Time
    NextAttemptAt *time.Time
    LeaseOwner    string
    LeaseUntil    *time.Time
    Version       int64
    Metadata      map[string]string
    CreatedAt     time.Time
    UpdatedAt     time.Time
    StartedAt     *time.Time
    FinishedAt    *time.Time
}

type Attempt struct {
    ID              AttemptID
    TaskID          TaskID
    Number          int
    NodeID          NodeID
    State           AttemptState
    IdempotencyKey  string
    RuntimeSessionID string
    RuntimeTurnID    string
    LastEventID     int64
    LastMessageSeq  int64
    DispatchAt      *time.Time
    StartedAt       *time.Time
    FinishedAt      *time.Time
    Result          *TaskResult
    Error           *TaskError
    Usage           Usage
    CreatedAt       time.Time
    UpdatedAt       time.Time
}
```

### 4.4 结果、错误与 usage

```go
type ResultStatus string

const (
    ResultSucceeded ResultStatus = "succeeded"
    ResultFailed    ResultStatus = "failed"
    ResultCancelled ResultStatus = "cancelled"
    ResultPartial   ResultStatus = "partial" // 子任务聚合策略允许部分成功
)

type Usage struct {
    PromptTokens     int64   `json:"prompt_tokens"`
    CompletionTokens int64   `json:"completion_tokens"`
    TotalTokens      int64   `json:"total_tokens"`
    CostUSD          float64 `json:"cost_usd"`
}

type ArtifactRef struct {
    Kind     string            `json:"kind"` // file|diff|url|text
    URI      string            `json:"uri"`
    SHA256   string            `json:"sha256,omitempty"`
    Size     int64             `json:"size,omitempty"`
    Metadata map[string]string `json:"metadata,omitempty"`
}

type RuntimeRef struct {
    NodeID    NodeID `json:"node_id"`
    SessionID string `json:"session_id"`
    TurnID    string `json:"turn_id"`
}

type ChildResult struct {
    TaskID  TaskID       `json:"task_id"`
    Status  TaskState    `json:"status"`
    Summary string       `json:"summary,omitempty"`
    Error   *TaskError   `json:"error,omitempty"`
}

type TaskResult struct {
    Status       ResultStatus  `json:"status"`
    Summary      string        `json:"summary"`
    Output       json.RawMessage `json:"output,omitempty"`
    Artifacts    []ArtifactRef `json:"artifacts,omitempty"`
    Usage        Usage         `json:"usage"`
    Runtime      *RuntimeRef   `json:"runtime,omitempty"`
    Children     []ChildResult `json:"children,omitempty"`
    Attempt      int           `json:"attempt"`
    FinishedAt   time.Time     `json:"finished_at"`
}

type TaskError struct {
    Code      string `json:"code"`
    Message   string `json:"message"`
    Retryable bool   `json:"retryable"`
    NodeID    NodeID `json:"node_id,omitempty"`
    Attempt   int    `json:"attempt,omitempty"`
}
```

- `TaskResult.Summary` 是**最终 assistant 消息文本**（截断到上限）；`Output` 可选，
  默认 `{"text": "..."}`，若任务声明 `result_format=json` 则尝试解析最后一个
  fenced JSON 对象。
- `Artifacts` MVP 只接受 agent 在最终消息中显式声明的、可验证的引用；没有
  agent-runtime artifact API 时为空。W-12 不伪造文件内容。
- `Usage` 是该 attempt 的 runtime session usage；Task 级 usage 汇总所有 attempt
  （计费口径）和 winning attempt（结果口径）分别返回，见 §9。

### 4.5 核心接口

```go
// Store 是唯一持久化入口。业务模块不直接写 SQL。
type Store interface {
    Migrate(ctx context.Context) error
    Close() error

    // nodes
    UpsertNode(ctx context.Context, n domain.Node) error
    GetNode(ctx context.Context, id domain.NodeID) (domain.Node, error)
    ListNodes(ctx context.Context) ([]domain.Node, error)
    UpdateNodeHealth(ctx context.Context, id domain.NodeID, h NodeHealth) error

    // tasks / attempts
    // CreateTask 必须在同一事务内检查/写入 idempotency_keys；命中时返回已有 task 且 created=false。
    CreateTask(ctx context.Context, t domain.Task, rec IdempotencyRecord) (task domain.Task, created bool, err error)
    GetTask(ctx context.Context, id domain.TaskID) (domain.Task, error)
    ListTasks(ctx context.Context, f TaskFilter) ([]domain.Task, string, error)
    ClaimRunnable(ctx context.Context, now time.Time, limit int, owner string, ttl time.Duration) ([]Claim, error)
    UpdateTask(ctx context.Context, id domain.TaskID, expectVersion int64, fn func(*domain.Task) error) error
    CreateAttempt(ctx context.Context, a domain.Attempt) error
    UpdateAttempt(ctx context.Context, a domain.Attempt, expectState domain.AttemptState) error
    FinishAttempt(ctx context.Context, a domain.Attempt, r domain.TaskResult) error
    AppendTaskEvent(ctx context.Context, e domain.TaskEvent) (int64, error)
    ListTaskEvents(ctx context.Context, id domain.TaskID, after int64, limit int) ([]domain.TaskEvent, int64, error)
    PutIdempotency(ctx context.Context, rec IdempotencyRecord) error
    GetIdempotency(ctx context.Context, scope, key string) (IdempotencyRecord, error)
    CreateMigration(ctx context.Context, m domain.Migration) error
    UpdateMigration(ctx context.Context, m domain.Migration) error
}

type NodeHealth struct {
    Status       domain.NodeStatus
    Version      string
    Platform     string
    LatencyMS    float64
    FailureCount int
    CooldownUntil *time.Time
    At           time.Time
}

type TaskFilter struct {
    State    domain.TaskState
    ParentID *domain.TaskID
    Issuer   string
    Limit    int
    After    string
}

// Claim 是 claim 事务的原子结果：task 已进入 scheduled，attempt 已插入。
type Claim struct {
    Task    domain.Task
    Attempt domain.Attempt
}

type IdempotencyRecord struct {
    Scope        string
    Key          string
    RequestHash  string
    Status       int
    ResponseJSON []byte
    CreatedAt    time.Time
    ExpiresAt    time.Time
}

// Registry 负责任节点生命周期；不直接改 task。
type Registry interface {
    Register(ctx context.Context, spec NodeSpec) (domain.Node, error)
    Heartbeat(ctx context.Context, h Heartbeat) error
    Snapshot(ctx context.Context) ([]domain.Node, error)
    Mark(ctx context.Context, id domain.NodeID, st domain.NodeStatus, reason string) error
}

type NodeSpec struct {
    ID            domain.NodeID
    Endpoint      string
    TokenRef      string
    Capabilities  map[string]string
    Labels        map[string]string
    MaxConcurrent int
    Weight        float64
}

type Heartbeat struct {
    NodeID      domain.NodeID
    Status      domain.NodeStatus
    Version     string
    Platform    string
    LatencyMS   float64
    At          time.Time
}

// Router 是纯函数式选择器：输入快照，输出决策；不写库。
type Router interface {
    Route(ctx context.Context, t domain.Task, nodes []domain.Node, attempt int) (RouteDecision, error)
}

type RouteDecision struct {
    NodeID  domain.NodeID
    Score   float64
    Reasons []string
}

// RuntimeClient 是 agent-runtime HTTP API 的最小抽象。
type RuntimeClient interface {
    Health(ctx context.Context) error
    Version(ctx context.Context) (RuntimeVersion, error)
    CreateSession(ctx context.Context, req CreateSessionRequest) (Session, error)
    GetSession(ctx context.Context, id string) (Session, error)
    SubmitTurn(ctx context.Context, sessionID, input, idempotencyKey string) (Turn, error)
    GetTurn(ctx context.Context, sessionID, turnID string) (Turn, error)
    ListTurns(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]Turn, int64, error)
    ListMessages(ctx context.Context, sessionID string, afterSeq int64, limit int) ([]Message, int64, error)
    Events(ctx context.Context, sessionID string, afterEventID int64) (<-chan Event, error)
    Cancel(ctx context.Context, sessionID string) (int, error)
    Complete(ctx context.Context, sessionID string) error
    Usage(ctx context.Context, sessionID string) (Usage, error)
}

// 以下 wire 类型只保留 fleet 用到的字段；完整形状以 agent-runtime docs/API.md 为准。
type RuntimeVersion struct {
    Version       string
    Commit        string
    BuildDate     string
    SchemaVersion int
}

type CreateSessionRequest struct {
    Title        string
    Provider     string
    Model        string
    SystemPrompt string
    Workspace    string
    Metadata     map[string]string
}

type Session struct {
    ID        string
    Status    string
    Provider  string
    Model     string
    Workspace string
    Metadata  map[string]string
    Usage     Usage
}

type Turn struct {
    ID           string
    Seq          int64
    Status       string // queued|running|completed|failed|cancelled|interrupted
    FinishReason string
    ErrorCode    string
    ErrorMessage string
}

type Message struct {
    ID         string
    TurnID     string
    Seq        int64
    Role       string
    Content    string
    Name       string
    ToolCallID string
}

type Event struct {
    ID   int64
    Type string
    Data json.RawMessage
}

type RuntimeFactory interface {
    ForNode(ctx context.Context, n domain.Node) (RuntimeClient, error)
}

// Dispatcher 把一次 attempt 推到执行面，并对账/取消。
type Dispatcher interface {
    Dispatch(ctx context.Context, t domain.Task, n domain.Node, attempt domain.Attempt) (domain.Attempt, error)
    Reconcile(ctx context.Context, t domain.Task, a domain.Attempt) (domain.Attempt, error)
    Cancel(ctx context.Context, a domain.Attempt) error
}

// Aggregator 只做纯汇聚，不发起网络调用。
type Aggregator interface {
    Aggregate(ctx context.Context, t domain.Task, attempts []domain.Attempt, children []domain.Task) (domain.TaskResult, error)
}

// Migrator 负责跨节点会话迁移；MVP 只有逻辑实现。
type Migrator interface {
    Plan(ctx context.Context, t domain.Task, from, to domain.Node) (MigrationPlan, error)
    Execute(ctx context.Context, p MigrationPlan) (MigrationResult, error)
}

// Sink 把事件推给 SSE / metrics / audit；实现必须非阻塞或有界。
type EventSink interface {
    Publish(ctx context.Context, e domain.TaskEvent)
}
```

### 4.6 任务事件

```go
type TaskEvent struct {
    TaskID    domain.TaskID
    Seq       int64
    AttemptID *domain.AttemptID
    Type      string
    Payload   json.RawMessage
    CreatedAt time.Time
}
```

MVP 事件类型（稳定字符串，测试可断言）：

| 事件 | 何时 | payload 关键字段 |
|---|---|---|
| `task.created` | 创建任务 | `state`, `issuer` |
| `task.queued` | 进入队列/等待容量 | `reason` |
| `task.routed` | 选中节点 | `node_id`, `score`, `reasons` |
| `task.dispatched` | 创建 session/提交 turn | `attempt`, `session_id`, `turn_id` |
| `task.running` | 收到 `turn.started` | `turn_id` |
| `task.progress` | `message.delta` 聚合（可选节流） | `text`（截断） |
| `task.retry` | 安排重试 | `attempt`, `error`, `next_at` |
| `task.migrating` | 开始迁移 | `from`, `to`, `mode` |
| `task.migrated` | 迁移完成 | `from`, `to`, `new_session_id` |
| `task.succeeded` | 终态成功 | `result` 摘要 |
| `task.failed` | 终态失败 | `error` |
| `task.cancelled` | 终态取消 | `reason` |
| `task.awaiting_human` | 需要人工 | `reason` |

- 节点事件（`node.registered`/`node.offline`/`node.quarantined`）写 `audit_events`
  和结构化日志，不进 `task_events`；它们没有 task_id，不属于单任务事件流。
- `task.progress` 不是逐 token 持久化；默认每 500ms 或 4KiB 节流一次，避免 DB 膨胀。
- 事件是审计/展示用途，**不承担状态恢复**；恢复以 `tasks`/`task_attempts` 为准。

> **W-32 补记（`cancel_error` 事件）**：异步 runtime 取消失败会向任务事件流追加
> `cancel_error` 事件（稳定字符串 `cancel_error`，不属于任务状态迁移，不改变终态）；
> payload 含 `task_id`/`attempt_id`/`attempt`/`node_id`/`session_id`/`error`，SSE
> 客户端按普通事件回放。见
> [`docs/coordinator/33-async-cancel-error.md`](coordinator/33-async-cancel-error.md)。

---

## 5. 任务生命周期与状态机

### 5.1 状态图

```text
                    ┌──────────── cancel ────────────┐
                    ▼                               │
queued ──route──▶ scheduled ──dispatch──▶ dispatching ──turn.started──▶ running
  │  ▲                 │                      │                         │
  │  │                 │                      │ 提交失败/超时           │ turn.finished
  │  └── retry_wait ◀──┴──────────────────────┘                         ▼
  │         ▲                                                        aggregating
  │         │                                                            │
  │         └──────────── retryable error ───────────────────────────────┤
  │                                                                      ├─▶ succeeded
  └── no capacity / deadline ──▶ failed / cancelled                       ├─▶ failed
                                                                          └─▶ awaiting_human
```

### 5.2 合法转换表

| From | To | 触发 | 约束 |
|---|---|---|---|
| `queued` | `scheduled` | scheduler 选中节点 | 必须有 attempt；写 `task.routed` |
| `queued` | `failed` | deadline / 队列满且拒绝 | 终态；写 `task.failed` |
| `queued` | `cancelled` | 取消 | 终态 |
| `scheduled` | `dispatching` | worker 开始 | attempt 必须属于该 task/node |
| `scheduled` | `retry_wait` | 节点在派发前失联 | 不消耗 attempt？见 §9.4 |
| `dispatching` | `running` | 提交 turn 成功 / 收到 started | 写 `session_id`/`turn_id` |
| `dispatching` | `retry_wait` | 可重试错误 | 写 attempt failed |
| `dispatching` | `failed` | 不可重试错误 | 终态 |
| `running` | `aggregating` | `turn.finished` 成功 | 拉最终消息/usage |
| `running` | `retry_wait` | turn 失败可重试 / 节点失联 | 先落 attempt 结果 |
| `running` | `failed` | turn 失败不可重试 | 终态 |
| `running` | `cancelled` | 用户取消 | 先 `POST /cancel` 或标记 lost |
| `aggregating` | `succeeded` | 结果满足 | 写 result/usage |
| `aggregating` | `failed` | 结果不满足 | 写 error |
| `aggregating` | `awaiting_human` | 子任务部分失败且策略要求人工 | 可人工 retry |
| `retry_wait` | `queued` | 退避到期 | 增加 attempt 计数 |
| `retry_wait` | `cancelled` | 取消 | 终态 |
| `queued/scheduled/dispatching/running/retry_wait` | `awaiting_human` | 自动迁移连续失败达到上限 | 先落 active attempt lost，写 `task.awaiting_human`；人工 retry 可回 `queued` |
| `awaiting_human` | `queued` | 人工 retry | 重置 max_attempts 可选 |
| 任意非终态 | `cancelled` | 取消（递归子任务） | 终态 |

**不变量：**

1. 终态不可再变（`succeeded/failed/cancelled/awaiting_human` 里只有
   `awaiting_human` 可人工重试，重试时显式写事件）。
2. 同一 task 同时最多一个 attempt 处于 `dispatching/running`。
3. `attempts` 单调递增；`attempt_no` 从 1 开始；`max_attempts >= 1`。
4. 只有 scheduler/reconciler 写 task 状态；HTTP handler 只能写 `queued` 创建、
   `cancelled` 请求和人工 retry。
5. 取消是递归的：先取消子任务，再取消父任务；已经终态的子任务不动。
6. 父任务不能先于子任务进入 `succeeded`；默认策略 `all_success` 要求所有子任务
   `succeeded` 或 `cancelled`（取消视为不满足，除非父任务也被取消）。

> **W-39 补记（`deadline` 到期执行落地）**：任务级绝对 deadline 经 `POST /v1/tasks`
> 可选字段接入（RFC3339，归一 UTC 落库；过去时间接受并走 queued 过期路径）。调度器
> 每轮队列/对账先扫描非终态过期任务（`awaiting_human` 除外）：queued 不建 attempt
> 直接 `failed/deadline_exceeded`；活跃任务与 `dispatching`/`running` attempt 同事务
> 失败、补入 `scheduled→failed`/`retry_wait→failed` 转换，并通过后台有界取消 runtime
> session；结果服务与 HTTP/platoon 派发器阻止 deadline 后的重试、迟到成功或人工等待。
> 见 [`docs/coordinator/39-task-deadline.md`](coordinator/39-task-deadline.md)。

### 5.3 创建与幂等

- `POST /v1/tasks` 必须支持 `Idempotency-Key`。作用域 = `method + path + issuer`。
- 同 key + 同请求体 hash：返回首次响应（`200` 或 `201`，原样 body），不重复创建。
- 同 key + 不同 hash：`409 idempotency_conflict`。
- 未带 key：允许，但调用方需自行承担重复创建风险；API 会在响应里返回 `task_id`。
- 创建任务与写幂等记录在**同一事务**；task 创建事件也在同一事务。
- 幂等记录保留 24h（可配置），过期清理异步执行。
- `issuer` 来自 token 的 `client_id` 或请求头 `X-Fleet-Issuer`（受信代理模式）；
  不允许 body 伪造 issuer。

### 5.4 取消

`POST /v1/tasks/{id}/cancel`：

1. 事务内把 task 从非终态改成 `cancelled`，写 `task.cancelled`。
2. 递归找出所有非终态子任务，同样标记取消（深度优先，先子后父）。
3. 对每个 active attempt：
   - 如果节点仍健康且 session/turn 已知：异步 `POST /v1/sessions/{id}/cancel`；
   - 否则标记 `attempt.lost`，依赖 runtime 的崩溃恢复。
4. 返回 `202 {"cancelled_tasks": N}`；已在终态的任务返回 `200` 且不重复计数。
5. 取消不等待 runtime 真正停止（有上限 5s 的后台等待）；任务状态先落终态，避免
   用户等待。若 runtime 取消失败，记录 `cancel_error` 事件，不影响终态。

> **W-32 补记（异步取消与 `cancel_error` 落地）**：`Store.CancelTask` 仍先在同一事务
> 提交任务树终态、active attempts `lost` 与 `task.cancelled`；`scheduler.Cancel`
> 随即返回，并用 `context.WithoutCancel` 将每个 active attempt 的 runtime 取消放到
> 后台 goroutine，受 `scheduler.Options.CancelTimeout`（默认 5s，各 attempt 并行）
> 上下文约束。`healthy`/`degraded`/`draining` 节点才发 runtime cancel
> （`offline`/`quarantined`/`pending` 或缺失节点保持 `lost`，依靠崩溃恢复；
> `draining` 仍可取消以支持 W-31 `drain cancel_running`）。runtime 取消失败追加
> 稳定类型 `cancel_error` 事件（payload：`task_id`、`attempt_id`、`attempt`、
> `node_id`、`session_id`、`error`），不改变终态且可在 SSE 事件流回放。实现说明见
> [`docs/coordinator/33-async-cancel-error.md`](coordinator/33-async-cancel-error.md)。

### 5.5 父子任务与汇聚

- `parent_id` 可选；`root_id` 在创建时确定。子任务由外部（platoon/人类/API）创建，
  fleet 不自动拆解目标。
- 父任务默认 `aggregation=all_success`：
  - 父任务自己的 attempt 成功后进入 `aggregating`；
  - 等待所有直接子任务终态；
  - 所有子任务 `succeeded`（或父任务被取消）→ 父任务 `succeeded`；
  - 任一子任务 `failed` → 父任务 `failed`（保留 child results）；
  - 子任务 `awaiting_human` → 父任务 `awaiting_human`。
- V2 可加 `any_success`/`quorum(n)`；接口 `AggregationPolicy` 预留，MVP 只实现
  `all_success` 与 `none`（默认 `none`，即父任务不等子任务）。
- 子结果按 `(created_at, task_id)` 排序，保证 deterministic JSON。

### 5.6 崩溃恢复与对账

启动时 `reconciler` 按顺序处理：

1. 把所有 `dispatching` 且 lease 过期的 task 标记为 `retry_wait` 或 `failed`：
   - 如果已有 `runtime_session_id`/`turn_id`，先查 runtime；已终态则直接采用结果；
   - 查不到（404/节点离线）→ attempt `lost`，按重试策略处理。
2. 把所有 `running` attempt 用 `GET /v1/sessions/{id}` + `GET /turns` 对账：
   - turn `completed` → 拉消息/usage，完成；
   - turn `running/queued` → 重新订阅 SSE / 轮询；
   - turn `failed/cancelled/interrupted` → 按错误分类；
   - session `not_found` → attempt `lost`。
3. 节点状态 `healthy` 但超过 `node_ttl` 未心跳 → `offline`；其 running tasks 进入
   `retry_wait` 或迁移。
4. 清理过期幂等记录、旧事件、孤儿 artifact（保留策略见 §11.5）。
5. **不自动重放已产生副作用的工具调用**；只根据 runtime 的回合终态决定成功/失败。
   如果 turn 是 `interrupted`，视为基础设施失败，按策略重试/迁移。

---

## 6. 节点注册、心跳与发现

### 6.1 MVP 决策：配置 + 主动探测

- 协调者从配置读取节点清单，启动时 upsert 到 `nodes`；这是“注册”。
- 心跳是**协调者主动探测**，不是节点推送：
  - 每 `heartbeat_interval`（默认 10s）并发 `GET /v1/healthz`（超时 2s）；
  - 每 60s 或首次探测时 `GET /v1/version` 更新版本/平台；
  - 成功更新 `last_heartbeat`、`latency_ms` EWMA、`failure_count=0`；
  - 失败累加 `failure_count`；超过 `node_ttl`（默认 35s）→ `offline`；
  - 连续失败 ≥5 或认证失败 → `quarantined`，指数退避探测（30s→5m）。
- 不新增节点侧进程、不要求 agent-runtime 改 API；节点只需要：
  1. 监听 nexus `.internal` 地址（`--allow-remote` + token）；
  2. 给协调者一个 bearer token（建议 `client_id=fleet`）；
  3. 配置 `max_concurrent` 与能力标签。
- 动态自注册（节点 POST manifest、enrollment token）是 V2；现在保留
  `Discovery`/`Registrar` 接口，不实现。

**为什么不做 push 心跳：**

- 需要节点侧常驻进程或 agent-runtime 新端点，违反最小依赖；
- 协调者反正要主动探测才能确认可达性；push 只是额外一条路径；
- 主动探测天然支持“节点已死但最后心跳很新”的检测；
- 配置驱动适合 MVP 的少量可信节点。

### 6.2 节点状态机

```text
pending ──first probe ok──▶ healthy ──fail/timeout──▶ offline
   │                           │  ▲                      │
   │                           │  └── probe ok ──────────┘
   │                           ├── high failure ──▶ degraded
   │                           └── operator drain ──▶ draining ──running=0──▶ offline
   └── auth/config error ──────▶ quarantined ──operator resume──▶ pending
```

- `degraded`：心跳成功但最近 N 次派发失败率高；仍可接任务，但打分降权。
- `draining`：不接新任务；已有 running 允许完成；`POST /v1/nodes/{id}/resume`
  恢复 healthy。
- `quarantined`：不接任务、不自动恢复；需人工 resume 或修正 token。
- `offline`：不接任务；running tasks 由 scheduler 处理。

### 6.3 能力标签

`capabilities` 是字符串 map，键稳定、值大小写敏感（平台字段统一小写）。多值用
逗号分隔，匹配时按集合包含：

```json
{
  "os": "linux",
  "arch": "amd64",
  "models": "gpt-5.6-terra,gpt-5.6-mini",
  "tools": "read_file,write_file,run_tests",
  "zone": "lan",
  "runtime": "agent-runtime/0.7"
}
```

匹配规则：

- Required 的每个 key 必须存在；value 按逗号拆分后，required 的每个值都必须在
  node 值的集合中。`*` 表示只要求 key 存在。
- Preferred 不满足只扣分，不淘汰。
- `os`/`arch` 建议必填；`models`/`tools` 用于硬约束；`zone` 用于亲和性。
- 不做表达式语言；避免把路由变成通用查询引擎。

### 6.4 负载与容量

- 协调者统计每个节点：
  - `running`：`task_attempts.state IN ('dispatching','running')` 的数量；
  - `queued`：已选中该节点但尚未提交的 attempt 数量；
  - `load = min(1, (running+queued)/max_concurrent)`。
- 节点 `max_concurrent` 是协调者侧的硬上限；worker 在派发前二次检查，避免并发超卖。
- 不在 MVP 采集 CPU/内存；`Node` 预留字段，V2 可由节点上报或 `/metrics` 获取。
- `heartbeat` 延迟 EWMA：`latency = 0.8*latency + 0.2*sample`；用于打分，不用于健康判定
  （健康判定只看成功/超时）。

### 6.5 nexus `.internal` 发现

- `discovery=static`（MVP）：endpoint 直接写 nexus `.internal` 主机名，协调者启动时
  解析；DNS 失败视为节点不可达，不阻塞其他节点。
- `discovery=nexus`（V2）：从 nexus 控制面/`.internal` DNS 枚举节点，生成 `NodeSpec`；
  接口：
  ```go
  type Discovery interface {
      Discover(ctx context.Context) ([]NodeSpec, error)
  }
  ```
- 不直接实现 nexus 的私有注册协议；如果 nexus 没有稳定发现 API，就保持 static。
- `doctor` 对每个节点输出：DNS、TCP、`/healthz`、`/version`、token 权限、能力匹配示例。

---

## 7. 路由策略

### 7.1 输入与输出

输入：

- `Task` 的 `Capabilities.Required/Preferred`、`Priority`、`Deadline`、`RuntimeSessionID`
  （会话亲和）、`ParentID`（可选同父亲和）。
- `[]Node` 快照：状态、能力、running/queued、latency、failure、weight、cooldown。
- `attempt` 序号（用于确定性平局和迁移避让）。

输出：

```go
type RouteDecision struct {
    NodeID  NodeID
    Score   float64
    Reasons []string // 人类可读，写入 task.routed 事件
}
```

### 7.2 硬约束过滤

按顺序过滤，任一不满足即淘汰：

1. `status == healthy` 或 `degraded`（`degraded` 降权，不淘汰）；`draining/offline/
   quarantined/pending` 淘汰。
2. `cooldown_until` 未到 → 淘汰。
3. Required 能力全部匹配（§6.3）。
4. `running + queued < max_concurrent`；否则淘汰（背压）。
5. 版本兼容：节点 `version` 满足任务 `min_runtime_version`（可选，默认空）。
6. 迁移避让：如果 `task` 刚从 `node X` 迁移失败，本轮优先排除 X（除非无候选）。

> **W-38 补记（`min_runtime_version` 落地）**：任务新增可选 `min_runtime_version`
> （迁移 `0009` 添加 `tasks.min_runtime_version`，默认空），`POST /v1/tasks` 以
> `[v]major[.minor[.patch]]` 校验并规范化为 `major.minor.patch`；`routing.Route`
> 按数值核心比较节点 `version`（忽略 `v`/`name/` 前缀与 `-`/`+` 后缀；空下限
> 不约束），不满足的节点被硬过滤，无候选返回 `ErrNoCandidate`（任务保持
> `queued`/`no_capacity`）；handoff 的 `Plan`/`Execute` 同步校验目标版本并映射
> `409 version_mismatch`。见
> [`docs/coordinator/38-task-min-runtime-version.md`](coordinator/38-task-min-runtime-version.md)。

### 7.3 打分

```text
capacity  = 1 - load
health    = 1 - min(1, failure_count / failure_threshold)
latency   = 1 - min(1, latency_ms / latency_cap_ms)
affinity  = 1.0  会话所在节点
            0.5  同 parent/同 zone 的节点
            0.0  其他
preference = 满足的 Preferred 键数 / Preferred 总键数（无 Preferred 时为 1）
weight    = node.weight / max(node.weight)

score = 0.45*capacity + 0.20*health + 0.15*latency
      + 0.10*affinity + 0.10*preference
score *= (0.5 + 0.5*weight)   // 权重只做温和缩放，避免极端节点饿死
```

- 权重可配置；默认值见 §3.1。所有分项归一到 `[0,1]`。
- `failure_threshold` 默认 3；`latency_cap_ms` 默认 2000。
- 打分只用于排序；**不引入随机数**。平局规则见下。

### 7.4 确定性平局

候选按以下键升序排序：

1. `score` 降序；
2. `hash(task.ID + ":" + attemptNo) % 10000` 升序（把同一任务稳定地散列到某个节点，
   同时避免所有任务都压到第一个节点）；
3. `node.ID` 升序。

`hash` 用 FNV-1a 或 SHA-256 截断，测试可固定。这样：

- 同一任务、同一 attempt、同一节点快照 → 同一决策；
- 不同任务大致均匀分布；
- 不依赖 map 迭代顺序或系统随机数。

### 7.5 会话亲和与迁移

- 如果 task 已有 `RuntimeSessionID`，且该 session 所在节点仍 healthy 且有容量，
  `affinity=1.0`，通常直接胜出；避免每次重试都新建 session。
- 如果任务明确要求“新会话”（`metadata.new_session=true`），忽略亲和。
- 节点失联/隔离时，亲和节点不在候选；触发迁移（§10）或新 attempt。
- 同一 `root_id` 的子任务优先同 zone，减少跨网传输；这只是 `affinity=0.5`，不是硬约束。

### 7.6 背压、公平与优先级

- 全局 `max_running_tasks`（默认 32）和 `max_queue`（默认 1024）。
- 队列按 `priority DESC, created_at ASC`；优先级范围 `-10..10`，默认 0。
- 每个 issuer 默认最多 `issuer_max_running`（默认 8）；超出排队，防止一个租户
  打满集群。可通过配置/V2 调整。
- 当没有候选节点：task 保持 `queued`，`state_reason=no_capacity`，写 `task.queued`
  事件（去重，避免每 tick 刷屏）；心跳/容量释放时 `Wake()`。
- API 队列满：`503 queue_full`（`retryable=true`），带 `Retry-After: 5`。
- 优先级老化：等待超过 5 分钟的 task 临时 +1 优先级（最高 10），防止饿死。

### 7.7 熔断与节点隔离

- 连续派发失败（连接错误/5xx/超时）≥3 → `degraded`，打分 `health=0`；
- ≥5 或认证错误 → `quarantined`，停止派发，写 `node.quarantined`；
- `quarantined` 节点每 60s 探测一次；连续 3 次成功且 operator resume 后恢复；
- 单次任务失败不直接隔离节点：只有基础设施类错误才计入节点失败；任务业务失败
  不计入（避免把“模型答错”误判为节点坏）。
- 熔断状态持久化在 `nodes`，重启后保留；避免重启后立刻把坏节点重新打满。

---

## 8. 派发协议（agent-runtime）

### 8.1 契约依据

fleet 依赖 agent-runtime 的以下公开 API（以 agent-runtime `docs/API.md` 为准）：

| 用途 | 方法与路径 | 关键点 |
|---|---|---|
| 健康 | `GET /v1/healthz` | 200 + `{"status":"ok"}` |
| 版本 | `GET /v1/version` | version/commit/build_date/schema_version |
| 建会话 | `POST /v1/sessions` | 201；`provider/model/workspace` 必填 |
| 查会话 | `GET /v1/sessions/{id}` | 状态 + usage |
| 提交 turn | `POST /v1/sessions/{id}/turns` | 202；`Idempotency-Key` |
| 查 turn | `GET /v1/sessions/{id}/turns` | 分页 `after_seq` |
| 查消息 | `GET /v1/sessions/{id}/messages` | 分页 `after_seq`，断线补齐 |
| SSE | `GET /v1/sessions/{id}/events` | 事件 id；`Last-Event-ID`；保留 256 |
| 取消 | `POST /v1/sessions/{id}/cancel` | 取消 running+queued |
| 完成 | `POST /v1/sessions/{id}/complete` | 终态，不再提交 |
| 审计 | `GET /v1/sessions/{id}/audit` | 可选，结果摘要用 |

- 认证：`Authorization: Bearer <node token>`；每个节点独立 token。
- 错误体：`{"error":{"code","message","retryable"}}`；fleet 直接映射错误分类。
- 请求体上限 1 MiB；fleet 的 goal/acceptance 超过 256 KiB 时拒绝（`400 task_too_large`）。
- 不调用 agent-runtime 的内部包、不读它的 SQLite、不假设其目录结构。

### 8.2 建会话

```http
POST /v1/sessions
Authorization: Bearer <node token>
Content-Type: application/json
Idempotency-Key: fleet-tsk_...-1-session
```

```json
{
  "title": "fleet tsk_... attempt 1",
  "provider": "openai",
  "model": "gpt-5.6-terra",
  "system_prompt": "你是 agent-fleet 派发的执行节点。完成任务后给出最终结果。",
  "workspace": "/home/agent/workspaces/tsk_...",
  "metadata": {
    "source": "agent-fleet",
    "fleet_task_id": "tsk_...",
    "fleet_attempt": "1",
    "fleet_issuer": "platoon"
  }
}
```

- `provider/model/workspace` 从任务 `metadata` 或节点默认配置取；任务可覆盖 model，
  但必须被节点能力允许（`models` 包含）。
- `workspace` 由节点侧配置/模板决定；fleet 不创建本地目录。若任务需要跨节点迁移，
  workspace 必须在共享存储或由节点模板重建（§10）。
- `metadata` 用于追溯；不包含 token/密钥。

### 8.3 提交 turn

```http
POST /v1/sessions/{session_id}/turns
Authorization: Bearer <node token>
Idempotency-Key: fleet-tsk_...-attempt-1-turn
```

```json
{
  "input": "任务目标：...\n验收标准：...\n输入：...\n请执行并在最后给出结果摘要。"
}
```

- turn 的 `Idempotency-Key` 由 `task_id + attempt_no` 派生；同一 attempt 重试必须复用，
  避免重复入队。
- 输入包含：goal、acceptance、inputs（URI/摘要）、上一次失败原因（重试时）、
  迁移摘要（迁移时）、结果格式要求。
- 不在 input 中放节点 token、其他任务内容或未授权租户数据。

### 8.4 事件与对账

派发 worker 在提交 turn 后：

1. 打开 `GET /events?after_event_id=0`（或当前 `LastEventID`）；
2. 解析 `turn.started` / `message.delta` / `tool.started` / `tool.finished` /
   `turn.finished`；
3. 把事件摘要写入 `task_events`（`message.delta` 节流）；
4. 收到 `turn.finished` 后：
   - `status=completed` → `GET /messages?after_seq=<last>` 取最终 assistant 消息；
     `GET /sessions/{id}` 取 usage；
   - `status=failed/cancelled/interrupted` → 记录 `error_code`，按 §9 分类；
5. 如果 SSE 断开：
   - 用 `Last-Event-ID` 重连；服务端保留 256 个事件；
   - 如果 `X-SSE-Replay-Truncated: true`，用 `GET /messages?after_seq=` 补齐，
     以 messages 为准；
6. 兜底轮询：即使 SSE 正常，也每 15s `GET /sessions/{id}` + `GET /turns` 对账一次，
   防止事件丢失/服务端心跳异常；
7. 收到 `turn.finished` 后关闭 SSE；不要重复处理同一 turn。

**注意：** agent-runtime 的 `turn.finished` 不包含最终文本；必须拉 messages。
`turn.finished` 的 `status` 是 `completed|failed|cancelled|interrupted`，不是 session 状态。
**实现：** W-19 已把上述 SSE 主路径接入 `internal/scheduler/dispatcher.go`，并保留
`GetTurn` 兜底轮询与无 SSE 时降级，见 [`docs/coordinator/19-sse-streaming.md`](coordinator/19-sse-streaming.md)。

### 8.5 超时

| 阶段 | 默认超时 | 超时处理 |
|---|---|---|
| TCP/TLS/health | 2s | 节点失败计数 |
| 建会话 | 10s | 可重试；复用幂等键 |
| 提交 turn | 10s | 可重试；先查 session/turn |
| turn 总时长 | 任务 `timeout`（默认 30m） | 先 cancel，再按可重试分类 |
| SSE 静默 | 90s | 重连 + 对账；不直接判失败 |
| 取消 | 15s | 记录 cancel_error，任务仍终态 |

- 任务 `timeout` 是墙钟上限；到点后 `POST /cancel`，attempt 标记 failed
  `error=task_timeout`，按策略决定是否重试（默认不重试，避免无限烧钱）。
- 不在 fleet 里实现 provider 重试；provider 重试属于 agent-runtime（它已有 4 次
  指数退避）。fleet 只处理 turn 级失败。

> **W-32 补记（取消超时口径）**：§5.4 的后台取消上限由
> `scheduler.Options.CancelTimeout`（默认 5s）执行，调度器路径传给
> `Dispatcher.Cancel` 的上下文以此封顶；`HTTPDispatcher.Cancel` 内部 15s 请求超时
> 仍作为直接调用或无更短 deadline 时的上限。超时/失败记录 `cancel_error`，任务
> 保持终态。见 [`docs/coordinator/33-async-cancel-error.md`](coordinator/33-async-cancel-error.md)。

### 8.6 错误分类与重试矩阵

| 错误来源 | 例子 | Retryable | 处理 |
|---|---|---|---|
| 连接失败/DNS | `connection refused`、DNS timeout | 是 | 节点失败计数；换节点或退避 |
| HTTP 429 | `client_quota_exceeded` | 是 | 读 `Retry-After`；节点降权 |
| HTTP 5xx | `unavailable`、`internal_error` | 是 | 退避；≥3 次节点 degraded |
| HTTP 401/403 | token 错误 | 否 | 节点 quarantined；任务 failed `node_auth` |
| HTTP 400/413 | 请求非法/过大 | 否 | 任务 failed `invalid_request` |
| `session_terminal` | 会话已完成 | 是（新 session） | 新建 session 后重试 |
| `queue_full` | 会话队列满 | 是 | 换节点或退避 |
| `turn.finished failed` | provider/tool 失败 | 看 `error_code` | 见下 |
| `turn.finished interrupted` | 进程崩溃 | 是 | attempt lost；重试/迁移 |
| `turn.finished cancelled` | 用户/超时取消 | 否 | 已取消或超时 |
| 结果格式不符 | JSON 解析失败 | 视策略 | 默认不重试，`result_invalid` |

turn 失败细分：

- `provider_*` / `model_*` / `rate_limited` / `timeout` → 可重试（消耗 attempt）。
- `tool_*` / `sandbox_*` / `workspace_*` → 默认不可重试（工具/环境错误重试通常无效）；
  任务可声明 `retry_on_tool_error=true`。
- `auth_*` / `config_*` → 不可重试，节点 quarantine 或任务 failed。
- 未知错误 → 默认可重试 1 次，然后 failed；记录 `unknown_error`。

### 8.7 派发并发与所有权

- scheduler 在事务内 claim task：`state=queued` → `scheduled`，lease owner/until。
- worker 拿到的 `Attempt` 带 `attempt_id`；所有后续写库用
  `WHERE attempt_id=? AND state IN (...)` 做 CAS。
- 如果 worker 崩溃/lease 过期，reconciler 可以接管；旧 worker 的写会因状态不匹配失败。
- 同一 task 的多次 attempt 不并发；同一 session 也只有一个 active turn（agent-runtime
  本身按 session 串行）。
- 全局 worker 池有界；每节点并发受 `max_concurrent` 限制；acquire 用令牌桶/信号量。

---

## 9. 结果汇聚、重试与失败语义

### 9.1 成功判定

一次 attempt 成功需要同时满足：

1. HTTP 提交成功，turn 存在；
2. `turn.finished.status == completed`；
3. `finish_reason` 属于 `stop`/`length`/`content_filter`（记录但成功；`length` 可标记
   `truncated=true`）；
4. 能拉到至少一条该 turn 的 assistant 消息；
5. 任务声明的结果格式（如有）解析成功。

不满足 → 失败，按 §8.6 分类。

### 9.2 结果提取

```text
messages := GET /v1/sessions/{id}/messages?after_seq=<start_seq>
final := 从后往前找 role=assistant 且 turn_id=<turn_id> 的第一条非空 content
summary := truncate(final.content, 64KiB)
output := {"text": summary}
if task.result_format == "json":
    block := 最后一个 ```json ... ``` 或整段 JSON
    if json.Valid(block) { output = block } else { failed(result_invalid) }
```

- 不把工具消息、system prompt、其他 session 内容写进结果。
- `summary` 超过 64 KiB 截断，并写 `truncated=true` 到 result metadata。
- 不在 fleet 里调用模型做摘要；摘要就是最终文本。
- `artifacts`：MVP 为空；如果最终 JSON 带 `artifacts` 数组，只接受 `kind/uri/sha256/size`
  且 URI 是 `http(s)://` 或 `file://`（不访问），原样记录并标 `unverified=true`。
  不猜测、不下载、不执行。
- W-30 起允许列表过滤后的引用与 attempt 终态在同一事务写入 `artifacts` 表
  （`(attempt_id, uri)` 唯一），并可用 `GET /v1/tasks/{id}/artifacts` 按任务枚举；
  `verified` 仍恒为 false，fleet 不抓取内容。
- W-31 起允许列表收敛为唯一实现 `domain.SanitizeArtifacts`（results 与 platoon
  适配器共用）：scheme 大小写不敏感，首尾/内部空白与控制字符、超长 URI（>2048）、
  超长 `kind`（>32）、超限 metadata（>16 键或单值 >256B）整条丢弃而**不截断**，
  空 `kind` 归一为 `file`，同 URI 去重，单 attempt 最多 64 条；全部被过滤时结果
  为 `nil`。声明上限属于「记录什么」的约束，不是内容校验，`verified` 仍恒 false。

### 9.3 任务级结果与 usage

- `winning_attempt`：最后一个 succeeded attempt；没有则最后一个 attempt。
- `TaskResult.Usage` = winning attempt 的 usage；
- `Task` 另存 `usage_total`（所有 attempt 之和，计费口径）和 `usage_winning`；
  API 返回两者，避免财务/展示混淆。
- `attempts` 历史保留每个 attempt 的状态、节点、错误、usage、session/turn 引用。
- `TaskResult.Attempt` 记录 winning attempt 序号；`Runtime` 记录节点/session/turn。

> **W-36 补记（任务 usage 读面与口径统一落地）**：`GET /v1/tasks/{id}`、
> `GET /v1/tasks` 与结果回报响应的 `task` 现输出 `usage_total` 与
> `usage_winning` 两个 usage 对象（始终存在，新任务为零值）；`results.usageTotals`
> 与 `aggregate.Aggregate` 使用同一 winning 口径（最后 succeeded，否则最后
> attempt），并在 `succeeded`/`failed`/`awaiting_human`/`retry_wait` 所有写入点
> 同时落库，使终态任务满足 `usage_winning == result.usage`。不新增迁移/配置/路由。
> 见 [`docs/coordinator/37-task-usage-read-surface.md`](coordinator/37-task-usage-read-surface.md)。

### 9.4 重试策略

```text
max_attempts = task.max_attempts (默认 3, 上限 10)
backoff(n) = min(max_backoff, base_backoff * 2^(n-1))
delay = random_uniform(0, backoff(n))   // full jitter，注入 Rand 以便测试
next_attempt_at = now + delay
```

- 每次重试创建新 attempt，`attempt_no+1`；`tasks.attempts` 同步递增。
- 同一 attempt 内的传输重试（提交 turn 超时）不增加 attempt；复用幂等键，先查后重发。
- 节点基础设施失败（连接/DNS/5xx）是否消耗 attempt：
  - 默认消耗，但单独记 `infra_failures`；`max_infra_failures=5` 时任务 failed
    `infra_exhausted`，防止无限换节点。
  - 如果失败发生在**提交 turn 之前**（建 session 失败），可配置为不消耗 attempt，
    只消耗 infra 预算；MVP 统一消耗，简单可预测。
- 重试时输入追加：
  ```
  上一次尝试失败：<code>: <message>（第 n 次）
  请避免重复副作用；如果已经完成，请直接给出结果。
  ```
- 重试节点选择：排除刚失败的节点（软避让），除非它是唯一候选；会话亲和优先，
  但如果是 session_not_found/节点失联，强制新 session。
- 达到 `max_attempts`：
  - 默认 `failed`，`error=attempts_exhausted`；
  - 任务可声明 `on_exhausted=human` → `awaiting_human`，等待人工 retry。
- 取消/超时不重试（除非任务显式 `retry_on_timeout=true`，默认 false）。

### 9.5 子任务汇聚

```go
type AggregationPolicy string

const (
    AggregateNone       AggregationPolicy = "none"        // 默认：父任务不等子任务
    AggregateAllSuccess AggregationPolicy = "all_success" // MVP 实现
    AggregateAnySuccess AggregationPolicy = "any_success" // V2
    AggregateQuorum     AggregationPolicy = "quorum"      // V2
)
```

- `none`：父任务结果只来自自己的 attempt；子结果附在 `children` 里，仅供展示。
- `all_success`：父任务进入 `aggregating` 后等待所有直接子任务终态；
  - 全部 `succeeded` → 父 `succeeded`；
  - 任一 `failed` → 父 `failed`，`error=child_failed`；
  - 任一 `awaiting_human` → 父 `awaiting_human`；
  - 父被取消 → 递归取消子，父 `cancelled`。
- 子结果排序 `(created_at, task_id)`，summary 截断；父结果不拼接全部子文本，
  只给 `children` 数组和计数，避免结果爆炸。
- 父任务的 `usage` 只算自己的 attempt；子任务 usage 在各自结果里，API 可聚合查询。

### 9.6 失败语义与人工介入

- `failed` 是终态，但保留 attempt 历史；`POST /v1/tasks/{id}/retry` 可人工重置：
  - 仅允许 `failed/awaiting_human`；
  - 重置 `attempts=0`（或保留并增加 max）、`state=queued`、清 error；
  - 写 `task.queued` + `task.retry` 事件，记录操作者。
- `awaiting_human` 用于：
  - `on_exhausted=human`；
  - 子任务部分失败且策略要求人工；
  - 迁移连续失败。
- 人工操作都要审计：谁、何时、对哪个 task、做了什么。

---

## 10. 会话迁移与续跑（W-13）

### 10.1 现实约束

agent-runtime 当前**没有** session export/import API，也没有跨节点迁移接口；它的
会话状态在节点本地 SQLite，workspace 在节点本地文件系统。因此：

- 不能直接复制 agent-runtime 的 SQLite（WAL、schema 版本、并发写都不安全）；
- 不能假设节点间共享文件系统；
- 不能在 fleet 里重新执行工具/模型（违反 D1）。

### 10.2 MVP：逻辑迁移

**目标：** 在节点失联/隔离时，把任务的“对话上下文 + 任务目标 + 当前状态”交给新节点，
让新节点开一个新 session 继续，而不是恢复完全相同的 session。

**前提：**

- 任务在提交时声明 `migration=auto|manual|never`（默认 `auto`，但仅对可迁移任务）。
- 旧节点仍可达时，先 `POST /v1/sessions/{id}/cancel` 停止旧 turn；不可达则直接进入
  迁移，旧 attempt 标记 `lost`。
- 目标节点满足任务的 Required 能力；workspace 通过共享存储/节点模板可重建，
  否则只能迁移对话上下文，文件变更留在旧节点（在结果里明确标注）。

**步骤：**

1. `Plan`：
   - 读取 task、attempt、旧 session 的 turns/messages/usage；
   - 选择目标节点（路由 + 排除旧节点）；
   - 生成 `MigrationPlan{mode:logical, from, to, bundle}`。
2. `Extract`：
   - `GET /v1/sessions/{old}/messages?after_seq=0` 分页拉全量；
   - `GET /v1/sessions/{old}` 取 metadata/usage；
   - 过滤掉 system prompt 中可能含节点本地路径的内容；保留 user/assistant/tool 消息；
   - 生成有界摘要：最近 N 条消息全文 + 更早消息的角色/摘要；总大小 ≤ 256 KiB。
3. `Validate`：
   - 目标节点健康、能力满足、容量可用；
   - 目标节点版本支持同样的 provider/model；
   - 旧 session 没有未完成的 tool call（有则等 cancel 落盘或补合成结果）。
4. `Seed`：
   - `POST /v1/sessions` 在目标节点建新 session；
   - 提交一个 handoff turn：
     ```
     你在接手一个迁移任务。以下是原节点上的对话摘要与当前状态。
     任务目标：...
     验收标准：...
     已完成：...
     未完成：...
     请从当前状态继续；不要重复已完成的副作用。
     ```
   - handoff turn 使用新的 `Idempotency-Key`（`task_id + attempt + migrate`）。
5. `Commit`：
   - 事务内更新 task：新 attempt、新 session/turn、`assigned_node=to`；
   - 写 `task.migrated` + `session_migrations` 记录；
   - 旧 attempt 标记 `lost/migrated`；旧 session 不删除（保留审计）。
6. `Verify`：
   - 新 session 能收到 `turn.started`；否则迁移失败，按重试处理。

**保证与限制：**

- 只保证**任务上下文连续**，不保证 token 级/消息级完全一致；
- 工具副作用可能重复（handoff 明确要求避免），交付语义仍是 at-least-once；
- 文件系统变更不自动迁移；需要共享 workspace 或任务结果里带 diff/artifact；
- 迁移算一次新 attempt；连续失败进入 `awaiting_human`；
- 旧节点恢复后不允许它继续写同一 task；fleet 以 `assigned_node` 和 attempt CAS 拒绝。

### 10.3 V2：物理迁移

预留给 agent-runtime 增加：

```http
GET  /v1/sessions/{id}/export   -> SessionBundle
POST /v1/sessions/import        -> {id}
```

`SessionBundle`（fleet 侧接口，字段与 agent-runtime 协商）：

```json
{
  "version": 1,
  "task_id": "tsk_...",
  "source_node": "node-a",
  "session": {"provider": "...", "model": "...", "system_prompt": "..."},
  "messages": [ ... ],
  "turns": [ ... ],
  "usage": { ... },
  "workspace": {"mode": "shared|archive", "ref": "...", "sha256": "..."}
}
```

- 物理迁移必须由 agent-runtime 提供原子导入，fleet 不直接写它的 DB。
- 工作区归档由节点生成/校验；fleet 只传递引用，不执行解压/命令。
- 迁移期间旧节点冻结 session（或先 cancel）；导入后新节点继续，session ID 可复用或
  重新映射；fleet 记录 `old_session_id -> new_session_id`。
- 在 agent-runtime 没有该能力前，`Migrator` 只用逻辑实现；`doctor` 会显示
  `physical_migration=unsupported`。

### 10.4 触发条件

| 场景 | 行为 |
|---|---|
| 节点 offline/quarantined，task running | 默认自动逻辑迁移；`migration=never` 则重试 |
| 节点恢复但旧 attempt 仍 running | 先对账；如果 turn 已终态，采用结果；否则取消/迁移 |
| 人工 `POST /v1/tasks/{id}/handoff` | 强制迁移到指定节点；需目标健康 |
| 节点 draining 且 task running | 等完成，不迁移；超过 drain 超时才迁移 |
| session_not_found | attempt lost；新建 session（等价逻辑迁移，无需拉消息） |

---

## 11. SQLite 存储 schema

### 11.1 连接与迁移

- 驱动：`modernc.org/sqlite`（纯 Go，`CGO_ENABLED=0`）。
- DSN 示例：`file:/path/agent.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)`
- PRAGMA：
  - `journal_mode=WAL`
  - `synchronous=NORMAL`
  - `busy_timeout=5000`
  - `foreign_keys=ON`
  - `temp_store=MEMORY`
- 单写连接（`db.SetMaxOpenConns` 对写池 =1）；读连接可单独 `MaxOpenConns=4`。
- 迁移：`internal/store/migrations/*.sql` + `embed`；`schema_migrations(version, applied_at)`；
  启动时在 `BEGIN IMMEDIATE` 中按 version 升序执行；失败回滚并拒绝启动。
- 只增表/加列；删列走新表迁移；禁止运行时猜 `ALTER`。
- 时间统一 Unix 毫秒 `INTEGER`；JSON 存 `TEXT`，不做 SQLite JSON 查询依赖
  （能力/标签过滤在 Go 侧做，保证跨版本行为一致）。

### 11.2 DDL（0001_init.sql）

```sql
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS nodes (
    id              TEXT PRIMARY KEY,
    endpoint        TEXT NOT NULL,
    status          TEXT NOT NULL,
    version         TEXT NOT NULL DEFAULT '',
    platform        TEXT NOT NULL DEFAULT '',
    capabilities_json TEXT NOT NULL DEFAULT '{}',
    labels_json     TEXT NOT NULL DEFAULT '{}',
    max_concurrent  INTEGER NOT NULL DEFAULT 1,
    running         INTEGER NOT NULL DEFAULT 0,
    queued          INTEGER NOT NULL DEFAULT 0,
    load            REAL NOT NULL DEFAULT 0,
    latency_ms      REAL NOT NULL DEFAULT 0,
    failure_count   INTEGER NOT NULL DEFAULT 0,
    cooldown_until  INTEGER,
    last_heartbeat  INTEGER NOT NULL,
    registered_at   INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    token_ref       TEXT NOT NULL DEFAULT '',
    CHECK (max_concurrent > 0),
    CHECK (status IN ('pending','healthy','degraded','draining','offline','quarantined'))
);

CREATE INDEX IF NOT EXISTS idx_nodes_status ON nodes(status, last_heartbeat);
CREATE INDEX IF NOT EXISTS idx_nodes_heartbeat ON nodes(last_heartbeat);

CREATE TABLE IF NOT EXISTS tasks (
    id                 TEXT PRIMARY KEY,
    parent_id          TEXT REFERENCES tasks(id) ON DELETE SET NULL,
    root_id            TEXT NOT NULL,
    issuer             TEXT NOT NULL,
    source             TEXT NOT NULL DEFAULT 'api',
    idempotency_key    TEXT,
    goal               TEXT NOT NULL,
    acceptance         TEXT NOT NULL DEFAULT '',
    capabilities_json  TEXT NOT NULL DEFAULT '{}',
    inputs_json        TEXT NOT NULL DEFAULT '[]',
    priority           INTEGER NOT NULL DEFAULT 0,
    state              TEXT NOT NULL,
    state_reason       TEXT NOT NULL DEFAULT '',
    attempts           INTEGER NOT NULL DEFAULT 0,
    max_attempts       INTEGER NOT NULL DEFAULT 1,
    infra_failures     INTEGER NOT NULL DEFAULT 0,
    max_infra_failures INTEGER NOT NULL DEFAULT 5,
    timeout_ms         INTEGER,
    result_format      TEXT NOT NULL DEFAULT 'text',
    aggregation        TEXT NOT NULL DEFAULT 'none',
    assigned_node      TEXT REFERENCES nodes(id) ON DELETE SET NULL,
    runtime_session_id TEXT NOT NULL DEFAULT '',
    runtime_turn_id    TEXT NOT NULL DEFAULT '',
    result_json        TEXT,
    usage_total_json   TEXT,
    usage_winning_json TEXT,
    last_error_json    TEXT,
    deadline           INTEGER,
    next_attempt_at    INTEGER,
    lease_owner        TEXT NOT NULL DEFAULT '',
    lease_until        INTEGER,
    version            INTEGER NOT NULL DEFAULT 1,
    metadata_json      TEXT NOT NULL DEFAULT '{}',
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    started_at         INTEGER,
    finished_at        INTEGER,
    CHECK (state IN ('queued','scheduled','dispatching','running','aggregating',
                     'retry_wait','succeeded','failed','cancelled','awaiting_human')),
    CHECK (result_format IN ('text','json')),
    CHECK (aggregation IN ('none','all_success','any_success','quorum')),
    CHECK (attempts >= 0),
    CHECK (max_attempts >= 1),
    CHECK (infra_failures >= 0),
    CHECK (max_infra_failures >= 1)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_idem
    ON tasks(issuer, idempotency_key)
    WHERE idempotency_key IS NOT NULL AND idempotency_key <> '';

CREATE INDEX IF NOT EXISTS idx_tasks_runnable
    ON tasks(state, next_attempt_at, priority DESC, created_at);

CREATE INDEX IF NOT EXISTS idx_tasks_node
    ON tasks(assigned_node, state);

CREATE INDEX IF NOT EXISTS idx_tasks_parent
    ON tasks(parent_id, state);

CREATE INDEX IF NOT EXISTS idx_tasks_lease
    ON tasks(lease_until)
    WHERE lease_owner <> '';

CREATE TABLE IF NOT EXISTS task_attempts (
    id                 TEXT PRIMARY KEY,
    task_id            TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_no         INTEGER NOT NULL,
    node_id            TEXT NOT NULL REFERENCES nodes(id) ON DELETE RESTRICT,
    state              TEXT NOT NULL,
    idempotency_key    TEXT NOT NULL,
    runtime_session_id TEXT NOT NULL DEFAULT '',
    runtime_turn_id    TEXT NOT NULL DEFAULT '',
    last_event_id      INTEGER NOT NULL DEFAULT 0,
    last_message_seq   INTEGER NOT NULL DEFAULT 0,
    dispatch_at        INTEGER,
    started_at         INTEGER,
    finished_at        INTEGER,
    result_json        TEXT,
    error_json         TEXT,
    usage_json         TEXT,
    created_at         INTEGER NOT NULL,
    updated_at         INTEGER NOT NULL,
    UNIQUE(task_id, attempt_no),
    CHECK (state IN ('dispatching','running','succeeded','failed','cancelled','lost'))
);

CREATE INDEX IF NOT EXISTS idx_attempts_task ON task_attempts(task_id, attempt_no);
CREATE INDEX IF NOT EXISTS idx_attempts_node ON task_attempts(node_id, state);

CREATE UNIQUE INDEX IF NOT EXISTS idx_attempts_session
    ON task_attempts(runtime_session_id, runtime_turn_id)
    WHERE runtime_session_id <> '' AND runtime_turn_id <> '';

CREATE TABLE IF NOT EXISTS task_events (
    task_id    TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    seq        INTEGER NOT NULL,
    attempt_id TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
    type       TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (task_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_task_events_created ON task_events(created_at);

CREATE TABLE IF NOT EXISTS session_migrations (
    id          TEXT PRIMARY KEY,
    task_id     TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_id  TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
    from_node   TEXT NOT NULL,
    to_node     TEXT NOT NULL,
    mode        TEXT NOT NULL,   -- logical|physical
    state       TEXT NOT NULL,   -- planned|extracting|seeding|verifying|completed|failed
    bundle_ref  TEXT NOT NULL DEFAULT '',
    last_error  TEXT NOT NULL DEFAULT '',
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    completed_at INTEGER,
    CHECK (mode IN ('logical','physical')),
    CHECK (state IN ('planned','extracting','seeding','verifying','completed','failed'))
);

CREATE INDEX IF NOT EXISTS idx_migrations_task ON session_migrations(task_id, created_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope         TEXT NOT NULL,
    key           TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    status        INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    expires_at    INTEGER NOT NULL,
    PRIMARY KEY (scope, key)
);

CREATE INDEX IF NOT EXISTS idx_idem_expires ON idempotency_keys(expires_at);

CREATE TABLE IF NOT EXISTS artifacts (
    id          TEXT PRIMARY KEY,
    task_id     TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_id  TEXT REFERENCES task_attempts(id) ON DELETE SET NULL,
    kind        TEXT NOT NULL,
    uri         TEXT NOT NULL,
    sha256      TEXT NOT NULL DEFAULT '',
    size        INTEGER NOT NULL DEFAULT 0,
    verified    INTEGER NOT NULL DEFAULT 0,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_artifacts_task ON artifacts(task_id, created_at);
-- W-30: 同一 attempt 的同一 URI 只允许一行（部分唯一索引，attempt_id 为 NULL 不参与）
CREATE UNIQUE INDEX IF NOT EXISTS idx_artifacts_attempt_uri
    ON artifacts(attempt_id, uri) WHERE attempt_id IS NOT NULL;
-- W-31: 分页列表 ORDER BY (created_at, id) 的覆盖索引
CREATE INDEX IF NOT EXISTS idx_artifacts_task_page ON artifacts(task_id, created_at, id);

CREATE TABLE IF NOT EXISTS coordinator_lease (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    owner      TEXT NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_events (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    action     TEXT NOT NULL,
    task_id    TEXT,
    node_id    TEXT,
    detail_json TEXT NOT NULL DEFAULT '{}',
    prev_hash  TEXT NOT NULL,
    hash       TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_events(ts);
CREATE INDEX IF NOT EXISTS idx_audit_task ON audit_events(task_id, seq);
```

### 11.3 关键事务

**创建任务（含幂等）：**

```sql
BEGIN IMMEDIATE;
-- 1. SELECT idempotency_keys WHERE scope=? AND key=?; 命中则比较 hash 并返回
-- 2. INSERT INTO tasks(...)
-- 3. INSERT INTO task_events(task_id, seq=1, type='task.created', ...)
-- 4. INSERT INTO idempotency_keys(...)
COMMIT;
```

**claim 任务：**

```sql
BEGIN IMMEDIATE;
SELECT id FROM tasks
 WHERE state='queued'
   AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
   AND (lease_until IS NULL OR lease_until < ?)
   AND (deadline IS NULL OR deadline > ?)
 ORDER BY priority DESC, created_at ASC
 LIMIT ?;
-- 对每个 id:
UPDATE tasks
   SET state='scheduled', lease_owner=?, lease_until=?, version=version+1, updated_at=?
 WHERE id=? AND state='queued' AND version=?;
-- rows affected = 1 才继续；否则跳过
INSERT INTO task_attempts(...);
INSERT INTO task_events(... type='task.routed' ...);
COMMIT;
```

**完成 attempt：**

```sql
BEGIN IMMEDIATE;
UPDATE task_attempts
   SET state=?, result_json=?, error_json=?, usage_json=?, finished_at=?, updated_at=?
 WHERE id=? AND state IN ('dispatching','running');
-- rows affected = 1 才继续；否则说明已被接管/取消
UPDATE tasks
   SET state=?, ...
 WHERE id=? AND state IN ('running','dispatching','aggregating')
   AND version=?;
INSERT INTO task_events(...);
COMMIT;
```

**父子汇聚：**

- 子任务终态写入后，同一事务查父任务；如果父任务 `state=aggregating` 且所有子任务
  终态，则更新父任务终态 + 事件。避免“先检查后写”的竞态。

### 11.4 约束与不变量

- `tasks.idempotency_key` 唯一性只在 `(issuer,key)` 且非空；允许不同 issuer 用同 key。
- `task_attempts(task_id, attempt_no)` 唯一；attempt 号从 1 连续递增。
- `runtime_session_id/runtime_turn_id` 唯一（非空时），防止两个 task 绑定同一 turn。
- `task_events(task_id, seq)` 主键；seq 由 store 在事务内分配（`MAX(seq)+1`）。
- 所有外键开启；删除 task 级联 attempt/event/artifact；nodes 不级联删除（RESTRICT），
  节点下线不删历史。
- 审计表只追加；加触发器拒绝 UPDATE/DELETE（与 agent-runtime 一致的思路）：
  ```sql
  CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON audit_events
  BEGIN SELECT RAISE(ABORT, 'audit_events is append-only'); END;
  CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON audit_events
  BEGIN SELECT RAISE(ABORT, 'audit_events is append-only'); END;
  ```

### 11.5 保留与清理

| 数据 | 保留 | 清理 |
|---|---|---|
| `tasks` 终态 | 180 天（可配置） | 归档到 JSONL 后删除 |
| `task_events` | 90 天 | 按 `created_at` 批量删 |
| `task_attempts` | 与 task 同生命周期 | 级联 |
| `idempotency_keys` | 24h | 每 10 分钟清理过期 |
| `audit_events` | 1 年 | 不自动删；人工归档 |
| `session_migrations` | 180 天 | 随 task 归档 |
| WAL | 自动 checkpoint | 启动/定时 `wal_checkpoint(TRUNCATE)` |

- 清理任务用单独的低频 goroutine；每批 ≤1000 行，避免长事务。
- 不在清理时删除 `running/dispatching` 任务。
- W-31 口径：`artifacts` 不单独清理。`task_id` 是 `ON DELETE CASCADE`（随任务
  归档/删除），`attempt_id` 是 `ON DELETE SET NULL`（attempt 历史清理后引用保留为
  任务级记录，审计不断档）。当前 schema 下不存在「`task_id` 指向已删除任务」的
  孤儿行，因此 §5.6 的「孤儿 artifact」由级联删除承担，不加独立清理任务。

### 11.6 备份与损坏

- 备份：`VACUUM INTO` 或在线复制 DB+WAL（用 SQLite backup API）；不直接 `cp` 正在写的 DB。
- 启动 `PRAGMA integrity_check`（可配置为快速检查）；损坏时拒绝启动并输出路径。
- 不把 DB 放 NFS/SMB；不支持多协调者共享同一个 DB 文件（D3）。

---

## 12. HTTP API

### 12.1 通用语义

- Base path：`/v1`。Content-Type：`application/json`；SSE：`text/event-stream`。
- 认证：`Authorization: Bearer <token>`；除 `/v1/healthz`、`/v1/version` 外都要求。
- 缺 token/错 token：`401 unauthorized`。
- 请求体上限：1 MiB；任务 goal+acceptance 上限 256 KiB → `413 payload_too_large`。
- 未知字段：`400 invalid_request`（严格解码）。
- 分页：`limit` 默认 50，最大 200；`after` 为上一页最后一个 ID；响应带 `next_after`。
- 错误体与 agent-runtime 对齐：
  ```json
  {"error":{"code":"task_not_found","message":"task not found","retryable":false}}
  ```
- 所有响应带 `X-Request-ID`；日志记录 method/path/status/latency，不记录 body/token。

### 12.2 端点总览

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/v1/healthz` | 存活/就绪；无需鉴权 |
| GET | `/v1/version` | 版本/commit/build_date/schema_version |
| POST | `/v1/tasks` | 提交任务；`Idempotency-Key` |
| GET | `/v1/tasks` | 列表；`state`、`parent_id`、`issuer`、`limit`、`after` |
| GET | `/v1/tasks/{id}` | 详情 + attempts + result + children 摘要（W-31 补全） |
| GET | `/v1/tasks/{id}/events` | SSE；`Last-Event-ID` = task event seq |
| POST | `/v1/tasks/{id}/cancel` | 递归取消；202 |
| POST | `/v1/tasks/{id}/retry` | 人工重试 failed/awaiting_human |
| POST | `/v1/tasks/{id}/handoff` | 强制迁移到指定节点（W-13） |
| GET | `/v1/tasks/{id}/migrations` | 任务迁移记录（W-18 自动迁移/人工 handoff） |
| GET | `/v1/tasks/{id}/artifacts` | 任务声明的输出引用（W-30，只记录不抓取） |
| GET | `/v1/tasks/{id}/attempts` | attempt 历史 |
| GET | `/v1/nodes` | 节点列表/健康/负载 |
| POST | `/v1/nodes/{id}/drain` | 停止接新任务；可选 `cancel_running`（W-31） |
| POST | `/v1/nodes/{id}/resume` | 恢复接任务 |
| GET | `/v1/metrics` | Prometheus 文本（可选） |
| GET | `/v1/audit/verify` | 校验控制面审计链（返回断点） |
| GET | `/v1/audit/events` | 分页列出审计事件（W-16 运维扩展） |

- W-31 起 `GET /v1/tasks/{id}/artifacts` 与其它列表端点同语义：`limit` 默认 50、
  上限 200、`after` 为上一页最后一个 artifact id、响应带 `next_after`（空串表示
  到底）；非法游标 `400 invalid_cursor`，非正整数 `limit` `400 invalid_request`。

### 12.3 `POST /v1/tasks`

请求：

```json
{
  "goal": "修复登录接口的 500 错误",
  "acceptance": "单测通过，提交 diff",
  "parent_id": null,
  "capabilities": {
    "required": {"os": "linux", "tools": "read_file,write_file,run_tests"},
    "preferred": {"model": "gpt-5.6-terra", "zone": "lan"}
  },
  "priority": 0,
  "max_attempts": 3,
  "timeout": "30m",
  "result_format": "text",
  "aggregation": "none",
  "metadata": {"model": "gpt-5.6-terra", "workspace": "/home/agent/ws"}
}
```

响应 `201 Created`：

```json
{
  "id": "tsk_...",
  "state": "queued",
  "issuer": "platoon",
  "created_at": "2026-12-12T12:00:00Z",
  "links": {"self": "/v1/tasks/tsk_...", "events": "/v1/tasks/tsk_.../events"}
}
```

- 同一幂等键重复提交：`200 OK`，返回原 task 快照；不重复创建。
- 幂等键不同 body：`409 idempotency_conflict`。
- 队列满：`503 queue_full`，`retryable=true`。
- `issuer` 由认证上下文决定；body 里的 `metadata.issuer` 不生效。

> **W-38 补记（`min_runtime_version` 创建与读面落地）**：`POST /v1/tasks` 接受可选
> `min_runtime_version`（`[v]major[.minor[.patch]]`，非法 `400 invalid_request`），
> 规范化后写入 `tasks.min_runtime_version`；`taskView` 在设置时返回该字段，
> 未设置时省略。handoff 目标版本不满足任务下限时返回 `409 version_mismatch`。
> 见 [`docs/coordinator/38-task-min-runtime-version.md`](coordinator/38-task-min-runtime-version.md)。

> **W-39 补记（`deadline` 创建与到期视图落地）**：`POST /v1/tasks` 接受可选
> `deadline`（RFC3339 时间文本，非法/非字符串 `400 invalid_request`），归一化为 UTC
> 写入既有 `tasks.deadline`；`taskView` 仅在设置时返回该字段。过去时间同样接受，
> 由调度器 queued 过期路径立即失败为 `failed/deadline_exceeded`。到期任务/attempt
> 错误码均为 `deadline_exceeded`（非重试），与 `task_timeout` 的单 attempt 超时区分。
> 见 [`docs/coordinator/39-task-deadline.md`](coordinator/39-task-deadline.md)。

> **W-33 补记（任务输入 `inputs` 落地）**：`POST /v1/tasks` 现接受可选
> `inputs: []ArtifactRef`（§4.4/§8.3），通过 `domain.NormalizeInputArtifacts`
> 严格校验（允许 `http(s)://`/`file://`、拒绝空白/控制字符/非法 UTF-8/重复 URI、
> 限制 URI/kind/metadata 长度与 64 条上限、空 kind 归一 `file`），非法返回
> `400 invalid_request`，合法引用持久化到 `tasks.inputs_json` 并通过
> `taskView.Inputs` 返回；dispatcher 的 turn input 在首次派发与重试中携带这些
> URI。见 [`docs/coordinator/34-task-inputs.md`](coordinator/34-task-inputs.md)。

> **W-40 补记（任务级 `deadline` 落地）**：`POST /v1/tasks` 现接受可选
> `deadline`（RFC3339 字符串，非法返回 `400 invalid_request`，合法值归一 UTC 写入
> 既有 `tasks.deadline` 列并经任务详情/列表返回）。调度器每轮队列与对账先处理
> 到期任务：queued 直接 `failed/deadline_exceeded` 不派发；`scheduled`/`dispatching`/
> `running`/`retry_wait`/`aggregating` 在单一事务内将任务与活跃 attempt 置为
> `failed/deadline_exceeded`（非重试），随后后台有界取消 runtime session（失败写
> `cancel_error`）；dispatcher 的等待/对账与 results 聚合均以任务 deadline 优先于
> attempt timeout、重试与 `on_exhausted=human`。`awaiting_human` 属终态不自动过期。
> 见 [`docs/coordinator/40-task-deadline.md`](coordinator/40-task-deadline.md)。

### 12.4 `GET /v1/tasks/{id}`

返回 task + 最近 attempt + result + children 摘要；不返回完整 transcript（避免大响应）。
完整消息通过 `GET /v1/tasks/{id}/attempts/{attempt}/messages`（可选，W-12 再加）或直接
查节点 API（受权限约束）。MVP 先不暴露 transcript，只给 summary。

> **W-31 补记（children 摘要落地）**：`children` 与父任务 `result.children` 共用
> `aggregate.SummarizeChildren`（按 `(created_at, task_id)` 排序、summary 截断 1 KiB、
> 带子任务 error），直接子任务最多返回 200 条并置 `children_truncated=true`；完整列表
> 仍走 `GET /v1/tasks?parent_id=<id>` 翻页。叶子任务不输出 `children` 键。见
> [`docs/coordinator/32-control-plane-read-surface.md`](coordinator/32-control-plane-read-surface.md)。

> **W-36 补记（任务 usage 字段落地）**：`GET /v1/tasks/{id}` 与 `GET /v1/tasks`
> 的 task 对象新增 `usage_total`（所有 attempt 之和）与 `usage_winning`
> （winning attempt），与 `result.usage` 及 `attempts[].usage` 并列返回。

### 12.5 SSE

`GET /v1/tasks/{id}/events`：

```text
id: 7
event: task.routed
data: {"task_id":"tsk_...","node_id":"node-a","score":0.87,"reasons":["capacity","affinity"]}

id: 8
event: task.dispatched
data: {"attempt":1,"session_id":"ses_...","turn_id":"turn_..."}

id: 9
event: task.running
data: {"turn_id":"turn_..."}
```

- `Last-Event-ID` 为 task event seq；服务端从 DB 回放 `seq > after` 的事件。
- 保留窗口：DB 里的 events（受清理策略限制）；如果请求的 seq 太旧，返回
  `X-Fleet-Replay-Truncated: true`，客户端用 `GET /v1/tasks/{id}` 重建。
- 心跳注释行 `: keepalive` 每 15s；客户端忽略。
- 任务终态后发送 `task.succeeded/failed/cancelled`，然后关闭流；客户端应主动断开。

> **W-34 补记（回放截断水位落地）**：迁移 `0008` 新增
> `task_event_state(task_id, pruned_through_seq)` 记录每任务被保留策略删除过的最大
> 事件 seq（随任务级联删除）；`store.PruneTaskEvents` 在同一事务里删除批次并推进
> 水位，`store.TaskEventPrunedThroughSeq` 读取水位。事件 seq 分配改为
> `max(剩余 MAX(seq), 水位) + 1`，全部事件被清理后不会从 1 重排。
> `GET /v1/tasks/{id}/events` 在 `pruned_through_seq > after`（`Last-Event-ID` 或
> `after`）时于 `200` 响应前设置 `X-Fleet-Replay-Truncated: true`，客户端收到后
> 用 `GET /v1/tasks/{id}` 重建；水位不超过 cursor 时不发该头。见
> [`docs/coordinator/35-sse-replay-truncation.md`](coordinator/35-sse-replay-truncation.md)。

### 12.6 节点管理

- `GET /v1/nodes` 返回节点状态、能力、running/queued/load/latency/failure；
  不返回 token。
- `POST /v1/nodes/{id}/drain`：`202`；状态 `draining`，不再接新任务；已有 running 完成；
  可选 `{"cancel_running":true}` 取消/迁移。
- `POST /v1/nodes/{id}/resume`：`202`；`quarantined/offline` → `pending`，下次探测决定。
- 配置变更（新增节点）MVP 需要重启协调者；V2 支持 `POST /v1/nodes/reload`。

> **W-31 补记（drain cancel_running 落地）**：不带 body 时行为不变（只标 `draining`，
> 运行中 attempt 自然跑完）；带 `{"cancel_running":true}` 时先标 `draining`，再对该节点上
> `dispatching/running` attempt 对应的去重任务逐个调用 `scheduler.Cancel`（取消 runtime
> session、写 `task.cancelled` 事件、审计与指标），响应 `202` 附
> `cancelled_tasks`/`task_ids`。请求体严格解码，未知字段 `400 invalid_request`；
> 取消阶段失败返回 `500 cancel_running_failed`（节点已 draining，可重试）。
> 见 [`docs/coordinator/32-control-plane-read-surface.md`](coordinator/32-control-plane-read-surface.md)。

### 12.7 健康与指标

`GET /v1/healthz`：

```json
{
  "status": "ok",
  "coordinator_id": "fleet-a",
  "schema_version": 1,
  "nodes": {"healthy": 3, "offline": 1},
  "queue": {"queued": 2, "running": 5},
  "time": "2026-12-12T12:00:00Z"
}
```

- 启动未完成/对账中：`503 {"status":"starting"}`；优雅退出：`503 {"status":"draining"}`。
- 不把节点 token、DB 路径、任务内容放进 healthz。

> **W-31 补记（healthz/version 字段落地）**：`/v1/healthz` 现输出 `coordinator_id`
> （未配置时省略）、`schema_version`（`schema_migrations` 最大版本，无 store 时省略）与
> `queue:{queued,running}`；`running` 按 `scheduled+dispatching+running` 任务数统计，
> 与 `CountActiveTasksByIssuer`/`fleet_tasks_inflight` 口径一致。`/v1/version` 改为
> `{version, commit?, build_date?, schema_version}`，`commit`/`build_date` 来自
> `-ldflags -X main.commit/main.buildDate`。见
> [`docs/coordinator/32-control-plane-read-surface.md`](coordinator/32-control-plane-read-surface.md)。

指标（Prometheus 文本，MVP 可选）：

```text
fleet_tasks_total{state="succeeded|failed|cancelled"}
fleet_tasks_inflight
fleet_queue_depth
fleet_node_healthy{node="node-a"}
fleet_node_running{node="node-a"}
fleet_dispatch_latency_seconds_bucket
fleet_retry_total{reason="..."}
fleet_migration_total{mode="logical",result="..."}
```

`internal/obs/prometheus.go` 区分 counter/gauge/histogram 渲染：gauge 输出单值；
histogram 输出累计有限桶、`le="+Inf"`（等于 `_count`）、`_count`/`_sum` 与
`# TYPE` 声明，标签值按 Prometheus 规则转义（W-23，见
[`docs/coordinator/23-prometheus-metrics.md`](coordinator/23-prometheus-metrics.md)）。
`fleet_node_running{node=...}` 自 W-24 起按持久化活动 attempts 统计真实值，
同见 [`docs/coordinator/24-node-running-metrics.md`](coordinator/24-node-running-metrics.md)。

### 12.8 platoon 互通（W-14）

- **platoon 作为执行器**：fleet 的 `runtime/platoon` 适配器调用 platoon HTTP：
  - `POST /tasks` `{goal, acceptance, to}` → `202` + task snapshot；
  - `GET /tasks/{id}` 轮询状态；
  - 把 `accepted/running/delivered/succeeded/failed/cancelled` 映射为 fleet attempt；
  - **验收链在 platoon 内部完成**（pm/qa 的 accept/reject），fleet 不重复验收；
  - platoon 没有回调，fleet 用轮询 + 退避；超时/取消映射到 platoon 的 cancel（若不可用，
    标记 `cancel_unsupported` 并等待终态）。
- **fleet 作为 platoon 的执行器**：platoon 通过 `POST /tasks` 提交给 fleet 时，
  fleet 以 `source=platoon` 创建任务；结果由 platoon 侧轮询 fleet `GET /tasks/{id}`
  （W-14 可提供 webhook/回调，MVP 不做）。
- **混合执行器（W-21）**：`dispatcher.mode=hybrid` 注册 `platoon.node` 虚拟节点
  （`platoon://virtual`，注册即 healthy，探针跳过），与 agent-runtime 节点一起参与
  能力/容量/权重路由；`scheduler.NodeDispatcher` 按节点/attempt 的 `node_id` 在
  `HTTPDispatcher` 与 `platoon.Dispatcher` 间选择，覆盖派发、重启对账与取消。
  **多上游（W-22）**：`platoon.upstreams[]` 为每个上游生成独立虚拟节点及独立
  `platoon.Dispatcher`（独立 endpoint/token/default_to/timeout/poll），支持按能力池
  在多个 platoon 上游间路由，重启对账/取消仍按 `node_id` 落到对应上游。
- 不把 fleet 的内部 attempt/节点细节暴露给 platoon；只映射 task state/result/error。

### 12.9 `GET /v1/tasks/{id}/artifacts`（W-30/W-31）

```http
GET /v1/tasks/{id}/artifacts?limit=50&after=art_...
```

```json
{
  "task_id": "tsk_...",
  "artifacts": [
    {
      "id": "art_...",
      "task_id": "tsk_...",
      "attempt_id": "att_...",
      "kind": "file",
      "uri": "file:///tmp/out.json",
      "sha256": "abc",
      "size": 11,
      "verified": false,
      "metadata": {"unverified": "true"},
      "created_at": "2026-12-20T10:00:00Z"
    }
  ],
  "next_after": "art_...",
  "links": {"self": "...", "task": "...", "events": "..."}
}
```

- 排序与游标均为 `(created_at, id)`：同毫秒写入的多条引用靠 id 打破平局，翻页
  不重复不遗漏；`after` 必须是该任务的 artifact id（跨任务 id 同样非法）。
- 只返回引用，不代理/下载内容；`verified` 恒 false。`attempt_id` 在 attempt 历史
  被清理后为 `null`，引用仍保留。
- 未知任务 `404 task_not_found`；store 未配置 `503 task_service_unavailable`；
  非法游标 `400 invalid_cursor`；`limit` 非正整数 `400 invalid_request`。

---

## 13. 可观测性与审计

### 13.1 日志

- 结构化 JSON（`log/slog`），字段：`ts`、`level`、`msg`、`task_id`、`attempt_id`、
  `node_id`、`event`、`error_code`、`duration_ms`。
- 不记录：token、Authorization、完整 goal/transcript（可记录长度/hash）、
  用户文件内容、provider 密钥。
- 每个 task 的状态变化至少一条日志；高频 delta 不逐条打。
- 默认 info；调试用 `AGENT_FLEET_LOG_LEVEL=debug`，但 token 仍不打印。

### 13.2 审计

- 控制面审计：任务创建/取消/重试/迁移、节点注册/隔离/resume、配置变更、人工操作。
- `audit_events` 追加式哈希链：`hash = SHA256(prev_hash || canonical_json(event))`；
  启动时校验链；`GET /v1/audit/verify` 返回断点。
- 审计只记引用/摘要，不记消息正文；任务内容审计在 agent-runtime 侧。
- 审计事件与 task event 分开：task event 用于 UI/SSE，audit 用于不可否认性。

> **W-35 补记（启动校验与离线验证落地）**：`coord` 在迁移与 WAL checkpoint 之后、
> 获取 `coordinator_lease` 之前调用 `audit.Recorder.Verify` 全链校验；校验失败或
> 断链时 fail-closed 拒绝启动，错误包含数据库路径、首个断点 `seq` 与原因且不输出
> 事件 `detail`；完整时发布 `fleet_audit_chain_ok 1` 并记录 `audit chain verified`
> （`events`/`head_hash`）。新增离线子命令 `agent-fleet audit --config <path>`
> （完整输出 `audit: ok (events=N head_hash=...)` 退出 0，断链输出断点退出非零），
> 供协调者拒绝启动时定位问题或巡检使用。`GET /v1/audit/verify` 行为不变（断链仍
> 返回 `200 ok=false`），并在每次校验后刷新 `fleet_audit_chain_ok`。见
> [`docs/coordinator/36-audit-startup-verification.md`](coordinator/36-audit-startup-verification.md)。

### 13.3 指标与告警建议

- 关键 SLI：任务成功率、P95 派发延迟、排队时长、节点心跳成功率、迁移成功率。
- 告警：无 healthy 节点、队列持续增长、单节点失败率 >50%、协调者 lease 丢失、
  DB 写错误、审计链断。
- 不在 MVP 内置告警；输出 Prometheus 文本供外部采集。

> **W-35 补记（审计链状态指标）**：新增 gauge `fleet_audit_chain_ok`（1=链完整，
> 0=断链）。`coord` 启动校验通过时置 1，`GET /v1/audit/verify` 每次校验按结果
> 刷新（存储读取错误不刷新），外部采集可据此对 §13.3“审计链断”告警。见
> [`docs/coordinator/36-audit-startup-verification.md`](coordinator/36-audit-startup-verification.md)。

### 13.4 tracekit（可选）

- 若同组织 tracekit 可用，`obs` 包可把 task/attempt 的 span 写入 tracekit；
  `trace_id` 写入 task metadata/日志。MVP 不强制依赖，避免 `replace` 复杂化；
  W-02 先留接口。

---

## 14. 测试策略与三平台 CI

### 14.1 原则

- **确定性**：注入 `Clock`、`IDGenerator`、`Rand`（用于 jitter/平局 hash 固定）；
  测试不 sleep 墙钟，使用 fake clock/短超时。
- **不访问真实网络/key/nexus**：agent-runtime 用 `httptest.Server` + fake SSE；
  SQLite 用 `t.TempDir()`；节点 token 用临时文件。
- **行为断言优先**：断言 DB 行、HTTP 响应、事件顺序、退出码，不依赖内部调用次数。
- **每个测试独立**：临时 DB、临时目录、独立 HTTP server；`t.Cleanup` 关闭。
- `go build ./...`、`go vet ./...`、`go test ./...`、`go test -race ./...` 必须过。
- 所有测试可在 `CGO_ENABLED=0` 下运行；不依赖 cgo/NDK。

### 14.2 分层测试

| 层 | 重点 | 方式 |
|---|---|---|
| `domain`/`id` | 状态转换、前缀、时间格式、终态不可变 | 表驱动单测 |
| `store` | 迁移、约束、事务、并发 claim、幂等、审计触发器 | 临时 SQLite；并发 goroutine |
| `routing` | 能力匹配、硬过滤、打分、平局、容量、亲和 | 纯函数表驱动；固定节点快照 |
| `registry` | 心跳状态机、TTL、失败计数、quarantine、drain | fake prober + fake clock |
| `runtime/agentruntime` | HTTP 错误映射、SSE 解析、断线补齐、取消、usage | `httptest` + SSE fixture |
| `scheduler` | claim、派发、重试、取消、恢复、父子汇聚 | fake store/runtime/clock |
| `migration` | 逻辑迁移、失败回退、旧节点恢复、幂等 | fake runtime + 真 SQLite |
| `api` | 鉴权、幂等、错误码、分页、SSE、节点管理 | `httptest.Server` |
| e2e | 真 agent-runtime + fake provider + 多节点 | 见 §14.4 |

### 14.3 关键用例

**任务/状态机**

- 创建 → queued → routed → dispatching → running → succeeded；事件顺序正确。
- 同幂等键同 body 返回同一 task；不同 body → 409；并发同 key 只创建一个。
- 取消 running：递归取消子任务，runtime 收到 cancel，事件终态；重复取消幂等。
- 终态不可变；非法转换返回内部错误（测试直接调 store）。
- 父子 `all_success`：全部成功、一个失败、子 awaiting_human 三种路径。
- 崩溃恢复：手工把 task 置 dispatching/running，重启后对账；不重复执行工具。
- deadline：到期 → cancel + failed；不无限重试。

**路由**

- Required 能力缺失 → 不选；Preferred 缺失 → 只扣分。
- 容量满 → 不选；释放后选中；无候选 → queued + no_capacity。
- 会话亲和：已有 session 节点优先；节点 offline 时排除。
- 平局：同分时 hash/node id 固定；不同 attempt 可分散。
- 熔断：连续失败 → degraded/quarantined；恢复探测。
- 公平：单 issuer 超限排队；优先级/老化。

**派发**

- 建 session 失败（连接/5xx/401）→ 对应重试/隔离/失败。
- 提交 turn 超时但实际成功 → 先查 turns，采用已有结果，不重复提交。
- SSE 断线 → Last-Event-ID 重连；截断 → messages 补齐。
- turn completed → 拉最后 assistant + usage；空消息 → failed。
- turn failed 可重试/不可重试分类；429 Retry-After。
- cancel：runtime 200/404/超时；任务终态不被回滚。

**迁移**

- 旧节点 offline → 逻辑迁移到目标；新 session 收到 handoff turn。
- 旧节点恢复 → 不再写旧 attempt；CAS 拒绝。
- 目标节点能力不满足 → 不迁移，等待/人工。
- 迁移失败连续 N 次 → awaiting_human。
- 迁移幂等：重复 handoff 不创建多个新 session（用 migration 记录 + 幂等键）。

**存储/审计**

- 迁移版本化、事务回滚、外键、唯一约束、并发 claim。
- audit append-only 触发器；哈希链篡改检测。
- WAL 并发读写；busy_timeout；重启恢复。

### 14.4 e2e（W-15 门槛）

1. 启动真实 `agent-runtime`（或 fake provider 的 runtime）+ 2 个节点 + 1 个 fleet。
2. 通过 fleet `POST /v1/tasks` 提交任务；断言：
   - 任务被路由到能力匹配节点；
   - runtime session/turn 创建；
   - SSE/事件顺序；
   - 最终结果/usage 与 runtime messages 一致。
3. 节点故障：kill 节点 → fleet 标记 offline → 任务重试/迁移到另一节点 → 成功。
4. 重复提交：同幂等键并发 10 次 → 只创建一个 task/turn。
5. 取消：取消父子任务 → runtime turn 取消 → fleet 终态；无孤儿。
6. 协调者崩溃：kill -9 → 重启 → 对账 running → 续跑/重试；不重复副作用。
7. platoon 互通（W-14）：platoon 提交 → fleet 执行 → 结果轮询 → 验收链完成。
8. 跨平台：Windows 上 build/test；Android/Termux 上跑 `doctor` + 最小 e2e（见 §14.5）。

### 14.5 CI 矩阵

| Job | Runner | 内容 |
|---|---|---|
| `test-linux` | `ubuntu-latest` | `CGO_ENABLED=0`：build、vet、`go test -count=1 ./...`、`go test -race -count=1 ./...` |
| `test-windows` | `windows-latest` | `CGO_ENABLED=0`：build、vet、`go test -count=1 ./...` |
| `cross` | `ubuntu-latest` | 交叉编译 + 测试二进制编译：`windows/amd64`、`windows/arm64`、`android/arm64`、`linux/arm64` |
| `no-cgo` | `ubuntu-latest` | `CGO_ENABLED=0 go list -deps ./...` 不得出现 `C` |
| `android-smoke` | 手动/self-hosted | Termux arm64：`doctor` + 临时 SQLite + 本地 fake runtime；或 QEMU 模拟 |

Linux 命令：

```bash
CGO_ENABLED=0 go build ./...
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test -count=1 ./...
CGO_ENABLED=0 go test -race -count=1 ./...
```

交叉编译（与 agent-runtime 同款）：

```bash
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...
CGO_ENABLED=0 GOOS=windows GOARCH=arm64 go build ./...
CGO_ENABLED=0 GOOS=android GOARCH=arm64 go build ./...
CGO_ENABLED=0 GOOS=linux   GOARCH=arm64 go build ./...
# 编译测试二进制但不执行
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go test -exec=/bin/true -count=1 ./...
CGO_ENABLED=0 GOOS=android GOARCH=arm64 go test -exec=/bin/true -count=1 ./...
```

- Windows 测试必须覆盖路径分隔符、文件锁、token ACL、SQLite `file:` DSN。
- Android：`GOOS=android` 用于嵌入/NDK 构建验证；实际 Termux 推荐 `linux/arm64`
  归档。`docs/PLATFORMS.md` 记录安装、监听、路径、后台运行差异。
- 不依赖 cgo；SQLite 用 modernc.org/sqlite；不引入需要 NDK 的包。
- CI 的 `w**` 分支也要跑；PR 必须全绿才能合并。

### 14.6 测试工具

```text
internal/testutil/
  fakeclock.go       # 可控时间
  fakeid.go          # 递增 ID
  fakeruntime.go     # HTTP/SSE fake agent-runtime
  fakenodes.go       # 节点快照构造
  tempdb.go          # t.TempDir + migrate + cleanup
  eventually.go      # 有上限轮询，不用固定 sleep
```

- `fakeruntime` 支持：成功、失败、断线、截断、慢响应、429、401、turn interrupted。
- 可选 fuzz：SSE 解析、能力匹配、路由打分、ID/URL 校验。
- gold file：API JSON/事件 canonical JSON；更新必须显式 `-update`。

---

## 15. 决策复核（D1–D3）

### 15.1 D1：仅编排不执行（执行归 agent-runtime）

**结论：维持。**

- fleet 不 import agent-runtime 内部包，不直接跑模型/工具/沙箱，不读写用户工作区。
- 所有执行通过 agent-runtime 的 HTTP API；fleet 只保存引用和摘要。
- 好处：职责清晰；执行面的安全边界（沙箱、凭据、审计）已经在 agent-runtime 内；
  fleet 可以独立升级/部署；节点可以异构。
- 约束：
  - 结果提取只能依赖 runtime 暴露的 messages/usage；不能偷看 runtime DB。
  - 会话迁移 MVP 只能是逻辑迁移（§10）；物理迁移需要 runtime 新 API。
  - 不在 fleet 做目标拆解/验收；这些属于 platoon/人类。
- 风险：agent-runtime API 变更会影响 fleet；用契约测试锁定 §8.1 的端点/字段，
  版本兼容检查写进 `doctor`。

### 15.2 D2：nexus 网内通信优先

**结论：维持。**

- 节点 endpoint 使用 nexus `.internal` 主机名；协调者与节点都在 nexus 网内。
- agent-runtime 默认只监听 loopback；跨设备需要显式 `--allow-remote` + token，
  并且只绑定 nexus 地址，不绑定 `0.0.0.0`/公网。
- agent-runtime 不内置 TLS；fleet 依赖 nexus 覆盖网络的加密/隔离；如果 nexus 不可用，
  用 SSH 隧道/本机回环，不做明文公网。
- 约束：
  - 协调者 API 默认 loopback；跨设备访问必须 token + nexus 地址。
  - `doctor` 检查 endpoint 是否为私网/`.internal`；公网地址给出警告/拒绝。
  - token 每节点独立，支持轮换；不在日志/DB/API 暴露。
- 风险：nexus 发现 API 不稳定；MVP 用 static 配置，V2 再接 `Discovery`。

### 15.3 D3：单协调者 + SQLite，不做多协调者 HA/共识

**结论：新增并维持（W-01 已把 D3 同步写入总览）。**

- MVP 规模是“几台到几十台设备”，任务量远小于 agent-runtime 的模型调用；单协调者
  + SQLite 足够，避免引入 Raft/etcd/Postgres 的部署复杂度。
- 单活保证：
  - 进程级文件锁 + `coordinator_lease` 双保险；
  - SQLite 单写连接 + `BEGIN IMMEDIATE`；
  - 同一时刻只有一个协调者写 `tasks`。
- 故障语义：
  - 协调者崩溃：节点上的 running turn 继续；重启后对账（§5.6），不丢任务；
  - 协调者主机宕机：需要人工/外部编排拉起新实例；running 任务在节点侧继续，
    新实例接管 DB 后对账；
  - 不承诺协调者零停机；MVP 接受控制面短暂不可用。
- 约束：
  - 不支持两个协调者同时写同一个 DB（文件锁会拒绝）。
  - 不支持多协调者分片/选主；V2 若需要，先把 store 抽象成接口，再换 Postgres/
    leader election，不改变路由/派发接口。
- 风险：单点。缓解：快速重启、DB 备份、节点侧继续执行、任务状态可对账；
  对 SLA 要求高的场景再上 V2。

### 15.4 其他关键裁决

| 决策 | 选择 | 理由 | 备选/代价 |
|---|---|---|---|
| 节点心跳 | 协调者主动探测 | 不新增节点进程；能确认真实可达 | 节点无法主动上报 CPU/内存；V2 加 sidecar |
| 节点注册 | 配置 + upsert | 简单、可审计、适合可信节点 | 动态扩容需重启；V2 加 enrollment |
| 派发协议 | agent-runtime HTTP/SSE | 复用现有能力；不复制 DB | 依赖 runtime API 稳定 |
| 状态存储 | SQLite WAL | 单机、事务、易备份；纯 Go | 不适合多写者/超大规模 |
| 任务语义 | at-least-once | 跨节点无法保证 exactly-once | 工具需幂等；结果可能重复 |
| 会话迁移 | MVP 逻辑迁移 | runtime 无 export/import | 不能保证消息级一致；V2 物理迁移 |
| 结果格式 | 文本默认，JSON 可选 | 不绑定模型输出；简单 | 结构化结果需任务自己遵守 |
| 验收 | 交给 platoon/人类 | 不在 fleet 重复实现 | fleet 只做执行编排 |
| 外部依赖 | 仅 stdlib + SQLite | 最小依赖、易交叉编译 | 无 ORM/队列；自己写 SQL |

### 15.5 总览阶段计划复核

- 阶段 0：W-01 设计 → W-02 骨架。本文可直接作为 W-02 的包/接口/迁移/CI 依据。
- 阶段 1 的依赖关系建议明确为：
  - W-10（注册/心跳）与 W-11（任务/路由）可在 W-02 后并行；
  - W-12（派发/汇聚/重试）依赖 W-10 的节点快照与 W-11 的 task/attempt；
  - W-13（迁移）依赖 W-12 的 runtime client 与 attempt 对账；
  - W-14（platoon）依赖 W-12 的 executor 抽象；
  - W-15（e2e）最后收口，覆盖故障注入和三平台。
- W-10 建议同时产出 `docs/PLATFORMS.md` 初版和 CI 骨架，避免 W-15 才补跨平台。
- 总览没有列出 W-02 的具体文件清单；本文 §2.3、§11.1、§14.5 可作为 W-02 的
  验收清单。

### 15.6 对总览的评审发现

1. **总览缺 D3**：原文只有 D1/D2。本文补“单协调者 + SQLite”，并已同步到总览；
   如果不接受，需要现在改存储/协调者接口。
2. **“节点注册与心跳（nexus .internal 发现）”方向不清**：本文裁决为“配置注册 +
   协调者主动探测”，不新增节点进程；动态加入留到 V2。
3. **W-13 “会话迁移”超出 agent-runtime 当前能力**：它没有 export/import API。
   本文把 MVP 限定为逻辑交接，物理迁移列为 V2；W-13 的验收标准要相应调整。
4. **W-14 “与 platoon 互通（复用验收链）”方向不清**：本文裁决为“platoon 作为
   执行器，验收链在 platoon 内完成”，fleet 只做编排与结果映射。
5. **W-12 “结果汇聚”需要定义结果口径**：本文定义 final assistant message、
   attempt/usage、children 聚合和失败分类；否则 W-12 容易把“日志”当“结果”。
6. **W-15 e2e 不能只测 happy path**：必须覆盖节点失联、重复提交、取消、协调者崩溃、
   SSE 断线/截断、迁移失败；否则核心价值（可靠性）没有被验证。

---

## 16. 工作包映射与实现顺序

| 工作项 | 本文依据 | 产出 |
|---|---|---|
| W-02 骨架 | §2.3、§4、§11.1、§14.5 | `go.mod`、包骨架、接口编译、迁移框架、`doctor` 占位、CI 骨架 |
| W-10 节点注册与心跳 | §6、§3、§11.2 `nodes` | 配置加载、Registry、心跳探测、状态机、nexus static 发现、节点 API |
| W-11 任务模型与路由 | §4、§5、§7、§11.2 `tasks/attempts` | 任务 CRUD/幂等、状态机、路由、队列、claim、取消、事件 |
| W-12 结果汇聚与重试 | §8、§9、§11.3、§11.4 | runtime client、SSE/对账、结果提取、usage、重试/熔断、父子汇聚 |
| W-13 会话迁移/续跑 | §10、§11.2 `session_migrations` | 逻辑迁移、handoff、恢复、人工 handoff API |
| W-14 与 platoon 互通 | §8、§12.8 | platoon 适配器、状态映射、验收链复用、e2e |
| W-15 e2e | §14.4、§14.5 | 多节点 e2e、故障注入、三平台 CI、`docs/PLATFORMS.md` |
| W-30 结果 artifacts 持久化 | §9.2、§11.2、§12.2 | 声明引用落库、确定性 id、`(attempt_id,uri)` 唯一、只读查询端点 |
| W-31 artifacts 分页与声明上限 | §9.2、§11.5、§12.1、§12.9 | 统一允许列表与条数/长度上限、`(created_at,id)` 游标分页、老库迁移去重、分页索引 |

**实现顺序原则：**

1. 先 `domain → store → scheduler → runtime fake → api`，让“提交→排队→派发→完成”
   在 fake runtime 上串起来。
2. 再接真 agent-runtime（W-12），用 httptest/本地 fake provider 做确定性 e2e。
3. 最后做迁移（W-13）和 platoon（W-14）；它们依赖稳定的 task/attempt 语义。
4. 每个工作项都先写失败测试（状态机/路由/幂等），再实现；PR 带红灯/绿灯证据。

---

## 17. 风险、未决问题与验收

### 17.1 风险

| 风险 | 影响 | 缓解 |
|---|---|---|
| agent-runtime API 变更 | 派发/结果解析失败 | 契约测试锁定端点；版本检查；adapter 隔离 |
| 无 session export/import | 迁移只能逻辑交接 | 明确限制；V2 推动 runtime 加 API |
| 无 artifacts API | 结果文件不可自动汇聚 | MVP 只返回文本/声明引用；V2 加 artifact 协议 |
| 单协调者宕机 | 控制面短暂不可用 | 快速重启 + DB 备份 + 节点侧继续执行 |
| 节点 token 泄露 | 横向调用 runtime | 每节点独立 token、轮换、nexus 隔离、最小权限 |
| 重复工具副作用 | 重试/迁移导致重复写 | at-least-once 明示；任务/工具幂等；handoff 提示 |
| SQLite 写放大 | 高频事件拖慢 | 事件节流/保留策略；WAL；批量清理 |
| Windows/Android 差异 | 路径/锁/信号问题 | 三平台 CI；`doctor`；`docs/PLATFORMS.md` |
| 路由抖动 | 任务频繁换节点 | 亲和/冷却/熔断；确定性平局；迁移阈值 |

### 17.2 未决问题（交给协调者/负责人拍板）

1. **节点发现**：MVP 是否接受“配置 + 重启”作为唯一注册方式？如果要动态加入，
   W-10 是否要加 `agent-fleet node` sidecar 或 enrollment API？
   *建议：MVP 配置驱动，V2 再做动态加入。*
2. **结果 artifacts**：W-12 是否必须汇聚文件/diff？如果必须，需要 agent-runtime 增加
   artifact 列表 API，或约定模型在最终 JSON 中声明；否则 MVP 只做文本结果。
   *建议：MVP 文本 + 可选声明引用；不下载/执行。*
3. **会话迁移的 workspace**：是否要求共享存储？如果节点间没有共享盘，逻辑迁移只能
   迁移对话，文件留在旧节点。
   *建议：W-13 文档明确“workspace 不自动迁移”，需要共享存储或任务自带 diff。*
4. **platoon 角色**：W-14 是“platoon 作为执行器”还是“platoon 作为上游”？本文按
   “platoon 作为执行器（复用验收链）”设计，同时保留 fleet 作为 platoon 执行器的
   反向适配。
   *建议：先做 platoon 作为执行器，验收链在 platoon 内完成。*
5. **D3 是否写入总览**：本文建议在 `docs/coordinator/00-overview.md` 增加 D3
   （单协调者 + SQLite）。如果协调者希望保留多协调者路线，需要现在改接口/存储。

### 17.3 W-01 验收

- [x] 模块划分、包布局、依赖方向。
- [x] Go 接口草案（domain/store/registry/routing/runtime/scheduler/migration）。
- [x] 关键算法/协议裁决（路由、派发、SSE、幂等、重试、迁移、D3）。
- [x] SQLite schema（DDL、索引、事务、保留、审计）。
- [x] 测试策略 + 三平台 CI 矩阵（linux/windows/android）。
- [x] D1/D2 复核 + D3 补充。
- [x] 风险/未决问题/工作包映射。
- [ ] 协调者确认未决问题 1–5（W-02 前）。

---

## 18. 附：与 agent-runtime 的契约对照

| fleet 需要 | agent-runtime 现状 | fleet 处理 |
|---|---|---|
| 节点健康 | `GET /v1/healthz` | 主动探测 |
| 节点版本/平台 | `GET /v1/version` | 解析 version/commit；平台可配置 |
| 创建会话 | `POST /v1/sessions` | 需要 provider/model/workspace |
| 提交回合 | `POST /turns` + `Idempotency-Key` | 复用 key；先查后重试 |
| 实时进度 | SSE 5 种事件 | 解析 + 节流 + DB 事件 |
| 断线补齐 | `GET /messages?after_seq=` | 以 messages 为准 |
| 最终结果 | 最后 assistant message | 提取/截断/可选 JSON |
| usage | `GET /sessions/{id}` | 汇总到 attempt/task |
| 取消 | `POST /cancel` | 先落 task 终态，后台取消 |
| 会话导出/导入 | **无** | MVP 逻辑迁移；V2 等 runtime |
| 文件/artifact | **无** | MVP 只文本；V2 协商 |
| 节点指标 | **无** | 协调者侧计数；V2 sidecar |

> 这张表是 W-02 的“外部依赖清单”。如果 agent-runtime 的 API 在 W-12 前变化，
> 先改本表 + 契约测试，再改实现。

---

*本文完。*
