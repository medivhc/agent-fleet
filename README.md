# agent-fleet
**agent-runtime 集群层（Go）。** 多设备 agent 编排：任务路由（按能力/负载）、结果汇聚、会话迁移；platoon 思想的 agent 版。节点跑 agent-runtime，本层做指挥。

## 当前状态

W-02 骨架 + W-10 节点注册与心跳 + W-11 任务模型与路由 + W-12 结果汇聚与重试 +
W-13 会话迁移/续跑 + W-14 platoon 互通：包布局、领域类型与接口、SQLite 迁移、节点 Repository、
Registry 状态机（pending/healthy/degraded/draining/offline/quarantined）、
主动探测、静态发现、节点 API、任务 CRUD/幂等/取消/重试/事件流、纯路由选择器、
attempt 结果回报、任务级结果/usage 汇聚、父子任务策略、指数退避重试与到期
重新入队、逻辑会话迁移（摘要提取/新 session handoff turn/attempt 切换）、
`session_migrations` 记录、人工 handoff API、platoon HTTP 客户端/适配器
（状态映射、轮询退避、取消映射、验收链复用）、platoon 来源任务与精简轮询视图、
`doctor` 探测。

runtime 派发/SSE 对账与自动迁移触发、调度器对 platoon 适配器的接线、e2e（W-15）
仍待实现，代码中以 `TODO` 标注。接口与约束以 [`docs/DESIGN.md`](docs/DESIGN.md) 为准。

```bash
make build vet test        # CGO_ENABLED=0 构建/静态检查/测试
make race                  # 需要本机 C 工具链
make cross no-cgo          # 交叉编译与无 cgo 检查

go run ./cmd/agent-fleet version
go run ./cmd/agent-fleet doctor --config ./config.example.json
go run ./cmd/agent-fleet migrate --config ./config.example.json
go run ./cmd/agent-fleet coord --config ./config.example.json   # 健康/版本 + 节点管理
```

`coord` 提供 `/v1/healthz`、`/v1/version`、`/v1/nodes` 节点管理与 `/v1/tasks`
任务/事件/结果回报/`handoff` 迁移 API；派发端点仍返回带错误码的 `501`。
实现说明见 [`docs/coordinator/10-nodes.md`](docs/coordinator/10-nodes.md)、
[`docs/coordinator/11-tasks.md`](docs/coordinator/11-tasks.md)、
[`docs/coordinator/12-results.md`](docs/coordinator/12-results.md)、
[`docs/coordinator/13-migration.md`](docs/coordinator/13-migration.md) 与
[`docs/coordinator/14-platoon.md`](docs/coordinator/14-platoon.md)。
