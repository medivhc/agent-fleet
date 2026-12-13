# agent-fleet
**agent-runtime 集群层（Go）。** 多设备 agent 编排：任务路由（按能力/负载）、结果汇聚、会话迁移；platoon 思想的 agent 版。节点跑 agent-runtime，本层做指挥。

## 当前状态

W-02 骨架 + W-10 节点注册与心跳：包布局、领域类型与接口、SQLite 迁移、节点
Repository、Registry 状态机（pending/healthy/degraded/draining/offline/quarantined）、
主动探测、静态发现、节点 API 与 `doctor` 探测已就位。

任务调度（W-11）、runtime 派发/汇聚（W-12）、会话迁移（W-13）、platoon（W-14）
与 e2e（W-15）仍待实现，代码中以 `TODO` 标注。
接口与约束以 [`docs/DESIGN.md`](docs/DESIGN.md) 为准。

```bash
make build vet test        # CGO_ENABLED=0 构建/静态检查/测试
make race                  # 需要本机 C 工具链
make cross no-cgo          # 交叉编译与无 cgo 检查

go run ./cmd/agent-fleet version
go run ./cmd/agent-fleet doctor --config ./config.example.json
go run ./cmd/agent-fleet migrate --config ./config.example.json
go run ./cmd/agent-fleet coord --config ./config.example.json   # 健康/版本 + 节点管理
```

`coord` 提供 `/v1/healthz`、`/v1/version` 与 `/v1/nodes` 节点管理；任务与 SSE
端点仍返回带错误码的 `501`。
