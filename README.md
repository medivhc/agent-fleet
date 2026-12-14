# agent-fleet
**agent-runtime 集群层（Go）。** 多设备 agent 编排：任务路由（按能力/负载）、结果汇聚、会话迁移；platoon 思想的 agent 版。节点跑 agent-runtime，本层做指挥。

## 当前状态

W-02 骨架：包布局、领域类型与接口、SQLite 迁移框架、`doctor` 占位、CI 骨架已就位；
scheduler/registry/runtime 等业务实现留给 W-10～W-15（代码中以 `TODO` 标注）。
接口与约束以 [`docs/DESIGN.md`](docs/DESIGN.md) 为准。

```bash
make build vet test        # CGO_ENABLED=0 构建/静态检查/测试
make race                  # 需要本机 C 工具链
make cross no-cgo          # 交叉编译与无 cgo 检查

go run ./cmd/agent-fleet version
go run ./cmd/agent-fleet doctor --config ./config.example.json
go run ./cmd/agent-fleet migrate --config ./config.example.json
go run ./cmd/agent-fleet coord --config ./config.example.json   # 仅 /v1/healthz、/v1/version
```

`coord` 在 W-02 只提供健康/版本端点；任务、节点与 SSE 端点返回带错误码的 `501`。
