# W-38 任务级 `min_runtime_version` 版本兼容硬过滤（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §7.2 硬约束第 5 条、§11.2、§12.3。
> 状态：2026-12-21 实现。编号接续 main 当前最大编号 `37-task-usage-read-surface.md`；
> 补齐“版本兼容：节点 `version` 满足任务 `min_runtime_version`（可选，默认空）”
> 这一长期只有设计描述、没有字段/存储/路由实现的能力。

## 1. 背景

DESIGN §7.2 把版本兼容列为路由硬约束第 5 条：

> 版本兼容：节点 `version` 满足任务 `min_runtime_version`（可选，默认空）。

但 W-37 之后全仓没有 `min_runtime_version` / `MinRuntimeVersion` 符号：

1. `domain.Task`、`tasks` 表、`POST /v1/tasks` 请求与 `taskView` 都没有该字段，
   调用方无法声明最低运行时版本；
2. `routing.Route` 只检查节点状态/冷却/能力/容量/迁移避让，完全不看节点
   `version`（该字段其实已由注册探针从 runtime `GET /v1/version` 采集并持久化）；
3. 人工 handoff 的目标节点选择只校验健康/能力，同样不校验版本；
4. 节点版本格式可能是 `1.0.0`、`v0.9.1`、带 `-rc`/`+build` 后缀或
   `agent-runtime/0.8.1` 形式，任务侧若填 `v0.9`/`0.9.0`，需要稳定的比较规则。

W-38 补齐该能力：任务可声明可选的最低运行时版本，不满足的节点在路由和 handoff
中被硬过滤；未声明该字段的任务保持原有行为。

## 2. 实现

### 2.1 版本归一与比较（`internal/domain/version.go`）

- `parseRuntimeVersion` 只接受 `[v|V]?major[.minor[.patch]]` 形式的非负整数段，
  缺省段按 0 补齐；不接受前导 `-`、空段、非数字段或超过 3 段。
- `NormalizeMinRuntimeVersion(raw)`：去首尾空白；空串表示无约束，返回 `""`；
  非空必须通过 `parseRuntimeVersion`，返回规范化 `major.minor.patch`（例如
  `v0.9` → `0.9.0`、`V2.10.4` → `2.10.4`）。非法输入返回错误，由 API 映射为
  `400 invalid_request`。
- `RuntimeVersionAtLeast(nodeVersion, minRuntimeVersion)`：
  - `minRuntimeVersion` 为空（或无约束）时恒为 `true`，包括节点版本为空或不可解析
    （保证旧任务/旧节点行为不变）；
  - 设置了最低版本时，节点版本必须可解析且数值核心 `major/minor/patch` 逐段
    比较 `>=` 最低版本；空版本、`fake`/`dev` 等不可解析版本不满足；
  - 节点版本解析先取最后一个 `/` 之后的部分（兼容 `name/<version>`），再去掉
    `-...`/`+...` 后缀，最后接受可选 `v` 前缀与 1–3 个数字段。预发布后缀
    不参与排序（`0.7.0-rc.1` 视为 `0.7.0`），这是有意保持的最小规则，不实现完整
    semver 预发布优先级。

### 2.2 存储与迁移

- `domain.Task` 新增 `MinRuntimeVersion string`（`internal/domain/task.go`）。
- 新增迁移 `internal/store/migrations/0009_task_min_runtime_version.sql`：

  ```sql
  ALTER TABLE tasks ADD COLUMN min_runtime_version TEXT NOT NULL DEFAULT '';
  ```

  `schema_version` 随迁移数变为 9；已存在任务自动获得空约束。
- `internal/store/tasks.go` 的 `taskColumns`、`taskArgs`、`scanTask`、INSERT/UPDATE
  补齐该列；旧库升级测试 `TestMigrateDedupesLegacyArtifactRowsBeforeUniqueIndex`
  不再用当前 `CreateTask` 预置旧 schema 任务，而是直接写入 0001..0005 已有的列，
  验证旧库经迁移后可正常读写新列。

### 2.3 API 创建/校验/读面

- `POST /v1/tasks` 请求体新增可选字符串 `min_runtime_version`；严格 JSON 解码
  规则不变（未知字段仍 400）。非空值经 `domain.NormalizeMinRuntimeVersion`
  归一化后落库，非法格式返回 `400 invalid_request`。
- `taskView` 新增 `min_runtime_version`（`omitempty`）：设置了约束的任务在
  `GET /v1/tasks/{id}`、`GET /v1/tasks` 与结果回报响应中的 `task` 快照均返回
  规范化后的 `major.minor.patch`；未设置时该键省略，与旧响应兼容。
- 不新增路由、查询参数或配置项。

### 2.4 路由硬过滤

- `internal/routing/router.go` 的 `Route` 在容量过滤之后、候选打分之前增加：

  ```go
  if !domain.RuntimeVersionAtLeast(n.Version, t.MinRuntimeVersion) {
      continue
  }
  ```

  所有候选都不满足时按既有语义返回 `domain.ErrNoCandidate`；调度器据此把任务
  留在 `queued` 并记 `state_reason=no_capacity`（同一原因去重事件、容量释放唤醒
  逻辑不变），不会创建 attempt 或派发到低版本节点。
- 未设置 `min_runtime_version` 的任务不受影响；旧测试节点与 fake runtime 默认
  `version="fake"` 仍可路由未声明约束的任务。

### 2.5 handoff 目标版本校验

- `internal/migration/migrator.go` 新增 `ErrVersionMismatch` 与
  `checkRuntimeVersion(t, node)`，在 `Plan` 与 `Execute` 中与能力校验并列执行
  （Execute 重新加载目标节点后再校验一次）。目标版本不满足任务下限时返回
  `ErrVersionMismatch`。
- `POST /v1/tasks/{id}/handoff` 将该错误映射为 HTTP `409`，错误码
  `version_mismatch`（与 `capability_mismatch` 同层语义）。

## 3. 测试

- `internal/domain/version_test.go`
  - `TestNormalizeMinRuntimeVersion`：空串/空白保持空，`v0.7`/`1`/`V2.10.4`/
    多位数规范化，非法（`v`/`dev`/`fake`/`1..2`/四段/负数/`-rc`/`+build`）报错。
  - `TestRuntimeVersionAtLeast`：空约束放行任意节点；空/不可解析节点被非空约束
    排除；数值逐段比较（`0.7.0` vs `0.7.1`、`1.10.0` vs `1.9.9`）、`v` 前缀、
    预发布/构建后缀、`name/version` 前缀；非法最低版本不放行。
- `internal/store/tasks_test.go`
  - `TestTaskMinRuntimeVersionRoundTrip`：创建/读取/更新保留字段，空约束任务
    仍为空串。
- `internal/store/migrate_test.go` / `legacy_migrate_test.go`：迁移数为 9，旧库
  升级后新列可用。
- `internal/routing/router_test.go`
  - `TestRouteMinRuntimeVersionHardFilter`：低版本节点被淘汰并选中高版本节点；
    无满足节点返回 `ErrNoCandidate`；`v0.9.1-rc.1` 节点可用；`fake`/空版本节点
    对非空约束不可用，对未约束任务仍可用。
- `internal/migration/migrator_test.go`
  - `TestPlanAndExecuteEnforceMinRuntimeVersion`：目标版本低于下限时 `Plan`
    返回 `ErrVersionMismatch`；目标提到恰好等于下限后 `Plan` 成功；`Execute`
    在目标版本再次被调低后仍返回该错误。
- `internal/api/tasks_test.go`
  - `TestCreateTaskMinRuntimeVersionValidationAndView`：默认约束为空且响应省略
    该键；`v1.2` 创建后详情/列表返回 `1.2.0`；多种非法格式返回
    `400 invalid_request`。
- `internal/api/handoff_test.go`：`TestHandoffErrors` 增加目标版本不满足时
  `409 version_mismatch`。
- `internal/e2e/min_runtime_version_test.go`
  - `TestE2EMinRuntimeVersionRoutesToQualifiedNode`：旧/新版本两节点仅新节点收到
    turn 并完成任务；`min_runtime_version` 规范化落库；下限高于所有节点时任务
    保持 `queued`/`no_capacity`，无 attempt、无额外 runtime 提交。

## 4. 兼容性与边界

- 任务 JSON 只新增可选 `min_runtime_version`，旧客户端不受影响；旧任务迁移后
  约束为空，路由行为完全不变。
- 节点版本仍是注册探测得到的字符串（`/v1/version`），W-38 不做节点侧升级或
  兼容性协商；节点版本为空/非数字（如默认 fake 的 `fake`）时不满足任何非空
  最低版本，需要版本约束的部署应确保真实 runtime 报告可解析的版本号。
- 版本比较只使用三段数值核心，预发布/构建元数据不参与排序；多段比较按整数
  处理，无字典序陷阱。
- 不新增配置项、HTTP 路由或指标；`schema_version` 由 8 变为 9。
