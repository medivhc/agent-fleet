# W-33 任务输入引用 `inputs` 接线与校验（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §4.4 `Task.Inputs`、§8.3 turn 输入、
> §9.2 artifact 引用允许列表、§12.3 `POST /v1/tasks`。
> 状态：2026-12-21 实现。编号接续 main 最大编号 `33-async-cancel-error.md`。

## 1. 背景：模型里有、入口没接

`domain.Task.Inputs`、`tasks.inputs_json`、`taskView.Inputs` 与 dispatcher 的
`buildTurnInput` 从 W-02/W-11 起就已存在：

- SQLite `tasks` 表有 `inputs_json` 列，store 读写该列；
- `GET /v1/tasks/{id}` 的 `taskView` 会序列化 `inputs`；
- dispatcher 在构造 turn input 时会写 `输入：` 段并列出声明的 URI。

但 `POST /v1/tasks` 的 `createTaskRequest` 没有 `inputs` 字段，且请求体是严格
解码（未知字段一律 `400 invalid_request`）。因此调用方**无法通过 API 提交任何
输入引用**：带上 `"inputs"` 会被当成未知字段拒绝，不带上则任务永远是空输入，
`buildTurnInput` 里的输入段和 `taskView.Inputs` 都是死代码。这同时让下游无法
在任务详情里看到自己声明的输入引用。

## 2. 实现

### 2.1 领域层：严格校验而非静默过滤

`internal/domain/artifact.go` 新增 `NormalizeInputArtifacts(in []ArtifactRef) ([]ArtifactRef, error)`：

- 最多 `MaxArtifactsPerAttempt`（64）条引用，超出直接报错；
- URI 必须使用 `http://`、`https://` 或 `file://`（scheme 大小写不敏感，复用
  `ArtifactURIAllowed`），空 URI 或其它 scheme 拒绝；
- URI 不得包含首尾/内部空白或控制字符，必须是合法 UTF-8，长度 ≤ 2048 字节；
- `kind` 为空时归一为 `file`，超过 32 字节或非 UTF-8 拒绝；
- metadata 最多 16 个键、键和值各 ≤ 256 字节，超出拒绝；
- 同 URI 重复声明直接报错，返回错误带 `inputs[i]` 下标便于调用方定位；
- 输出为浅拷贝（metadata map 复制），避免存储任务与请求解码器共享可变 map；
- `nil`/空切片保持 `nil`，空任务不产生多余 JSON。

与 `SanitizeArtifacts` 的分工：结果 artifacts 来自不可信模型回复，采用“逐条丢弃
非法引用、不截断”的最佳努力策略；任务 inputs 属于调用方请求的一部分，非法就
应当明确 `400 invalid_request`，不能悄悄丢掉调用方数据。两者共用同一组声明上限
常量，但错误语义不同。

### 2.2 HTTP API

- `createTaskRequest` 新增 `Inputs []domain.ArtifactRef \`json:"inputs,omitempty"\``；
- 创建任务时调用 `NormalizeInputArtifacts`，失败返回
  `400 {"error":{"code":"invalid_request","message":"inputs[...]: ..."}}`；
- 归一化后的引用写入 `domain.Task.Inputs`，随 store 事务持久化到 `inputs_json`；
- 创建响应保持既有形状；`GET /v1/tasks/{id}` / 列表按既有 `taskView.Inputs`
  返回归一化后的引用；幂等 key 的请求 hash 基于原始请求体，包含 inputs。

### 2.3 派发与重试

无需改 dispatcher：`buildTurnInput` 已把 `t.Inputs` 的每个 URI 写入 turn 的
`输入：` 段。因为 `Inputs` 随任务行持久化，首次派发、重试 attempt 和迁移后的
attempt 都会带上同一份输入声明；本轮新增 e2e 测试锁定这一点。

## 3. 测试

- `internal/domain/artifact_test.go`
  - `TestNormalizeInputArtifactsAcceptsAndNormalizes`：合法引用归一化（空 kind →
    `file`、scheme 大小写、metadata/sha256/size 保留）、输出不与输入共享 map、
    空输入保持 `nil`。
  - `TestNormalizeInputArtifactsRejectsInvalid`：超条数、空 URI、非允许 scheme、
    空白/控制字符、非法 UTF-8、超长 URI/kind、重复 URI、超限 metadata 全部报错。
- `internal/api/tasks_test.go`
  - `TestCreateTaskInputsPersistedAndValidated`：`POST /v1/tasks` 带 inputs 创建
    后在详情中读回归一化结果；非法输入返回 `400 invalid_request`。
- `internal/e2e/inputs_test.go`
  - `TestE2ETaskInputsReachTurnAndSurviveRetry`：真实 HTTP 创建带 inputs 的任务，
    断言详情响应、fake runtime 首次与重试收到的 turn input 都包含两个 URI，
    重试成功后任务行仍保留原始 inputs 声明。

## 4. 兼容性

- 不带 `inputs` 的请求行为与之前完全一致：字段 `omitempty`，任务视图不输出该键。
- 新增错误码沿用 `invalid_request`，不新增错误码；错误消息包含 `inputs[i]`。
- 存储 schema 无变更（`inputs_json` 自 0001 起已存在），无需新迁移。
