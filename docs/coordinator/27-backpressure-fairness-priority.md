# W-27 背压、公平与优先级老化（实现说明）

> 对应设计：[`docs/DESIGN.md`](../DESIGN.md) §7.6、§9.4、§11.3、§12.3、§14.3。
> 状态：2026-12-20 实现；补齐队列 `priority DESC, created_at ASC` claim 顺序、
> 每 issuer 并发上限与 5 分钟优先级老化，并把无容量等待原因与 `task.queued`
> 事件去重写入任务状态。

## 1. 背景

设计 §7.6 要求：

- 队列按 `priority DESC, created_at ASC` 排序（优先级 `-10..10`）；
- 每个 issuer 默认最多 `issuer_max_running=8` 个并发任务，超出排队，
  防止单个租户打满集群；
- 无候选节点时任务保持 `queued`、`state_reason=no_capacity`，写去重的
  `task.queued` 事件，并在容量释放/心跳恢复时唤醒；
- 等待超过 5 分钟的 task 临时 +1 优先级（最高 10），避免饿死。

W-26 之前调度器 `claimOne` 直接按 `created_at` 扫描 `queued` 列表，
未使用 `priority`，也没有 issuer 并发上限和老化逻辑。

## 2. 实现

### 2.1 队列查询与有效优先级

- `Store` 新增：
  - `ListQueuedForClaim(ctx, now, agingAfter, limit)`：SQL 层按有效优先级
    排序，避免先按时间截断 200 条漏掉高优先级任务；
  - `CountActiveTasksByIssuer(ctx)`：按 issuer 聚合
    `scheduled/dispatching/running` 状态任务数。
- 有效优先级仅在查询时计算：`created_at <= now - agingAfter` 时
  `MIN(10, priority + 1)`，否则保持原值；持久化 `priority` 不被修改。
  默认老化窗口 5 分钟，可通过 `scheduler.Options.PriorityAgingAfter` 注入
  （测试用），`agingAfter <= 0` 关闭老化。
- 相同有效优先级按 `created_at ASC, id ASC` 打破平局，保持设计确定性。

### 2.2 issuer 公平上限

- 配置新增顶层 `issuer_max_running`（默认 `8`，校验 `> 0`），通过
  `scheduler.Options.IssuerMaxRunning` 注入；`doctor` 输出
  `backpressure: max_running=... max_queue=... issuer_max_running=...`。
- `claimOne` 在每次 claim 前读取一次各 issuer 活跃计数；候选任务的 issuer
  达到上限时跳过并继续扫描下一个候选，让其他 issuer 占用空闲节点槽位。
  单个任务 claim 成功后立即返回，下次 claim 重新读取持久化计数，避免超发。
- 被上限跳过的任务设置 `state_reason=issuer_max_running` 并写一次
  `task.queued`（payload 带 `reason`）；同 tick 重复扫描不会重复写。

### 2.3 无容量原因与事件去重

- `Router.Route` 返回 `ErrNoCandidate` 时，`claimOne` 调用
  `markQueuedReason(..., "no_capacity")`：仅修改 `state_reason`，任务仍为
  `queued`，并追加一次 `task.queued` 事件。
- `markQueuedReason` 在 `state_reason` 已等于目标值时直接返回；状态变更走
  `UpdateTaskWithEvent` 的版本 CAS，冲突/取消时静默跳过，下个 tick 重试。
- 成功 `ClaimTask` 时既有逻辑清空 `state_reason`；worker 退出/容量释放调用
  `Wake()` 唤醒队列，任务无需等待下一次轮询。

## 3. 配置与 API

- `config.example.json` 与默认配置新增：

```json
{
  "issuer_max_running": 8
}
```

- 未修改 `POST /v1/tasks` 契约；优先级仍通过既有 `priority` 字段
  `-10..10` 提交，任务视图返回 `state_reason`（`no_capacity` /
  `issuer_max_running`）。
- 既有 `max_queue`、`max_running_tasks` 语义不变：`max_queue` 在创建任务
  事务内原子检查并返回 `503 queue_full`；`max_running_tasks` 限制调度器
  全局活跃 worker 数。

## 4. 测试

- `internal/store/claim_queue_test.go`：
  `TestListQueuedForClaimPriorityAndAging`（优先级降序、created_at 升序、
  老化 +1 与 10 上限、关闭老化、limit、排除已 claim 任务）；
  `TestCountActiveTasksByIssuer`（仅统计活跃状态、终态/queued 不计入）。
- `internal/config/config_test.go`：
  `TestIssuerMaxRunningConfig`（默认 8、覆盖为 3、0 拒绝）。
- `internal/e2e/backpressure_fairness_test.go`：
  - `TestE2EPriorityAndAgingOrdering`：真实调度器下高优先级先派发，
    老化任务与较新同优先级任务按 created_at 排序；
  - `TestE2EIssuerFairnessCapAndDedupe`：单 issuer 达上限时较老任务让位给
    其他 issuer，完成后恢复派发，`task.queued` 原因事件仅写一次。
    W-31 修正：两个幸存任务在同一 tick 被 claim，worker 并发提交，**到达 fake
    runtime 的顺序不确定**；测试原来按位置断言 `submitted[0]==a1`，在
    `origin/main` 上 `-count=40` 可稳定复现 4 次假失败。现改为按 goal 取集合
    （`waitForSubmittedSet`），仍断言 `a2` 被 `issuer_max_running` 拦下且
    `SubmittedTurns()==2`，契约不变而不再依赖调度时序；
  - `TestE2ENoCapacityReasonDedupeAndWake`：节点满载时等待任务设置
    `no_capacity` 且事件去重，容量释放后自动唤醒并清空原因。

## 5. 兼容性与后续

- 现有 API/存储 schema 无迁移；`Store` 接口新增两个只读查询方法，DB 实现
  已同步；仅依赖 `Store` 接口的测试/调用方需实现或复用 `*store.DB`。
- 优先级老化使用 `tasks.created_at` 作为入队/等待时间近似，未新增
  `queued_at` 列；重试后重新入队的任务会按原创建时间计算老化。
- 物理迁移（workspace/runtime session export/import）与真机 Termux 回归
  仍按 README 后续工作项推进。
