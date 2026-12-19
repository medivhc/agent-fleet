# 平台支持（W-16 更新）

> 状态：2026-12-19 W-16 补齐 API token 引导/鉴权、`coordinator_lease` 与审计迁移的跨平台行为说明。
> 对应设计：[`docs/DESIGN.md`](DESIGN.md) §3.2、§3.3、§14.4、§14.5。

## 目标平台与验证方式

| 平台 | 构建 | 测试 | 说明 |
|---|---|---|---|
| linux/amd64 | ✅ 本地 + CI | ✅ 本地 + CI（含 `-race`） | 主开发/CI 平台，e2e 全量执行 |
| linux/arm64 | ✅ 交叉编译 | CI 编译测试二进制 | 节点设备与 Termux 归档目标；Termux 跑 `linux/arm64` |
| windows/amd64 | ✅ 交叉编译 | ✅ windows-latest CI 全量测试；本地交叉编译测试二进制 | 路径分隔符、`LockFileEx`、SQLite DSN、token ACL 专项 |
| windows/arm64 | ✅ 交叉编译 | CI 编译测试二进制 | 与 amd64 共用纯 Go SQLite 与同一套锁实现 |
| android/arm64 | ✅ 交叉编译 | CI 编译测试二进制 | `GOOS=android` 仅做嵌入/NDK 兼容构建验证；实际手机部署用 Termux 的 `linux/arm64` |

CI 矩阵见 [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)：
`test-linux`、`test-windows`、`cross`（四个目标交叉编译 + `go test -exec=/bin/true`）
与 `no-cgo`（依赖图不得出现 `C`）。对应本地命令：

```bash
make build vet test      # CGO_ENABLED=0 build/vet/test
make race                # CGO_ENABLED=1 go test -race -count=1 ./...
make cross               # windows/amd64, windows/arm64, android/arm64, linux/arm64
make no-cgo              # go list -deps 不得包含包 C
```

## 关键约束与实现

### 不依赖 cgo

- SQLite 使用 `modernc.org/sqlite`，`CGO_ENABLED=0` 可完成构建、测试与全部交叉编译。
- 进程锁使用纯 Go 的 `golang.org/x/sys`（非 Windows `unix.Flock`，Windows
  `LockFileEx`/`UnlockFileEx`），不引入平台本地编译依赖。

### 数据目录与文件权限

- 默认数据目录 `~/.agent-fleet`（配置 `data_dir`，支持 `~` 展开）；启动时创建
  `0700`，SQLite 数据库 `agent.db` 在非 Windows 上强制 `0600`。
- `coordinator.lock` 在 `<data_dir>/coordinator.lock`；非 Windows 强制 `0600`，
  Windows 由数据目录 ACL 保护。
- 敏感 token 只从文件读取到内存，不写数据库、不写日志、不出现在 API 响应；
  请求日志只记录 method/path/status/latency/request id，不记录 query/body/Authorization。
- `api_token_file` 首次启动时生成 32 字节随机 token（64 位 hex）并以 `0600`
  创建（非 Windows 显式 `os.Chmod`，Windows 依赖数据目录 ACL）；已有文件在非
  Windows 上若组/其他用户有权限则拒绝启动。

### 协调者进程锁（`internal/coordlock`）

- 启动顺序：加载配置 → 创建/检查数据目录 → 获取 `coordinator.lock` → 打开
  SQLite 并迁移 → 注册节点/探测 → 启动 HTTP/prober/scheduler/reconciler。
- 非 Windows：`flock(fd, LOCK_EX|LOCK_NB)`；锁被占用时返回 `ErrLocked`，
  `coord` 退出码为 `3`。
- Windows：`LockFileEx` 锁定文件首字节，带
  `LOCKFILE_EXCLUSIVE_LOCK|LOCKFILE_FAIL_IMMEDIATELY`；被占用时映射为
  `ErrLocked`，退出码同样为 `3`；释放调用 `UnlockFileEx`。
- 进程异常退出（包括 `kill -9` / 任务管理器结束）时由内核释放锁，
  不会留下需要人工删除的“死锁文件”。锁文件本身可以保留。
- 测试 `internal/coordlock/lock_test.go` 启动子进程竞争同一把锁，验证父进程
  持锁时子进程得到 `ErrLocked`、释放后可重新获取；Windows 与 Unix 共用该测试。

### Windows 专项

- **路径与 SQLite DSN**：所有路径经 `filepath` 处理；`store.Open` 用
  `filepath.ToSlash(path)` 构造 `file:` DSN，因此 `C:\Users\...` 会变为
  `file:C:/Users/...?_pragma=...`，兼容 Windows 盘符与反斜杠输入。
- **文件锁**：见上节 `LockFileEx`；不依赖 POSIX `flock`。
- **token 文件 ACL**：Go 的 `os.Chmod(0600)` 在 Windows 上只映射只读属性，
  无法表达 owner-only ACL。部署时用数据目录/用户配置隔离用户，并用 `icacls`
  收紧 token 文件（示例，按实际用户名替换）：

  ```powershell
  # 以当前用户运行 coord/agent-runtime 时，移除继承并只授予当前用户读取权限
  icacls "$env:USERPROFILE\.agent-fleet" /inheritance:r /grant:r "$env:USERNAME:(OI)(CI)F"
  icacls "$env:USERPROFILE\.agent-fleet\api-token" /inheritance:r /grant:r "$env:USERNAME:R"
  icacls "C:\path\to\node-a.token" /inheritance:r /grant:r "$env:USERNAME:R"
  ```

  不要把 token 文件放在所有用户可读的目录；校验可用
  `icacls <file>` 确认没有 `Users`/`Everyone` 读权限。
- CI 的 `test-windows` 运行完整 `go test ./...`，覆盖存储路径、进程锁子进程
  测试、e2e 的本地 HTTP fake runtime 与调度链路。

### 监听地址与网络

- 默认 `127.0.0.1:7420`；非 loopback 监听必须配置 `api_token_file`（配置校验与
  `coord` 启动均检查，缺失时拒绝启动）；配置后除 `/v1/healthz`、`/v1/version`
  外的 API 均要求 `Authorization: Bearer <token>`。节点 endpoint 推荐 nexus
  `.internal` 主机名，只使用标准库 HTTP 客户端。

## Termux（Android / arm64）部署

实际手机/平板部署推荐 Termux 的 `linux/arm64` 用户态（不是 `GOOS=android`
交叉产物）：

```bash
# Termux 内准备 Go 与基础工具（首次）
pkg update && pkg install -y golang git make

# 构建静态单二进制（可在开发机交叉编译后 adb push 到设备）
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o agent-fleet-termux ./cmd/agent-fleet

# 在 Termux 设备上
chmod +x agent-fleet-termux
mkdir -p ~/.agent-fleet && chmod 700 ~/.agent-fleet
./agent-fleet-termux version
./agent-fleet-termux migrate --config ~/.agent-fleet/config.json
./agent-fleet-termux doctor --config ~/.agent-fleet/config.json
./agent-fleet-termux coord --config ~/.agent-fleet/config.json
```

Termux 说明：

- 路径：`$HOME` 通常为 `/data/data/com.termux/files/home`，配置中的 `~` 会展开；
  数据目录、锁文件、SQLite 都落在应用私有目录，权限 `0700/0600` 可正常生效。
- 前台/后台：交互运行直接前台启动；需要后台常驻时使用 `termux-wake-lock` 并配合
  `nohup ./agent-fleet-termux coord ... > ~/.agent-fleet/coord.log 2>&1 &`，或交给
  Termux 的 `termux-services` 管理；Android 可能回收后台进程，崩溃后重启由
  `coordinator.lock` 自动释放 + reconciler 对账恢复。
- 网络：手机端默认只监听 `127.0.0.1:7420`；被其他设备访问需要反向隧道/端口转发，
  非 loopback 暴露前需先满足认证要求。
- 最小 e2e：在 Termux 中进入仓库执行 `CGO_ENABLED=0 go test ./internal/e2e/...`
  （使用本地 fake runtime 与临时 SQLite），或运行 `go test ./...` 验证完整链路。
  CI 的 `android/arm64` 交叉编译与测试二进制编译用于保证 Android 构建兼容性；
  真机 Termux 的 `doctor` + e2e 需要在设备/self-hosted runner 上执行。

## W-10/W-15 清单状态

- [x] 非 Windows 进程锁（`flock`）与 Windows `LockFileEx` 等价的
  `coordinator.lock`，含子进程互斥测试与退出码 3。
- [x] Windows token ACL 部署说明（`icacls` 示例）；代码不打印/不持久化 token。
- [x] `file:` DSN 在 Windows 路径下使用 `filepath.ToSlash`；路径统一经 `filepath`。
- [x] `api_token_file` 首次生成/权限校验与 Windows ACL 说明；纯 Go 审计触发器
  迁移（`BEGIN...END` 语句切分）在 Windows 与 Unix 共用同一 SQLite 引擎。
- [x] Termux arm64 安装、构建、监听、路径、后台运行与最小 e2e 说明。
- [x] CI 跨平台矩阵：`windows/amd64` 全量测试、`android/arm64` 等四目标测试二进制
  交叉编译、`no-cgo` 依赖检查。
- [ ] 真机 Termux `doctor` + e2e 回归（需要 Android 设备或 self-hosted runner；
  本仓库本地验证环境为 Linux/amd64）。
- [ ] 在 Windows 上实际验证 `api_token_file` 生成后 ACL 收紧流程（当前仅说明 + CI 全量测试）。

## 本地验证记录（Linux/amd64，2026-12-19）

- `CGO_ENABLED=0 go build ./...`、`go vet ./...`、`go test -count=1 ./...` 全绿
  （含 W-16 鉴权、审计链、租约、队列上限与跨平台配置测试）；
- `go test -race -count=1 ./...` 通过（如本机 C 工具链可用）；
- `make cross` 四目标交叉编译通过；`make no-cgo` 依赖图无 `C`；
- Windows/Android 实际 CI 运行由 GitHub Actions 矩阵执行。
