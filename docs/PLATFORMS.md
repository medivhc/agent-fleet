# 平台支持（W-02 初版）

> 状态：W-02 骨架初版；W-10/W-15 补全探测、文件锁、token ACL 与 Termux 实测。

## 目标平台

| 平台 | 构建 | 测试 | 说明 |
|---|---|---|---|
| linux/amd64 | ✅ | ✅ | 主开发/CI 平台 |
| linux/arm64 | ✅ 交叉编译 | CI 编译测试二进制 | 节点设备与 Termux 归档目标 |
| windows/amd64 | ✅ 交叉编译 | ✅ windows-latest | 路径分隔符、文件锁、token ACL、SQLite DSN 需专项覆盖 |
| windows/arm64 | ✅ 交叉编译 | CI 编译测试二进制 | 与 amd64 共用纯 Go SQLite |
| android/arm64 | ✅ 交叉编译 | CI 编译测试二进制 | 仅构建验证；实际部署走 Termux `linux/arm64` |

## 约束

- **不依赖 cgo**：SQLite 使用 `modernc.org/sqlite`，`CGO_ENABLED=0` 必须可用。
- **单一二进制**：`agent-fleet` 提供 `coord`、`doctor`、`migrate`、`version` 子命令。
- **数据目录**：默认 `~/.agent-fleet`，权限 `0700`；`agent.db` 权限 `0600`。
- **监听地址**：默认 `127.0.0.1:7420`；非 loopback 必须配置 `api_token_file`。
- **网络**：节点 endpoint 使用 nexus `.internal` 主机名；不绑定 `0.0.0.0`/公网。
- **W-14 platoon 互通**：仅使用标准库 `net/http` 与 URL 解析，无平台特定 syscall；
  随 CI 的 `windows/amd64`、`android/arm64` 交叉编译与测试矩阵一起验证。

## 待 W-10/W-15 验证

- [ ] Windows `LockFileEx` 等价的 `coordinator.lock`。
- [ ] Windows token 文件 ACL（`0600` 语义）。
- [ ] `file:` DSN 在 Windows 盘符/反斜杠下的行为。
- [ ] Termux arm64 上 `doctor` + 临时 SQLite + fake runtime。
- [ ] 交叉编译测试二进制在 CI 中稳定执行。
