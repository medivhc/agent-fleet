# AGENTS.md — 通用（舰队 Go 项目）

- 每个工作项（W-xx）一个分支 `wNN-<slug>`，从 main 新建；只推自己的分支，绝不 push main；合并由协调者验收后 squash，标题带 W-xx
- Go 1.22+；依赖最小化；go build/vet/test 必须过；跨平台验收：windows/amd64+android/arm64 CI 矩阵 + docs/PLATFORMS.md
- 汇报格式：【进度】<worker> · W-xx · 时间 · 状态
