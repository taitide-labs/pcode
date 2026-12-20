# 前后端经 `contracts/` 隔离，`inproc` 桥接收敛于 `apps/`

Status: accepted

项目同时存在多端（NSH 应用、CLI 等）与独立后端，且部分端按需使用进程内直连（`inproc`）。顶层按 `contracts/`、`client/`（下设无头 `sdk/` 与界面 `ui/`）、`backend/` 与 `apps/` 划分，`client/` 与 `backend/` 均只依赖 `contracts/`，禁止互相引用；`inproc` 桥接仅放在需要它的 `apps/` 入口中。这样远端与 `inproc` 共用同一套 `client/sdk/port` 契约，避免把服务端实现与依赖泄漏到客户端。
