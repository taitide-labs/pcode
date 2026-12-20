# 调整顶层目录为前后端对称拓扑 B 并收敛命名

Status: accepted

将顶层代码目录收敛为 `contracts/`、`client/`（下设 `sdk/` 与 `ui/`）、`backend/` 与 `apps/`，并重命名 `apps/app/` 为 `apps/gui/`、`backend/app/` 为 `backend/runtime/`；同时继续省略 `ReleaseFlag`、`FlagReader` 与客户端 `flags/` 上下文。该调整消除顶层 `gateway/` 与服务端 API Gateway 的语义混淆及两处 `app` 重名，并明确 `inproc` 桥接只放在 `apps/` 中，保证 `client/` 与 `backend/` 在编译期互不依赖。

## 备选方案

- **顶层平铺 `contracts/`、`sdk/`、`ui/`、`backend/`、`apps/`（拓扑 A）**：依赖图与平权能力完全一致，但顶层多出一个目录；本项目偏好前后端严格对称的 4 目录视图。

## 影响

- 原 `gateway/` 迁至 `client/sdk/`（`pcode-sdk-*`），UI 层与 `DESIGN.md` 迁至 `client/ui/`（`pcode-ui-*`）。
- `apps/gui` 保留包名 `pcode` 以维持 `mise run run` 兼容。
- `rules/base/` 校验范围移除 `gateway/**/*.rs`，由 `client/**/*.rs` 统一覆盖 `client/sdk/` 与 `client/ui/`。
