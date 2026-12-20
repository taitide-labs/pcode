# 采用分层垂直切片空骨架且暂不引入 ReleaseFlag

Status: superseded by [0002-topology-b-sdk-runtime-layout.md](./0002-topology-b-sdk-runtime-layout.md)

项目初始化采用基于 DMMF、VSA、CQRS 的分层多 Crate 骨架，拆分为 `contracts/`、`gateway/`、`apps/`、`backend/` 与 `client/`，并暂不包含 `ReleaseFlag`、`FlagReader` 及客户端 `flags/` 上下文。该结构通过编译期依赖方向隔离跨端契约、客户端界面与后端实现，同时避免在无发布开关需求时引入空抽象。

## 影响

- 原 `crates/app` 迁至 `apps/app`，保留包名 `pcode` 以维持既有运行任务兼容。
- `rules/base/` 校验范围同步覆盖 `apps/`、`backend/`、`client/`、`contracts/` 与 `gateway/`。
