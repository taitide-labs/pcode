# 上下文地图

当前处于空骨架阶段，尚未定义具体限界上下文。

## 分层边界

| 目录 | 职责 | 依赖约束 |
| --- | --- | --- |
| `contracts/` | 南北向跨端契约 | 零业务实现与 I/O，前后端共享 |
| `client/sdk/` | 无头客户端 SDK（`port` / `transports` / `fakes`） | 仅依赖 `contracts/`，供 `client/ui/` 与 `apps/cli` 等消费端复用 |
| `client/ui/` | 跨平台界面库与设计系统（`pages` / `features` / `entities` / `shared`） | 仅经 `client/sdk/port` 通信，不依赖 `backend/` |
| `backend/` | 后端平台底座、装配（`runtime/`）、入站传输与限界上下文 | 上下文之间仅通过 `public/` 协作；不依赖 `client/` |
| `apps/` | 可执行入口与装配（`gui/`，按需 `cli/`、`server/`） | 唯一允许连接 `client/` 与 `backend/`（如 `inproc` 桥接）的层 |

## 限界上下文

暂无。新增上下文时在此登记职责边界与协作关系，并在 `backend/contexts/<context>/context.md` 维护统一语言。
