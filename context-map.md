# 上下文地图

当前处于空骨架阶段，尚未定义具体限界上下文。

## 分层边界

|目录 | 职责 | 依赖约束|
|---|---|---|
|`contracts/`|南北向跨端契约 | 零业务实现与 I/O|
|`gateway/`|客户端通信边界与开发态 Fake|`port` 仅依赖 `contracts/core`|
|`apps/`|可执行二进制入口与装配 | 负责 Composition Root|
|`backend/`|后端平台底座、装配、入站传输与限界上下文 | 上下文之间仅通过 `public/` 协作|
|`client/`|跨平台界面库与设计系统 | 仅经 `gateway/port` 通信，不直接依赖 `backend/`|

## 限界上下文

暂无。新增上下文时在此登记职责边界与协作关系，并在 `backend/contexts/<context>/context.md` 维护统一语言。
