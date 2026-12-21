# 独立拆分零依赖 JSON 增量契约包 `contracts/delta`

Status: accepted

将不可变 JSON 修订追踪与增量协议独立拆分为纯无 I/O 契约包 `contracts/delta`（`pcode-delta`），对齐 Pi `chord/delta` 理念，完整提供 7 种操作（`r`/`s`/`d`/`a`/`t`/`p`/`m`）、慢消费者折叠队列 `PendingOps` 与路径字典压缩 `WireOp`。

Pi 源码将 `delta` 置于独立叶子模块，使存储后端、`Session` 内核、`Watch` 视图与客户端响应式状态共用同一套增量词汇表；其中字符串追加 `a` 与截断 `t` 对 LLM 流式输出和工具日志限流至关重要，置于 `contracts/delta` 可令后端存储、内存追踪与 NSH 客户端全链路零翻译复用。

## 备选方案

- **直接内嵌在 `backend/platform/session` 内部**：客户端 SDK 与 UI 无法直接依赖 `backend/*`，未来流式增量推送到前端时必须重复定义协议并二次转换。
- **使用通用 RFC 6902 JSON Patch 替代**：缺少字符串流式追加（`a`）、头部截断（`t`）与慢消费者叶节点自动折叠（`PendingOps`），会导致高频流式写放大。

## 影响

- `contracts/delta` 严格受 `rules/contracts/no-std-io.yml` 约束，仅依赖标准库与 JSON 序列化原语，禁止引入任何运行时或存储依赖。
- 磁盘存储与前端传输统一复用 `Op` / `WireOp` 编码，结构变更必须保持向后兼容并用快照测试锁定。
