# 分离 Session 共享持久执行引擎与 Harness 业务上下文

Status: accepted

将业务无关的五原语持久执行引擎（`Session`）落盘于 `backend/platform/session`，将 Agent 执行编排域（`Harness`）作为核心业务限界上下文落盘于 `backend/contexts/harness`，二者在进程内直接组合共享同一条单写原子提交线。

`Session` 与 `Harness` 的统一语言完全正交（前者仅表达会话、条目、文档、任务与信号，不感知 LLM、Tool 或 Compaction），但 `Harness` 的内置任务与收件箱必须和转录条目、文档在同一事务内原子落盘；将 `Session` 置于 `backend/platform/` 既隔离双统一语言并允许后端多上下文复用，又不破坏 `session:INV-01` 单事务原子性。

## 备选方案

- **合并为单一业务上下文且无独立引擎层**：会导致通用持久原语与 Agent 业务术语混杂，后续其他需要持久状态机的模块被迫反向依赖 `harness`。
- **拆分为两个平行 `backend/contexts/*` 并通过异步事件集成**：会破坏单事务跨 `Entry`/`Document`/`Task`/`Submission` 的原子提交不变量。

## 影响

- `backend/platform/session` 必须保持零标准库 I/O，受 `rules/backend/domain-no-std-io.yml` 同等保护。
- `backend/contexts/harness` 单向依赖 `backend/platform/session`，反向依赖在编译期禁止。
