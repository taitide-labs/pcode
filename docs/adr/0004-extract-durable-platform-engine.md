# 将持久提交线与通用任务调度器抽离为平台引擎 `backend/platform/durable`

Status: accepted

将业务无关的单写原子提交线（`Session`、两阶段 Typestate 事务、Group Commit、`KeyTouchGate`、`Deferred`、`DocumentWatch`）与六态结构化并发任务调度器（`TaskScheduler`、所有权树、`Signal`、`Wake`）从 `backend/contexts/harness` 中剥离，下沉至 `backend/platform/durable` 并拆分为纯模型（零异步运行时）、并发引擎与 SQLite 存储适配器三部分。

原 `harness` 上下文同时承载持久化执行引擎与代理编排业务，导致 `harness/domain` 与 `harness/public` 被迫传递依赖 `tokio` 与有状态提交线引擎，破坏无 I/O 领域边界并使单上下文职责膨胀。抽离后，持久化并发底座可被任意业务上下文复用，业务领域层仅依赖纯数据模型与协议契约。

## 备选方案

- **将提交线与调度器继续保留为 `harness` 内部子层**：虽然贴近上游 `pi-durable` 单包目录组织，但会导致 `harness/domain` 与跨边界契约层持续耦合异步运行时与存储引擎，阻碍按 VSA 垂直切片与无 I/O 领域内核演进。
- **将 `harness` 进一步拆分为多个业务限界上下文**：收件箱、会话实时态、转录条目与任务状态必须在单次原子提交内协同推进，强行拆分业务上下文会人为制造跨上下文分布式一致性问题。

## 影响

- `backend/contexts/harness/domain` 彻底消除对 `tokio`、`Session` 与存储运行时的编译期依赖。
- 后续跟进上游 `pi-durable` 正确性修复时，`src/session/` 与通用调度语义对应 `backend/platform/durable`，代理编排语义对应 `backend/contexts/harness`。
