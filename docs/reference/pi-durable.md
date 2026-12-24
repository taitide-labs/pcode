# `pi-durable` 参考基线与设计权衡对照

本文档属于**设计之外的外部参考记录**，不影响任何规格文档的独立可读性。其唯一用途是锁定本仓参考 `pi-durable` 时的精确提交基线，并记录已完成的刻意取舍；当未来 `pi-durable` 演进时，维护者可直接对照 `baseline..HEAD` 差异与下表的重估触发条件做增量吸收，避免反复重做架构推演或误将已否决包袱带回本仓。

## 参考基线

- **仓库**：[earendil-works/pi](https://github.com/earendil-works/pi)（子包 `packages/durable/`）
- **仓库基线提交**：`44c44ee2188c2ff9de33e815408415327e336918`（2026-12-22）
- **`packages/durable` 最近变更提交**：`f41a711ad8dd6557a47e2389a58b5990dd1ead6a`（2026-12-21）
- **主要对照材料**：
  - `packages/durable/docs/spec.md`
  - `packages/durable/docs/group-commit.md`
  - `packages/durable/docs/suspendable/spec.md`
  - `packages/durable/src/session/` 与 `packages/durable/src/harness/`

## 同构采纳的语义基线

以下核心持久与并发语义与该基线保持概念同构，对应规格见 [Durable 引擎规格](./durable-engine.md)、[Harness 编排规格](./harness.md)、[pcode-delta 协议规格](./delta-protocol.md)、[pcode-model 协议规格](./model-contract.md) 与 [pcode-extension 契约规格](./extension-contract.md)：

| 维度 | `pi-durable` 源码位置 | 本仓对应归属 |
| --- | --- | --- |
| 5 类持久记录与单写提交线（组提交、`Deferred`、前缀落盘与毒化、分叉复制） | `src/session/` | `backend/platform/durable` 平台引擎 |
| 六态结构化并发调度、`Completing` 写分离、最近取消祖先原因继承、非递归深链遗忘重加载 | `src/harness/scheduler.ts` | `backend/platform/durable` 平台引擎 |
| 落在 `Task.memos` 的结构化信号、`Sleeping`、唤醒优先级与宿主 `Wake` | `src/signals.ts`、`src/harness/scheduler.ts` | `backend/platform/durable` 平台引擎 |
| 提交幂等准入、3 个原子落位边界、纯展示写快路径、`onAbort`、`afterFailedRun` | `src/harness/submissions.ts`、`src/harness/inbox.ts` | `backend/contexts/harness` 编排子层 |
| LLM 上下文 5 步确定性派生、增量系统提示与一次性 `agent` 配置复制 | `src/harness/context.ts`、`src/harness/prompt.ts`、`src/harness/agent.ts` | `backend/contexts/harness` 编排子层 |
| 三内置任务（`generation` 含 `maxTurns`/`Poll`/`Retry`、`tool` 三阶段双 `Safe` 与嵌套调用、`compaction` 非破坏单事务防 TOCTOU） | `src/harness/{generation,tool,compaction}.ts` | `backend/contexts/harness` 编排子层 |
| 增量只读视图（`DocumentWatch`、`ConversationView`、`TaskGraph`）与崩溃恢复矩阵 | `src/harness/{view,task-graph}.ts` | `backend/contexts/harness` 视图与恢复层 |

## 刻意偏离清单与重估条件

| 决策点 | `pi-durable` 做法 | 本仓设计与依据 | 未来重估触发条件 |
| --- | --- | --- | --- |
| 事务回调与提交线架构 | 单闭包 `async (tx)` + 运行时 `ReadAfterWrite` + 面向云端异步存储的 `KeyTouchGate` | 单写扁平合并提交参与者独占热工作集，对外暴露纯同步消费式 `ReadTx -> WriteTx`，只读查询分流至 `PublishedSnapshot` 与 SQLite 只读 WAL 连接池（[ADR-0007](/docs/adr/0007-flat-combining-sync-typestate-commit-line.md)） | 仅当引入高延迟远程存储后端且无法在单写者内存维持热工作集时重估 |
| 成本与用量表示 | 浮点数值成本 | 定点皮美元 `PicoUsd(u64)`（[ADR-0009](/docs/adr/0009-fixed-point-pico-usd-model-cost.md)），消除低价缓存截断与浮点漂移并保持全消息树 `Eq` | 不回退 |
| 扩展接入边界 | 同包内直接传 JS 扩展对象与闭包 | 独立纯协议包 `contracts/extension`，持久化只认 `(name, version)` 与严格 JSON（[ADR-0003](/docs/adr/0003-versioned-extension-contract.md)） | 不回退；上游新增工具/钩子能力时先映射为纯协议类型再落内核 |
| 保留命名空间 | 品牌前缀 `pi.*` | 单一无品牌中性前缀 `sys.*` | 不回退；上游新增的 `pi.<name>` 统一映射为 `sys.<name>` |
| 增量操作序列化标签 | 单字母元组码 `r`/`s`/`d`/`a`/`t`/`p`/`m` | 完整小写动词 `replace`/`set`/`delete`/`append`/`truncate`/`splice`/`permute`（[ADR-0001](/docs/adr/0001-shared-json-delta-contract.md)） | 仅当实测证明 SQLite JSON 增量体积构成真实瓶颈或需跨实现线级互通时重估 |
| 存储后端矩阵 | `Memory`、`SQLite`（含无 Savepoint 适配）、`JSONL`、`IndexedDB`、`Chord Store` | 统一维护单一 `SQLite` 后端（生产使用文件数据库，测试与仿真使用 `SQLite :memory:` 叠加故障注入装饰器，见 [ADR-0005](/docs/adr/0005-single-sqlite-storage-backend.md)） | 仅当本仓明确扩展至浏览器离线存储、无 Savepoint 云端运行时或实测大规模仿真出现明确性能瓶颈时按需新增适配器 |
| 状态订阅机制 | 异步 `Watch` + 提交线同步 `observe_*` 与 `publishing()` 作用域（适配 Chord 信号图） | 仅提供异步 `Watch`，提交线发布期零外部同步回调 | 仅当本地响应式 UI 实测异步 `Watch` 引发不可接受的帧撕裂且能静态保证回调无重入时重估 |
| 宿主环境与定时器 | 抽象 Node `ExecutionEnv`、支持 Serverless 拒绝后台 `setTimer` | 不内置宿主进程/文件系统抽象，通过统一 `Clock` Port 调度 | 仅当引入短生命周期无状态宿主时重估 |
| 遥测与外围能力 | 内置遥测词表；同仓附带内置编码工具、`images`、`codemode`、`tool-search`、`ConversationTranscript` | 内核仅留 `on_report` 9 类结构化故障报告；全部外围能力留在外置扩展或客户端层 | 内核永不吸收具体工具与沙箱；遥测词表待真实可观测需求明确后再独立评估 |

## 后续跟进上游升级的检视步骤

当 `earendil-works/pi` 推进后，按三步评估变更并更新本文件基线提交：

1. 查看增量：`git log f41a711ad8dd6557a47e2389a58b5990dd1ead6a..HEAD -- packages/durable/docs/ packages/durable/src/session/ packages/durable/src/harness/`。
2. 归类每项变更：
   - **正确性与崩溃恢复修复**（命中“同构采纳的语义基线”）：同步补入 `docs/reference/` 对应规格文档、黑盒测试与实现。
   - **新的通用内核原语或扩展使能能力**：检查是否可零侵入映射到 `contracts/extension`，按需更新设计。
   - **JS 运行时、多云存储、Chord 同步或外围工具变更**（命中“刻意偏离清单”）：确认未触发重估条件后直接跳过，不重新争论。
3. 完成吸收后，更新本文件的基线提交 SHA 与对照表。
