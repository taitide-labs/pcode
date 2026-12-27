# 外层行走骨架、`ExecutionEnv` 边界隔离与 SQLite Schema v1 保留

Status: accepted

参照 [0006-orthogonal-model-protocol-contract.md](./0006-orthogonal-model-protocol-contract.md) 正交拆分 `contracts/model` 的原则，将异步文件与进程执行原语 `ExecutionEnv` 保持在 `contracts/extension` 之外；标准编码工具包 `backend/platform/coding-std`（`pcode-coding-std`）仅依赖 `contracts/*` 实现零内核侵入，提供 `ExecutionEnv` / `LocalExecutionEnv`、7 项标准工具（`read` / `write` / `edit` / `bash` / `grep` / `find` / `ls`）、`FileMutationQueue`、`.git/config` 与密钥环境变量防护、`AGENTS.md` 发现及原子 `0600` `TrustLedger` 支撑的默认拒绝 `ProjectTrustGate`。同步在 `backend/platform/model-providers`（`pcode-model-providers`）落地双协议 OpenAI 适配器（`OpenAiResponsesProvider` `/v1/responses` 与加固的 `OpenAiChatCompletionsProvider` `/v1/chat/completions`，由 `OpenAiProvider` 按 `OpenAiApiMode` 路由并借助 `OpenAiCompat` 自动适配端点特性、默认模型 `gpt-6-luna` 与定点 `PicoUsd` `ModelPricing`、零抖动 `SseParser`、30+ 厂商溢出与配额分类、多模态工具图片与推理回放，且在注入鉴权头前执行 `on_payload`），配合 `apps/cli`（`pcode-cli`）薄无头客户端构成端到端可运行的生产级行走骨架，暂不提前引入 WASM、QuickJS、MCP 或 OS 沙箱。

在持久层上，保留 [spec.yaml](../../backend/platform/durable/spec.yaml) 当前 SQLite Schema v1，持续深化热路径与一致性硬化：包括消除组提交脑裂的 `GroupOverlay`、`apply_task` `ON CONFLICT DO UPDATE` 持久化 `version` 与 `input_json` 及组内净效果折叠、`WorkingSet` 懒加载冷启动与有界驱逐、`ReadTx::find_doc_id` 零拷贝查 ID、`BackendRuntime` 默认开启 `managed_checkpoint: true` 配合 `PRAGMA wal_checkpoint(TRUNCATE)`、单条 `WITH RECURSIVE` CTE 的 `resolve_root_conversation_id`、零全表扫描的部分/覆盖索引，以及 `contracts/delta` 线性时间 `diff_revisions`，待实测瓶颈明晰后再评估是否引入破坏性的 Schema v2 二进制编码。

## 备选方案

- **将 `ExecutionEnv` 塞入 `contracts/extension`**：混淆抽象执行环境与代理工具/钩子编排边界，迫使纯扩展契约承担宿主 I/O 语义，破坏零 I/O 协议分层。
- **首版行走骨架即同时接入 WASM / QuickJS / MCP / OS 沙箱**：在端到端闭环尚未跑通前显著拉高构建与维护复杂度，延迟内核硬化与真实交互反馈。
- **在缺乏端到端基准数据前直接迁移至 SQLite Schema v2 二进制编码**：引入破坏性迁移与调试成本，而当前主要开销集中在可无损消除的组提交叠加、有界缓存、索引覆盖与线性 diff 热路径。

## 影响

- `contracts/extension` 继续维持零宿主执行原语的纯契约形态，`pcode-coding-std` 可独立演进并被 CLI 或桌面端按需装配，不反向侵入核心内核。
- `pcode-model-providers` 在鉴权前完成 `on_payload` 改写，覆盖 `/v1/responses` 与 `/v1/chat/completions` 双协议并精确核算 `PicoUsd` 成本；`pcode-cli` 保持薄壳职责，遵循先装配再 `reconcile_on_open()` 的启动序，默认隔离新建会话、强制执行未受信任仓库只读降级、实时流式输出并支持 `SIGINT` 优雅中止与关闭。
- SQLite Schema v1 保持磁盘前向兼容，全部索引与 WAL 截断优化均无需停机迁移数据，也为后续按真实压测决定是否演进 Schema v2 保留可量化基线。
