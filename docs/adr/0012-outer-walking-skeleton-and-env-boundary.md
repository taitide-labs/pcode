# 外层行走骨架、`ExecutionEnv` 边界隔离与 SQLite Schema v1 保留

Status: accepted

参照 [0006-orthogonal-model-protocol-contract.md](./0006-orthogonal-model-protocol-contract.md) 正交拆分 `contracts/model` 的原则，将文件与进程执行原语 `ExecutionEnv` 保持在 `contracts/extension` 之外；标准编码工具（`read` / `write` / `edit` / `bash`、本地 `ExecutionEnv`、`FileMutationQueue`、`AGENTS.md` 发现与默认拒绝的 `ProjectTrustGate`）置于仅依赖 `contracts/*` 的外层零侵入包 `backend/platform/coding-std`。同时在 `backend/platform/model-providers` 落地首个真实模型适配器 `OpenAiChatCompletionsProvider`（HTTP 与有界 UTF-8 SSE 流解析，并在鉴权头注入前执行 `on_payload`），配合 `apps/cli`（`pcode-cli`）薄无头客户端构成端到端可运行的行走骨架，暂不提前引入 WASM、QuickJS、MCP、OS 沙箱或多供应商适配。

在持久层上，保留 [spec.yaml](../../backend/platform/durable/spec.yaml) 当前 SQLite Schema v1，优先实施热路径优化（流式批次合并、零拷贝 `DocChange`、增量工具轮 `ContextWindowCache`、`apply_task` 拆分、节流 `CheckpointWorker`、`prepare_cached` 与 `HotDoc` 的 `next_rev_idx`），待实测瓶颈明晰后再评估是否引入破坏性的 Schema v2 二进制编码。

## 备选方案

- **将 `ExecutionEnv` 塞入 `contracts/extension`**：混淆抽象执行环境与代理工具/钩子编排边界，迫使纯扩展契约承担宿主 I/O 语义，破坏零 I/O 协议分层。
- **首版行走骨架即同时接入 WASM / QuickJS / MCP / OS 沙箱与多模型供应商**：在端到端闭环尚未跑通前显著拉高构建与维护复杂度，延迟内核硬化与真实交互反馈。
- **在缺乏端到端基准数据前直接迁移至 SQLite Schema v2 二进制编码**：引入破坏性迁移与调试成本，而当前主要开销集中在可无损消除的内存拷贝、重复编译语句与批次合并热路径。

## 影响

- `contracts/extension` 继续维持零宿主执行原语的纯契约形态，`backend/platform/coding-std` 可独立演进并被 CLI 或桌面端按需装配，不反向侵入核心内核。
- `OpenAiChatCompletionsProvider` 在鉴权前完成 `on_payload` 改写，既满足原生线级请求体扩展需求，又防止改写回调绕过或篡改鉴权流程；`pcode-cli` 保持薄壳职责，仅负责装配外层适配器与无头运行。
- SQLite Schema v1 保持磁盘前向兼容，热路径优化无需停机迁移数据，也为后续按真实压测决定是否演进 Schema v2 保留可量化基线。
