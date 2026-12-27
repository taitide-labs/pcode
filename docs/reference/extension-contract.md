# `pcode-extension` 版本化扩展契约规格

> 概念总览见 [架构总览](/docs/explanation/architecture.md)，开发实践见 [扩展开发指南](/docs/guides/extensions.md)。

## 定位

编码工具、审批策略、子代理编排、MCP 聚合与延迟工具检索都属于高变更频率的业务能力。将它们写进编排内核会让内核被具体工具和运行环境锁死；若允许扩展直接依赖内核内部类型，内核的任何重构都会击穿全部扩展，也无法向独立进程或沙箱隔离演进。

`contracts/extension`（包名 `pcode-extension`）是 `Harness` 与外部扩展之间唯一的零 I/O 纯协议编译期边界（决策见 [ADR-0003](/docs/adr/0003-versioned-extension-contract.md)）。模型消息、工具声明、用量与多供应商路由正交收敛在独立协议包 [pcode-model](./model-contract.md) 中（决策见 [ADR-0006](/docs/adr/0006-orthogonal-model-protocol-contract.md)），基础标识、纯记录 DTO 与协作取消令牌收敛在 `contracts/core` 中。依赖 DAG 严格单向为 `contracts/delta -> contracts/core -> contracts/model -> contracts/extension`，扩展源码严禁导入任何后端内核或基础设施 Crate。

## 持久化、命名空间与 SemVer 锁定

- **仅持久化名称、版本号与严格 JSON**：内核从不序列化扩展代码句柄或闭包。任务、信号与文档仅落盘 `(name, version)` 与严格 JSON 载荷。跨重启或热重载时，内核按名称重新解析实现：版本升高经 `migrate` 演进，扩展缺失或版本过低时任务安全保持 `Blocked`，不丢失现场。
- **保留前缀隔离**：扩展名、自定义条目、自定义文档、自定义任务 `kind` 与信号名均禁止使用内核保留前缀 `sys.`。
- **跨边界 `#[non_exhaustive]` 锁定**：`contracts/core`、`contracts/model` 与 `contracts/extension` 全部启用 `#![deny(clippy::exhaustive_enums)]`。所有跨边界可扩展枚举与错误类型均标注 `#[non_exhaustive]` 以保障 SemVer 兼容演进；仅数学意义上的闭集二元枚举（如 `ReplayPolicy`、`OutputRetain`、`NestedToolOutcome`、`BatchConversationTarget` 与 `ToolExecutionOutput`）显式保留穷尽匹配。

## 协作取消与只读代理快照

- **零 `tokio` 异步 `CancelToken`**：定义于 `contracts/core`，包装 `Arc<dyn CancelSignal>` Trait Object，提供 `is_cancelled()`、`cancelled()` 与静态永不取消的 `CancelToken::never()`。运行时由 `backend/platform/core` 基于 `tokio::sync::watch` 驱动，统一提升至 `HookContext::cancel_token()`（所有子上下文自然继承）与 `ModelCallOptions::cancel`，让子进程、远端 I/O 与流式模型请求在中止或关闭时毫秒级唤醒退出，且不在纯协议层泄漏异步运行时依赖。
- **只读代理快照 `AgentSnapshot`**：包含 `model: Option<ModelRef>`、`cwd: Option<String>`、`offered_tools`、`callable_tools`、`deferred_tools` 与 `namespaces: Vec<ExtensionNamespace>`（含 `pending` 连接态标志）。统一经 `HookContext::agent_snapshot()` 与 `PromptInput.agent` 暴露，为动态工具检索、代码执行编排与上下文感知提示段提供一致的只读视图。

## 扩展可声明的五类元素

`ExtensionBundle` 以 `ExtensionMetadata { name, version, mandatory }` 标识自身（`mandatory: true` 的强制扩展不受 `SelectionFilter` 裁剪，可经 `with_mandatory(true)` 构造），按需贡献：

- **工具（`ToolHandler`）**：
  - `ToolDescriptor` 声明 `name`、`description`、`parameters_schema`、`replay_policy`（默认 `Unsafe`，仅幂等只读工具可声明 `Safe`）、`callers`（`Model` 或 `Tools`）、`deferred`、`namespace`、`structured_output_schema`、每工具串行覆盖 `execution_mode: Option<ToolExecutionMode>` 以及输出截断配置 `output_limits: Option<ToolOutputLimits>`（含 `max_bytes`、`max_lines` 与 `retain: Head | Tail`）。
  - `to_model_declaration()` 显式投影为仅含 `name`、`description`、`parameters_schema` 的 `ModelToolDeclaration`，从类型层面隔绝应用元数据污染上游提示前缀缓存。
  - 提供默认透传的 `prepare_arguments(&self, raw: JsonObject) -> JsonObject` 参数规范化钩子、`subject(&self, arguments, outcome: Option<&ToolSubjectOutcome>) -> Option<JsonObject>` 结构化摘要提取函数与 `cancel` 中止清理钩子。
- **系统提示段（`PromptSectionHandler`）**：单扩展内键唯一；保留键 `instructions` 永远渲染在末尾且不受装饰器作用；`tagged(&self)` 默认返回 `true`；`render(&self, input: &PromptInput, ctx: &dyn HookContext)` 接收 `AgentSnapshot`、`shown_sections` 与 `latest_entry_id`。
- **装饰器（`wrap_tool` / `wrap_section`）**：纯函数，用于叠加审计、改写等横切逻辑。禁止篡改目标名称；`wrap_tool` 接收不具备停泊签发能力的 `ToolWrapContext` 与 `NextTool`，仅最内层 `ToolHandler` 可通过 `ToolExecutionContext::park(ToolPark) -> ParkTicket`（私有构造器）签发停泊票据，在编译期彻底杜绝外层包装器伪造或篡改挂起状态，零运行期包装守卫。
- **强类型生命周期钩子（`ExtensionHooks`）**：直接基于 `pcode-model` 四块多模态消息与 `pcode-contracts-core` 记录 DTO 签名（执行顺序与容错语义见 [Harness 编排规格](./harness.md)）：
  - `on_conversation_created(&self, record: &ConversationRecord) -> Result<ExtensionCommitBatch, ExtensionError>`：纯同步钩子，在新建或分叉会话的同一笔原子事务内（分配 `ConversationId` 后）按扩展注册序收集并合并各扩展提交批，合并时自动对每个扩展的 `LocalConvRef` 执行偏移重映射防止编号碰撞
  - `before_request(Vec<ModelMessage>, &dyn HookContext)`
  - `before_provider_request(&ModelInfo, JsonValue, &dyn HookContext)`（经 `ModelCallOptions::on_payload` 作用于厂商原生线级请求载荷）
  - `after_response(&AssistantMessage, &dyn HookContext)`
  - `on_yield(&AssistantMessage, &dyn HookContext)`（返回 `YieldHookDecision::Continue { content: Vec<UserContentBlock> }` 或 `Tasks`）
  - `before_tool(&ToolHookCall, &dyn HookContext)` 与 `after_tool(&ToolHookCall, &AfterToolInput, &dyn HookContext)`：`ToolHookCall` 携带 `parent: Option<ParentCallRef>` 以区分模型直调与嵌套工具调用；`ExtensionHooks::hook_phase()` 声明 `HookPhase`（`Transform -> Policy -> Observe`），`Transform` 阶段改写参数后必经 `prepare_arguments` 与预编译 `validate_arguments` JSON Schema 二次校验，离开 `Transform` 阶段后参数冻结；`BeforeToolDecision::Sleep { until, signals, batch }` 支持携带原子提交批 `batch` 与休眠同事务落盘；断点记录 `(extension, phase, ordinal)` 与 `registry_gen`，注册表热重载致 `registry_gen` 变更时从索引 `0` 重跑全链（`Transform -> Policy -> Observe`），且唤醒原因 `wake` 严格隔离给原休眠钩子；`AfterToolInput` 与 `AfterToolDecision` 完整覆盖 `output`、`structured_output`、`details`、`diagnostics`、`usage`、`is_error` 与 `control`
  - `after_tools(EntryId, &[EntryId], &dyn HookContext)`
  - `after_run(&RunSummary, &dyn HookContext)`（`RunSummary { reason, first, answer, last }`）
  - `on_run_end(&RunEnd, &dyn RunEndContext) -> BoxFuture<Result<(), ExtensionError>>`（`RunEnd::Answered` 含 `cut: Option<RunCut>`，`RunEnd::Unanswered` 含原因与条目区间；由宿主在提交发布后异步派发，错误路由至 `Reporter` 并在 `Session::close` 时配合 `CancelToken` 安全排空）
  - `before_compact(&BeforeCompactInput, &dyn HookContext)`（同时提供 `entries: Vec<EntryRecord>` 与 `messages: Vec<ModelMessage>`）
- **自定义持久任务（`ExtensionTaskHandler`）**：提供版本号、可选 `migrate`、`initial_checkpoint`、`run_phase` 与 `run_abort`。

## 三层最小权限上下文与原子提交批

契约按最小权限切分运行时能力，避免把全能句柄暴露给所有回调：

```mermaid
flowchart LR
    HC["HookContext: 只读文档/条目/信号/AgentSnapshot/ModelRouter + CancelToken + now + memo"]
    REC["RunEndContext: 只读文档/条目/ModelRouter + now（发布后异步观测，纯只读）"]
    TEC["ToolExecutionContext: 继承 HookContext + park(ToolPark)->ParkTicket + 流式窗口 + commit_batch + 多轮子会话控制 + 嵌套 execute_tool"]
    ETR["ExtensionTaskRuntime: 继承 HookContext + memo_get + 原子 commit + 子任务控制与上报"]

    HC --> TEC
    HC --> ETR
```

- **`HookContext` 历史一致性约束**：刻意不暴露活跃上下文投影 `context()`。活跃窗口会随并发压缩与重置移动，钩子需要历史依据时只能通过 `get_entry(id)`、`list_entries(query)` 与 `snapshot_doc(address)` 读取已提交快照。`models()` 提供可选 `ModelRouter` 供钩子或工具按需路由模型调用。
- **声明式原子提交批 `ExtensionCommitBatch`**：为杜绝多次独立写入在崩溃后状态撕裂，协议将所有自定义写操作收敛为 12 项完备 `ExtensionWriteOp` 序列，经 `ToolExecutionContext::commit_batch(batch)`、`ExtensionTaskRuntime::commit(batch, next_state)` 或同步 `on_conversation_created` 在单次两阶段事务内原子落盘并返回 `ExtensionCommitReceipt`：
  - 支持 `UpsertCustomDoc`（通过 `DocumentPolicy` 声明 `Latest` 或 `Rewindable` 策略）、`DeleteCustomDoc`、`AppendCustomEntry`、`CreateTask`（含 `key`、`background`、`abandon_on_restart`）、`DeliverSignal`、`AdmitSubmission`（携带强类型多模态 `ExtensionSubmitDraft`）、`CreateOwnedConversation`（携带幂等 `key: Option<String>` 与强类型 `AgentPatch`）、`ForkConversation`（与 `CreateOwnedConversation` 共用同一 `LocalConvRef` 编号空间）、`PatchAgent`、`RecordUsage`（附可选扩展 `source` 标识）、`RequestAbort` 与 `RequestCompaction`；`FieldPatch::Unchanged` 仅允许作为结构体字段省略，独立序列化显式报错以防止静默退化为 `Clear`。
  - 批内 `create_owned_conversation` / `fork_conversation` 返回内部字段私有化的 `LocalConvRef`（阻止 Rust 字面量伪造），后续操作可通过 `BatchConversationTarget::Created(LocalConvRef)` 在同一事务内引用刚创建的子会话。
  - 适配器在事务前校验全部非 `sys.` ACL 与引用合法性（含反序列化入站批次的 `LocalConvRef` 越界与前向引用校验），在 `ReadTx` 阶段执行跨会话谱系归属检查（`is_conversation_authorized_for`）、冷缓存 `DOC_AGENT` 祖先链预取及既有会话的 `AdmitSubmission` 预读准入（杜绝 TOCTOU），在 `WriteTx` 阶段按序落盘并原子推进任务状态；其中 `ForkConversation` 取 `owner` 与源会话权限上限交集，`PatchAgent` 强制执行自身历史状态与祖先上限交集的单调自衰减。
- **`ToolExecutionContext` 流式窗口与多轮 Subagent 控制**：
  - **流式输出与尾窗口**：提供 `output_window() -> Option<OutputWindow>`（`retain: Head` 时返回 `None`）、`report_output(chunk, skipped: Option<OutputSkip>)`、`retained_output() -> RetainedOutput`、`report_details(value)` 与 `record_diagnostic(ToolDiagnostic)`。
  - **多轮 Subagent 控制**：`create_owned_conversation`、`submit(cid, ExtensionSubmitDraft)`（支持 `Input`/`Write`/`Continue`）、`abort_conversation(cid, AbortScope)`、`wait_for_idle(cid)`、`configure_agent(cid, patch)`、`conversation_entries(cid, query)`、`get_task(id)`、`wait_for_task(id)` 与 `task_outcomes(ids)`。
  - **嵌套工具调用**：`NestedToolRequest` 携带 `key: Option<String>`（缺省按序自增）、`tool_name`、`arguments`、`namespace`、`wait` 与 `progress: Option<bool>`；`NestedToolExecutionResult` 返回 `structured`、`structured_output`、`is_error`、`error_text: Option<String>`（完整保留业务错误与执行失败文本）、`details`、`diagnostics`、`usage`、`subject` 与 `duration_ms`。`ExtensionNamespace` 支持 `pending` 与 `wait_timeout_ms: Option<u64>`，就绪时由内置信号 `sys.namespace-ready`（`namespace_ready_signal_key`）提前唤醒等待任务。

## 三通道结果、挂起与回合控制语义

- **三通道结果（`ToolExecutionOutput::Result`）**：分离面向模型的 `output: Option<Vec<ToolResultContentBlock>>`（省略则取 `retained_output()`）、面向程序与 Schema 校验的 `structured_output: Option<JsonValue>` 以及面向 UI 与扩展的 `details: Option<JsonValue>`（省略则取最后一次 `report_details()`），并附带 `diagnostics`、`usage`、`is_error` 与 `control`。
- **业务错误与执行错误分离**：
  - `is_error = true` 表示可预期的业务失败，工具任务以 `Completed` 正常结束，其拥有的子会话继续存活。
  - 返回 `Err(ExtensionError)` 表示实现或执行环境异常，工具任务以 `Failed` 结束并在所有权树上构成取消意图，级联中止其拥有的普通子工作。
- **挂起（`ParkTicket` / `ToolPark`）**：耗时外部等待由最内层工具调用 `ctx.park(ToolPark::Sleep { .. } | ToolPark::Wait { .. })` 获取不可伪造的 `ParkTicket` 并返回 `ToolExecutionOutput::Park(ticket)` 释放运行句柄，外层包装器仅可透传不可构造；重启后携带 `wake` 与保存的 `checkpoint` 重入；非法信号键或等待环时按 `invalid_park` 结算。
- **回合控制（`ToolControl`）**：`add_tools` 激活延迟工具写入模型可见集合（受单调权限衰减约束，禁止放宽 `tools` 过滤或解锁父级上限未解锁的延迟工具），`handoff` 在回合末追加 `sys.reset` 交接上下文，`terminate` 提前结束本轮推理。

## 外层标准编码扩展与 `ExecutionEnv` 边界

文件与进程执行原语不属于 `contracts/extension`，而位于仅依赖 `contracts/*` 的零侵入外层包 `backend/platform/coding-std`（`pcode-coding-std`，决策见 [ADR-0012](/docs/adr/0012-outer-walking-skeleton-and-env-boundary.md)），并与无头客户端 `apps/cli`（`pcode-cli`）共同构成行走骨架：

- **异步执行环境抽象**：定义异步 `ExecutionEnv` Trait 与默认本地实现 `LocalExecutionEnv`（零内核 Crate 导入），统一收口工作区路径归一化与防逃逸校验、敏感路径阻断（`.git/config`、`.git/hooks`、`.git/info`、非示例 `.env*`、Shell 配置文件与私钥 `.pem`/`.key`/`id_rsa`/`id_ed25519`）、敏感环境变量剥离（`STRIPPED_ENV_VARS` 与 `is_secret_env_var`）以及原子文件写入与进程组隔离。
- **7 项标准编码工具**：提供 `read`、`write`、`edit`、`bash`、`grep`、`find`、`ls`（只读子集为 `read` / `grep` / `find` / `ls`）：
  - `read`：按 `64 KiB` 分块流式读取防 OOM，支持二进制嗅探与多模态图片（PNG/JPEG/GIF/WebP，默认上限 `5 MiB`）。
  - `write`：经 `FileMutationQueue` 按文件串行并原子覆写，保留既有文件权限位。
  - `edit`：保留 UTF-8 BOM 与 CRLF/LF 行尾，支持单处或原子非重叠多块 `edits` 并返回 unified diff。
  - `bash`：支持安全进程组树终止（`terminate_shell`）、跨分片 `Utf8StreamDecoder`、进程退出后 `EXIT_STDIO_GRACE_MS`（`100 ms`）缓冲排空以及大输出自动落盘临时文件的 `SpillBuffer`。
- **默认拒绝信任门禁与 `pcode-cli` 装配**：`ProjectTrustGate` 基于原子 `0600` 权限持久化的 `TrustLedger`（默认路径 `<config>/pcode/trust.json`）实施默认拒绝（Fail-Closed）；`pcode-cli` 对未受信任仓库自动禁用 `AGENTS.md` / `CLAUDE.md` 发现并将工具集锁定为只读 4 工具，严格按先装配模型与扩展（`wire_models` / `wire_extensions`）再 `reconcile_on_open()` 的顺序启动，默认隔离新建会话（支持 `--resume` / `--continue` 显式复用）、提供 `--api responses|completions` 协议切换、经 `watch_live` 实时流式输出并在 `Unanswered` 时透出 `sys.live.run_failure` 诊断，收到 `SIGINT` 时优雅执行 `abort_conversation(IncludeBackground)` 并关闭运行时。
