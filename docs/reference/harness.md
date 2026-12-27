# `Harness` 持久代理编排规格

> 概念阐释见 [架构总览](/docs/explanation/architecture.md)、[持久执行模型](/docs/explanation/durable-execution.md) 与 [上下文与缓存模型](/docs/explanation/context-and-caching.md)。

## 1. 定位

`Harness`（位于 `backend/contexts/harness`）构建在 [Durable 平台引擎](./durable-engine.md) 之上，收口代理收件箱编排、上下文派生、扩展流水线、三内置自动化工作流与增量只读视图（统一语言与不变量清单见 [context.yaml](/backend/contexts/harness/context.yaml)，增量协议见 [pcode-delta](./delta-protocol.md)，模型协议见 [pcode-model](./model-contract.md)，扩展纯协议边界见 [pcode-extension](./extension-contract.md)）。

## 2. 架构边界与装配分层

```mermaid
flowchart TB
    Contracts["contracts/core + contracts/model + contracts/extension（零 I/O 纯协议）"]
    Runtime["backend/runtime: 唯一 SQLite 装配入口（pcode-durable-sqlite）"]
    Adapters["harness/adapters: ModelRouter 适配 / 扩展注册表与 ACL / Harness 装配"]
    Features["harness/features: commands / queries / streams / automations"]
    Domain["harness/domain: 零 I/O、零异步运行时纯领域内核"]
    Durable["backend/platform/durable: durable/core + durable/engine"]

    Runtime --> Adapters
    Runtime --> Sqlite["pcode-durable-sqlite"]
    Adapters --> Features
    Adapters --> Durable
    Adapters --> Contracts
    Features --> Domain
    Features --> Contracts
    Domain --> Contracts
    Domain --> DurableCore["durable/core（纯记录 DTO 重导出）"]
    Sqlite --> DurableCore
```

- **正交协议层**：模型供应商抽象与动态热注册 `ModelRouter` 位于独立零 I/O 包 `contracts/model`（[ADR-0006](/docs/adr/0006-orthogonal-model-protocol-contract.md)）；扩展契约与声明式提交批位于 `contracts/extension`（[ADR-0003](/docs/adr/0003-versioned-extension-contract.md)）；纯值记录 DTO、标准 LLM 消息与计费值类型（[ADR-0010](/docs/adr/0010-typed-entry-model-and-core-messages.md)）及零 `tokio` 异步 `CancelToken` 位于 `contracts/core` 并由 `contracts/model` 与 `durable/core` 原样重导出。
- **SQLite 依赖收口**：`pcode-durable-sqlite` 仅在最外层 `backend/runtime` 装配，不进入 `harness/adapters` 常规依赖，保持 `Harness` 编排层与具体存储实现解耦。
- **保留命名空间**：所有内置条目、文档、任务与信号键统一保留 `sys.` 前缀，外部扩展不得占用。
- **纯领域隔离**：`harness/domain` 仅依赖纯契约与 `durable/core` 纯记录模型，严禁引入 `tokio`、`Session` 或外部 I/O（见 [ADR-0004](/docs/adr/0004-extract-durable-platform-engine.md)）。
- **固定切片目录约定与只读守卫**：简单切片采用单文件，复杂目录切片固定使用 `types.rs`、`workflow.rs`、`handler.rs`（复杂阶段下沉至 `handler/<phase>.rs`）。`read_only: true` 打开时，`reconcile_on_open()` 跳过恢复写入，所有写与推进入口返回 `ReadOnlySession`，`wake()` 恒不活跃。

---

## 3. 两阶段事务准入、收件箱与三个原子落位边界

所有外部输入统一建模为 `SubmitDraft`：`Input`（内容升级为多模态 `Vec<UserContentBlock>`，默认落为 `sys.user`）、`Write`（追加条目、`head` 或 `edits`）与 `Continue`（空闲续跑）：

- **两阶段事务内准入（`prepare_admit` / `commit_admit`）**：遵循纯同步两阶段消费式 Typestate（[ADR-0007](/docs/adr/0007-flat-combining-sync-typestate-commit-line.md)），外部调用方与 `ExtensionCommitBatch` 在同步 `ReadTx` 阶段调用 `prepare_admit` 完成草稿校验、会话存在检查、`RequestId` 幂等去重与 `active_start` 链上预读（消除事务外读取导致的 TOCTOU 竞态），再在 `WriteTx` 阶段调用 `commit_admit` 结合批内前序写入的 `staged_head` 原子落位。
- **幂等与句柄**：同会话重复 `RequestId` 返回既有 `Submission` 且不二次入队；跨类型复用同 `RequestId` 拒绝。`wait_submission` 采用先订阅 `observe_commits()` 后读取状态的方式消除丢失唤醒，非只读暂停态自动触发调度驱动。`abort_submission` 对 `Queued` 原子撤回，已落位返 `AlreadyPlaced`，终态返 `Settled`。
- **繁忙定义与排队**：会话是否繁忙唯一由会话文档 `sys.live`（`Latest + Initial`）中 `run` 状态决定（含等待 `after_run` 期间）。`WhenBusy::Reject` 报 `ConversationBusy`；`WhenIdle::Reject` 在空闲（含收件箱 `sys.inbox` 非空时）报 `ConversationIdle`。
- **纯展示写快路径与空闲非空队列**：无 `model`/`head`/`edits` 的纯展示 `Write`，只要队列前方无未落位 `reset`，无论忙闲直接落盘结案；前方有 `reset` 则排在其后。空闲但 `sys.inbox` 非空时，新 `Input`、非纯展示 `Write` 与 `Continue` 均排在已有排队项之后，并在同提交执行 `Final` 边界（`Continue` 承接 `run_failure.first`）。

所有 `sys.inbox`（`Latest + Initial`）与 `sys.live` 变更在同一 `WriteTx` 内基于最新候选态原子执行：

| 边界 | 选中排队项 | 排序与升级规则 |
| --- | --- | --- |
| 空闲准入 | 队列空直接落位；非空走 `Final` | 立即启动新 `sys.generation` 运行 |
| `PostTools`（工具回合间） | 全部 `Write` + `Steer`（留住 `FollowUp`） | 先 `Write` 后 `User`；若含 `head = SelfEntry` 的 `sys.reset`，立刻升级为 `Final` 并将当前输入结为 `Unanswered(Reset)` |
| `Final`（运行结束或 `Continue`） | 全部 `Write` + `Steer` + `FollowUp`（按 `OneAtATime` 或 `All`） | 任意 `Write` 若 `head < active_range_start`，在事务内判 `stale` 安全拒绝 |

`abort_conversation` 接收强类型 `AbortScope`（`ForegroundOnly` / `IncludeBackground`），在单次提交内撤回普通排队输入（含级联触达的所有 `task-owned` 子会话 `sys.inbox`，保留 `Write` 与 `on_abort = Keep`）、标记活任务并返回按 `(conversation_id, submission_id)` 排序的撤回列表；`wait_for_idle` 等待会话与受控子树彻底空闲。失败运行（含 `turn_limit`）按 `after_failed_run` 处置队列：`Keep` 保留、`Continue` 立即 `Final` 启继任、`Withdraw` 将输入结为 `Unanswered(RunFailed)` 并保留 `Write`。提交携带 `notify(task_id, key)` 时，在结算同一事务内原子投递 `SubmissionSettled` 信号。

---

## 4. LLM 上下文五步确定性派生与前缀缓存稳定

### 4.1 五步确定性派生

可见条目在存储边界即强类型化为 `pcode-contracts-core` / `pcode-model` 四块多模态 `ModelMessage`（`EntryRecord.model: Option<Vec<ModelMessage>>`、`DerivedContext.messages: Vec<ModelMessage>`，非标扩展与 UI 数据统一存放于 `EntryRecord.data`），再纯函数式投影为模型请求消息，严格按五步执行：

1. **逻辑头截断**：找到可见序列中最后一个带 `head` 的条目 `H`，仅保留 `H` 及其 `H.head..` 活跃区间，忽略区间内旧 `head`。
2. **追加式覆写**：按录入顺序叠加 `ContextEdit`（`Omit` / `Replace`），同一目标以最后一条为准。
3. **基线系统消息提升**：主系统提示必须位于消息首位，否则工具变更会重写整段前缀并击穿缓存。
   - 无活跃 `head` 时：首条 `sys.system` 仅在其之前不存在任何携带 system 消息的条目时提升首位；前序 system 消息即使来自 `Replace` 或后来被 `Omit` 也阻断提升。若首个 system 消息来自自定义条目且前方仅有 `user` 消息，同样提升首位并保持多消息贡献成组。
   - 有活跃 `head` 时：活跃区间后首个未编辑 `sys.system` 作为新基线提升首位；会话中途的其余 system 消息保留原位。
4. **助手消息过滤**：通过 `AssistantMessage::is_excluded_from_context()` 统一丢弃缺少 `model` 标识，或 `stop_reason` 为 `Aborted`、`Error`、`Deferred` 的助手消息。
5. **工具结果对齐**：紧跟带 `tool_calls` 助手消息的相邻 `sys.tool-result` 按调用顺序重排；缺失结果合成为 `is_error` 占位；孤立结果丢弃；连续两轮工具调用助手消息各自的结果严格隔离。

### 4.2 扩展注册、配置合并继承与前缀缓存

- **原地重载与强制扩展**：`ExtensionRegistry::register()` 原子校验单扩展内工具与段落键唯一、全局任务名唯一且不占用 `sys.`；通过后原地替换并保持安装顺序、注销旧版已移除的任务处理器并唤醒挂起门禁；卸载重装追加末尾。扩展可在 `ExtensionMetadata` 声明 `mandatory: true`，强制扩展不受 `SelectionFilter` 裁剪（即使指定 `Exact([])` 仍保留激活）。
- **`SelectionFilter` 与 `AgentPatch` 全链路单调衰减继承**：`AgentState` 的 `extensions`、`tools` 与 `model_tools` 使用 `SelectionFilter`（`Exact(Vec<String>) | Patch { add, remove }`）。代理配置持久化于会话文档 `sys.agent`（`Rewindable + AsOf`）。单调权限衰减经 `attenuate_agent_state` 与 `attenuate_selection_filter` 在全链路强制生效：
  - **`create_conversation` / `fork_conversation` / `configure_agent`（及 `set_agent_state`）**：新建受控子会话先继承 `owner` 会话上限；分叉会话同时取 `owner` 与源会话 `parent` 上限交集；所有配置写入前通过 `prefetch_agent_ceiling_in_read_tx` 预取冷缓存 `DOC_AGENT` 祖先链，禁止经 `FieldPatch::Clear` 或 `(Patch, Patch)` 的 `add` 越界放大权限（`remove` 取并集、`add` 取交集并剔除 `remove`）。
  - **`ToolControl::add_tools` 与 `PatchAgent` 自衰减**：工具回合内的 `add_tools` 不得放宽 `tools` 过滤或解锁未被祖先上限允许的延迟工具（`ceiling_unlocks_deferred`）；`ExtensionCommitBatch` 中的 `PatchAgent` 对自身会话强制取先前自身状态与祖先上限交集（自衰减），对非根调用方操作其他会话执行跨会话谱系归属校验（`is_conversation_authorized_for`）并叠加调用方自身上限。
  - **执行期兜底钳制**：工具调度解析期经 `ToolExtensionPort::resolve_agent_with_ceiling` 按活跃祖先上限再次钳制生效配置，确保运行态永不越权。无 owner 顶层会话基于默认值应用补丁。
- **有序段落、保序工具列表与 `ModelToolDeclaration` 前缀缓存隔离**：`SystemMessage.sections` 采用有序 `Vec<(String, Option<String>)>`，严格按扩展注册序渲染，后装同名键原地覆写，`instructions` 恒在末尾。模型可见工具严格按扩展非延迟声明序排列，通过 `AddTools` 解锁的延迟工具按 `AgentState.added_tools` 顺序追加在末尾，严禁按字典序重排破坏前缀缓存。工具声明经 `ToolDescriptor::to_model_declaration()` 剥离应用元数据，仅保留 `name`、`description` 与 `parameters_schema`。只要段落文本与模型工具声明无实质变化，**绝不追加新 `sys.system`**。`Prepare` 阶段先计算待写 `PromptDiff` 再评估压缩阈值；生成的 `sys.system` 条目将 `SystemMessage.content` 置空且不在 `EntryDraft.data` 中重复保存第二份 `PromptDiff`。若活跃上下文存在 `head` 且其后尚无 `sys.system`，`Prepare` 写入完整基线并对活跃区间内更早的旧 `sys.system` 追加 `ContextEdit::Omit`。
- **增量上下文窗口缓存（`ContextWindowCache` / `ContextCache`）**：`ContextWindowCache` 按会话缓存活跃头起点、已定型不可变消息前缀与增量尾窗口，对外返回不可变 `Arc` 共享视图，并在 `DerivedContext` 中以 $O(1)$ 增量维护 `estimated_tokens`；上层 `ContextCache` 将热会话缓存限制为 64 个有界 LRU（`MAX_CACHED_CONVERSATIONS = 64`），观测流滞后时标记 `stale` 按需增量重验，避免全表扫描与内存无限增长；冷启动时通过 `idx_entries_active_heads` 部分索引直接定位活跃起点。
- **模型路由与原生载荷改写**：`Harness` 通过线程安全 `ModelRouter` 按 `ModelRef.provider` 动态分发并支持运行时热注册；`before_provider_request` 经 `ModelCallOptions::on_payload` 作用于厂商原生线级请求载荷（含重试重建载荷时重跑）；`ModelInfo.context_window` 支撑窗口自适应的后台与阻塞压缩阈值。
- **提供商亲和**：每个新会话与分叉会话在 `sys.provider`（`Latest + Initial`）中生成确定性可追踪的 `session_id`，供生成与压缩请求维持上游缓存亲和性。

---

## 5. 生命周期钩子与九类故障报告

| 钩子 | 切点与容错语义 |
| --- | --- |
| `on_conversation_created` | 新建或分叉会话的同一笔原子事务内按扩展注册序纯同步收集并合并 `ExtensionCommitBatch`，自动重映射各扩展 `LocalConvRef` |
| `before_request` / `before_provider_request` | 每次请求尝试前按扩展序链式改写强类型 `Vec<ModelMessage>` 或厂商原生请求载荷，仅作用于当次尝试 |
| `after_response` | 分类前向全部已选扩展只读观测强类型 `AssistantMessage`，单扩展报错上报并继续 |
| `on_yield` | 答复落位但输入仍 open（含触达 `max_turns`）时执行，首个非空决策生效；普通报错上报并跳过 |
| `before_tool` | 意图落盘前传入含 `parent: Option<ParentCallRef>` 的 `ToolHookCall`，按 `HookPhase`（`Transform -> Policy -> Observe`）稳定排序执行。`Transform` 阶段改写的参数必须立即通过 `prepare_arguments` 与预编译 `validate_arguments` JSON Schema 二次校验，校验失败则上报 `extension_error` 并转 `Block`；离开 `Transform` 后参数冻结，`Policy`/`Observe` 试图改写参数将上报 `extension_error` 并直接 `Block`；首个 `Block`/`Sleep` 终止链，抛错转 `Block`。`BeforeToolDecision::Sleep` 可携带 `batch` 与门禁休眠同事务原子落盘；检查点持久化 `(resume_hook_extension, resume_hook_phase, resume_hook_idx, resume_registry_gen)`（其中 `resume_hook_idx` 为 `(extension, phase)` 内的顺序序号），唤醒时将 `WakeReason` 严格隔离给原休眠钩子本身；若休眠期间扩展热重载导致 `resume_registry_gen` 变化，门禁从索引 `0` 重跑全链（`Transform -> Policy -> Observe`），确保新注册拦截器永不被跳过 |
| `after_tool` | 工具任务亲自写入的每个结果（含错误、`interrupted`、`invalid_park`、`aborted`，除超 `restart_limit` 最后一次）必经此链，完整透传 `parent`、`structured_output` 与 `diagnostics` |
| `after_tools` / `after_run` | 收集所有扩展请求的非 `sys.*` 子任务并校验已安装；`after_run` 接收 `RunSummary { reason, first, answer, last }`（含 `Terminate` 回合） |
| `on_run_end` | 运行结束提交发布后经统一收尾附注异步触发（覆盖 `Answered`、`Unanswered` 及调度器 `Faulted`/`Orphaned` 终态），接收 `RunEnd` 与只读 `RunEndContext`，错误路由至 `Reporter::emit_extension_error`，关闭时配合 `CancelToken` 排空或取消 |
| `before_compact` | 选定压缩切点后、摘要模型调用前运行，传入 `entries` 与 `messages`，首个决策（`Decline` 或 `Summary`）生效 |

统一故障出口通过 `HarnessHostOptions::on_report` 与 `Harness::report()` 暴露，并经 `ReporterDurableEventSink` 桥接 `DurableEventSink`（覆盖 `migration_failed`、`task_outdated` 与 `storage_failed`）完整透传至扩展适配层，归类**内核与宿主核心故障**（`storage_failed`、`task_faulted`、`task_interrupted`、`migration_failed`、`task_outdated`、`host_error`）与**扩展及监听器错误**（`task_error`、`extension_error`、`listener_error`），归因 `conversation_id`、`task_id` 与 `extension`。

---

## 6. 三内置自动化工作流

### 6.1 `sys.generation`

```mermaid
stateDiagram-v2
    [*] --> Prepare
    Prepare --> BlockingCompact: "超阻塞阈值且有切点"
    BlockingCompact --> Prepare: "摘要落位，失败则 model_error"
    Prepare --> Request: "上下文合法且完成 sys.system 差量"
    Request --> Retry: "可重试错误，指数退避 Sleep"
    Retry --> Prepare: "到期重算提示与配置"
    Request --> BlockingCompact: "上下文溢出且 compacted=false"
    Request --> Poll: "供应商返回 deferred handle"
    Poll --> Request: "轮询返回终态响应"
    Request --> Tools: "含 tool_calls 且未达 max_turns"
    Tools --> AfterTools: "轮次完成"
    AfterTools --> Prepare: "PostTools 落位后继续"
    AfterTools --> Finish: "全员或 after_tools Terminate"
    Request --> Yield: "无 tool_calls，或触达 max_turns"
    Yield --> Prepare: "on_yield 延续并重置 max_turns 预算"
    Yield --> Finish: "输入结为 Done，保持 live.run 繁忙"
    Finish --> Drain: "等待 after_run 任务排空"
    Drain --> [*]: "Final 边界启继任或清空 live.run"
```

- **结构化块增量流式与增量合并**：模型以携带显式 `content_index` 与 `TextEnd`/`ThinkingEnd`/`ToolCallEnd` 终结事件的 `ModelStreamEvent` 发射流式块，直接丢弃无前置 `ToolCallStart` 的孤立 `ToolCallDelta` 并正确拼接分块 `ThinkingSignature`；工具参数增量通过 `StreamingJsonParser` 直接产出目标路径 `Vec<Op>`（`Op::AppendString` / `Op::Set`），配合 `Deferred` 提交窗口内的流式增量合并（coalescing）降低写入放大，彻底将 `diff_revisions` 移出流式热路径，复杂度由 $O(L^2)$ 降至 $O(L)$。中止或异常终态时，所有清除 `live.run` 的路径（含调度器 `Faulted`/`Orphaned` 兜底清理）统一经单点收尾函数转存部分流、执行 `after_failed_run` 策略并在发布后派发只读 `on_run_end`。
- **前置检查、压缩与延迟轮询**：解析不到模型报 `no_model`；活跃上下文不以 `user` 或 `tool_result` 结尾失败 `nothing_to_answer`。基于 `ModelInfo.context_window` 触发后台压缩（不阻塞请求）或阻塞压缩（溢出压缩最多一次，`compacted` 跨重启保留）。供应商返回 deferred handle 时进入 `Poll` 休眠轮询，中止时调用 `cancel_deferred`。
- **`max_turns` 预算与失败原因**：仅计工具轮次；触达上限仍跑 `on_yield`；`Terminate`/`Handoff` 走 `Finish -> after_run -> Drain -> on_run_end` 按 `Done` 结算。`sys.live.run_failure` 精确覆盖 10 种规范枚举（`model_error`、`no_model`、`aborted`、`reset`、`faulted`、`orphaned`、`interrupted`、`restart_limit`、`nothing_to_answer`、`turn_limit`），仅在后续独立新运行启动时清除。

### 6.2 `sys.tool`

```mermaid
stateDiagram-v2
    [*] --> Call
    Call --> Call: "before_tool 返回 Sleep，按断点续跑或重载重跑全链"
    Call --> Terminal: "arguments_error / 参数校验失败 / 门禁 Block / unoffered"
    Call --> Execute: "门禁通过，原子落盘 Execute 意图并锁定 ReplayPolicy"
    Execute --> Parked: "工具返回 ToolPark"
    Parked --> Execute: "唤醒后携带 wake 与 checkpoint 重入"
    Execute --> Terminal: "输出截断 + after_tool + 写 sys.tool-result"
    Parked --> Terminal: "abort 触发 cancel 钩子并写 aborted"
```

- **双 `Safe` 重放守卫**：缺省 `ReplayPolicy::Unsafe`。`Call` 期崩溃安全重跑；进入 `Execute` 后崩溃，仅当落盘意图与当前定义双 `Safe` 时才重跑，否则写 `interrupted` 并以 `Failed` 结束（级联中止子工作）。
- **预处理、两道 Schema 校验与输出窗口**：`Call` 期检查 `ToolCallBlock.arguments_error` 并执行 `ToolHandler::prepare_arguments`；工具注册期即基于 `jsonschema`（`default-features = false`，禁用 HTTP/File 引用解析）预编译并持有 `Arc<jsonschema::Validator>`，在 `before_tool` 前后各执行一次结构化校验并映射为 `ToolArgumentError`。默认输出限 `50 KiB` / `2,000 行`（支持每工具 `output_limits` 覆盖与 `retain: Head | Tail`），向流式工具暴露 `OutputWindow` 与 `OutputSkip` 并在 `ToolSlot` 同步更新 `details` 与 `diagnostics`。
- **嵌套工具调用与 `pending` 命名空间**：异步与内联嵌套 `execute_tool` 均走完整 `sys.tool` 管线（`Call -> Gate -> Execute`，ID `<call_id>/<key>`），不写入会话转录，结果按 `key` 原子持久化在 `sys.tool.nested-call` 文档族（含完整 `error_text` 错误载荷）。目标命名空间处于 `pending` 连接态时按 `ExtensionNamespace.wait_timeout_ms`（缺省 60 秒）截止时间休眠，并订阅内置 `sys.namespace-ready` 信号在命名空间就绪时提前唤醒。`subject` 摘要限 `<= 1,024` 字符，非法或抛错时丢弃。
- **在途句柄固定、即时取消与 RAII 清理**：`ToolTaskHandler` 在执行期通过 `resolve_agent_with_ceiling` 钳制权限，并以 RAII 守卫 `ToolPinGuard` 固定在途 `ResolvedTool` 句柄——仅在工具停泊（`Parked`）时调用 `retain()` 保留固定句柄，热重载替换或移除已停泊工具后触发 `abort` 时优先调用原固定句柄的 `cancel()` 钩子，其余路径退出或异常展开时由 `Drop` 确定性回收；工具执行返回错误若伴随 `runtime.is_cancelled()`，立即按 `SessionError::InvocationEnded` 中止而非写普通工具错误。
- **每工具串行覆盖与 `unoffered`**：全局配置或本轮任一已提供工具在 `ToolDescriptor::execution_mode` 声明 `Sequential` 时，整轮切换串行执行。未提供工具标 `unoffered` 直结 `tool_unavailable`；串行中途被中止时，由 `sys.generation` 的 `abort` handler 为尚未启动的调用补写 `aborted`（`unoffered` 写 `tool_unavailable`）。

### 6.3 `sys.compaction`

压缩严格遵守非破坏原则：摘要旧前缀并追加携带 `head = first_kept` 的 `sys.compaction` 条目逻辑截断活跃区间。

- **安全切点与策略解析**：倒序累加 Token 至 `keep_recent_tokens`；合法切点仅限 `user`/`assistant`，绝不切开 `assistant` 与其相邻 `tool_result`。策略按「会话 `model_overrides` -> 全局 `model_overrides` -> 会话自身 -> 全局默认」解析。
- **`O(1)` 检查点与单事务防 TOCTOU 落位**：`Select` 阶段将解析后的模型引用与 `thinking_level` 固化至 `Summarize` 检查点，仅存 `(tail, first_kept, model, thinking_level)`，每次从不可变 `at = tail` 重构文本并以 `cache_retention = None` 请求，摘要文本以 `<summary>...</summary>` 标签封装以区分普通用户消息。阻塞压缩在单次 `WriteTx` 内校验 `first_kept >= active_range_start`；后台压缩经幂等 `RequestId = "compaction:<task_id>"` 准入。仅在摘要真实成功落位时清除 `sys.live.compaction_failure`。

---

## 7. 增量只读视图、用量汇总与内置重启策略

### 7.1 增量视图与用量查询

- **`ConversationView` 无锁快照与 SQL 游标下推**：初始化直接读取 `PublishedSnapshot`（含 `DeferredOverlay`）并按分叉祖先链分段经只读 WAL 通道调用 `scan_entries` 下推 SQL `WHERE`/`ORDER BY`/`LIMIT`，不占用写提交线且不全量扫描转录。
- **共享增量 reactive mount（`watch_conversation_view` / `ConversationViewWatch`）**：先订阅 `observe_commits()` 并挂接 `sys.live` 文档的 `DocumentWatch` 再从无锁只读通道捕获基线，将 `sys.live` 的 `Deferred` 实时流帧与持久提交观察流合并，增量维护 `{ conversation, entries, before, docs }`；追加超过 `window.max` 时裁切至 `window.min` 并推进 `before`；窗口参数经 `ValidatedWindow` 强制校验 `min >= 1 && max >= min`。
- **会话与跨会话用量**：`usage(conversation_id)` 读取会话 `sys.usage` 文档（含 `models`、`tools` 与完整 `ModelUsage` 分项）；`session_usage()` 跨全会话聚合 `UsageState` 用量账本。
- **`TaskGraph`、`inspect()` 与 `root()`**：只读投影活任务、owned conversations、`Blocked` 原因与 `Wake`；`root()` 幂等获取或创建 `ROOT_CONVERSATION_ID`。

### 7.2 内置 `restart_limit` 委托与崩溃恢复

`Harness` 通过 `SchedulerOptions::limits_restarts` 注入 `scheduler_limits_restarts`，将三个内置工作流的重启上限判定委托给自身处理器自管理，其余扩展任务仍由调度器统一结 `Faulted(restart_limit)`：

| 任务类型 | 触达 `restart_limit` 行为 |
| --- | --- |
| `sys.generation` | 已进入 `Yield`/`Finish`/`Drain` 保留已落盘答案正常结案；未答复转部分流为 `Aborted` 并报 `restart_limit` |
| `sys.tool` | 由 `ToolTaskHandler` 自写 `restart_limit` 错误结果（不走 `after_tool`） |
| `sys.compaction` | 失败收尾并写入 `sys.live.compaction_failure` |
| 扩展自定义任务 | 由 `TaskScheduler` 直接结为 `Faulted(restart_limit)` |

- **`abandon_on_restart` 豁免**：`is_tool_abandon_exempt` 豁免 owner 为处于 `Call` 或 `Parked` 阶段 `sys.tool` 的子任务。
- **关键提交间崩溃恢复**：`sys.system` 写完未推进 `Request` 时不追加重复条目；带 `tool_calls` 的 `sys.assistant` 写完与建齐工具任务之间崩溃时幂等补建；`Execute` 意图后双 `Safe` 重跑、任一 `Unsafe` 写 `interrupted`；`ExtensionCommitBatch` 单事务故障注入重跑零重复。

---

## 8. 关键设计权衡

- **为什么将模型协议正交拆出为 `contracts/model`**：供应商传输、鉴权、线级请求体与多模态消息演化频率独立于扩展工具编排；独立协议包配合 `ModelRouter` 与 `on_payload` 让外部模型提供方与扩展层围绕同一强类型契约协作且零相互耦合。
- **为什么 `sys.tool` 必须显式落盘 `Execute` 意图阶段**：把门禁等待期与工具体执行期切开为两次持久提交，才能在崩溃重启后精确分辨“未发生副作用可重跑”与“已进入副作用域禁止重放 `Unsafe` 工具”。
- **为什么 `ConversationView` 采用 SQL 游标下推加 `observe_commits()` 增量订阅**：初始化时间复杂度仅与窗口上限及分叉链段数有关，运行期每条提交按增量折叠更新，彻底消除随会话长度增长的全量扫描开销。
