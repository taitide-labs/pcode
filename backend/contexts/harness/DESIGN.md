# `Harness` 持久代理编排设计

## 1. 背景与问题

长周期编码代理在持久提交线与任务调度之上，仍面临四类业务编排难题：

1. **输入并发与落位撕裂**：代理推理期间持续涌入用户插话（Steer）、追问（FollowUp）、纯展示写与会话重置，必须在确定的原子边界决定排队、插队、升级与撤回。
2. **上下文膨胀与缓存击穿**：长对话终会触顶，物理删改历史破坏回溯，而中途无谓重写系统提示或工具声明会击穿上游 KV-Cache。
3. **非幂等副作用重放**：工具审批门禁挂起与真实工具执行跨越进程崩溃边界，需要显式隔离无副作用阶段与副作用域。
4. **内核与具体工具耦合**：编码工具、审批策略、子代理与外部服务聚合必须外置演进，不能写死在编排内核里。

`Harness`（位于 `backend/contexts/harness`）构建在 [Durable 平台引擎](../../platform/durable/DESIGN.md) 之上，收口代理收件箱编排、上下文派生、扩展流水线、三内置自动化工作流与增量只读视图（统一语言与不变量清单见 [context.yaml](./context.yaml)，增量协议见 [pcode-delta 设计](../../../contracts/delta/DESIGN.md)，扩展纯协议边界见 [pcode-extension 设计](../../../contracts/extension/DESIGN.md)）。

## 2. 架构边界与切片组织

```mermaid
flowchart TB
    Contracts["contracts/harness + backend/transports (In-Proc / IPC / RPC / HTTP)"]
    Features["harness/features: commands / queries / streams / automations"]
    Domain["harness/domain: 零 I/O、零异步运行时纯领域内核"]
    Adapters["harness/adapters: 模型供应商 / 扩展注册表与 ACL / 持久化与装配"]
    Durable["backend/platform/durable: 单写提交线 + 六态任务调度引擎"]

    Contracts --> Features
    Features --> Domain
    Adapters --> Features
    Adapters --> Durable
```

- **保留命名空间**：所有内置条目、文档、任务与信号键统一保留 `sys.` 前缀，外部扩展不得占用。
- **纯领域隔离**：`harness/domain` 仅依赖纯契约与 `durable/core` 纯记录模型，严禁引入 `tokio`、`Session` 或外部 I/O（见 [ADR-0004](../../../docs/adr/0004-extract-durable-platform-engine.md)）。
- **固定切片目录约定与传输解耦**：简单切片采用单文件，复杂目录切片固定使用 `types.rs`、`workflow.rs`、`handler.rs`（子阶段下沉至 `handler/<phase>.rs`）；后续接入南北向传输协议时在各切片补建协议无关 `endpoint.rs`。
- **窄出站端口与外置扩展**：切片在各自 `types.rs` 定义消费方最小 Outbound Port Trait；外部模型供应商与 `contracts/extension`（[ADR-0003](../../../docs/adr/0003-versioned-extension-contract.md)）的扩展注册表、`HookContext` ACL 统一收敛在 `harness/adapters/src/upstreams/`。

---

## 3. 提交准入、收件箱与三个原子落位边界

所有外部输入统一建模为 `Input`（支持文本、多模态内容块与自定义条目，默认落为 `sys.user`）、`Write`（追加条目、`head` 或 `edits`）与 `Continue`（空闲续跑）：

- **幂等与句柄**：同会话重复 `RequestId` 返回既有 `Submission` 且不二次入队；跨类型复用同 `RequestId` 拒绝。`SubmissionHandle` 支持 `wait()`（终态仅 `Done` 与 `Unanswered(reason)`，撤回项为 `Unanswered(Aborted)`）与 `abort()`（`Queued` 原子撤回，已落位返 `AlreadyPlaced`，终态返 `Settled`）。事务内 `admit()` 须在 `ReadTx` 阶段调用。
- **繁忙定义与排队**：会话是否繁忙唯一由会话文档 `sys.live`（`Latest + Initial`）中 `run` 状态决定（含等待 `after_run` 期间）。`WhenBusy::Reject` 报 `ConversationBusy`；`WhenIdle::Reject` 在空闲（含收件箱 `sys.inbox` 非空时）报 `ConversationIdle`。
- **纯展示写快路径与空闲非空队列**：无 `model`/`head`/`edits` 的纯展示 `Write`，只要队列前方无未落位 `reset`，无论忙闲直接落盘结案；前方有 `reset` 则排在其后。空闲但 `sys.inbox` 非空时，新 `Input`、非纯展示 `Write` 与 `Continue` 均排在已有排队项之后，并在同提交执行 `Final` 边界（`Continue` 承接 `run_failure.first`）。

所有 `sys.inbox`（`Latest + Initial`）与 `sys.live` 变更在同一 `WriteTx` 内基于最新候选态原子执行：

| 边界 | 选中排队项 | 排序与升级规则 |
| --- | --- | --- |
| 空闲准入 | 队列空直接落位；非空走 `Final` | 立即启动新 `sys.generation` 运行 |
| `PostTools`（工具回合间） | 全部 `Write` + `Steer`（留住 `FollowUp`） | 先 `Write` 后 `User`；若含 `head = SelfEntry` 的 `sys.reset`，立刻升级为 `Final` 并将当前输入结为 `Unanswered(Reset)` |
| `Final`（运行结束或 `Continue`） | 全部 `Write` + `Steer` + `FollowUp`（按 `OneAtATime` 或 `All`） | 任意 `Write` 若 `head < active_range_start`，在事务内判 `stale` 安全拒绝 |

`abort_conversation()` 在单次提交内撤回普通排队输入（保留 `Write` 与 `on_abort = Keep`）、标记活任务并返回按 `(conversation_id, submission_id)` 排序的撤回列表。失败运行（含 `turn_limit`）按 `after_failed_run` 处置队列：`Keep` 保留、`Continue` 立即 `Final` 启继任、`Withdraw` 将输入结为 `Unanswered(RunFailed)` 并保留 `Write`。提交携带 `notify(task_id, key)` 时，在结算同一事务内原子投递 `SubmissionSettled` 信号。

---

## 4. LLM 上下文五步确定性派生与前缀缓存稳定

### 4.1 五步确定性派生

将可见条目序列先解析为强类型消息模型，再纯函数式投影为模型请求消息，严格按五步执行：

1. **逻辑头截断**：找到可见序列中最后一个带 `head` 的条目 `H`，仅保留 `H` 及其 `H.head..` 活跃区间，忽略区间内旧 `head`。
2. **追加式覆写**：按录入顺序叠加 `ContextEdit`（`Omit` / `Replace`），同一目标以最后一条为准。
3. **基线系统消息提升**：上游协议要求主系统提示位于消息首位，否则后续工具变更会重写整段前缀并击穿缓存。
   - 无活跃 `head` 时：首条 `sys.system` 仅在其之前不存在任何携带 system 消息的条目时提升首位——哪怕前序 system 消息来自 `Replace` 或后来被 `Omit`，也同样阻断提升，防止语义漂移。若首个 system 消息来自自定义条目且前方仅有 `user` 消息，同样提升首位并保持多消息贡献成组。
   - 有活跃 `head` 时：活跃区间后首个未编辑 `sys.system` 作为新基线提升首位；会话中途的其余 system 消息保留原位。
4. **助手消息过滤**：丢弃缺少 `model` 标识，或 `stop_reason` 为 `aborted`、`error`、`deferred` 的助手消息。
5. **工具结果对齐**：紧跟带 `tool_calls` 助手消息的相邻 `sys.tool-result` 按调用顺序重排；缺失结果合成为 `is_error` 占位；孤立结果丢弃；连续两轮工具调用助手消息各自的结果严格隔离。

### 4.2 扩展注册、配置继承与前缀缓存

- **原地重载**：`ExtensionRegistry::register()` 原子校验单扩展内工具/段落键唯一、全局任务名唯一且不占用 `sys.`；通过后原地替换保持安装相对顺序、自动注销旧版已移除的任务处理器并通知调度器唤醒挂起门禁；卸载重装追加末尾。
- **一次性 `sys.agent` 复制**：代理配置持久化于会话文档 `sys.agent`（`Rewindable + AsOf`）。分叉会话通过 `AsOf` 原子复制父配置；新建 `task-owned` 子会话一次性复制 owner 任务所在会话存储的 `sys.agent`（后续变更不传播；`{ add, remove }` 基于宿主默认选集计算，工具创建子会话需基于父选集调整时应写入解析后的显式数组）；无 owner 顶层会话初始化为 `{}`。
- **工具过滤与前缀缓存**：按 `callers` 解析出 `agent.tools` 与 `agent.callable`，`deferred` 工具留在 `agent.deferred` 等待 `model_tools` 或 `ToolControl::AddTools` 激活。系统提示段落按扩展序渲染，后装同名键原地覆写，`instructions` 恒在末尾。只要段落文本与剥离应用元数据后的模型工具声明无实质变化（仅顺序变化不算），**绝不追加新 `sys.system`**。若活跃上下文存在 `head` 且其后尚无 `sys.system`，`Prepare` 写入完整基线并 `ContextEdit::Omit` 活跃区间内更早的旧 `sys.system`。
- **提供商关联**：每个新会话与分叉会话在 `sys.provider`（`Latest + Initial`）中生成独立 UUIDv7 `session_id`，供生成与压缩请求维持上游缓存亲和性。

---

## 5. 生命周期钩子与九类故障报告

| 钩子 | 切点与容错语义 |
| --- | --- |
| `before_request` / `before_provider_request` | 每次请求尝试前按扩展序链式改写消息数组或供应商请求体，仅作用于当次尝试 |
| `after_response` | 分类前向全部已选扩展只读观测终态助手消息，单扩展报错上报并继续 |
| `on_yield` | 答复落位但输入仍 open 时执行，首个非空决策（延续运行或派生子任务）生效；普通报错上报并跳过 |
| `before_tool` | 意图落盘前链式改写参数，首个 `Block`/`Sleep` 终止链，抛错转 `Block`；**唤醒或注册表重载后必须从头重跑全链** |
| `after_tool` | 工具任务亲自写入的每个结果（含错误、`interrupted`、`invalid_park`、`aborted`，除超 `restart_limit` 最后一次）必经此链 |
| `after_tools` / `after_run` | 收集所有扩展请求的非 `sys.*` 子任务并校验已安装；`after_run` 接收 `RunSummary { reason, first, answer, last }`（含 `Terminate` 回合） |
| `on_run_end` | 运行结束提交发布后触发一次的纯观测回调，永不 `await`，进程内恰好一次、崩溃不重发 |
| `before_compact` | 选定压缩切点后、摘要模型调用前运行，首个决策（`Decline` 或直接提供 `Summary`）生效 |

统一故障出口通过 `HarnessHostOptions::on_report` 与 `Harness::report()` 暴露，归类**内核与宿主核心故障**（`storage_failed`、`task_faulted`、`task_interrupted`、`migration_failed`、`task_outdated`、`host_error`）与**扩展及监听器错误**（`task_error`、`extension_error`、`listener_error`），归因 `conversation_id`、`task_id` 与 `extension`。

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

- **前置检查与流式**：解析不到模型报 `no_model`；活跃上下文（忽略 system）不以 `user` 或 `tool_result` 结尾直接失败 `nothing_to_answer`。超后台阈值派生后台压缩不阻塞请求；溢出压缩最多触发一次（`compacted` 跨重启保留）。流式部分消息以 `Deferred` 增量追加至 `sys.live.generation.message`，终态响应落为 `sys.assistant` 并累加用量文档 `sys.usage`（`Latest + Initial`，分叉归零防重复计费）。
- **延迟轮询**：供应商返回 deferred handle 时进入 `Poll` 休眠轮询；中止时由 `abort` handler 调用 `cancel_deferred` 清理远端作业。
- **`max_turns` 预算**：仅计工具轮次（在第 `max_turns` 轮直接文本答复仍结 `Done`）；触达上限仍跑 `on_yield`（延续重置预算）；`Continue` 获全新预算；`Terminate`/`Handoff` 按 `Done` 结算；运行时修改于回合末生效（`None` 移除上限，须 `>= 1`）；跨重启保留已计轮次；被 fork 与子会话继承且可覆写。
- **失败原因**：`sys.live.run_failure` 精确覆盖 10 种规范枚举（`model_error`、`no_model`、`aborted`、`reset`、`faulted`、`orphaned`、`interrupted`、`restart_limit`、`nothing_to_answer`、`turn_limit`），仅在后续独立新运行启动时清除（同提交拉起的继任运行保留）。

### 6.2 `sys.tool`

为在崩溃重启后精确区分门禁等待期（无外部副作用，可重跑）与工具体执行期（可能已改写外部世界，禁止静默重跑），`sys.tool` 采用严格三阶段状态机：

```mermaid
stateDiagram-v2
    [*] --> Call
    Call --> Call: "before_tool 返回 Sleep，唤醒或重载重跑全链"
    Call --> Terminal: "参数校验失败 / 门禁 Block / unoffered"
    Call --> Execute: "门禁通过，原子落盘 Execute 意图并锁定 ReplayPolicy"
    Execute --> Parked: "工具返回 ToolPark"
    Parked --> Execute: "唤醒后携带 wake 与 checkpoint 重入"
    Execute --> Terminal: "输出截断 + after_tool + 写 sys.tool-result"
    Parked --> Terminal: "abort 触发 cancel 钩子并写 aborted"
```

- **双 `Safe` 重放守卫**：缺省 `ReplayPolicy::Unsafe`。`Call` 期崩溃安全重跑；进入 `Execute` 后崩溃，仅当落盘意图与当前定义双方均为 `Safe` 时才允许重跑，否则直接写 `interrupted` 并以 `Failed` 结束（级联中止其拥有的子工作）。
- **两道校验与输出限流**：`before_tool` 前后各执行一次参数规范化与 JSON Schema 校验；失败则经 `after_tool` 写错，不进 `Execute`。输出默认限 `50 KiB` / `2,000 行`（`retain: Head | Tail`），支持 `structured_output_schema` 与 `diagnostics`（随 `sys.tool-result` 落盘）；`duration_ms` 自 `task.started_at` 计算至结算时刻。
- **嵌套工具调用**：聚合工具与 Code Mode 通过 `execute_tool` 将被调工具作为调用方拥有的嵌套 `sys.tool` 运行（ID `<call_id>/<key>`），不写入会话转录，结果按 `key` 原子持久化在任务文档族 `sys.tool.nested-call`（重跑同 `key` 幂等复用，同名异参报错，任务终结自动退役）。`Unsafe` 调用方的嵌套任务继承 `abandon_on_restart`。当目标命名空间标记 `pending`（外部服务连接中）时，按 `Memo` 固定的 60 秒截止时间休眠等待就绪。`subject` 摘要限 `<= 1,024` 字符，非法或抛错时丢弃并记 `subject_dropped`。
- **串行模式与 `unoffered`**：配置或本轮任一已提供被调工具声明 `Sequential` 时整轮串行。未提供工具标 `unoffered`，跳过解析与门禁直结 `tool_unavailable`；串行中途被中止时，由 `sys.generation` 的 `abort` handler 为尚未启动的调用补写 `aborted`（`unoffered` 写 `tool_unavailable`，不走 `after_tool`）。
- **`cancel` 钩子**：在 `Parked` 状态被中止、唤醒重入后被中断，或 `ToolPark` 提交因并发中止被拒时触发。

### 6.3 `sys.compaction`

压缩严格遵守非破坏原则：绝不物理删改既有条目，而是摘要旧前缀并追加携带 `head = first_kept` 的 `sys.compaction` 条目逻辑截断活跃区间。

- **安全切点与策略覆盖**：从最新条目倒序累加 Token 至 `keep_recent_tokens`；合法切点仅限 `user`/`assistant`，绝不切开 `assistant` 与其 `tool_result`（且 `user` 后不紧跟上一助手的 `tool_result`）；摘要范围包含旧 `head`。策略按「会话 `model_overrides` → 全局 `model_overrides` → 会话自身 → 全局默认」解析（会话显式 `enabled = false` 优先于全局模型覆盖）。
- **`O(1)` 检查点与重试**：`Summarize` 检查点仅存 `(tail, first_kept)` 与锁定参数，每次从不可变 `at = tail` 重构文本（省略 system 与 thinking），以 `cache_retention = None` 发起请求；仅接受 `stop` 且非空无工具调用响应（`length` 判 `model_error`）；可重试错误进入 `Retry` 休眠，每次尝试累加 `sys.usage.models`。
- **单事务防 TOCTOU 落位**：阻塞压缩在单次 `WriteTx` 内读取最新活跃起点、校验 `first_kept >= active_range_start`（早于起点即拒为 `stale`）、落盘 `sys.compaction`、移除 `sys.live.compactions` 并终结任务；后台压缩在单次提交内以幂等 `RequestId = "compaction:<task_id>"` 经 `admit` 准入。**仅在摘要真实成功落位时清除 `sys.live.compaction_failure`**。

---

## 7. 增量只读视图与业务崩溃恢复矩阵

### 7.1 只读视图

- **`ConversationView`**：每会话共享单一 reactive mount，返回 `{ conversation, entries, before, docs }`；校验 `min >= 1` 与 `max >= min`；追加超 `max` 时单批裁切至 `min` 并推进 `before`（单次追加超 `max` 仅留最新 `min`）。
- **`TaskGraph`、`inspect()` 与 `root()`**：只读投影活任务、owned conversations、`Blocked` 原因与 `Wake`，绝不触发调度或写入；`root()` 幂等获取或创建 `ROOT_CONVERSATION_ID`。

### 7.2 业务级重启策略与部分流转换

- **触达 `restart_limit`**：扩展任务由调度器结 `Faulted(restart_limit)`；`sys.tool` 自结 `restart_limit` 错误；`sys.compaction` 失败并写 `compaction_failure`；`sys.generation` 未答复报 `restart_limit`，**已进入 `Yield`/`Finish`/`Drain` 保留答案正常结案**。
- **`abandon_on_restart` 豁免**：owner 为处于 `Call` 或 `Parked` 的 `sys.tool` 时豁免重启放弃。
- **部分流转换**：生成中止、fault、orphan 或中断恢复时，在同一事务内将 `sys.live.generation.message` 转为 `stop_reason = Aborted` 的 `sys.assistant`、计入 `sys.usage` 并清空部分流。

### 7.3 业务提交间崩溃点恢复矩阵

| 相邻两次持久提交之间的崩溃切点 | 重开后必成立的确定性恢复结果 |
| --- | --- |
| `sys.generation` 写完 `sys.system` 后、推进 `Request` 检查点前 | 重跑 `Prepare` 检测到段落与工具声明无实质变化，不追加重复 `sys.system` |
| `sys.generation` 写完带 `tool_calls` 的 `sys.assistant` 与建齐子任务之间（或串行两工具之间） | 自既有检查点补建未创建的工具任务，已落盘子任务与结果幂等复用 |
| `sys.generation` 处于 `Retry` 睡眠期 | 完整保留 `attempt` 与 `compacted`，到期重入 `Prepare`，不重复触发 overflow 压缩 |
| `sys.generation` 处于 `Yield`/`Finish`/`Drain` 期 | 完整保留已落盘答案与 `RunSummary`，即使触达 `restart_limit` 也不误判失败 |
| `sys.tool` 处于 `Call` 期 | 安全重跑参数校验与完整 `before_tool` 门禁链 |
| `sys.tool` 落盘 `Execute` 意图后、结果提交前 | 双 `Safe` 重跑；任一侧 `Unsafe` 直接写 `interrupted` 并以 `Failed` 级联中止子工作 |
| `sys.tool` 处于 `Parked` 期 | 保持挂起与 `checkpoint`、不计重启，唤醒或重载按契约重入 |
| `sys.compaction` 后台 `admit` 之后、`Terminal` 之前 | 凭借幂等 `RequestId = "compaction:<task_id>"` 复用提交，不产生双摘要 |
| `Completing` 期（含普通子工作与 `abandon_on_restart` 共存）或 `finalization` 失败毒化 | 维持 `Completing` 直至普通子工作排空；毒化重开后恢复 Pass 完成最终 `Terminal` 落盘 |

---

## 8. 关键设计权衡

- **为什么 `sys.tool` 必须显式落盘 `Execute` 意图阶段**：把门禁等待期与工具体执行期切开为两次持久提交，才能在崩溃重启后精确分辨“未发生副作用可重跑”与“已进入副作用域禁止重放 `Unsafe` 工具”。
- **为什么收件箱、转录与实时态收敛在单一 `Harness` 上下文**：三者必须在单次原子提交内联动（如 `PostTools` 遇到 `reset` 升级为 `Final` 并结算当前输入），强行拆成多上下文会人为制造跨上下文分布式一致性问题。
