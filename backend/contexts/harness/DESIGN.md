# `Harness` 持久代理编排设计

## 1. 背景与问题

长周期编码代理在真实运行中会同时撞上五类工程难题：

1. **崩溃即失忆或重复副作用**：一次代理运行横跨多轮模型推理、数十次工具调用、人工审批与子代理协作。把状态放在进程内存里，进程崩溃或重启就会丢失现场；简单重跑又会导致文件改写、命令执行等非幂等工具被静默执行两次。
2. **多状态撕裂**：对话转录、排队收件箱、实时流式进度、任务状态机与工具嵌套结果强关联。如果分散落盘，任意一次崩溃都会留下悬挂任务、丢失输入或上下文断裂。
3. **串行提交吞吐受限**：每次状态推进都等待一次磁盘同步会锁死多会话并发，而朴素流水线又会让后一个事务读到尚未落盘的脏数据。
4. **长对话溢出与缓存失效**：上下文增长终会触顶，物理删改历史会破坏审计与回溯，中途随意改动系统提示或工具列表又会击穿上游 KV-Cache。
5. **内核被具体工具绑死**：如果编码工具、审批策略、子代理或 MCP 聚合写死在内核里，扩展就无法独立演进。

`Harness`（位于 `backend/contexts/harness`）提供一套完整的持久化代理执行运行时，将单写原子提交线、结构化并发调度、收件箱编排、三内置持久任务与增量视图收口为一个一致的架构模型（统一语言与不变量清单见 [context.yaml](./context.yaml)，增量协议见 [pcode-delta 设计](/contracts/delta/DESIGN.md)，扩展纯协议边界见 [pcode-extension 设计](/contracts/extension/DESIGN.md)）。

## 2. 架构分层与边界

```mermaid
flowchart TB
    Public["Harness 对外门面与增量视图 (ConversationView / TaskGraph / Watch)"]
    Orch["编排子层 (Scheduler / Context 投影 / Inbox & Submissions / Registry & Prompt / 三内置任务)"]
    Session["session 纯提交线子层 (5 类持久记录 / Typestate 事务 / Group Commit / KeyTouchGate / Deferred / DocumentWatch)"]
    Storage["Storage Port (Memory / SQLite)"]

    Public --> Orch
    Orch --> Session
    Session --> Storage
```

- **`session` 子层**：只负责 5 类记录的原子持久化、单写提交线与文档增量观察，不感知 LLM、提示词、任务调度或收件箱规则。
- **编排子层**：在提交线之上承载调度、上下文投影、收件箱、扩展流水线与三内置任务，使调度器能在单次原子提交内直接联动 `KeyTouchGate` 键集、收件箱级联撤回与实时态清理。
- **保留命名空间**：所有内置条目、文档、任务与信号键统一保留 `sys.` 前缀，外部扩展不得占用。
- **宿主与编译期边界**：
  - 事务采用消费式两阶段 Typestate（[ADR-0002](/docs/adr/0002-two-phase-typestate-transaction.md)）；
  - 外部工具与策略经 `contracts/extension` 零侵入接入（[ADR-0003](/docs/adr/0003-versioned-extension-contract.md)）；
  - 目标宿主为本地桌面与常驻服务端（`SQLite` 生产后端与 `Memory` 测试仿真后端），不适配浏览器存储、无 Savepoint 的受限存储或短生命周期无状态运行时；所有状态订阅统一走异步 `Watch`，提交线发布期不执行同步外部回调。

---

## 3. 核心持久模型与单写提交线（`session` 子层）

### 3.1 五类持久记录与双树分离

存储层仅维护 **5 类持久化记录**：`Conversation`、`Entry`、`Task`、`Submission` 与 `Document`。

- **全局单调不可复用 ID**：五类记录共享同一个全局单调递增序列（存储层以 `record_ids` 守卫），跨表与跨重启永不复用、永不倒退；逻辑提交序号 `Seq` 随每次提交严格递增。
- **身份文本校验**：Task kind、Request ID、Document kind 与 Document key 拒绝 NUL 字符与孤立 UTF-16 代理项；Request ID 与 Document key 禁止为空字符串。
- **历史父子树与运行所有权树分离**：如果把“会话从哪里分叉”与“会话由谁启动并负责取消”混为一棵树，用户从子代理会话分叉出新分支时，父任务取消就会误杀用户分支。因此 `Conversation` 在创建时固化两条互不干扰、永不可变的边：历史分叉边 `parent(conversation_id, at_entry_id)`（只管历史条目可见性）与运行所有权边 `owner(conversation_id, task_id)`（只管并发取消与排空）。
- **不可变条目与分叉遍历**：已提交 `Entry` 永不修改或物理删除；任务写入的条目记录 `by_task_id`，支持 `head = SelfEntry` 在分配新 `EntryId` 的同一事务内指向自身。读取分叉会话的可见条目时，沿 `parent` 链向上追溯，每跳均受累计 `min(parent.at)` 截断，去重后按 `EntryId` 升序返回。

### 3.2 状态文档、懒迁移与分叉原子复制

状态文档以严格 JSON 落盘，增量与折叠协议复用 [pcode-delta 设计](/contracts/delta/DESIGN.md)：

| 维度 | 取值 | 规则说明 |
| --- | --- | --- |
| 作用域 | `Session` / `Conversation` / `Task` | 均支持单例与按 `key` 寻址的 Family |
| 修订历史 | `Latest` / `Rewindable` | 仅 `Conversation` 文档可设为 `Rewindable`；其余恒为 `Latest` |
| 分叉策略 | `Current` / `Initial` / `AsOf` | 仅 `Conversation` 文档可选；`AsOf` 依赖历史回溯，仅允许搭配 `Rewindable` |

- **显式创建与 Base/Delta**：仅事务内 `create_doc` 会初始化缺失地址（Family 首次创建写种子，后续忽略）；只读与观察接口读缺失地址返回 `None`。首次创建与版本迁移必须写完整 `Base`，常规修改按 `checkpoint_when(value, ops, deltas_since_base)` 决策写 `Base` 或 `Delta`；`Latest` 写新 `Base` 后可回收旧修订。
- **访问驱动迁移**：启动时不扫描全库迁移。只读旧版本文档仅在内存执行 `migrate` 不写盘；下次事务写访问必落盘当前版本完整 `Base`（即使迁移后值深度相等，也要推进持久化版本号）；遇到更高存储版本直接报错拒绝。
- **空闲驱逐与任务退役**：未被观察且无未落盘暂存变更的文档空闲超过 `document_retention_ms`（默认 10 分钟，`0` 立即可驱逐）后卸载缓存，下次冷加载。任务文档随任务进入 `Terminal` 原子退役（`Completing` 保持期间仍可读），此后禁止修改或再次退役。
- **分叉原子复制**：分叉在单次提交内由存储层 `document.copy` 复制父文档——`Current` 取当前已提交值，`AsOf` 取包含分叉点条目 `E` 的那次提交最终态，`Initial` 不复制；`Session` 与 `Task` 文档不复制。**同一事务或批次内若既复制某源文档，又创建、修改或退役该源文档，提交必须拒绝。**

### 3.3 两阶段事务、Group Commit 与 `KeyTouchGate`

核心纪律是 **Effect Sandwich**：模型请求、工具调用、网络与进程操作绝不进入事务回调，只在事务外执行，再通过极短的原子提交把结果落盘。

```mermaid
flowchart LR
    Effect["事务外执行外部 I/O"]
    Read["ReadTx: 异步读 + KeyTouchGate + admit/signal 预检"]
    Write["WriteTx: 纯同步无 async 暂存写入"]
    Line["Commit Line: Group Commit + 前缀落盘 + 线序发布"]

    Effect --> Read
    Read -->|"消费 self 转换"| Write
    Write --> Line
```

回调返回错误时零落盘、零发布且不毒化引擎。为兼顾单写一致性与多会话吞吐，提交线采用**决策串行、落盘重叠**：

1. 上一批 `Storage::commit` 在途时，后续事务回调可重叠运行并将准入结果合并为下一批 `Storage::commit([A, B, ...])`，每条提交保有独立 `Seq` 与历史切点。
2. 任意作业首次触及未发布提交写过的键（覆盖 task、owned、roots、intent、conversation、entry、entry-append、submission、request_id、doc、docscope 及通配前缀）时，`KeyTouchGate` 令其等待该提交落盘并发布后再继续，确保绝不观察未落盘状态。
3. 落盘后批内提交按严格线序逐条发布，并在相邻两条发布之间让出一次异步调度，确保前一条提交唤醒的观察者与续体先于后一条运行。
4. 未交付结果的已准入作业上限为 `MAX_OUTSTANDING = 256`，超限时提交线背压暂停。

### 3.4 `Deferred` 提交

流式文本输出频率高且崩溃丢失可接受。调用方可显式标记 `Deferred { within_ms }`，但严格限定**仅修改既有 `Latest + Initial` 会话文档**的提交。暂存增量在内存通过 `PendingOps` 先对观察者可见，遇以下任一条件立即刷盘：

1. 任意常规提交触及该文档（含只读触及）；
2. `within_ms` 定时器到期；
3. 调用 `close()`；
4. 触发缓存驱逐或版本重载。

暂存操作只有在常规提交通过全部可失败校验并逻辑准入后才从暂存队列摘除；若常规提交失败或被拒，暂存进度必须完好保留。`observe_commits` 仅见真实落盘的提交，且暂存操作排在常规操作之前。

### 3.5 生命周期与三类必毒化存储故障

```mermaid
stateDiagram-v2
    [*] --> Open
    Open --> Closing: "close() 封锁准入并同步触发一次 subscribe_close"
    Open --> Poisoned: "Refused / 存储错误 / 回执短缺"
    Closing --> Closed: "在途提交与调用排空 + Storage::close() 成功"
    Closing --> Poisoned: "收尾提交或 Storage::close() 失败"
    Poisoned --> Closed: "close() 完成清理"
```

一旦存储层违约或返回未知错误，内存态与磁盘真相已可能分叉，当前实例必须永久进入 `Poisoned` 并通过重新打开恢复：

- **批次被拒（`CommitOutcome::Refused`）**：例如组提交 `[A, B, C, D]` 在 `C` 处被拒——`A, B` 按序发布并兑现；`C` 以该 refusal 错误拒绝；`D` 与后续队列全部返回 `SessionFailed` 且零发布；实例毒化并终结全部 `Watch`。
- **存储未知报错**：若报错前已通过 `receive` 收到前缀回执，**必须先发布该已落盘前缀**，再拒绝剩余批次并毒化实例。
- **回执短缺**：存储宣称落盘了 `k` 批却漏给某批合法回执，同样立即毒化并失败剩余队列。

只读模式（`read_only: true`）跳过启动恢复、不计重启、不启动调度与定时器、`wake()` 恒不活跃；写提交返回 `ReadOnlySession` 且**保持实例健康**。`subscribe_close` 在 `close()` 封锁准入后、向任务发取消信号前同步触发一次，单个监听器异常结构化上报而不阻断其他监听器。

### 3.6 存储契约与 SQLite

`Storage` 仅暴露单一写入口 `commit(batches, receive)`：按序验证并原子落盘每批，遇首个引擎校验触发的确定性 refusal 即停止并提交此前合法前缀，待已提交前缀全部落盘后按序同步调用 `receive(index, seq)`。只读接口的非法参数（未知会话、坏游标、跨方向游标、对非 `Rewindable` 文档查历史）归为 `StorageRequestError`，仅失败当次读而不毒化实例；`commit()` 与 `mint_id()` 的任何异常均致命。

SQLite 后端采用版本化不可变 Schema 迁移表、`STRICT` 表、`CHECK` 约束、全局 `record_ids` 守卫与完整二级索引（`head` 部分索引、任务状态/类型/中止/后台索引），所有 `scan_*` 游标分页必须下推 `WHERE`/`ORDER BY`/`LIMIT`。`Storage::close()` 拒绝新请求并排空在途调用。

---

## 4. 持久任务、结构化并发与信号（调度层）

### 4.1 六态生命周期与阶段判定

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Running: "调度器预留，首次进入写入 started_at"
    Running --> Pending: "检查点推进或新定义热交接"
    Running --> Waiting: "Wait(targets, JoinPolicy)"
    Running --> Sleeping: "Sleep(until 和/或 signals)"
    Running --> Completing: "决定终态但仍有普通活跃子工作"
    Running --> Terminal: "无普通活跃子工作，写 ended_at 并退役任务文档"
    Waiting --> Pending: "目标满足 JoinPolicy"
    Sleeping --> Pending: "信号到达或截止时间到期"
    Completing --> Terminal: "子工作全部排空，延迟退役任务文档并唤醒等待者"
    Pending --> Terminal: "abort 排空后 orphaned，或超重启上限 faulted"
```

任务仅可修改自身状态，禁止直写 `Pending`、`Completing` 或 `WakeReason`；创建后 `conversation_id` 与 `owner` 永久不可变。活任务自带先写者胜的 `Memo` 键值区，进入 `Completing` 或 `Terminal` 时清空。

每次 `run_phase` 返回后，调度器按严格优先级判定：1）已进入 `Terminal`/`Completing`/`Waiting`/`Sleeping` 则停；2）关闭中则停并保留现场；3）已有 `abort_requested` 则结束常规调用转入排空；4）未捕获错误写 `Faulted`；5）检查点实质变化则刷新注册表，若定义更新且可接管（同版或高版可 `migrate`）则交接重入 `Pending`，否则沿用旧定义并单次上报 `task_outdated`；6）检查点未变化视为停滞写 `Faulted`。

### 4.2 所有权树、等待防环与 `Completing` 写分离

任务归属某个会话或同会话内父任务；`task-owned` 子任务不得标为 `background`。判断“普通活跃子工作”时遍历穿透 `task-owned` 子会话与非后台子任务，**遇到 `background` 任务止步**。

`Waiting` 支持 `FailFast`（仅限等待自身拥有的子任务，首个非 `Completed` 立即级联中止兄弟）、`AllSettled` 与 `Any`。建立等待前沿「等待边 + 所有权边」做环路检测，成环必拒。

若任务决定终态时仍有普通活跃子工作，执行 **`Completing` 写分离**：本次提交先落 `Completing` 并立即落盘附随结果条目（非 `Completed` 结果本身构成取消意图，立刻级联中止子工作），而任务文档退役与唤醒外部等待者延迟到子工作排空后的最终 `Terminal` 提交。

### 4.3 Abort 协议、最近取消祖先与深链遗忘重加载

- **自底向上排空**：写 `abort_requested` → 通知并等待运行中调用退出 → 等普通子工作排空 → 启动全新 `abort` 调用由 `run_abort` 决出终态。
- **最近取消祖先继承**：多祖先同时取消时，后代必须继承**最近**取消祖先的原因——例如顶层收到用户手动中止（无特定原因），中间层同时被标为 `AbortReason::Restart`，则叶任务继承更近的 `Restart` 而非被顶层覆盖；已标 `abort_requested` 的任务也不得无条件覆写既有 `AbortReason`。
- **并发与 `Blocked`/`Orphaned`**：多个预留任务在提交线外并行运行。缺失定义、版本过旧或 `migrate` 失败的任务保持原状并衍生 `Blocked`，绝不自动终结；仅在被 `abort` 且子工作排空后以 `Orphaned` 终结，并在最终 `Terminal` 同一事务内完成收件箱与实时态清理。
- **链遗忘与非递归重加载**：工作清空的子代理链从内存索引遗忘；遗忘会话新建工作、收到迟到 `abort` 或撤回排队输入时必须重新加载祖先链并维持繁忙态；同提交内终结最后任务并新建工作不得丢链；被拒绝提交触发的加载不得泄漏内存。所有祖先链遍历采用**非递归迭代**，安全承受 20,000+ 层深度。

### 4.4 定时休眠、信号与宿主 `Wake`

**`Signal` 不是独立存储表，而是构建在活任务 `Memo` 键 `sys.signal.<name>/<key>` 上的类型化约定**：

- **休眠**：`Sleeping` 至少指定有限非负 `until` 或非空 `signals`（两者均有则先到者唤醒）；`abort` handler 禁止休眠；跨重启存活且不引入等待环边。
- **唤醒优先级**：预留写入 `WakeReason` 严格按 `Signal`（列表中首个未消费键并标 `consumed`） > `Expired`（到期且带 `signals`，其余未达键标 `expired`） > `Time` > `Tasks`。`WakeReason` 在检查点实质变化或再次挂起前保持不变，保证崩溃重跑读到一致原因。
- **信号语义**：信号名非空且不含 `/`。投递返回 `Delivered`、`Duplicate`、`Invalid`、`Closed` 或 `NotFound`：提前投递保留为未消费供后续 `sleep` 立即唤醒；严格**单键单等**（已消费或已过期键再 `sleep` 必拒）。`read_signal` 永不阻塞，旧版本经 `migrate` 并二次 Schema 校验。`ReadTx::signal()` 须在首次表写前调用；提交携带 `notify(task_id, key)` 时，在结算同一事务内原子投递 `SubmissionSettled`。
- **宿主 `Wake`**：`wake()` 汇总 `{ active, at }`，排除 `Blocked`、`Completing`、等待活任务与无 `until` 的纯信号休眠。注入 `on_wake` 时推送给宿主由外部调度，否则经统一定时器武装最近截止时间。

---

## 5. 代理编排、上下文规约与扩展流水线

### 5.1 提交准入与三个原子落位边界

所有外部输入统一建模为 `Input`（支持文本、多模态内容块与自定义条目，默认落为 `sys.user`）、`Write`（追加条目、`head` 或 `edits`）与 `Continue`（空闲续跑）：

- **幂等与句柄**：同会话重复 `RequestId` 返回既有 `Submission` 且不二次入队；跨类型复用同 `RequestId` 拒绝。`SubmissionHandle` 支持 `wait()`（终态仅 `Done` 与 `Unanswered(reason)`，撤回项为 `Unanswered(Aborted)`）与 `abort()`（`Queued` 原子撤回，已落位返 `AlreadyPlaced`，终态返 `Settled`）。事务内 `admit()` 须在 `ReadTx` 阶段调用。
- **繁忙定义与排队**：会话是否繁忙唯一由会话文档 `sys.live`（`Latest + Initial`）中 `run` 字段是否存在决定（含等待 `after_run` 期间）。`WhenBusy::Reject` 报 `ConversationBusy`；`WhenIdle::Reject` 在空闲（含收件箱 `sys.inbox` 非空时）报 `ConversationIdle`。
- **纯展示写快路径与空闲非空队列**：无 `model`/`head`/`edits` 的纯展示 `Write`，只要队列前方无未落位 `reset`，无论忙闲直接落盘结案；前方有 `reset` 则排在其后。空闲但 `sys.inbox` 非空时，新 `Input`、非纯展示 `Write` 与 `Continue` 均排在已有排队项之后，并在同提交执行 `Final` 边界（`Continue` 承接 `run_failure.first`）。

所有 `sys.inbox`（`Latest + Initial`）与 `sys.live` 变更在同一 `WriteTx` 内基于最新候选态原子执行：

| 边界 | 选中排队项 | 排序与升级规则 |
| --- | --- | --- |
| 空闲准入 | 队列空直接落位；非空走 `Final` | 立即启动新 `sys.generation` 运行 |
| `PostTools`（工具回合间） | 全部 `Write` + `Steer`（留住 `FollowUp`） | 先 `Write` 后 `User`；若含 `head = SelfEntry` 的 `sys.reset`，立刻升级为 `Final` 并将当前输入结为 `Unanswered(Reset)` |
| `Final`（运行结束或 `Continue`） | 全部 `Write` + `Steer` + `FollowUp`（按 `OneAtATime` 或 `All`） | 任意 `Write` 若 `head < active_range_start`，在事务内判 `stale` 安全拒绝 |

`abort_conversation()` 在单次提交内撤回普通排队输入（保留 `Write` 与 `on_abort = Keep`）、标记活任务并返回按 `(conversation_id, submission_id)` 排序的撤回列表。失败运行（含 `turn_limit`）按 `after_failed_run` 处置队列：`Keep` 保留、`Continue` 立即 `Final` 启继任、`Withdraw` 将输入结为 `Unanswered(RunFailed)` 并保留 `Write`。

### 5.2 LLM 上下文五步确定性派生

将可见条目序列纯函数式投影为模型请求消息，严格按五步执行：

1. **逻辑头截断**：找到可见序列中最后一个带 `head` 的条目 `H`，仅保留 `H` 及其 `H.head..` 活跃区间，忽略区间内旧 `head`。
2. **追加式覆写**：按录入顺序叠加 `ContextEdit`（`Omit` / `Replace`），同一目标以最后一条为准。
3. **基线系统消息提升**：上游协议要求主系统提示位于消息首位，否则后续工具变更会重写整段前缀并击穿缓存。
   - 无活跃 `head` 时：首条 `sys.system` 仅在其之前不存在任何携带 system 消息的条目时提升首位——哪怕前序 system 消息来自 `Replace` 或后来被 `Omit`，也同样阻断提升，防止语义漂移。若首个 system 消息来自自定义条目且前方仅有 `user` 消息，同样提升首位并保持多消息贡献成组。
   - 有活跃 `head` 时：活跃区间后首个未编辑 `sys.system` 作为新基线提升首位；会话中途的其余 system 消息保留原位。
4. **助手消息过滤**：丢弃缺少 `model` 标识，或 `stop_reason` 为 `aborted`、`error`、`deferred` 的助手消息。
5. **工具结果对齐**：紧跟带 `tool_calls` 助手消息的相邻 `sys.tool-result` 按调用顺序重排；缺失结果合成为 `is_error` 占位；孤立结果丢弃；连续两轮工具调用助手消息各自的结果严格隔离。

### 5.3 扩展注册、配置继承与前缀缓存稳定

- **原地重载**：`ExtensionRegistry::install()` 原子校验单扩展内工具/段落键唯一、全局任务名唯一且不占用 `sys.`；通过后原地替换保持相对顺序并通知订阅者（即时唤醒挂起门禁与视图）；卸载重装追加末尾。
- **一次性 `sys.agent` 复制**：代理配置持久化于会话文档 `sys.agent`（`Rewindable + AsOf`）。分叉会话通过 `AsOf` 原子复制父配置；新建 `task-owned` 子会话一次性复制 owner 任务所在会话存储的 `sys.agent`（后续变更不传播；`{ add, remove }` 基于宿主默认选集计算，工具创建子会话需基于父选集调整时应写入解析后的显式数组）；无 owner 顶层会话初始化为 `{}`。
- **工具过滤与前缀缓存**：按 `callers` 解析出 `agent.tools` 与 `agent.callable`，`deferred` 工具留在 `agent.deferred` 等待 `model_tools` 或 `ToolControl::AddTools` 激活。系统提示段落按扩展序渲染，后装同名键原地覆写，`instructions` 恒在末尾。只要段落文本与剥离应用元数据后的模型工具声明无实质变化（仅顺序变化不算），**绝不追加新 `sys.system`**。若活跃上下文存在 `head` 且其后尚无 `sys.system`，`Prepare` 写入完整基线并 `ContextEdit::Omit` 活跃区间内更早的旧 `sys.system`。
- **提供商关联**：每个新会话与分叉会话在 `sys.provider`（`Latest + Initial`）中生成独立 UUIDv7 `session_id`，供生成与压缩请求维持上游缓存亲和性。

### 5.4 生命周期钩子与九类故障报告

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

统一故障出口 `on_report` 划分**内核与宿主核心故障**（`storage_failed`、`task_faulted`、`task_interrupted`、`migration_failed`、`task_outdated`、`host_error`）与**扩展及监听器错误**（`task_error`、`extension_error`、`listener_error`），归因 `task` 与 `extension`；`on_report` 自身抛错直接丢弃。

---

## 6. 三内置持久任务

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

如果没有独立的“执行意图”持久化阶段，重启后系统无法分辨进程究竟死在审批门禁（无外部副作用，可重跑）还是工具体执行期（可能已修改外部世界，禁止静默重跑）。因此 `sys.tool` 采用严格三阶段状态机：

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

## 7. 异步增量视图与崩溃恢复矩阵

### 7.1 只读视图

- **`DocumentWatch`**：在提交线持锁期间原子捕获基线并登记订阅（零丢帧竞态）；`start()` 前的帧经 `PendingOps` 折叠缓冲。按逻辑地址跟踪：退役发送 `{ retired: true, ops: [], value: last }`，同地址重建发送 `Replace(new)`；任务文档 watch 在交付退役帧后以 `Ended` 结束。
- **`ConversationView`**：每会话共享单一 reactive mount，返回 `{ conversation, entries, before, docs }`；校验 `min >= 1` 与 `max >= min`；追加超 `max` 时单批裁切至 `min` 并推进 `before`（单次追加超 `max` 仅留最新 `min`）。
- **`TaskGraph`、`inspect()` 与 `root()`**：只读投影活任务、owned conversations、`Blocked` 原因与 `Wake`，绝不触发调度或写入；`root()` 幂等获取或创建 `ROOT_CONVERSATION_ID`。

### 7.2 重启计数与 `abandon_on_restart`

- **异常重开 vs 正常关闭**：崩溃后 `open()` 将残留 `Running` 写回 `Pending` 并 `restarts += 1`。正常 `close()` 先封锁准入、发取消信号、排空所有在途提交与调用，再写回 `Pending` 且**不增加** `restarts`，杜绝新旧实例并发操作同一存储。仅状态实质变化（忽略 `wake`）清零 `restarts`。
- **触达 `restart_limit`（默认 5）**：扩展任务由调度器结 `Faulted(restart_limit)`；`sys.tool` 自结 `restart_limit` 错误；`sys.compaction` 失败并写 `compaction_failure`；`sys.generation` 未答复报 `restart_limit`，**已进入 `Yield`/`Finish`/`Drain` 保留答案正常结案**。落 `abort_requested` 重置 `restarts`；若 `abort` handler 自身连崩至上限则直接 `Faulted(restart_limit)`。
- **`abandon_on_restart` 延迟标记与豁免**：仅在**首次调度 Pass**（绝不在 `open()` 期）标记 `AbortReason::Restart`；若 owner 为处于 `Call` 或 `Parked` 的 `sys.tool` 则豁免。
- **部分流转换**：生成中止、fault、orphan 或中断恢复时，在同一事务内将 `sys.live.generation.message` 转为 `stop_reason = Aborted` 的 `sys.assistant`、计入 `sys.usage` 并清空部分流。

### 7.3 提交间崩溃点恢复矩阵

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
| 组提交 `[A, B, C]` 在途崩溃、仅前缀 `A, B` 落盘 | 精确恢复至 `B` 的 `Seq`，未确认 `C` 零残留、零半写入，由上层幂等续跑 |

---

## 8. 关键设计权衡

- **为什么 `Signal` 落在 `Task.memos` 而非独立存储表**：信号天然依附于单个活任务生命周期，与 `Memo` 共用键值槽位可随任务进入 `Completing`/`Terminal` 自动原子清理，无需维护额外索引表与跨表垃圾回收。
- **为什么 `sys.tool` 必须显式落盘 `Execute` 意图阶段**：把门禁等待期与工具体执行期切开为两次持久提交，才能在崩溃重启后精确分辨“未发生副作用可重跑”与“已进入副作用域禁止重放 `Unsafe` 工具”。
- **为什么只提供异步 `Watch` 而不支持提交线同步回调**：提交线发布期若同步执行外部回调，会引入锁重入死锁与异常传染风险；异步 `Watch` 配合 `PendingOps` 折叠即可兼顾安全隔离与高吞吐。
