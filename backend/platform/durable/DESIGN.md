# `Durable` 持久提交线与结构化并发引擎设计

## 1. 背景与定位

长周期有状态工作流同时面临三类底层持久化难题：

1. **崩溃撕裂**：转录记录、状态文档、提交账本与并发任务强关联，分散落盘会在任意崩溃点留下悬挂任务或半成品状态。
2. **吞吐与一致性冲突**：串行等盘会锁死多会话并发，而无序流水线会让后续事务读到尚未落盘的脏数据。
3. **长寿命任务崩溃恢复**：父子并发任务、休眠定时、信号等待与中止排空在进程重启后必须确定性收敛。

`Durable`（位于 `backend/platform/durable`）作为业务无关的共享平台引擎（见 [ADR-0004](../../../docs/adr/0004-extract-durable-platform-engine.md) 与 [spec.yaml](./spec.yaml)），向下屏蔽 SQLite 单写持久化细节，向上提供单写原子提交线、增量文档观察与六态结构化并发任务调度。

## 2. 分层与边界

```mermaid
flowchart TB
    Core["durable/core: 零 I/O、零异步运行时模型 / Record / TaskEnvelopeState / Storage Port"]
    Engine["durable/engine: Session 单写提交线 / Typestate Tx / Group Commit / KeyTouchGate / DocumentWatch / TaskScheduler"]
    Sqlite["durable/sqlite: SqliteStorage 单一生产与 :memory: 适配器"]

    Engine --> Core
    Sqlite --> Core
```

- **`durable/core`**：只定义 5 类持久记录、任务信封状态机、`Storage` Outbound Port Trait 与结构化错误，零 `tokio`、零文件 I/O，允许业务 `domain` 安全依赖纯记录模型。
- **`durable/engine`**：承载单写提交线（`Session`）、消费式两阶段事务（[ADR-0002](../../../docs/adr/0002-two-phase-typestate-transaction.md)）、文档增量观察（`DocumentWatch`）与通用六态任务调度器（`TaskScheduler`），通过注入的 `Clock` 与 `Storage` Port 运行。
- **`durable/sqlite`**：单一 SQLite 存储适配器（[ADR-0005](../../../docs/adr/0005-single-sqlite-storage-backend.md)），生产使用文件数据库，测试与确定性仿真使用 `SQLite :memory:` 叠加薄故障注入装饰器。
- **单写约束**：同一个 SQLite 数据库文件同一时刻仅允许一个活跃写 `Session` 实例；只读观察实例须以 `read_only: true` 打开。

---

## 3. 核心持久模型与单写提交线

### 3.1 五类持久记录与双树分离

存储层仅维护 **5 类持久化记录**：`Conversation`、`Entry`、`Task`、`Submission` 与 `Document`。

- **全局单调不可复用 ID**：五类记录共享全局单调递增序列（启动通过 `Storage::next_counters()` 汇总各表最大 ID 并以 `checked_add(1)` 严格递增分配），跨表与跨重启永不复用、永不倒退；逻辑提交序号 `Seq` 随每次提交严格递增。
- **身份文本校验**：Task kind、Request ID、Document kind 与 Document key 拒绝 NUL 字符与孤立 UTF-16 代理项；Request ID 与 Document key 禁止为空字符串。
- **历史父子树与运行所有权树分离**：`Conversation` 在创建时固化两条互不干扰、永不可变的边：历史分叉边 `parent(conversation_id, at_entry_id)`（只管历史条目可见性）与运行所有权边 `owner(conversation_id, task_id)`（只管并发取消与排空）。从受控子会话分叉出的新会话不会因原父任务取消被误杀。
- **不可变条目与分叉遍历**：已提交 `Entry` 永不修改或物理删除；任务写入的条目记录 `by_task_id`，支持 `head = SelfEntry` 在分配新 `EntryId` 的同一事务内指向自身。读取分叉会话可见条目时沿 `parent` 链向上追溯，每跳受累计 `min(parent.at)` 截断，去重后按 `EntryId` 升序返回。

### 3.2 状态文档、懒迁移与分叉原子复制

状态文档以严格 JSON 落盘，增量与折叠协议复用 [pcode-delta 设计](../../../contracts/delta/DESIGN.md)：

| 维度 | 取值 | 规则说明 |
| --- | --- | --- |
| 作用域 | `Session` / `Conversation` / `Task` | 均支持单例与按 `key` 寻址的 Family |
| 修订历史 | `Latest` / `Rewindable` | 仅 `Conversation` 文档可设为 `Rewindable`；其余恒为 `Latest` |
| 分叉策略 | `Current` / `Initial` / `AsOf` | 仅 `Conversation` 文档可选；`AsOf` 依赖历史回溯，仅允许搭配 `Rewindable` |

- **显式创建与 Base/Delta**：仅事务内 `create_doc` 初始化缺失地址（Family 首次创建写种子，后续忽略）；只读与观察接口读缺失地址返回 `None`。首次创建与版本迁移必须写完整 `Base`，常规修改按 `checkpoint_when(value, ops, deltas_since_base)` 决策写 `Base` 或 `Delta`；`Latest` 写新 `Base` 后可回收旧修订。
- **访问驱动迁移**：启动时不扫描全库迁移。只读旧版本文档仅在内存执行 `migrate` 不写盘；下次事务写访问必落盘当前版本完整 `Base`（即使迁移后值深度相等，也要推进持久化版本号）；遇到更高存储版本直接报错拒绝。
- **空闲驱逐与任务退役**：未被观察且无未落盘暂存变更的文档空闲超过 `document_retention_ms`（默认 10 分钟，`0` 立即可驱逐）后卸载缓存，下次冷加载。任务文档随任务进入 `Terminal` 原子退役（`Completing` 保持期间仍可读），此后禁止修改或再次退役。
- **分叉原子复制**：分叉在单次提交内由存储层 `document.copy` 复制父文档——`Current` 取当前已提交值，`AsOf` 取包含分叉点条目 `E` 的那次提交最终态，`Initial` 不复制；`Session` 与 `Task` 文档不复制。**同一事务或批次内若既复制某源文档，又创建、修改或退役该源文档，提交必须拒绝。**

### 3.3 两阶段事务、Group Commit 与 `KeyTouchGate`

核心纪律是 **Effect Sandwich**：一切外部 I/O 只在事务外执行，再通过极短的原子提交把状态变化落盘。

```mermaid
flowchart LR
    Effect["事务外执行外部 I/O"]
    Read["ReadTx: 异步读 + KeyTouchGate + 预检"]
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

高频且崩溃丢失可接受的流式更新可显式标记 `Deferred { within_ms }`，严格限定**仅修改既有 `Latest + Initial` 会话文档**的提交。暂存增量在内存通过 `PendingOps` 先对观察者可见，遇以下任一条件立即刷盘：

1. 任意常规提交触及该文档（含只读触及）；
2. 显式调用 `flush_deferred()`（或由宿主根据 `within_ms` 截止时间调度刷盘）；
3. 调用 `close()`；
4. 触发缓存驱逐或版本重载。

暂存操作只有在常规提交通过全部可失败校验并逻辑准入后才从暂存队列摘除；若常规提交失败或被拒，暂存进度完好保留。`observe_commits` 仅见真实落盘的提交，且暂存操作排在常规操作之前。

### 3.5 生命周期与三类必毒化存储故障

```mermaid
stateDiagram-v2
    [*] --> Open
    Open --> Closing: "close() 封锁准入并同步触发一次 subscribe_close"
    Open --> Poisoned: "Refused / 存储错误 / 回执短缺"
    Closing --> Closed: "暂存刷盘、在途提交排空并触发 subscribe_close 成功"
    Closing --> Poisoned: "收尾刷盘或存储提交失败"
    Poisoned --> Closed: "close() 完成清理"
```

一旦存储层违约或返回未知错误，内存态与磁盘真相已可能分叉，当前实例必须永久进入 `Poisoned` 并通过重新打开恢复：

- **批次被拒（`CommitOutcome::Refused`）**：例如组提交 `[A, B, C, D]` 在 `C` 处被拒——`A, B` 按序发布并兑现；`C` 以该 refusal 错误拒绝；`D` 与后续队列全部返回 `SessionFailed` 且零发布；实例毒化并终结全部 `Watch`。
- **存储未知报错**：若报错前已通过 `receive` 收到前缀回执，**必须先发布该已落盘前缀**，再拒绝剩余批次并毒化实例。
- **回执短缺**：存储宣称落盘了 `k` 批却漏给某批合法回执，同样立即毒化并失败剩余队列。

只读模式（`read_only: true`）跳过启动恢复、不计重启、不启动调度与定时器、`wake()` 恒不活跃；写提交返回 `ReadOnlySession` 且**保持实例健康**。`subscribe_close` 在 `close()` 封锁准入后、向任务发取消信号前同步触发一次，单个监听器异常结构化上报而不阻断其他监听器。

### 3.6 存储契约与 SQLite 单后端

`Storage` 仅暴露单一写入口 `commit(batches, receive)`：按序验证并以 `SAVEPOINT` 原子落盘每批，遇首个引擎校验触发的确定性 refusal 即回滚该批并提交此前合法前缀，释放存储连接锁后再按序同步调用 `receive(index, seq)`。只读查询经 `spawn_blocking` 卸载，不阻塞异步工作线程；`commit()` 的任何存储错误均毒化实例。

SQLite 后端在 `meta` 表记录 `last_seq` 与 `schema_version`，文件模式开启 `WAL` 与 `busy_timeout = 5000`，建立会话条目、任务状态/属主、提交幂等键、文档地址与 `document_revisions(doc_id, is_base, seq, rev_idx)` 二级索引；全部 `scan_*` 游标分页下推 SQL `WHERE`/`ORDER BY`/`LIMIT`，文档物化直接从最新 `is_base = 1` 修订起算，并提供 `verify_integrity()` 执行 `PRAGMA integrity_check` 与 `PRAGMA foreign_key_check`。

### 3.7 `DocumentWatch` 增量观察

`DocumentWatch` 在提交线持锁期间原子捕获基线并登记订阅（零丢帧竞态）；`start()` 前的帧经 `PendingOps` 折叠缓冲。按逻辑地址跟踪：退役发送 `{ retired: true, ops: [], value: last }`，同地址重建发送 `Replace(new)`；任务文档 watch 在交付退役帧后以 `Ended` 结束。

---

## 4. 六态持久任务、结构化并发与信号调度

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
- **最近取消祖先继承**：多祖先同时取消时，后代必须继承**最近**取消祖先的原因；已标 `abort_requested` 的任务不得无条件覆写既有 `AbortReason`。
- **并发与 `Blocked`/`Orphaned`**：多个预留任务在提交线外并行运行。缺失定义、版本过旧或 `migrate` 失败的任务保持原状并衍生 `Blocked`，绝不自动终结；仅在被 `abort` 且子工作排空后以 `Orphaned` 终结，并在最终 `Terminal` 同一事务内触发上层终结清理回调。
- **链遗忘与非递归重加载**：工作清空的子会话链从内存索引遗忘；遗忘会话新建工作、收到迟到 `abort` 或撤回排队项时重新加载祖先链；同提交内终结最后任务并新建工作不得丢链；被拒绝提交触发的加载不得泄漏内存。所有祖先链遍历采用**非递归迭代**，安全承受 20,000+ 层深度。

### 4.4 定时休眠、信号与宿主 `Wake`

**`Signal` 构建在活任务 `Memo` 键 `sys.signal.<name>/<key>` 上，而非独立存储表**，可随任务进入 `Completing`/`Terminal` 自动原子清理：

- **休眠**：`Sleeping` 至少指定有限非负 `until` 或非空 `signals`（两者均有则先到者唤醒）；`abort` handler 禁止休眠；跨重启存活且不引入等待环边。
- **唤醒优先级**：预留写入 `WakeReason` 严格按 `Signal`（列表中首个未消费键并标 `consumed`）> `Expired`（到期且带 `signals`，其余未达键标 `expired`）> `Time` > `Tasks`。`WakeReason` 在检查点实质变化或再次挂起前保持不变。
- **信号语义**：信号名非空且不含 `/`。投递返回 `Delivered`、`Duplicate`、`Invalid`、`Closed` 或 `NotFound`；严格**单键单等**（已消费或已过期键再 `sleep` 必拒）；`read_signal` 永不阻塞，旧版本经 `migrate` 并二次校验；信号投递在事务写阶段通过 `WriteTx::deliver_signal()` 原子落盘。
- **宿主 `Wake`**：`wake()` 汇总 `{ active, at }`，排除 `Blocked`、`Completing`、等待活任务与无 `until` 的纯信号休眠。注入 `on_wake` 时推送给宿主由外部调度，否则经统一定时器武装最近截止时间。

### 4.5 重启计数与 `abandon_on_restart`

- **异常重开 vs 正常关闭**：崩溃后 `open()` 将残留 `Running` 写回 `Pending` 并 `restarts += 1`。正常 `close()` 先封锁准入、发取消信号、排空所有在途提交与调用，再写回 `Pending` 且**不增加** `restarts`。仅状态实质变化（忽略 `wake`）清零 `restarts`。
- **触达 `restart_limit`（默认 5）**：由调度器或任务终结回调按规则结案；落 `abort_requested` 重置 `restarts`；若 `abort` handler 自身连崩至上限则直接 `Faulted(restart_limit)`。
- **`abandon_on_restart` 延迟标记**：仅在**首次调度 Pass**（绝不在 `open()` 期）标记 `AbortReason::Restart`，并支持由上层注册表提供豁免谓词（如豁免尚处于无副作用阶段的 owner 任务）。
- **提交线前缀崩溃恢复**：组提交 `[A, B, C]` 在途崩溃、仅前缀 `A, B` 落盘时，重开后精确恢复至 `B` 的 `Seq`，未确认 `C` 零残留、零半写入。
