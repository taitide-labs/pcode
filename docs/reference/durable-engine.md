# `Durable` 持久提交线与结构化并发引擎规格

> 概念阐释见 [持久执行模型](/docs/explanation/durable-execution.md) 与 [架构总览](/docs/explanation/architecture.md)。

## 1. 定位

`Durable`（位于 `backend/platform/durable`）作为业务无关的共享平台引擎（见 [ADR-0004](/docs/adr/0004-extract-durable-platform-engine.md) 与 [spec.yaml](/backend/platform/durable/spec.yaml)），向下屏蔽 SQLite 单写持久化细节，向上提供单写原子提交线、增量文档观察与六态结构化并发任务调度。

## 2. 分层与边界

```mermaid
flowchart TB
    ContractsCore["contracts/core: 零 I/O 纯值 DTO / ID / CancelToken / AbortScope"]
    Core["durable/core: 重导出纯 DTO + TaskEnvelopeState + Storage Port"]
    PlatformCore["backend/platform/core: Clock::sleep_until / SimClock / MonotonicCounter / WatchCancelHandle"]
    Engine["durable/engine: 扁平合并提交线 / 纯同步 Typestate Tx / PublishedSnapshot / DocumentWatch / 统一有界调度核"]
    Sqlite["durable/sqlite: SqliteStorage 单一生产与 :memory: 适配器"]

    Core --> ContractsCore
    Engine --> Core
    Engine --> PlatformCore
    Sqlite --> Core
```

- **纯 DTO 归属 `contracts/core`**：`ConversationRecord`、`EntryRecord`、`EntryDraft`、`EntryHead`、`ContextEdit`、`ModelMessage`（及其计费值类型 `ModelUsage` / `PicoUsd`）、`ScanOrder`、`EntryPageQuery`、`Cursor`、`Page`、`SubmissionStatus`、`TaskRecord`、`TaskEnvelopeState`、`TaskStatus`、`AbortScope` 与 `CancelToken` 均由 `contracts/core` 唯一定义；`durable/core` 原样 `pub use` 并补充存储端口 Trait 与内部任务图纯逻辑，避免纯协议包反向依赖后端 Crate。`TaskRecord` 直接持有强类型 `envelope: TaskEnvelopeState` 与冷数据 `memos: Arc<BTreeMap<String, JsonValue>>`，取消冗余 `status` 字段并改为 `record.status() -> TaskStatus` 派生，彻底消灭状态漂移与热路径 JSON 反序列化。
- **`backend/platform/core` 基础原语**：提供带 `sleep_until(deadline_ms)` 的 `Clock` Trait（`SystemClock` 与虚拟时钟 `SimClock` 双实现）、基于 `checked_add(1)` 的 `MonotonicCounter`（拒绝以 `saturating_add` 掩盖单调序号溢出），以及基于 `tokio::sync::watch` 的 `WatchCancelHandle` / `WatchCancelSignal` 实现（驱动 `contracts/core` 的零 `tokio` `CancelToken`）。
- **`durable/engine`**：承载单写扁平合并提交参与者（`Session`）、纯同步消费式两阶段事务（[ADR-0007](/docs/adr/0007-flat-combining-sync-typestate-commit-line.md)）、无锁只读快照与延迟流覆盖图层（`PublishedSnapshot` + `DeferredOverlay`）、后台 `Deferred` 定时刷盘、文档增量观察（`DocumentWatch`）与统一参数化有界任务调度器（[ADR-0008](/docs/adr/0008-unified-bounded-task-scheduler.md)）。
- **`durable/sqlite`**：单一 SQLite 存储适配器（[ADR-0005](/docs/adr/0005-single-sqlite-storage-backend.md)），文件模式采用单写连接加多只读 WAL 连接池，`:memory:` 模式自动回退单连接；全表启用 `STRICT`，打开数据库时强制校验 `schema_version == 1`（Fail-Closed）；通过 `SqliteOptions { synchronous: Normal | Full, managed_checkpoint: bool }` 配置同步级别与后台 WAL checkpoint（默认 `Normal` 在系统断电时可能丢失最近已提交事务；`BackendRuntime::open_sqlite_with_options` 默认启用 `managed_checkpoint: true`，关闭 `wal_autocheckpoint` 并由后台 `CheckpointWorker` 周期执行 `PRAGMA wal_checkpoint(PASSIVE)`，在高水位 `256` 帧、每 `8` 轮周期或关闭时升级为 `PRAGMA wal_checkpoint(TRUNCATE)` 以防止 WAL 文件无限膨胀）；全库建立零全表扫描（Zero-SCAN）部分与覆盖索引，包括 `conversations` 的 `idx_conversations_owner` / `idx_conversations_owner_task`、`entries` 的 `idx_entries_active_heads`、`tasks` 标量列 `sleep_until` / `join_policy` / `abandon_on_restart` 及 `idx_tasks_conv_non_terminal` / `idx_tasks_non_terminal` / `idx_tasks_sleep_until`、`submissions` 的幂等部分唯一索引 `idx_submissions_conv_req_unique` 与 `idx_submissions_active_status`、`documents` 的标量 `(scope_kind, scope_id)` + `CHECK` 约束与双活跃部分唯一索引（`idx_documents_active_keyed`、`idx_documents_active_singleton`）及 `idx_documents_addr_history`，以及 `WITHOUT ROWID` 聚簇表 `document_revisions` 的覆盖索引 `idx_doc_revs_base_latest`；`entries.edits_json` 无编辑时存 `NULL`；`resolve_root_conversation_id` 以单条 `WITH RECURSIVE` CTE（内置深度上限 `1024` 防环）一次往返解析根会话；不开启运行期 `FOREIGN KEY` 与空转 `PRAGMA foreign_key_check`，由单写 `WorkingSet`、`STRICT`、`CHECK`、唯一索引与 `PRAGMA integrity_check` 共同保障完整性。
- **单写约束**：同一个 SQLite 数据库文件同一时刻仅允许一个活跃写 `Session` 实例；只读观察实例须以 `read_only: true` 打开。

---

## 3. 核心持久模型与单写提交线

### 3.1 五类持久记录与双树分离

存储层仅维护 **5 类持久化记录**：`Conversation`、`Entry`、`Task`、`Submission` 与 `Document`。

- **全局单调不可复用 ID**：五类记录共享全局单调递增序列（启动通过 `Storage::next_counters()` 汇总各表最大 ID 并经 `MonotonicCounter` 以 `checked_add(1)` 严格递增分配），跨表与跨重启永不复用、永不倒退；逻辑提交序号 `Seq` 随每次提交严格递增。
- **身份文本校验**：Task kind、Request ID、Document kind 与 Document key 拒绝 NUL 字符；Request ID、`DocumentAddress` 的 `kind` 与非空 `key` 禁止为空字符串（Rust `String` 由编译期 UTF-8 保证不含孤立代理项），`DocumentAddress` 通过私有字段、`try_new` 与自定义 `Deserialize` 在类型边界守住构造不变量。
- **历史父子树、根会话标识与运行所有权树分离**：`ConversationRecord` 在创建时固化两条互不干扰、永不可变的边：历史分叉边 `parent(conversation_id, at_entry_id)`（只管历史条目可见性）与运行所有权边 `owner(conversation_id, task_id)`（只管并发取消与排空），并持久化 `root_conversation_id`（`effective_root_id()` 在跨重启与多层分叉后恒指向顶层根会话）。
- **不可变条目与分叉遍历**：已提交 `Entry` 永不修改或物理删除；任务写入的条目记录 `by_task_id`，支持 `head = SelfEntry` 在分配新 `EntryId` 的同一事务内指向自身。读取分叉会话可见条目时沿 `parent` 链向上追溯，每跳受累计 `min(parent.at)` 截断，去重后按 `EntryId` 升序返回。

### 3.2 状态文档、懒迁移与分叉原子复制

状态文档以严格 JSON 落盘，增量与折叠协议复用 [pcode-delta 协议规格](./delta-protocol.md)（其中 `contracts/delta` 的 `diff_revisions` 采用基于固定探针的有界 `overlap` 扫描与 `MAX_DELTA_OPERATIONS = 4_096` 上限回退 `Op::ReplaceRoot`，保障线性时间复杂度）：

| 维度 | 取值 | 规则说明 |
| --- | --- | --- |
| 作用域 | `Session` / `Conversation` / `Task` | 均支持单例与按 `key` 寻址的 Family |
| 修订历史 | `Latest` / `Rewindable` | 仅 `Conversation` 文档可设为 `Rewindable`；其余恒为 `Latest` |
| 分叉策略 | `Current` / `Initial` / `AsOf` | 仅 `Conversation` 文档可选；`AsOf` 依赖历史回溯，仅允许搭配 `Rewindable` |

- **显式创建与 Base/Delta**：仅事务内 `create_doc` 初始化缺失地址；只读与观察接口读缺失地址返回 `None`。首次创建与版本迁移必须写完整 `Base`，常规修改按 `checkpoint_when` 决策写 `Base` 或 `Delta`。
- **访问驱动迁移**：启动时不扫描全库迁移。只读旧版本文档仅在内存执行 `migrate` 不写盘；下次事务写访问必落盘当前版本完整 `Base`；遇到更高存储版本直接报错拒绝。
- **空闲驱逐与任务退役**：未被观察且无未落盘暂存变更的文档空闲超过 `document_retention_ms`（默认 10 分钟，`0` 立即可驱逐）后卸载缓存。任务文档随任务进入 `Terminal` 原子退役（`Completing` 保持期间仍可读）。
- **分叉原子复制**：分叉在单次提交内由存储层 `document.copy` 复制父文档——`Current` 取当前已提交值，`AsOf` 取包含分叉点条目 `E` 的那次提交最终态，`Initial` 不复制；同一事务内若既复制某源文档又修改或退役该源文档，提交必须拒绝。

### 3.3 扁平合并提交线、纯同步 Typestate 事务与只读分流

核心纪律是 **Effect Sandwich** 与 **读写物理分流**：一切外部 I/O 严格留在事务之外；所有纯只读查询（`snapshot_doc`、`get_entry`、`scan_entries`、`conversation_view` 等）直连无锁 `PublishedSnapshot`（合并 `DeferredOverlay` 确保写后即读与延迟流零延迟可见）与 SQLite 只读 WAL 连接池，禁止借道写提交线。

```mermaid
flowchart LR
    Effect["事务外执行外部 I/O"]
    Channel["有界写通道 (256)"]
    Actor["Commit Actor 单写线程: 独占 WorkingSet"]
    Read["ReadTx: 纯同步读 WorkingSet / 冷加载"]
    Write["WriteTx: 纯同步暂存 TxStaging 写入"]
    Snap["PublishedSnapshot + DeferredOverlay + WAL 只读池"]

    Effect --> Channel
    Channel --> Actor
    Actor --> Read
    Read -->|"消费 self 转换"| Write
    Write -->|"批量落盘后原子替换"| Snap
```

1. **扁平合并、组内叠加与有界懒加载工作集**：写请求通过有界 `mpsc` 通道（上限 `MAX_OUTSTANDING = 256`）投递给常驻提交参与者线程；drain 队列时优先攒齐写批次，将非屏障管理消息（`EvictIdleDocs`、`WatchDoc` 注册）推迟至本轮组提交发布后处理。参与者一次性排空当前积压请求，在单线程独占的 `WorkingSet` 上按纯同步 `ReadTx`（内部 `RefCell` 读缓存，由 `await_holding_refcell_ref = "forbid"` 静态守护；提供零拷贝 `ReadTx::find_doc_id` 直接命中 `deferred_by_addr` / `addr_index` / `hot_docs`）`-> WriteTx` 顺序执行；`WorkingSet` 启动时仅对活跃会话、活任务与活跃文档执行懒加载冷启动预热，并对 `entry_meta`（上限 `65_536`）、单文档 `rewind_history`（上限 `64`）与空闲会话缓存（上限 `256`）实施有界驱逐；同组内已暂存但尚未落盘的 `submissions`、`submissions_by_request`、`tasks` 与 `entries` 通过 `GroupOverlay` 立即对后续同组 `ReadTx` 查询可见，彻底消除扁平合并组提交脑裂；每笔请求先作用于局部 `TxStaging` 叠加层，若回调返回业务错误则直接丢弃，对 `WorkingSet` 与数据库零污染。
2. **编译期彻底阻断事务内异步挂起**：`Session::commit` 仍返回 `Future` 不阻塞 Tokio 工作线程，但其事务闭包为纯同步 `FnOnce(ReadTx<'_>) -> Result<CommitDecision<R>, SessionError>`，在编译期同时禁止写后读与事务内任何 `.await` 外部 I/O（见 [ADR-0007](/docs/adr/0007-flat-combining-sync-typestate-commit-line.md)）。
3. **快慢双路径落盘与前缀持久性**：整组已校验批次以零拷贝 `&[&[StorageWrite]]` 切片走单事务无 `SAVEPOINT` 乐观快路径落盘并单次更新 `meta.last_seq`；仅当存储返回 `StorageRefusal` 时整组回滚并按逐批慢路径重放，提交并先发布已落盘合法前缀快照与通知，再毒化剩余批次与实例。
4. **净效果合并、持久化快照与有界观测**：同组内针对同一任务或提交的重复写入自动折叠；`PublishedSnapshot` 内部使用 `ArcSwap` 包裹 `rpds::RedBlackTreeMapSync` / `RedBlackTreeSetSync`，整组应用增量后仅执行单次 `ArcSwap::store`（快照克隆复杂度 $O(\log N)$）；`ObserverRegistry` 通过有界通道广播 `Arc<CommitPublication>`，慢消费者滞后时触发重同步防止 OOM；`watch_registry` 与 `observer_registry` 锁中毒一律 Fail-Closed 毒化实例。

### 3.4 `Deferred` 提交与 `Session` 级后台定时刷盘

高频且崩溃丢失可接受的流式更新可显式标记 `Deferred { within_ms }`，严格限定**仅修改既有 `Latest + Initial` 会话文档**的提交。暂存增量在内存通过 `PendingOps` 执行增量合并（delta coalescing）并先同步写入 `DeferredOverlay` 对只读快照与观察者零延迟可见，同时记录 `deadline_ms`：

- **归属 `Session` 层的后台定时器**：`ensure_deferred_timer` 在存在暂存文档且会话处于 `Open` 时启动单实例后台刷盘任务（配合 `DeferredTimerGuard`），基于注入的 `Clock::sleep_until(earliest_deadline)` 精确等待最早到期项，无需依赖 `TaskScheduler` 或 `on_wake`，在虚拟时钟 `SimClock::advance_ms()` 下 100% 确定性触发。
- **刷盘条件**：1）`deadline_ms` 到期；2）任意常规提交触及该文档（含只读触及）；3）显式调用 `flush_deferred()`；4）调用 `close()`；5）触发缓存驱逐或版本重载。
- 暂存操作仅在常规提交通过全部校验并逻辑准入后摘除；失败或被拒时完好保留。

### 3.5 生命周期、只读守卫与三类必毒化故障

```mermaid
stateDiagram-v2
    [*] --> Open
    Open --> Closing: "close() 封锁准入并触发 subscribe_close"
    Open --> Poisoned: "Refused / 存储错误 / 回执短缺"
    Closing --> Closed: "暂存刷盘与在途提交排空"
    Closing --> Poisoned: "收尾刷盘或存储提交失败"
    Poisoned --> Closed: "close() 完成清理"
```

- **三类必毒化故障**：`CommitOutcome::Refused`、存储未知报错或回执短缺时，必须先按线序发布已收到回执的合法前缀，再拒绝剩余批次、清空缓存与暂存队列、以 `WatchEnd::Failed` 终结全部观察者并永久进入 `Poisoned`。
- **`read_only` 完整守卫**：`read_only: true` 时，`reconcile_on_open()` 跳过恢复写入，`resume()` 与所有写/推进/唤醒/投递入口返回 `ReadOnlySession` 且保持实例健康，`wake()` 恒返回非活跃。

### 3.6 存储契约与 `DocumentWatch`

`Storage` 仅暴露单一写入口 `commit(batches: &[&[StorageWrite]], receive)`：正常路径采用零 `SAVEPOINT` 单事务批量执行并单次更新 `meta.last_seq`，`apply_task` 与 `apply_submission` 使用单条 `ON CONFLICT(id) DO UPDATE` 消除 `INSERT OR REPLACE` 写放大——其中 `apply_task` 同步持久化 `version` 与 `input_json` 及全部可变列，配合组内净效果折叠保障磁盘任务迁移无损落盘；`WorkingSet` 已校验路径跳过冗余前置查询与全量文档物化；遇确定性 refusal 时回滚并逐批重放合法前缀，释放存储连接锁后再同步调用 `receive(index, seq)`。文件模式 SQLite 后端开启 `WAL`、`synchronous`（默认 `NORMAL`）、`temp_store = MEMORY` 与 `busy_timeout = 5000`，以单写连接配合多只读 WAL 连接池服务并发只读；`:memory:` 模式自动回退单连接。全部 `scan_*`、`find_document_by_address` 与 `query_documents` 均按游标与 `DocumentPoint`（`Current` / `At(seq)`）下推 SQL 过滤与索引命中，文档物化基于 `WITHOUT ROWID` 聚簇修订表直接从最新 `is_base = 1` 修订起算。

`DocumentWatch` 从 `PublishedSnapshot`（含 `DeferredOverlay`）原子捕获基线并登记订阅（零丢帧）；`start()` 前帧经 `PendingOps` 折叠缓冲；任务文档退役后交付退役帧并以 `Ended` 结束。

---

## 4. 六态持久任务、统一有界调度核与信号机制

### 4.1 六态生命周期与 `TaskRuntime` 两阶段提交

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

- **`TaskRuntime::commit_with_read`**：采用纯同步两阶段回调，内部先完成 `ended`、`Terminal`/`Completing` 与 `abort_mode` 守卫，再将 `&ReadTx` 与当前 `&TaskRecord` 交给读闭包预读，最终消费转换至 `WriteTx` 原子写回状态与可选 `NextTaskState`（供上层 `ExtensionCommitBatch` 在零 TOCTOU 下单事务原子提交）。
- **实时 `CancelToken`**：每次任务调用均创建独立 `WatchCancelHandle` 并挂载在 `TaskRuntime::cancel_token()` 上；一旦收到 `abort_requested` 或调度器进入 `Closing`，立即广播取消信号毫秒级唤醒飞行中任务；调用结束时 `mark_ended()` 同步触发取消防止泄漏。

### 4.2 统一参数化有界 `TaskScheduler` 与 Panic 自愈

`TaskScheduler` 将单步与并发执行统一为单一参数化核心（`step_up_to(limit)`，见 [ADR-0008](/docs/adr/0008-unified-bounded-task-scheduler.md)），并通过互斥模式守卫禁止混跑：

1. **确定性单步入口（`step_once` / `run_until_idle`）**：调用 `step_up_to(1)` 并等待该任务完成；若后台并发驱动正在运行，立即返回 `SchedulerModeConflict`。
2. **生产并发驱动入口（`resume()`）**：循环调用 `step_up_to(max_concurrency)`，在单次提交内批量原子预留所有就绪任务并投递至 `tokio::task::JoinSet` 并发执行；若存在活跃单步调用，返回 `SchedulerModeConflict`。
3. **有界活跃任务图（`ActiveTaskGraph`）**：通过 `Session::observe_commits()` 仅驻留非 `Terminal` 活跃任务，按所有权边维护普通活跃子工作引用计数；当最后一个子工作终结使计数归零时，在同一提交事务内复用 `ActiveTaskGraph` 增量更新边关系直接将父任务从 `Completing` 推进至 `Terminal` 并退役任务文档，消除历史任务内存泄漏与 $O(N \cdot \text{depth})$ 循环重建。
4. **Panic 隔离自愈与 `DurableEventSink` 上报**：`JoinSet` 强制维护 `tokio::task::Id -> TaskId` 映射；任务协程发生 Panic 栈展开被 `JoinError::is_panic()` 捕获后，自动提交 `TaskOutcome::Faulted` 结算事务、执行终态清理并经 `DurableEventSink` 向宿主（如 `Harness` 的 `Reporter`）发射 `DurableEvent`；迁移失败、任务版本过新与存储故障均通过 `DurableEventSink` 统一上报，并发驱动循环遇底层调度致命错误时绝不静默退出。

### 4.3 严格四步无死锁 `close()`

1. 持锁原子切换生命周期为 `Closing` 并取出 `driver_handle`，拒绝一切新预留。
2. **释放全部内部锁后**，调用 `cancel_all_in_flight()` 广播触发全部 `WatchCancelHandle`，并等待驱动任务与所有飞行中调用/`active_steps` 彻底排空（杜绝持锁等任务、任务反等锁的死锁，以及飞行中提交覆盖退回 `Pending` 的状态）。
3. 若会话非只读且未毒化，原子将仍处 `Running` 的任务写回 `Pending`（**不递增 `restarts`**）。
4. 切换为 `Closed`、清空 `LiveMirror` 并调用 `session.close()`。

### 4.4 `abandon_on_restart` 水位线防误杀与 `limits_restarts` 委托

- **打开水位线快照**：`reconcile_on_open()` 在将遗留 `Running` 任务写回 `Pending` 时锁定重启前最大任务 ID `open_watermark_task_id` 与遗留候选集合 `abandon_candidates`。首次调度 Pass 仅处置该快照内的任务，杜绝重开后、首次调度前新创建的 `abandon_on_restart` 任务被误杀；`compute_wake()` 将待处理放弃 Pass 计入 `active`。
- **`limits_restarts` 策略委托**：`SchedulerOptions::limits_restarts: Option<LimitsRestartsFn>` 允许上层按任务 `kind` 接管重启上限处置（默认所有任务由调度器兜底为 `Faulted(restart_limit)`）；上层可为需要保留已答复运行或自写错误结果的内置工作流返回 `false`。
- **异常重启与豁免**：崩溃重开时对非 `abandon_on_restart` 的残留 `Running` 递增 `restarts`；正常 `close()` 不递增。豁免谓词 `is_abandon_exempt` 可保护处于无副作用阶段的父任务子工作。

### 4.5 串行 `on_wake` 通知器与无丢唤醒等待

- **防 ABA 乱序与防重入 `WakeNotifier`**：内部维护单调 `MonotonicCounter` 票据与 `highest_accepted_ticket`。`publish(ticket, wake, callback)` 丢弃过期旧票据、合并重复 `Wake`，并在**释放内部互斥锁后**通过单循环串行投递回调（配合 `DeliveringGuard` 异常复位），彻底消除多线程竞态下旧 `Wake` 覆盖新 `Wake` 与回调重入死锁。
- **先订阅后读取的 `wait_for_task`**：严格执行「先调用 `observe_commits()` 订阅 -> 再读 `get_task_published(task_id)` 判断是否已终态 -> 循环监听匹配终态事件」；同时响应 `WatchEnd::Ended | Stopped` 返回 `SessionClosed`、`WatchEnd::Failed` 返回 `SessionFailed`，杜绝丢失唤醒与永久挂起。非只读暂停态下调用 `wait_for_task` 自动触发 `resume()`。

### 4.6 所有权树、`Completing` 写分离与信号休眠

- **普通活跃子工作与防环**：遍历穿透 `task-owned` 子会话与非后台子任务，遇 `background` 止步；`Waiting` 支持 `FailFast`、`AllSettled` 与 `Any`，沿「等待边 + 所有权边」检测并拒绝成环。
- **`Completing` 写分离**：终态决定时刻若仍有普通活跃子工作，先落 `Completing` 并立即落盘结果条目（非 `Completed` 构成取消意图并级联中止子工作）；任务文档退役与唤醒外部等待者延迟至子工作排空后的最终 `Terminal` 提交。
- **最近取消祖先与非递归遍历**：多祖先同时取消时继承最近祖先的 `AbortReason`；所有祖先链遍历采用非递归迭代。
- **信号构建在活任务 `Memo` 上**：键格式为 `sys.signal.<name>/<key>`，随任务进入 `Completing`/`Terminal` 自动原子清理；唤醒优先级严格按 `Signal` > `Expired` > `Time` > `Tasks`；信号投递在事务写阶段经 `WriteTx::deliver_signal()` 原子落盘。
