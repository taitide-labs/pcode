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
    ContractsCore["contracts/core: 零 I/O 纯值 DTO / ID / CancelToken / AbortScope"]
    Core["durable/core: 重导出纯 DTO + TaskEnvelopeState + Storage Port"]
    PlatformCore["backend/platform/core: Clock::sleep_until / SimClock / MonotonicCounter / WatchCancelHandle"]
    Engine["durable/engine: Session 单写提交线 / Typestate Tx / Group Commit / DocumentWatch / 并发 TaskScheduler"]
    Sqlite["durable/sqlite: SqliteStorage 单一生产与 :memory: 适配器"]

    Core --> ContractsCore
    Engine --> Core
    Engine --> PlatformCore
    Sqlite --> Core
```

- **纯 DTO 归属 `contracts/core`**：`EntryRecord`、`EntryDraft`、`EntryHead`、`ContextEdit`、`ScanOrder`、`EntryPageQuery`、`Cursor`、`Page`、`SubmissionStatus`、`TaskRecord`、`TaskStatus`、`AbortScope` 与 `CancelToken` 均由 `contracts/core` 唯一定义；`durable/core` 原样 `pub use` 并补充存储端口 Trait 与内部任务信封状态机，避免纯协议包反向依赖后端 Crate。
- **`backend/platform/core` 基础原语**：提供带 `sleep_until(deadline_ms)` 的 `Clock` Trait（`SystemClock` 与虚拟时钟 `SimClock` 双实现）、基于 `checked_add(1)` 的 `MonotonicCounter`（拒绝以 `saturating_add` 掩盖单调序号溢出），以及基于 `tokio::sync::watch` 的 `WatchCancelHandle` / `WatchCancelSignal` 实现（驱动 `contracts/core` 的零 `tokio` `CancelToken`）。
- **`durable/engine`**：承载单写提交线（`Session`）、消费式两阶段事务（[ADR-0002](../../../docs/adr/0002-two-phase-typestate-transaction.md)）、后台 `Deferred` 定时刷盘、文档增量观察（`DocumentWatch`）与双模六态任务调度器（`TaskScheduler`）。
- **`durable/sqlite`**：单一 SQLite 存储适配器（[ADR-0005](../../../docs/adr/0005-single-sqlite-storage-backend.md)），生产使用文件数据库，测试与确定性仿真使用 `SQLite :memory:` 叠加薄故障注入装饰器。
- **单写约束**：同一个 SQLite 数据库文件同一时刻仅允许一个活跃写 `Session` 实例；只读观察实例须以 `read_only: true` 打开。

---

## 3. 核心持久模型与单写提交线

### 3.1 五类持久记录与双树分离

存储层仅维护 **5 类持久化记录**：`Conversation`、`Entry`、`Task`、`Submission` 与 `Document`。

- **全局单调不可复用 ID**：五类记录共享全局单调递增序列（启动通过 `Storage::next_counters()` 汇总各表最大 ID 并经 `MonotonicCounter` 以 `checked_add(1)` 严格递增分配），跨表与跨重启永不复用、永不倒退；逻辑提交序号 `Seq` 随每次提交严格递增。
- **身份文本校验**：Task kind、Request ID、Document kind 与 Document key 拒绝 NUL 字符与孤立 UTF-16 代理项；Request ID 与 Document key 禁止为空字符串。
- **历史父子树与运行所有权树分离**：`Conversation` 在创建时固化两条互不干扰、永不可变的边：历史分叉边 `parent(conversation_id, at_entry_id)`（只管历史条目可见性）与运行所有权边 `owner(conversation_id, task_id)`（只管并发取消与排空）。
- **不可变条目与分叉遍历**：已提交 `Entry` 永不修改或物理删除；任务写入的条目记录 `by_task_id`，支持 `head = SelfEntry` 在分配新 `EntryId` 的同一事务内指向自身。读取分叉会话可见条目时沿 `parent` 链向上追溯，每跳受累计 `min(parent.at)` 截断，去重后按 `EntryId` 升序返回。

### 3.2 状态文档、懒迁移与分叉原子复制

状态文档以严格 JSON 落盘，增量与折叠协议复用 [pcode-delta 设计](../../../contracts/delta/DESIGN.md)：

| 维度 | 取值 | 规则说明 |
| --- | --- | --- |
| 作用域 | `Session` / `Conversation` / `Task` | 均支持单例与按 `key` 寻址的 Family |
| 修订历史 | `Latest` / `Rewindable` | 仅 `Conversation` 文档可设为 `Rewindable`；其余恒为 `Latest` |
| 分叉策略 | `Current` / `Initial` / `AsOf` | 仅 `Conversation` 文档可选；`AsOf` 依赖历史回溯，仅允许搭配 `Rewindable` |

- **显式创建与 Base/Delta**：仅事务内 `create_doc` 初始化缺失地址；只读与观察接口读缺失地址返回 `None`。首次创建与版本迁移必须写完整 `Base`，常规修改按 `checkpoint_when` 决策写 `Base` 或 `Delta`。
- **访问驱动迁移**：启动时不扫描全库迁移。只读旧版本文档仅在内存执行 `migrate` 不写盘；下次事务写访问必落盘当前版本完整 `Base`；遇到更高存储版本直接报错拒绝。
- **空闲驱逐与任务退役**：未被观察且无未落盘暂存变更的文档空闲超过 `document_retention_ms`（默认 10 分钟，`0` 立即可驱逐）后卸载缓存。任务文档随任务进入 `Terminal` 原子退役（`Completing` 保持期间仍可读）。
- **分叉原子复制**：分叉在单次提交内由存储层 `document.copy` 复制父文档——`Current` 取当前已提交值，`AsOf` 取包含分叉点条目 `E` 的那次提交最终态，`Initial` 不复制；同一事务内若既复制某源文档又修改或退役该源文档，提交必须拒绝。

### 3.3 两阶段事务、Group Commit 与 RAII `FlusherGuard`

核心纪律是 **Effect Sandwich**：一切外部 I/O 只在事务外执行，再通过极短的原子提交把状态变化落盘。

```mermaid
flowchart LR
    Effect["事务外执行外部 I/O"]
    Read["ReadTx: 异步读 + KeyTouchGate + 预检"]
    Write["WriteTx: 纯同步无 async 暂存写入"]
    Line["Commit Line: Group Commit + FlusherGuard + 线序发布"]

    Effect --> Read
    Read -->|"消费 self 转换"| Write
    Write --> Line
```

1. **决策串行、落盘重叠**：上一批 `Storage::commit` 在途时，后续事务回调可重叠运行并将准入结果合并为下一批 `Storage::commit([A, B, ...])`，每条提交保有独立 `Seq` 与历史切点。
2. **`KeyTouchGate` 隔离未落盘键**：任意作业首次触及未发布提交写过的键时，等待该提交落盘并发布后再继续，确保绝不观察未落盘状态。
3. **RAII `FlusherGuard` 与让出发布**：落盘后批内提交按严格线序逐条发布，在相邻两条发布间释放内部锁并调用 `tokio::task::yield_now()`；`FlusherGuard` 确保跨越让出期间 `flusher_running` 保持 `true`，并在正常结束、异常或互斥锁毒化路径下严格复位与唤醒等待者。
4. **背压上限**：未交付结果的已准入作业上限为 `MAX_OUTSTANDING = 256`，超限时提交线背压暂停。

### 3.4 `Deferred` 提交与 `Session` 级后台定时刷盘

高频且崩溃丢失可接受的流式更新可显式标记 `Deferred { within_ms }`，严格限定**仅修改既有 `Latest + Initial` 会话文档**的提交。暂存增量在内存通过 `PendingOps` 先对观察者可见，同时在 `DeferredDoc` 记录 `deadline_ms`：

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

`Storage` 仅暴露单一写入口 `commit(batches, receive)`：以 `SAVEPOINT` 按序原子落盘每批，遇确定性 refusal 即回滚并提交此前合法前缀，释放存储连接锁后再同步调用 `receive(index, seq)`。只读查询经 `spawn_blocking` 卸载。SQLite 后端开启 `WAL` 与 `busy_timeout = 5000`，全部 `scan_*` 游标分页下推 SQL `WHERE`/`ORDER BY`/`LIMIT`，文档物化直接从最新 `is_base = 1` 修订起算。

`DocumentWatch` 在提交线持锁期间原子捕获基线并登记订阅（零丢帧）；`start()` 前帧经 `PendingOps` 折叠缓冲；任务文档退役后交付退役帧并以 `Ended` 结束。

---

## 4. 六态持久任务、双模并发调度与信号机制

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

- **`TaskRuntime::commit_with_read`**：在既有 `commit` 之外新增两阶段事务入口，内部先完成 `ended`、`Terminal`/`Completing` 与 `abort_mode` 守卫，再将 `&ReadTx` 与当前 `&TaskRecord` 交给读闭包预读，最终消费转换至 `WriteTx` 原子写回状态与可选 `NextTaskState`（供上层 `ExtensionCommitBatch` 在零 TOCTOU 下单事务原子提交）。
- **实时 `CancelToken`**：每次任务调用均创建独立 `WatchCancelHandle` 并挂载在 `TaskRuntime::cancel_token()` 上；一旦收到 `abort_requested` 或调度器进入 `Closing`，立即广播取消信号毫秒级唤醒飞行中任务；调用结束时 `mark_ended()` 同步触发取消防止泄漏。

### 4.2 双模 `TaskScheduler` 与并发驱动

`TaskScheduler` 提供严格互斥的两种运行模式，禁止混跑：

1. **确定性单步模式（`step_once` / `run_until_idle`）**：供单元测试与确定性仿真按单步推进；若生产并发驱动正在运行，调用 `step_once()` 立即返回 `SchedulerModeConflict`。
2. **生产并发驱动模式（`resume()`）**：启动后台驱动任务，通过 `Session::observe_commits()` 维护内存活任务镜像 `LiveMirror`（无需每轮全表扫描）；每轮在单次提交内批量原子预留所有就绪任务（含待中止、唤醒与到期任务），通过 `in_flight: BTreeMap<TaskId, InFlightInvocation>` 严格防重后投递至 `tokio::task::JoinSet` 并发执行；若存在活跃单步调用，调用 `resume()` 同样返回 `SchedulerModeConflict`。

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
