# 单写扁平合并提交线与纯同步消费式 Typestate 事务

Status: accepted

`Durable` 引擎采用单写扁平合并提交参与者（Commit Actor）独占热工作集（`WorkingSet`）并对外暴露纯同步消费式 `ReadTx -> WriteTx` Typestate 事务回调；所有纯只读查询与增量观察通过不可变已发布快照（`PublishedSnapshot` 叠加未刷盘延迟流图层 `DeferredOverlay`）及 SQLite WAL 只读连接池无锁分流。

此前基于异步 `ReadTx` 与 `KeyTouchGate` 的重叠提交设计源自云端高延迟远程存储假设，与本仓锁定本地嵌入式 SQLite（[ADR-0005](./0005-single-sqlite-storage-backend.md)）失配，且导致同步 `WriteTx` 路径旁路门禁直读 SQLite 引发脏读覆盖与执行器阻塞。将热控制面收敛至单一顺序执行线程并把写事务回调收紧为纯同步函数，可在编译期彻底阻断事务内任何 `.await` 外部 I/O，同时在结构上消除 `KeyTouchGate`、回滚守卫与未落盘写竞争。

## 备选方案

- **保留异步 `ReadTx` 与 `KeyTouchGate` 并补齐全量写穿缓存**：需持续维护未发布键等待集合、跨异步挂起点的回滚守卫与重叠事务互斥锁，并发状态空间大且难以形式化证明。
- **在应用层实现乐观并发控制（OCC `ReadTx` + 键版本 Epoch 冲突重试）**：在本地微秒级 SQLite 场景下带来高额重试状态机与写偏斜验证复杂度，而 SQLite WAL 已原生提供可串行化快照隔离。

## 影响

- `Session::commit` 本身保持 `async fn`（经有界通道投递至提交参与者并返回结果，不阻塞 Tokio 工作线程），但其事务闭包为纯同步 `FnOnce(ReadTx<'_>) -> Result<CommitDecision<R>, SessionError>`，调用方在编译期无法在事务内发起异步 I/O。
- `WorkingSet` 仅由提交参与者单线程独占访问，业务校验与草稿叠加（`TxStaging`）完全在纯内存中执行；组提交按单事务无 `SAVEPOINT` 乐观快路径落盘，仅在存储返回 `StorageRefusal` 时整组回滚并逐批重放合法前缀，兼顾吞吐与前缀持久性。
- 文件模式 `SqliteStorage` 启用单写连接与多只读 WAL 连接池，`:memory:` 模式自动回退为单连接；所有只读查询禁止借道 `Session::commit`。
