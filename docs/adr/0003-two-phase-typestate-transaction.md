# Session 事务采用两阶段消费式 Typestate 回调

Status: accepted

`Session` 提交 API 采用两阶段消费式 Typestate：事务先以 `ReadTx<'tx>` 执行异步按键读取（经过 `KeyTouchGate` 等待、`admit` 与 `signal` 预检），再消费自身转换为纯同步无 `async` 的 `WriteTx<'tx>` 执行所有写入，并借生命周期 `'tx` 限制句柄与文档草稿不可逃逸回调。

原版 `pi-durable`（TypeScript）仅靠单一 `async (tx) => ...` 回调与文档警告防范 `ReadAfterWrite`、草稿逃逸、回调内 `await` 外部 I/O 与读快照死锁；Rust 借用检查与仿射类型可在保持 100% 运行时等价的前提下，将上述全部运行时陷阱前移为编译期错误，契合信任倒金字塔 L1。

## 备选方案

- **1:1 复刻 TypeScript 单一 `async` 事务闭包**：无法在编译期阻断写后读、写期异步外部副作用与逃逸草稿，只能退回到运行时报错。
- **完全同步的事务回调（无 `async` 读阶段）**：无法兼容 `GroupCommit` + `KeyTouchGate` 在未发布键上的异步等待以及按需冷加载文档。

## 影响

- 所有需要外部 I/O 的调用必须严格留在事务闭包之外（Effect Sandwich），由类型系统强制执行 `session:INV-04`。
- `ReadTx` 返回的已提交记录与文档快照均为不可变共享引用，彻底消除调用方误改内部缓存的风险。
