# 持久事务采用两阶段消费式 Typestate 回调

Status: superseded by [0007-flat-combining-sync-typestate-commit-line.md](./0007-flat-combining-sync-typestate-commit-line.md)

提交线事务 API 采用两阶段消费式 Typestate：事务先以异步 `ReadTx<'tx>` 执行按键读取（经过 `KeyTouchGate` 等待、`admit` 与 `signal` 预检），再消费自身转换为纯同步无 `async` 的 `WriteTx<'tx>` 执行所有写入，并借生命周期 `'tx` 限制句柄与文档草稿不可逃逸回调。

单一 `async (tx)` 事务闭包只能靠运行时报错和文档约定防范写后读、草稿逃逸、写期异步外部 I/O 与读快照死锁；借助 Rust 借用检查与仿射类型，可将上述全部运行时陷阱前移为编译期错误。

## 备选方案

- **使用单一 `async` 事务闭包配合运行时状态检查**：无法在编译期阻断写后读、写期异步外部副作用与逃逸草稿，只能退回到运行时报错。
- **完全同步的事务回调**：无法兼容 Group Commit 与 `KeyTouchGate` 在未发布键上的异步等待以及按需冷加载文档。

## 影响

- 所有需要外部 I/O 的调用必须严格留在事务闭包之外（Effect Sandwich），由类型系统强制保证提交线零外部阻塞。
- `ReadTx` 返回的已提交记录与文档快照均为不可变共享引用，彻底消除调用方误改内部缓存的风险。
