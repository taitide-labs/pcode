# 通过版本化契约包 `contracts/extension` 隔离外置扩展边界

Status: accepted

独立设立版本化契约包 `contracts/extension` 定义扩展、工具、钩子与自定义任务的稳定协议及 JSON Schema；持久化状态仅保存 `(name, version)` 与严格 JSON，`ExtensionRegistry` 统一管理进程内独立 Crate 扩展与经 `harness/adapters/` 代理的外置独立升级扩展。

外置扩展需要独立打包、独立发版与热重载，不能依赖 `harness` 内部实现；仅绑定名称、版本号与 JSON 契约既对齐 `pi-durable` 恢复语义（版本升级走 `migrate`，缺失时安全进入 `blocked`/`orphaned`），又使内核对进程内或进程外（IPC/WASM）传输完全无感。

## 备选方案

- **扩展直接依赖 `pcode-harness` 内部类型并静态编译耦合**：无法支持完全外置打包与独立升级，且内核内部重构会破坏全部扩展。
- **在内核直接硬编码某种 RPC/WASM 运行时**：会把传输实现耦合进纯领域内核，违背 `domain-no-std-io` 边界。

## 影响

- `contracts/extension` 仅暴露纯协议类型与 Trait，禁止包含任何传输、进程管理或文件系统实现。
- 外置扩展的进程通信或沙箱宿主适配器统一收敛在 `backend/contexts/harness/adapters/`，内核与三内置任务无需改动。
