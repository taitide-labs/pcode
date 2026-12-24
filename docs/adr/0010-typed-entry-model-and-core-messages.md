# `EntryRecord.model` 与 `DerivedContext` 强类型化及消息原语下沉 `contracts/core`

Status: accepted

将标准 LLM 消息值类型（`ModelMessage` 及其子类型）与计费值类型（`ModelUsage`、`ModelCost`、`PicoUsd`）下沉至 `contracts/core` 并由 `contracts/model` 原样重导出；同时将 `EntryRecord.model`、`EntryDraft.model`、`ContextEdit::Replace.messages` 与 `DerivedContext.messages` 强类型化为纯 `ModelMessage`，彻底移除弱类型 `JsonValue` 承载与 `Custom(Arc<JsonValue>)` 兜底变体。

此前 `EntryRecord.model` 与 `DerivedContext.messages` 以 `Vec<JsonValue>` 存储消息，不仅破坏 *Parse, Don't Validate* 导致 `Prepare` 与 `Request` 阶段在热路径重复解析全量历史（在 5000 轮深度下产生约 164.7 MB 单轮堆分配放大），还引入 `ParsedMessage` 弱类型嗅探。将强类型消息值类型置于 `contracts/core` 后，`Durable` 平台引擎仍保持对提示词与模型路由的完全无感知（仅按强类型值序列化落盘），同时在入站边界一次性完成解析，非标扩展与 UI 元数据统一收敛至 `EntryRecord.data`。

## 备选方案

- **在 `DerivedContext` 中保留 `Custom(Arc<JsonValue>)` 兜底变体**：导致核心上下文派生与所有消费者持续分叉处理弱类型 JSON，违背 *Parse, Don't Validate* 且模糊了 `model`（模型可见消息）与 `data`（应用与扩展元数据）的边界。
- **让 `contracts/core` 反向依赖 `contracts/model`**：破坏 `contracts/delta -> contracts/core -> contracts/model -> contracts/extension` 的单向协议依赖 DAG。

## 影响

- `ModelMessage` 及其子类型依靠 `serde` 默认行为忽略未知字段，**严禁**添加 `#[serde(deny_unknown_fields)]`，确保对模型厂商扩展字段与历史数据的前向兼容。
- `contracts/model` 保持对所有消息与计费类型的 `pub use` 重导出，下游消费者无需感知物理归属迁移。
- `ContextWindowCache` 对外返回不可变 `Arc` 共享视图，消除热路径整段消息与条目深拷贝。
