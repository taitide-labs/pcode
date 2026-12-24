# `pcode-model` 正交模型协议契约规格

> 概念总览见 [架构总览](/docs/explanation/architecture.md)，接入实践见 [自定义模型提供方指南](/docs/guides/model-providers.md)。

## 定位

多供应商模型接入、原生请求载荷改写、推理块流式落盘与上下文窗口自适应压缩共同依赖一套稳定、零 I/O 的模型协议。`contracts/model`（包名 `pcode-model`）是全仓唯一的模型协议单一真相源（决策见 [ADR-0006](/docs/adr/0006-orthogonal-model-protocol-contract.md)），严格保持无网络栈、无异步运行时与无后端内部依赖。

```mermaid
flowchart LR
    Delta["contracts/delta"] --> Core["contracts/core"]
    Delta --> Model["contracts/model"]
    Core --> Model
    Model --> Ext["contracts/extension"]
    Model --> Harness["backend/contexts/harness/*"]
```

## 四块多模态消息模型

持久化转录、收件箱、生命周期钩子与模型请求共用同一套强类型四块内容模型（值类型定义于 `contracts/core` 并由 `contracts/model` 原样重导出，依靠 `serde` 默认忽略未知字段保持前向兼容，严禁 `#[serde(deny_unknown_fields)]`，见 [ADR-0010](/docs/adr/0010-typed-entry-model-and-core-messages.md)），并在角色层以编译期类型禁止非法块混装：

- **四类基础内容块**：
  - `TextBlock { text, text_signature }`
  - `ThinkingBlock { thinking, thinking_signature, redacted }`
  - `ImageBlock { data, mime_type }`
  - `ToolCallBlock { id, name, arguments, thought_signature, namespace, arguments_error }`
- **四类角色消息（`ModelMessage`）**：
  - `SystemMessage`：携带指令文本、有序段落列表 `sections: Vec<(String, Option<String>)>`（避免对象键序破坏扩展注册顺序）、`tools_added: Vec<ModelToolDeclaration>` 与 `tools_removed: Vec<String>`。
  - `UserMessage`：内容严格约束为 `Vec<UserContentBlock>`（`Text | Image`）。
  - `AssistantMessage`：携带 `api`、`provider`、`model`、`content: Vec<AssistantContentBlock>`（`Text | Thinking | ToolCall`）、`usage: ModelUsage`、`stop_reason: AssistantStopReason`、`thinking_level`、`deferred: Option<DeferredHandle>`、`error_message` 与 `duration_ms`。缺失 `model` 标识或终态为 `Aborted`/`Error`/`Deferred` 的助手消息通过 `is_excluded_from_context()` 统一过滤。
  - `ToolResultMessage`：内容严格约束为 `Vec<ToolResultContentBlock>`（`Text | Image`），附带 `tool_call_id`、`tool_name`、`details`、`usage`、`is_error` 与 `duration_ms`。

## 前缀缓存隔离与用量账本

- **`ModelToolDeclaration`**：仅包含模型可见三字段 `name`、`description` 与 `parameters_schema`。扩展侧的 `ToolDescriptor` 显式通过 `to_model_declaration()` 投影，将重放策略、调用方限制、输出截断与命名空间等应用元数据彻底隔离在模型前缀之外，避免非模型属性变更击穿上游 KV-Cache。
- **`ModelUsage` 与 `ModelCost`（`PicoUsd` 定点金额）**：完整覆盖 `input_tokens`、`output_tokens`、`cache_read_tokens`、`cache_write_tokens`、`cache_write_1h_tokens`、`reasoning_tokens`、`total_tokens` 与分项成本。分项与总成本统一采用定点皮美元新类型 `PicoUsd(u64)`（$10^{-12}$ USD，见 [ADR-0009](/docs/adr/0009-fixed-point-pico-usd-model-cost.md)），精确覆盖低价缓存单 Token 成本、消除浮点累加漂移，并使全消息树满足完整 `Eq` 约束。

## 供应商接口、动态路由与调用选项

- **`ModelInfo` 与 `ModelRef`**：`ModelRef` 通过私有字段与受检构造（`ModelRef::try_new` / `ModelRef::parse` 及自定义 `Deserialize`）强制校验 `provider` 与 `model_id` 非空、不含 NUL 字节且 `provider` 不含 `'/'` 分隔符；`ModelInfo` 暴露 `api`、`context_window`、`max_output_tokens`、`supports_reasoning` 与 `input_modalities`，支撑窗口自适应压缩与多模态校验。
- **`ModelCallOptions`**：携带两项运行时控制能力：
  - `cancel: CancelToken`：来自 `contracts/core` 的零 `tokio` 协作取消令牌，用于在运行中止或会话关闭时即时中断流式请求。
  - `on_payload: Option<PayloadTransformFn>`：签名为 `Fn(&ModelInfo, JsonValue) -> BoxFuture<Result<JsonValue, ModelProviderError>>`，由具体供应商适配器在拼装完厂商原生线级请求体后、发送前执行（含内部重试重建载荷时重跑），将 `before_provider_request` 精确落在厂商原生协议面上。
- **`ModelStreamEvent`**：携带显式 `content_index: usize` 的结构化流式事件（`TextDelta`、`TextEnd`、`ThinkingDelta`、`ThinkingSignature`、`ThinkingEnd`、`ToolCallStart`、`ToolCallDelta`、`ToolCallEnd`），消除隐式尾块假设；默认非流式降级路径按索引统一补发工具参数 `ToolCallDelta` 与 `ToolCallEnd`，支撑实时流按块增量落盘与中断后部分输出转换。
- **`ModelRouter`**：线程安全共享句柄（`Clone + Send + Sync`），支持运行时按 `provider` 名称热注册、覆写、注销与路由分发，并在释放内部读锁后再调用具体 `ModelProvider` 方法，杜绝持锁跨外部回调或跨 `.await` 点。
