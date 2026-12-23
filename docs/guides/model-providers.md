# 自定义模型提供方指南

本指南说明如何在不修改 `Harness` 内核的前提下，为 `pcode` 实现新的大模型提供方（例如 Anthropic、OpenAI、Google 或私有兼容网关）并动态接入 `ModelRouter`。

模型接入层仅依赖零 I/O 纯协议包 `contracts/model`（包名 `pcode-model`），与业务扩展层完全正交。

## 依赖配置

```toml
[dependencies]
pcode-contracts-core.workspace = true
pcode-delta.workspace = true
pcode-model.workspace = true
```

## 实现 `ModelProvider`

实现 `pcode_model::ModelProvider` 只需聚焦四个职责：

1. **声明模型能力元数据（`model_info`）**：按 `model_id` 返回 `ModelInfo`，包含上游协议标识 `api`、`context_window`、`max_output_tokens`、`supports_reasoning` 与 `input_modalities`。`Harness` 依赖 `context_window` 自动计算后台压缩与阻塞压缩阈值。
2. **完成与流式推理（`complete` / `complete_streaming`）**：接收规范化 `ModelRequest` 与 `ModelCallOptions`，将增量事件通过 `ModelStreamSink` 逐块回调（`TextDelta`、`ThinkingDelta`、`ThinkingSignature`、`ToolCallStart`、`ToolCallDelta`），最终返回完整 `ModelResponse`（含精确 `AssistantMessage`、`stop_reason` 与 `ModelUsage` 缓存/推理分项）。
3. **响应协作取消与原生载荷钩子（`ModelCallOptions`）**：
   - 在 HTTP 建连与流式读取循环中监听 `options.cancel.cancelled()`，触发时立即中止远端请求并返回对应的中断或取消结果；
   - 在拼装完厂商原生线级 JSON 请求体之后、发送 HTTP 之前，若 `options.on_payload` 存在，调用 `(on_payload)(&model_info, wire_payload).await` 并发送其返回的替换载荷（包含客户端 SDK 内部重试重建请求体时重新执行）。扩展的 `before_provider_request` 钩子即经此回调作用于真实厂商载荷。
4. **可选异步长任务（`fetch_deferred` / `cancel_deferred`）**：若供应商支持批量或异步延迟响应，在 `AssistantMessage.deferred` 返回 `DeferredHandle` 并在这两个方法中实现轮询与远端取消；不支持的供应商沿用默认实现即可。

## 在提供方内部处理厂商协议差异

`Harness` 内核产出的 `ModelRequest.messages` 始终是厂商无关的规范化四块多模态历史，所有厂商特定规则收敛在 `ModelProvider` 适配器内处理：

- **中途差量系统消息（`SystemMessage`）**：
  - 若目标厂商协议支持在对话中途插入 `system` 角色消息，按原位序列化发送以最大化命中上游提示前缀缓存；
  - 若目标厂商仅支持顶层单一系统提示字段（例如要求 `system` 作为顶层参数），在适配器内按顺序重放全部 `SystemMessage` 的 `sections`、`tools_removed` 与 `tools_added`（同名工具 Schema 更新会同时出现在两者中，必须**先执行 `tools_removed`，再执行 `tools_added`**），折叠合并为顶层系统提示与最终工具声明列表。
- **深度思考签名与多模态块**：将 `ThinkingBlock.thinking_signature` 与 `redacted` 按厂商协议原样回传以维持多轮推理连续性；在发送 `ImageBlock` 前按 `ModelInfo.input_modalities` 校验能力边界。
- **错误分类**：将上游失败准确映射为 `ModelProviderError` 的对应变体——限流与瞬时网络故障映射为 `Retryable`（由内核持久退避重试），上下文超限映射为 `ContextOverflow`（触发内核溢出压缩一次后重试），鉴权失败或非法参数映射为 `Fatal`。

## 注册与热替换至 `ModelRouter`

`Harness` 持有线程安全的 `ModelRouter` 共享句柄，按 `ModelRef { provider, model_id }` 中的 `provider` 名称分发请求：

```rust
let router = ModelRouter::new();
router.register("anthropic", Arc::new(anthropic_provider))?;
router.register("openai", Arc::new(openai_provider))?;

let harness = Harness::open(storage, clock, router, settings)?;
```

运行期间无需重启 `Harness`，随时通过 `harness.models()` 动态热注册、覆写或注销提供方：

```rust
harness.models().register("custom-gateway", Arc::new(gateway_provider))?;
harness.models().unregister("openai")?;
```

## 相关参考

- [pcode-model 协议精确规格](/docs/reference/model-contract.md)
- [ADR-0006：正交拆分模型协议包与动态路由](/docs/adr/0006-orthogonal-model-protocol-contract.md)
- [动态注册与原生载荷改写端到端范例](/e2e/extension-contract/tests/e2e_extensions.rs)
