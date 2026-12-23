# 正交拆分零 I/O 模型协议包 `contracts/model` 与动态 `ModelRouter`

Status: accepted

独立设立零 I/O 纯协议包 `contracts/model`（`pcode-model`），作为全仓唯一的模型消息、工具声明、用量、流式事件与供应商路由协议真相源；`Harness` 与扩展层通过线程安全、支持动态热注册的 `ModelRouter` 及原生请求载荷钩子 `on_payload` 对接多供应商实现。

此前 `ModelProvider` 定义在内部适配器包 `harness/adapters`，`Harness` 仅接受单个静态供应商实例，`before_provider_request` 只能作用于内核内部请求结构而非厂商原生线级 JSON，且扩展契约无法以强类型引用消息与模型元信息（如 `context_window`）。模型传输与鉴权协议属于独立演化轴，与扩展编排边界正交；将其下沉至纯协议包可让 `contracts/extension`、纯领域内核、自动化切片与外部供应商适配器围绕同一套强类型四块多模态契约协作。

## 备选方案

- **将 `ModelProvider` 塞入 `contracts/extension` 的 `ExtensionBundle`**：混淆网络传输/供应商鉴权与代理工具/钩子编排两条正交轴，且迫使纯模型适配器实现无关的扩展接口。
- **在 `sys.generation` 中用 `extra: JsonObject` 模拟 `before_provider_request`**：无法精准改写 Anthropic、OpenAI 或自定义网关的原生线级请求体，也无法在厂商 SDK 内部重试重建请求体时重新生效。

## 影响

- 依赖 DAG 固定为 `contracts/delta -> contracts/core -> contracts/model -> contracts/extension`，受 `ast-grep` 静态规则强制守卫，零反向后端依赖、零标准库 I/O。
- 工具向模型暴露的声明收敛为仅含 `name`、`description`、`parameters_schema` 的 `ModelToolDeclaration`，从类型层面隔绝应用元数据污染上游提示前缀缓存。
- 持久化消息与实时流式事件统一采用四块多模态结构（`Text`、`Thinking`、`Image`、`ToolCall`），并通过 `ModelCallOptions` 携带零 `tokio` 异步 `CancelToken` 与原生载荷改写回调 `on_payload`。
