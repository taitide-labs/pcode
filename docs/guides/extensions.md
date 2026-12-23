# 扩展开发指南

本指南面向希望为 `pcode` 编写外部能力（编码工具、审批门禁、延迟工具检索、子代理、MCP 客户端或自定义后台任务）的开发者。

所有扩展仅依赖零 I/O 纯协议包，无需也不允许导入任何后端内核或存储 Crate。仓库内置的 [e2e/extension-contract](/e2e/extension-contract/src/lib.rs) 提供了完整可运行的零侵入范例，覆盖本指南涉及的全部场景。

## 依赖配置

在独立扩展 Crate 的 `Cargo.toml` 中仅声明纯协议依赖：

```toml
[dependencies]
pcode-contracts-core.workspace = true
pcode-delta.workspace = true
pcode-model.workspace = true
pcode-extension.workspace = true
```

所有扩展均以 `ExtensionBundle` 注册，携带唯一 `(name, version)` 元信息，并可按需组合五类元素：工具（`ToolHandler`）、系统提示段（`PromptSectionHandler`）、装饰器（`wrap_tool` / `wrap_section`）、生命周期钩子（`ExtensionHooks`）与自定义持久任务（`ExtensionTaskHandler`）。

> [!IMPORTANT]
> 扩展名、自定义文档、自定义条目、自定义任务 `kind` 与信号名严禁使用内核保留前缀 `sys.`，否则在注册或提交阶段会被拒绝。跨扩展的全局任务 `kind` 必须唯一。

## 编写一个带流式输出与取消支持的工具

实现 `ToolHandler` 时，通过 `ToolDescriptor` 声明模型可见 Schema 与执行策略：

- **重放策略（`replay_policy`）**：默认 `ReplayPolicy::Unsafe`；仅当工具严格幂等且无外部副作用（如只读查询）时才设置为 `ReplayPolicy::Safe`。
- **串行与输出截断**：按需设置 `execution_mode: Some(ToolExecutionMode::Sequential)` 使所在回合强制串行，并通过 `output_limits` 指定最大字节数、最大行数与保留方向（`Head` 或 `Tail`）。
- **流式进度与实时取消**：
  - 读取 `ctx.output_window()` 获取尾窗口参数，边执行边通过 `ctx.report_output(chunk, skipped)` 与 `ctx.report_details(details)` 推送实时状态；
  - 在异步选择分支中监听 `ctx.cancel_token().cancelled()`，确保会话中止或应用关闭时立即清理子进程与外部连接；
  - 返回 `ToolExecutionOutput::Result` 时分离三个通道：面向模型的 `output`（省略则自动回退到 `ctx.retained_output()`）、面向程序调用方的 `structured_output`（若声明 `structured_output_schema` 将自动校验）与面向界面的 `details`（省略则回退到最后一次 `report_details`）。

完整范例见 [streaming_bash.rs](/e2e/extension-contract/src/streaming_bash.rs)。

## 编写可休眠的审批门禁钩子

实现 `ExtensionHooks::before_tool` 即可在任何工具进入副作用执行期前拦截审查：

1. 检查传入的 `ToolHookCall`，通过 `call.parent` 判断本次调用是模型直调（`None`）还是由聚合工具发起的嵌套调用（`Some(ParentCallRef)`）。
2. 通过 `ctx.read_signal(&spec, key)` 查询是否已收到外部审批结果；若已批准返回 `BeforeToolDecision::Allow`，拒绝返回 `BeforeToolDecision::Block`。
3. 尚未收到结果时返回 `BeforeToolDecision::Sleep { until, signals }`，内核会持久休眠该工具任务并释放内存；信号投递或扩展热重载后，内核从头重跑门禁链。

完整范例见 [approval.rs](/e2e/extension-contract/src/approval.rs)。

## 编写延迟工具检索与嵌套调用工具

- **动态工具发现**：工具被标记 `deferred: true` 时默认不发送给模型。检索工具在 `execute` 中调用 `ctx.agent_snapshot()` 读取 `deferred_tools` 列表，按自定义算法筛选后，在返回结果的 `control.add_tools` 中填入目标工具名称，下一轮模型请求即可见。
- **嵌套调用与并行等待**：通过 `ctx.execute_tool(NestedToolRequest { .. })` 调用 `callers` 包含 `ToolCaller::Tools` 的其他工具：
  - `wait: true` 同步等待子工具完成并直接获得 `NestedToolExecutionResult`（包含 `structured_output` 与摘要 `subject`）；
  - `wait: false` 立即返回子任务句柄，适合一次性派生多个子工具后返回 `ToolExecutionOutput::Park(ToolPark::Wait { .. })` 释放协程，待全部子任务结算后带 `checkpoint` 重入汇总。
  - 若目标命名空间处于 `pending: true` 连接态，内核自动按 60 秒截止时间休眠等待连接就绪。

完整范例见 [mcp.rs](/e2e/extension-contract/src/mcp.rs)。

## 编排多轮子会话（Subagent）

内核不内置子代理工具，但 `ToolExecutionContext` 提供完整的子会话原语：

1. 调用 `ctx.create_owned_conversation(agent_patch)` 创建归属当前工具的子会话（按字段合并继承父会话 `sys.agent` 配置，并自动纳入父子级联取消树）。
2. 调用 `ctx.submit(child_cid, ExtensionSubmitDraft::Input { .. })` 发起首轮任务，携带 `notify` 订阅子提交结算信号，随后返回 `ToolPark::Sleep` 等待子会话完成。
3. 唤醒后，通过 `ctx.conversation_entries(child_cid, query)` 沿分叉感知历史读取子会话最终助手答复；需要多轮交互时可继续发送 `WhenBusy::Steer` 纠偏或调用 `ctx.abort_conversation` 与 `ctx.wait_for_idle`。

完整范例见 [subagent.rs](/e2e/extension-contract/src/subagent.rs)。

## 编写带原子提交批的自定义持久任务

当扩展需要维护自定义持久化文档、后台索引或跨多步状态机时，实现 `ExtensionTaskHandler`：

- 在 `run_phase` 中，将所有需要共同成功或共同回滚的写操作组装进 `ExtensionCommitBatch`（支持自定义文档增删改、自定义条目追加、派生非 `sys.` 子任务、投递非 `sys.` 信号、创建子会话及批内引用 `LocalConvRef`、向会话提交 `Input`/`Write`/`Continue`）。
- 调用 `runtime.commit(batch, Some(next_state))` 在单次 SQLite 两阶段事务内完成全部写入与检查点推进，避免崩溃后状态撕裂或重复提交。
- 版本升级时实现 `migrate` 迁移历史检查点；任务在 `run_phase` 内同样可通过 `runtime.cancel_token()` 监听实时取消。

完整范例见 [parallel_and_task.rs](/e2e/extension-contract/src/parallel_and_task.rs)。

## 注册、热重载与错误处理

- 调用 `Harness::register_extension(bundle)` 注册扩展；运行中调用 `Harness::reload_extension(bundle)` 原地替换并保持扩展顺序，同时自动唤醒等待中的门禁任务。
- 装饰器（`wrap_tool` / `wrap_section`）严禁篡改目标工具名或提示段键，违规包装器会被内核跳过并通过 `on_report` 上报 `ReportKind::ExtensionError`，原工具与段落保持完好。
- 钩子抛出的非致命错误均通过 `HarnessHostOptions::on_report` 上报，避免静默失败。

## 相关参考

- [pcode-extension 精确契约规格](/docs/reference/extension-contract.md)
- [零侵入扩展验收测试套件](/e2e/extension-contract/tests/e2e_extensions.rs)
