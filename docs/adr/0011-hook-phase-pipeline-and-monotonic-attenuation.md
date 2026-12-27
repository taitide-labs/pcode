# `before_tool` 分阶段管道、跨休眠断点与单调权限收敛

Status: accepted

将 `before_tool` 钩子链路划分为显式 `HookPhase`（`Transform -> Policy -> Observe`），进入 `Policy` 阶段后即冻结参数以杜绝审批后篡改（TOCTOU），`Transform` 阶段产出的参数改写必须立即通过 `prepare_arguments` 与预编译 `validate_arguments` JSON Schema 二次校验；在 `ToolCheckpoint::Call` 中持久化 `(resume_hook_extension, resume_hook_phase, resume_hook_idx, resume_registry_gen)`（其中 `resume_hook_idx` 为 `(extension, phase)` 内的顺序序号）与 `current_arguments`，跨休眠原子落盘 `BeforeToolDecision::Sleep` 携带的 `batch`。唤醒时将 `WakeReason` 严格隔离给原休眠钩子本身；当休眠期间扩展热重载导致 `resume_registry_gen` 变更时，门禁从索引 `0` 重跑全链（`Transform -> Policy -> Observe`），确保新注册拦截器永不被跳过。

同时在全链路统一强制 `mandatory` 扩展与单调权限衰减（monotonic attenuation）：覆盖 `configure_agent`（及 `set_agent_state`）、`create_conversation`、`fork_conversation`（取 `owner` 与源会话 `parent` 权限上限交集）、`ToolControl::add_tools`（禁止放宽 `tools` 或解锁父级未解锁的延迟工具）、`ExtensionCommitBatch` 中的 `PatchAgent` 自衰减（取先前自身状态与祖先上限交集）、跨会话谱系归属校验、冷缓存 `DOC_AGENT` 预取以及执行期 `resolve_agent_with_ceiling` 兜底钳制，并保证工具取消即时响应 `runtime.is_cancelled()` 且由 RAII `ToolPinGuard` 确定性回收在途句柄。

此外，明确保留既有 `ToolControl::terminate` 的逻辑与（`all_terminate`）语义：一轮多工具调用仅在所有工具结果均标记 `terminate` 时才因工具控制位自动收束（再与 `hook_terminate` 执行 `all_terminate || hook_terminate`），否决将其改为逻辑或（`||`）的静态分析建议。若改为逻辑或，并行或同轮工具中的单一终止标记将破坏 [harness.md](../reference/harness.md) 既有的多工具统一结算语义。

## 备选方案

- **维持无阶段 `before_tool` 全链，或在注册表热重载后继续沿用旧偏移续跑**：无阶段链路允许审批后继续篡改参数（TOCTOU）；热重载期间沿用旧索引续跑则会跳过新插入前置 `Policy` 拦截器或误把 `WakeReason` 泄漏给无关钩子。
- **仅在 `resolve_agent` 出口处过滤权限，或忽略 `fork_conversation`、`ToolControl::add_tools` 与 `PatchAgent` 自提权路径**：`FieldPatch::Clear`、`SelectionFilter::Patch` 或子会话自打补丁仍可能在写盘或延迟工具解锁阶段绕过父级上限，造成配置态与生效态分叉。
- **将 `ToolControl::terminate` 的聚合规则改为逻辑或（`||`）**：在多工具同轮结算中允许单个工具提前终止整轮，违背 [harness.md](../reference/harness.md) 既有的多工具结算契约。

## 影响

- 进入 `Policy` 阶段后参数不可再变，策略判定与实际落盘执行面对同一份经 Schema 二次校验的冻结参数；注册表未变更时从精确 `(extension, phase, ordinal)` 断点续跑且仅向原休眠钩子投递 `wake`，注册表热重载时自动回退至索引 `0` 重跑以守住拦截完备性。
- 父代理权限上限、`mandatory` 扩展约束、谱系归属检查与 `FieldPatch` / `SelectionFilter` 单调衰减在配置写入、新建/分叉继承、延迟工具解锁、扩展提交批与执行期解析全链路保持一致，彻底封堵权限放大路径。
- 工具中止即时中断并由 `ToolPinGuard` 释放固定句柄，避免热重载后取消错调或泄漏；多工具轮次的终止判定继续维持 `all_terminate || hook_terminate`，仅由钩子级显式终止或全员工具协同终止触发收束。
- 配套规格同步落盘于 [harness.md](../reference/harness.md)、[extension-contract.md](../reference/extension-contract.md) 与 [context.yaml](../../backend/contexts/harness/context.yaml)。
