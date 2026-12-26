# `before_tool` 分阶段管道、跨休眠断点与单调权限收敛

Status: accepted

将 `before_tool` 钩子链路划分为显式 `HookPhase`（`Transform -> Policy -> Observe`），进入 `Policy` 阶段后即冻结参数以杜绝审批后篡改（TOCTOU），并在 `ToolCheckpoint::Call` 中持久化 `(resume_hook_idx, current_arguments)`，跨休眠与唤醒边界传递 `WakeReason` 与原子 `BeforeToolDecision::Sleep` 批次（`batch`）；同时在 `apply_patch_agent`、`configure_agent` 与 `resolve_agent` 三处统一强制 `mandatory` 扩展与单调权限衰减（monotonic attenuation），确保 `FieldPatch::Clear` 或 `SelectionFilter::Patch` 无法将子代理或补丁后代理的有效 `tools`、`extensions` 与 `model_tools` 放宽至父级上限之外。

此外，明确保留既有 `ToolControl::terminate` 的逻辑与（`all_terminate`）语义：一轮多工具调用仅在所有工具结果均标记 `terminate` 时才因工具控制位自动收束（再与 `hook_terminate` 执行 `all_terminate || hook_terminate`），否决将其改为逻辑或（`||`）的静态分析建议。若改为逻辑或，并行或同轮工具中的单一终止标记将破坏 [harness.md](../reference/harness.md) 既有的多工具统一结算语义。

## 备选方案

- **维持无阶段 `before_tool` 全链并在每次唤醒或重载后从头重跑**：审批或授权检查之后仍可能被后续钩子改写参数（TOCTOU），且跨休眠无法原子保留断点索引、已改写参数与唤醒原因，导致重复副作用与审批失效。
- **仅在 `resolve_agent` 出口处过滤权限或跳过 `mandatory` 校验**：`FieldPatch::Clear` 或 `SelectionFilter::Patch` 仍可能在 `apply_patch_agent` / `configure_agent` 入账阶段写入越权配置，形成配置态与生效态分叉。
- **将 `ToolControl::terminate` 的聚合规则改为逻辑或（`||`）**：在多工具同轮结算中允许单个工具提前终止整轮，违背 [harness.md](../reference/harness.md) 既有的多工具结算契约。

## 影响

- 进入 `Policy` 阶段后参数不可再变，策略判定与实际落盘执行面对同一份冻结参数；休眠恢复从 `resume_hook_idx` 续跑并携带 `WakeReason`，无需盲目重跑前置改写钩子。
- 父代理权限上限、`mandatory` 扩展约束与 `FieldPatch` / `SelectionFilter` 语义在配置写入、子会话继承与运行时解析三层保持一致，从根本上封堵权限放大路径。
- 多工具轮次的终止判定继续维持 `all_terminate || hook_terminate`，仅由钩子级显式终止或全员工具协同终止触发收束。
- 实现落地时需同步更新 [harness.md](../reference/harness.md) 中关于 `before_tool` 重跑规则与阶段契约的描述。
