# `pcode-extension` 版本化扩展契约设计

## 背景与问题

编码工具、审批策略、子代理编排、MCP 聚合与延迟工具检索都属于高变更频率的业务能力。把它们写进编排内核会让内核被具体工具和运行环境锁死；反过来，若允许扩展直接依赖内核内部类型，内核的任何重构都会击穿全部扩展，也无法向独立进程或沙箱隔离演进。

Rust 是静态编译语言，无法像动态语言那样在运行时任意传递无约束对象。因此 `contracts/extension` 被设计为 `Harness` 与一切外部扩展之间唯一的纯协议编译期边界（决策见 [ADR-0003](/docs/adr/0003-versioned-extension-contract.md)）。扩展源码严禁导入任何后端内核或基础设施 Crate，所有可见能力完全收敛在本包的协议值对象与 Trait 中。

## 持久化与命名空间边界

- **只持久化名称、版本号与严格 JSON**：内核从不序列化扩展代码句柄或闭包。任务、信号与文档仅落盘 `(name, version)` 与 JSON 载荷。跨重启或热重载时，内核按名称重新解析实现：版本升高经 `migrate` 演进，扩展缺失或版本过低时任务安全保持 `Blocked`，不丢现场。
- **保留前缀隔离**：扩展名、自定义条目、自定义文档、自定义任务 `kind` 与信号名均禁止使用内核保留前缀 `sys.`。

## 扩展可声明的五类元素

一个 `ExtensionBundle` 以 `(name, version)` 标识自身，按需贡献：

- **工具（`ToolHandler`）**：单扩展内名称唯一。声明描述与参数 JSON Schema、崩溃重放策略 `ReplayPolicy`（默认 `Unsafe`，仅幂等只读工具可声明 `Safe`）、允许调用方 `callers`（模型直接调用 `Model` 或工具嵌套调用 `Tools`）、是否进入延迟池 `deferred`、可选工具命名空间 `namespace`、可选串行覆盖 `execution_mode`、纯摘要提取函数 `subject` 以及中止清理钩子 `cancel`。
- **系统提示段**：单扩展内键唯一；保留键 `instructions` 永远渲染在末尾且不受装饰器作用；支持 `tag` 包裹开关。
- **装饰器（`wrap_tool` / `wrap_section`）**：纯函数，用于给既有工具或段落叠加审计、改写等横切逻辑。禁止篡改目标名称；针对复合包装器，`CompositeParkGuard` 阻止外层包装器伪造底层工具未返回的挂起状态。
- **生命周期钩子**：接入请求、响应、工具门禁、压缩与运行结束切点（执行顺序与容错语义见 [Harness 设计](/backend/contexts/harness/DESIGN.md)）。
- **自定义持久任务（`ExtensionTaskHandler`）**：提供版本号、可选 `migrate`、`initial_checkpoint`、`run_phase` 与 `run_abort`。

## 三层最小权限上下文

契约按最小权限切分运行时能力，而不是把全能句柄塞给所有回调：

```mermaid
flowchart LR
    HC["HookContext: 只读文档/条目/信号 + now + memo"]
    TEC["ToolExecutionContext: 继承 HookContext + call_id/wake/checkpoint/流式输出/子会话/提交/嵌套 execute_tool/task_outcomes"]
    ETR["ExtensionTaskRuntime: 继承 HookContext + memo_get/提交 steer/子任务与文档交互"]

    HC --> TEC
    HC --> ETR
```

`HookContext` 刻意不暴露活跃上下文投影 `context()`：活跃窗口会随并发压缩与重置移动，钩子若依赖漂移的活跃转录会导致不可复现的决策。钩子需要历史依据时，应只读已提交条目或文档快照。

## 结果、挂起与回合控制语义

契约严格区分两类工具失败，因为它们对并发所有权树的影响完全不同：

- **返回业务错误（`is_error = true`）**：表示可预期的操作失败（如文件不存在、命令退出非零）。工具任务以 `Completed` 正常结束，其拥有的子会话继续存活。
- **返回执行错误（`Err`）**：表示工具实现或执行环境异常。工具任务以 `Failed` 结束，这在所有权树上构成取消意图，级联中止该工具拥有的全部普通子工作。

对于耗时外部等待（审批、Webhook、子代理答复），工具通过返回 `ToolPark` 释放内存运行句柄：

- **`ToolPark::Sleep`**：挂起至截止时间或外部信号到达。
- **`ToolPark::Wait`**：挂起至目标任务集合满足 `JoinPolicy`。配合 `execute_tool(..., wait: false)` 返回的 `{ task_id, result() }` 句柄，工具可并发派生多个子工具或子代理，将它们的 `task_id` 交给 `ToolPark::Wait` 释放自身协程；重启后携带 `wake` 与保存的 `checkpoint` 无缝重入。
- 若工具在返回 `ToolPark` 的同时夹带终态结果，或传入非法信号键与等待环，内核直接按 `invalid_park` 结算。

正常结果还可附带 `ToolControl` 向推理回合发出结构化控制：`AddTools` 激活延迟工具写入模型可见集合；`Handoff` 在回合末追加 `sys.reset` 交接上下文；`Terminate` 提前结束本轮推理。
