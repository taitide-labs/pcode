# pcode

`pcode` 是用 Rust 编写的持久化 AI 代理编排内核与跨端应用工作区。

与将对话和工具调用放在内存循环中的传统代理框架不同，`pcode` 将会话历史、收件箱队列、实时状态文档与结构化并发任务落盘至 SQLite，围绕**完备核心、其余皆是扩展**的边界设计：内核冻结在最小完备的持久执行与编排能力，所有编码工具、审批流、子代理、MCP、Code Mode 与模型供应商均通过零侵入纯协议包在核心之外插拔演进。

## 核心特性

- **崩溃可续跑且防重复副作用**：所有工作流按阶段落盘检查点；工具严格分离无副作用的门禁期与副作用执行期，崩溃后仅显式声明幂等的只读工具自动重跑，非幂等操作确定性报告中断。
- **结构化并发与零内存休眠**：内置多线程并发任务调度器、定时唤醒与信号投递；审批等待、子任务等待与限流退避释放内存协程并在重启后无缝恢复；父任务取消时毫秒级级联掐断子会话、子工具与流式模型请求。
- **不可变历史与前缀缓存稳定**：历史条目只追加不删改，支持任意历史节点分叉与非破坏后台压缩；系统提示与工具声明采用差量追加，并从类型层面隔离应用元数据，避免无谓击穿上游提示前缀缓存。
- **零侵入纯协议扩展与多模型路由**：扩展仅依赖零 I/O 协议包 `contracts/extension`，多供应商模型适配器仅依赖正交协议包 `contracts/model` 并经 `ModelRouter` 运行时热注册，核心不耦合任何具体工具或厂商 HTTP 协议。

## 系统分层

```mermaid
flowchart TB
    Ext["外置扩展（编码工具 / 审批 / 子代理 / MCP / Code Mode）"]
    Prov["外置模型提供方（Anthropic / OpenAI / Google / 自定义网关）"]
    Contracts["纯协议契约层: contracts/delta + core + model + extension"]
    Harness["编排内核: backend/contexts/harness（收件箱 / 上下文派生 / 三内置工作流 / 增量视图）"]
    Durable["持久并发引擎: backend/platform/durable（单写提交线 / SQLite / 六态任务调度器）"]

    Ext --> Contracts
    Prov --> Contracts
    Harness --> Contracts
    Harness --> Durable
```

## 文档导航

仓库文档按 Diátaxis 框架与读者目标分层组织：

### 理解设计（Explanation）

适合首次接触 `pcode`、希望从零理解架构取舍与运行机理的读者：

- [架构总览](/docs/explanation/architecture.md)：三层分工、内核与扩展的边界标尺、官方标准扩展与第三方扩展平权模型。
- [持久执行模型](/docs/explanation/durable-execution.md)：持久状态机、检查点、两阶段工具执行、休眠与信号唤醒、父子所有权树与实时取消。
- [上下文与缓存模型](/docs/explanation/context-and-caching.md)：不可变历史、非破坏压缩与分叉、五步确定性上下文派生、前缀缓存与延迟工具池。

### 接入实践（How-to Guides）

适合准备编写外部扩展或接入模型供应商的开发者：

- [扩展开发指南](/docs/guides/extensions.md)：零侵入实现工具、流式输出与取消、审批门禁、多轮子会话编排与原子自定义任务。
- [自定义模型提供方指南](/docs/guides/model-providers.md)：实现 `ModelProvider`、注册至动态 `ModelRouter`、处理厂商差异与原生载荷改写。

### 精确规格与决策档案（Reference & ADR）

适合查阅协议字段、状态机精确语义与历史架构权衡：

- 协议契约规格：[pcode-delta](/docs/reference/delta-protocol.md) · [pcode-model](/docs/reference/model-contract.md) · [pcode-extension](/docs/reference/extension-contract.md)
- 内核与引擎规格：[Durable 平台引擎](/docs/reference/durable-engine.md) · [Harness 编排内核](/docs/reference/harness.md) · [`pi-durable` 基线对照](/docs/reference/pi-durable.md)
- 架构决策记录（ADR）：[docs/adr](/docs/adr/0001-shared-json-delta-contract.md)（共 0001–0006）

### 维护者规范

- [开发规范](/docs/rules/development-standards.md) · [贡献指南](/CONTRIBUTING.md) · [Agent 执行规则](/AGENTS.md)

## 本地验证

所有开发命令统一经 `mise` 网关调度（任务定义见 [mise.toml](/mise.toml)）：

```sh
mise run check   # 文档检查、安全审计、ast-grep、cargo-shear、clippy 与全量测试
mise run test    # 运行全量测试套件
mise run kani    # 运行核心有界形式化验证证明
mise run audit   # 运行依赖与许可证安全审计
```

## 许可证

MIT
