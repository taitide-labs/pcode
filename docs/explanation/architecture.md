# 架构总览

本文说明 `pcode` 的三层架构分工、内核与扩展之间的划界标准，以及官方标准扩展与第三方扩展的平权接入模型。

## 三层分工

`pcode` 将代理运行时的复杂性拆解为三个职责正交的层次，底层完全不感知上层业务：

```mermaid
flowchart TB
    subgraph External["外部可插拔能力（内核之外演进）"]
        Extensions["业务扩展: 编码工具 / 审批 / 子代理 / MCP / Code Mode"]
        Providers["模型提供方: 各大厂商 HTTP 适配与自定义网关"]
    end

    subgraph Contracts["纯协议层（零 I/O、零异步运行时）"]
        Core["contracts/core + contracts/delta"]
        Model["contracts/model（模型 IR 与 ModelRouter）"]
        Ext["contracts/extension（扩展 Trait 与原子提交批）"]
    end

    subgraph CoreEngine["冻结编排核心"]
        Harness["Harness 编排内核（收件箱 / 上下文派生 / 三内置工作流 / 增量视图）"]
        Durable["Durable 持久引擎（单写提交线 / SQLite / 六态并发调度器）"]
    end

    Extensions --> Ext
    Providers --> Model
    Ext --> Model
    Ext --> Core
    Model --> Core
    Harness --> Ext
    Harness --> Model
    Harness --> Durable
```

1. **Durable 持久引擎（`backend/platform/durable`）**：与 AI 完全无关的通用持久化与结构化并发底座。它负责维护 SQLite 单写提交线、两阶段事务、增量文档观察，以及六态并发任务树与信号调度。
2. **Harness 编排内核（`backend/contexts/harness`）**：构建在 Durable 之上的 AI 代理编排中枢。它只负责收件箱准入、确定性上下文派生、增量只读视图，以及三个最通用的内置持久工作流——推理生成（`sys.generation`）、工具执行（`sys.tool`）与对话压缩（`sys.compaction`）。
3. **纯协议层（`contracts/*`）**：将核心与一切易变外部能力隔离的编译期边界。其中 `contracts/model` 负责上游模型中间表示与多供应商路由，`contracts/extension` 负责工具、提示段、生命周期钩子与自定义持久任务。

> [!NOTE]
> **为什么把模型协议与扩展协议拆成两个独立的包？**  
> 模型供应商的传输协议、鉴权方式与多模态响应格式，和代理工具、审批流、子代理编排沿着完全不同的轴演化。正交拆分后，模型提供方无需了解任何扩展钩子，扩展层也可以直接以强类型引用统一的多模态消息与模型窗口信息，双方零耦合（详见 [ADR-0006](/docs/adr/0006-orthogonal-model-protocol-contract.md)）。

## 内核与扩展的边界标尺

判断一项能力应当留在核心还是交给外部扩展，遵循一条唯一标尺：

> 如果将这项能力移出核心，外部扩展能否在不破坏崩溃恢复、单事务原子性、前缀缓存稳定性或所有权安全的前提下独立实现？

- **外部能够独立实现** → 放入扩展。例如文件读写、`bash` 终端、具体权限策略、子代理工具、Plan Mode、Code Mode 沙箱、MCP 客户端、BM25 工具搜索算法以及各厂商 HTTP 模型适配器。
- **必须与事务、任务树或上下文派生紧耦合** → 保留在核心作为最小原语。例如：
  - 工具执行前可休眠的 `before_tool` 门禁切点（核心不内置权限规则，但负责挂起恢复与防嵌套绕过）；
  - 创建归属当前工具的子会话原语（核心不内置子代理工具，但负责父子任务树的级联取消）；
  - 工具的 `deferred` 标记与追加加载指令（核心不内置搜索算法，但负责按加载序末尾追加以保住前缀缓存，并随历史分叉回溯）。

## 扩展的平权模型

从产品打包视角，外部扩展可分为随应用默认预装的**官方标准扩展**（如基础编码工具、主流模型提供方、默认审批策略）与用户按需安装的**第三方扩展**；但从技术架构视角，二者完全平权：

- **无内核后门**：官方扩展与第三方扩展使用完全相同的 `contracts/extension` 与 `contracts/model` 公开契约，静态分析规则强制禁止扩展源码导入任何后端内部包。
- **仅持久化数据契约**：数据库只落盘扩展名、版本号与严格 JSON，从不序列化代码句柄或闭包。扩展支持运行时热重载与卸载替换；用户可将任意官方工具无缝替换为自定义实现（例如将本地终端扩展替换为沙箱终端扩展）。
- **单向存储收口**：具体 SQLite 持久化适配器只在最外层的 `backend/runtime` 装配，不泄漏进纯领域层与契约层。

## 下一步阅读

- 了解持久状态机、崩溃续跑与并发控制，阅读 [持久执行模型](./durable-execution.md)。
- 了解历史分叉、后台压缩与缓存稳定，阅读 [上下文与缓存模型](./context-and-caching.md)。
- 查看模块级精确规格，阅读 [Durable 引擎规格](/docs/reference/durable-engine.md) 与 [Harness 编排规格](/docs/reference/harness.md)。
