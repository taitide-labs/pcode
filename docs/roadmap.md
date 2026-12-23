# 演进路线图

本文档记录 `pcode` 已确认需要推进的后续事项，按**架构与性能技术债务（缺陷治理）**与**功能与能力演进（需求）**两类分别管理。每项均明确类型、归属层级、架构边界与验收标准；事项交付后应从本文档移除并收敛至对应参考规格、静态门禁或 ADR。

## 架构与性能技术债务（缺陷治理）

此类事项针对既有实现中已定位的结构性缺陷、边界泄漏或资源放大问题，优先通过类型系统、静态分析与自动化预算门禁根治。

### `[性能债务]` `DerivedContext` 去 `JsonValue` 化与热缓存 `Arc` 共享

- **归属层级**：`backend/contexts/harness/domain`、`backend/contexts/harness/features`、`benches/`
- **现状与根因**：
  - `DerivedContext.messages` 当前以 `Vec<JsonValue>` 存储消息，存在三重开销：① `serde_json::Value` DOM 树相比紧凑结构存在约一个数量级的堆分配放大；② `ContextCache::active_context` 与 `derived_at` 在热命中时整树深拷贝 `Vec<EntryRecord>` 与 `DerivedContext`；③ `Prepare` 阶段 `replay_active_tools` 与 `Request` 阶段 `decode_derived_messages` 对全量活跃消息重复执行 `ModelMessage::from_json`。
  - 实测 `e2e_harness_turn_at_depth(5000)`（10,000 条消息，原始 JSON 约 1.65 MB）单轮热路径仍消耗约 164.7 MB 堆分配与 35.6 ms。
- **治理方向**：
  - 在 `harness/domain` 入站边界只解析一次，将派生消息收紧为受约束枚举（`Standard(Arc<ModelMessage>)` 与用于扩展透传未知角色的 `Custom(Arc<JsonValue>)`），消除 `ParsedMessage` 弱类型嗅探及 `Prepare`/`Request` 重复反序列化。
  - `ContextCache` 对外返回不可变 `Arc` 共享视图，且 `Prepare` 仅读取必要元信息（如 `latest_entry_id`）而不再复制整段 `Vec<EntryRecord>`。
  - 评估平台存储层 `EntryRecord` 透传字段采用紧凑原始 JSON 载体（如 `Box<serde_json::value::RawValue>`）以降低冷加载与内存驻留开销。
- **验收标准**：`e2e_harness_turn_at_depth(5000)` 单轮热路径堆分配降至个位数 MB 以内（共享请求体路径下收敛至亚 MB 级增量），并在测试或基准中固化热路径堆分配预算门禁以防回退。

### `[结构债务]` 存量超长生产文件拆分与单文件行数静态门禁

- **归属层级**：`backend/contexts/harness/features`、`backend/contexts/harness/adapters`、`.config/`
- **现状与根因**：
  - 生产源码单文件拆分规范目前仅约束于文档层，尚未下沉至静态分析门禁；`backend/contexts/harness/` 仍存在若干超过 600 行的历史文件（如 `tool_call/handler/execute.rs`、`upstreams/extensions/hook_ctx.rs`、`upstreams/extensions.rs`、`generation/handler/{tools,settle,request}.rs` 等），且 `prepare.rs` 仍保留 1 处 `#[expect(clippy::too_many_arguments)]`。
- **治理方向**：
  - 按正交子职责拆分存量超长生产文件，并将 `prepare.rs` 中 `commit_prepare_to_request` 收拢为强类型参数结构体以移除 `#[expect(clippy::too_many_arguments)]`。
  - 在 `.config/` 新增生产源码单文件行数静态校验脚本并接入 `hk`（存量采用只减不增基线白名单，新增及非豁免文件强制不超过 600 行）。
- **验收标准**：`mise run check` 自动拦截新增超长生产文件，且 `backend/contexts/harness/` 目标重构文件全部收敛至 600 行以内。

## 功能与能力演进（需求）

此类事项为面向生产可观测性与成本治理的新增能力，严格遵循内核极简与职责分层边界。

### `[需求]` 提示缓存元数据补齐（`contracts/model`）

- **目标**：为上层无状态派生缓存分析与保活策略提供完备的协议事实。
- **范围**：
  - `AssistantMessage` 增加请求完成时间戳（`timestamp_ms: Option<u64>`）与模型服务实际返回的标识（`response_model: Option<String>`），避免别名映射导致的模型切换误判。
  - `ModelInfo` 增加分档提示缓存生命周期元数据（短/长保留档位的 TTL 秒数），使上层无需硬编码供应商默认缓存窗口。
- **验收标准**：契约变更保持严格 JSON 往返与历史记录反序列化向后兼容；对应协议规格同步更新。

### `[需求]` 无状态提示缓存未命中派生视图（`apps/`、`client/`）

- **目标**：在不持久化冗余统计状态的前提下，从会话条目序列确定性派生每轮及全会话的提示缓存未命中指标。
- **架构边界**：实现为无副作用纯函数，严禁写入 `backend/platform/durable` 或 `backend/contexts/harness` 核心编排路径。
- **核心语义**：
  - 顺序扫描会话条目并跟踪上一轮有效请求的提示 Token 总量、实际服务模型标识与时间戳；遇到 `sys.compaction` 或 `sys.reset` 等合法重写上下文边界时重置基线。
  - 以 `min(prev_prompt_tokens, cur_prompt_tokens) - usage.cache_read_tokens` 计算未命中 Token 数，过滤断点粒度噪声阈值（如 `<= 1024` tokens），结合 `PicoUsd` 实际单价与缓存读单价折算额外支出。
  - 归因仅陈述可观测事实：模型切换、空闲时长超过模型缓存 TTL 或常规前缀变更；支持历史会话恢复时重放重建。
- **验收标准**：纯函数具备完整边界单测（首次请求、无缓存能力供应商、压缩后重置、空闲超时、模型别名不误判）及确定性成本核算断言。

### `[需求]` 经济驱动的提示缓存保活策略（外置扩展 / `backend/runtime`）

- **目标**：在长上下文交互间隙，仅当保活请求成本低于预计缓存失效重计费成本时执行低成本保活。
- **架构边界**：作为可选运行时策略或扩展实现，依赖 `ModelInfo` 的 TTL 元数据与 `PicoUsd` 成本模型；缺失定价或 TTL 元数据时默认关闭。
- **验收标准**：保活取消与会话关闭路径无泄漏任务；具备模拟时钟下的经济阈值边界测试。

### `[需求]` 按需实网提示缓存端到端回归（`e2e/`）

- **目标**：验证系统消息置顶、差量 `sys.system`、延迟工具解锁及扩展热重载在真实模型供应商侧的缓存读取命中率。
- **架构边界**：由显式环境变量开关控制，默认 CI 离线跳过，避免隐式消耗外部配额。
- **验收标准**：覆盖工具追加与扩展热重载两类场景，断言第二轮请求命中预期比例的 `cache_read_tokens`。

### `[需求]` 无内容泄漏的 Tracing 与 Metrics 词表（`contracts/model`、`backend/platform/durable`、`backend/contexts/harness`）

- **目标**：基于 `tracing` 与 `metrics`（兼容 OpenTelemetry 导出）建立低基数、结构化的运行时可观测体系。
- **架构边界**：所有 Span、Event 与 Metric 严格遵守无内容原则（仅记录实体 ID、状态枚举、耗时与计量数值，严禁采集对话正文、提示词文本或工具输出负载）。
- **核心范围**：
  - **模型调用层**：逻辑请求与延迟轮询 Span（`provider`、`api`、`model`、终止原因、各类 Token 与 `PicoUsd` 成本）、首字到达延迟（TTFT）直方图、按维度拆分的 Token 与成本计数器。
  - **持久与编排层**：提交准入与任务阶段执行 Span（`task.id`、`task.kind`、`phase`、是否恢复执行、阶段耗时直方图）、活跃任务数仪表盘（Gauge）与结构化故障报告计数器。
- **验收标准**：具备内存采集器测试，验证全部 Span/Metric 属性基数受控且零敏感内容字段泄漏。

### `[需求]` 故障报告分类细化（`contracts/extension`、`backend/contexts/harness`）

- **目标**：将运行期故障报告扩展为细粒度分类与固定原因枚举，支撑上层精准告警聚合。
- **范围**：在既有故障报告分类基础上，按需补全存储失败、任务中断、版本迁移失败与过期任务等类型及结构化 `reason` 枚举。
- **验收标准**：每类报告路径均由黑盒验收测试覆盖，确保故障场景下报告种类与原因字段精确匹配。
