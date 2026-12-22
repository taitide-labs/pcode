# 开发规范

## 信任倒金字塔

设计阶段、修复缺陷或发现约束需要反复纠偏时，将防御左移，按确定性从高到低依次选用防御层，持续压缩人工审查面积：

1. Codebase：通过 Domain Modeling Made Functional、VSA、CQRS、FSD 与 Cargo Crate 边界，把非法状态与依赖方向编码进类型和目录结构，在编译期拦截误用。
2. Static Analysis：类型与依赖边界之外的约束，下沉到 rustc、Clippy、ast-grep、cargo-shear 与 cargo-deny，并在诊断信息中写明根因修复方向。
3. Verification：按 Testing Trophy 叠加黑盒验收测试、外部 `.snap` 契约快照、属性测试、变异测试、Kani 全值域有界证明、Stateright 模型检验、Seeded DST 与顶层 `benches/` 基准测试。
4. Prose：仅在前三层都无法确定性拦截、且需要工程判断时，写入精炼的 AGENTS.md、设计文档或 Skill。
5. Human Review：聚焦设计意图、架构边界、契约快照变更与验证产物。

## 设计与实现守则

- 遵循先契约与设计、再测试、最后编码的顺序推进改动，保证测试语义直接对齐设计预期。
- 类型、模块、Trait 与测试命名严格对齐所属上下文 `context.yaml` 与平台 `spec.yaml` 的统一语言术语表。
- 用携数据枚举与受约束新类型让非法状态无法表示：含构造不变量的公共契约类型使用私有字段并在 `Deserialize` 与 `Clone` 中强制维持不变量；避免为被动纯 DTO 过度封装私有字段与 getter。
- 跨边界公共契约错误与可扩展枚举标注 `#[non_exhaustive]`；内部闭集状态机枚举保持穷尽以利用编译器 `match` 检查。
- 遵循 Parse, Don't Validate 与 Functional Core / Imperative Shell：在入站边界将原始 DTO 与外部 JSON 解析为受约束领域类型，领域内核与切片 `workflow.rs` 保持无 I/O、无异步运行时纯函数，通过 Railway Oriented Programming（`Result` 管道）与穷尽 `match` 驱动状态转移，避免在核心逻辑中操作弱类型 JSON 或以多个布尔、可选字段拼装互斥状态。
- Outbound Port Trait 按消费方最小需求定义在所属切片的 `types.rs`，禁止集中式胖接口；简单切片允许单文件，目录切片固定采用 `types.rs`、`workflow.rs`、`handler.rs`（复杂阶段下沉至 `handler/<phase>.rs`）。
- 绝不在持有 `Mutex` / `RwLock` 守卫期间调用外部闭包、监听器或插件回调；异步任务中的同步存储/磁盘 I/O 统一经 `spawn_blocking` 卸载；单调 ID 与序列号分配使用 `checked_add` 显式报错，禁止以 `saturating_add` 伪装溢出守卫。
- 优先修复根因；若实现阶段被迫在不同调用点重复打补丁或引入逃生舱，推翻局部抽象重设计。
- 内部持有共享状态句柄的并发服务直接对外实现 `Clone` 并以编译期 `Send + Sync` 断言锁定，调用方传值或不可变引用，避免双层 `Arc` 包装与公开签名暴露内部锁守卫。
- 库公开错误统一使用结构化 Error 类型并保留错误链，不向外泄漏裸字符串错误。
- 保持文档、模型与代码单一真相源同步，及时清除反模式、过期文档与死代码。
- 确有充分理由需要绕过某条 Lint 或静态规则时，在最小作用域内使用带原因的 `#[expect(..., reason = "...")]` 或配置豁免，并补充对应验证。

## 测试与验收守则

- 遵循 Tidy First 区分改动性质：语义变化（新功能、改规则、修缺陷）执行 Red-Green，先写测试确认因预期行为不符失败，再改实现变绿；纯结构重构保持既有黑盒测试语义不变，必要时先补表征测试锁死现状再重构。
- 遵循信任倒金字塔去重原则：不重复测试已被类型系统、静态规则或底层框架确定性保证的约束，测试聚焦动态状态演化、并发交错、回调重入、崩溃恢复、Schema 演化与外部输入解析。
- 按架构目录装配边界在 crate 根 `tests/` 编写黑盒测试，优先复用封闭 Fixture DSL（内置真 SQLite、自动全量不变量预言机与 `PRAGMA integrity_check`），禁止在测试内复算业务逻辑；线级契约快照统一落盘为独立 `.snap` 文件便于 PR 审查，禁止为让测试变绿而静默改写受保护快照。
- 按工具数学机制精准分工：确定性黑盒用例覆盖 EP/BVA、决策表、0/1-Switch、幂等重放、回调重入与热重载增改删；`Kani` 负责纯算术与数值全值域溢出/无 panic 证明；`Stateright` 绑定生产纯函数穷尽有限协议交错；`proptest` 负责结构化数据往返与差分对拍；`bolero`/libFuzzer 负责不可信输入解析边界；`cargo-mutants` 审计断言杀伤力；顶层 `benches/`（`divan` + `[profile.profiling]`）守卫吞吐、分配与复杂度曲线。
