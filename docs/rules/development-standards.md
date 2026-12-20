# 开发规范

## 信任倒金字塔

设计阶段、修复缺陷或发现约束需要反复提醒时，按确定性从高到低依次选用防御层：

1. Codebase：通过 Domain Modeling Made Functional、VSA、CQRS、FSD 与 Cargo crate 边界，把非法状态与依赖方向编码进类型和目录结构，在编译期拦截误用。
2. Static Analysis：类型与依赖边界之外的约束，下沉到 Clippy 与 ast-grep，并在诊断信息里写明修复方向。
3. Verification：按 Testing Trophy 编写验收与回归验证，覆盖状态流、契约与跨平台视觉结果。
4. Prose：仅在前三层都无法确定性拦截时，写入 AGENTS.md、docs/rules/ 或 Skill。

保持仓库中只存在符合上述规范的实现，及时消除临时凑合、反模式与死代码，避免后续 Agent 照抄。

## 规则豁免

- 当存在充分理由需要绕过某条 lint 或 ast-grep 规则时，在最小作用域内显式豁免，写明原因并补充对应验证。
