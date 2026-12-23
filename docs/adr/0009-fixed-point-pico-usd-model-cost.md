# 模型成本采用定点皮美元 `PicoUsd` 表示

Status: accepted

`contracts/model` 中的 `ModelCost` 放弃裸 `f64` 浮点字段，改用定点整数新类型 `PicoUsd(u64)`（皮美元，$10^{-12}$ USD，`$1 = 1_000_000_000_000`）记录输入、输出、缓存读、缓存写与总成本。

裸 `f64` 既会因 `NaN`/`Infinity` 破坏严格 JSON 确定性并阻碍 `ModelUsage` 与 `ModelMessage` 全消息树派生 `Eq`，也会在多轮用量累加中产生二进制浮点漂移。低成本模型缓存读取单价已进入 `$0.0025–$0.025 / 1M tokens` 乃至更低区间（单 Token 为 `2.5` 纳美元即 `2,500` 皮美元，低于 `$0.001 / 1M tokens` 时单 Token 不足 `1` 纳美元），采用纳美元（$10^{-9}$ USD）会产生显著截断误差甚至归零；`PicoUsd(u64)` 在无精度截断的同时可覆盖超过 1,800 万美元的累计账本上限，并支持 Kani 全值域算术证明。

## 备选方案

- **使用纳美元 `NanoUsd(u64)`（$10^{-9}$ USD）**：单 Token 缓存成本低于 1 纳美元时会被截断归零，无法准确计量低价与缓存命中场景。
- **使用受检有限浮点封装（`NonNegativeFiniteF64`）**：虽可恢复 `Eq`，但多轮 `AddAssign` 仍存在浮点舍入漂移，影响确定性快照比对。

## 影响

- `PicoUsd` 以透明整数编码序列化至严格 JSON，提供 `checked_add` 与 `saturating_add` 算术方法及受检美元小数换算辅助函数。
- `ModelCost`、`ModelUsage`、`AssistantMessage`、`ModelMessage`、`ModelRequest` 与 `ModelResponse` 全部满足完整 `Eq` 约束。
