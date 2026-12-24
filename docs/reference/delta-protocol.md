# `pcode-delta` 不可变 JSON 增量协议规格

> 概念背景与系统分层见 [架构总览](/docs/explanation/architecture.md)。

## 定位

持久化代理会话中，状态文档既有低频结构化配置，也有高频流式实时数据——典型例子是模型逐字输出的响应文本与持续滚动的工具日志。如果每次变更都持久化或推送完整文档，会引发严重的写放大与带宽浪费；如果直接复用 RFC 6902 JSON Patch，则缺少字符串尾部追加和头部截断原语，高频流式更新仍然退化为整串覆写。

同时，文档在后端存储、内存事务草稿、`DocumentWatch` 订阅流与跨端客户端之间共享。若每一层各自定义增量格式，就会产生脆弱的二次翻译。`contracts/delta` 因此作为零 I/O、零运行时依赖的叶子契约包存在（决策见 [ADR-0001](/docs/adr/0001-shared-json-delta-contract.md)），让存储、内核与客户端共用同一套不可变增量词汇表。

## 设计目标与不变量

- **不可变共享**：对任意基线应用 `Op` 批次绝不原地修改输入值，使多个并发读快照与订阅者无需额外锁保护。
- **往返正确性**：对任意合法严格 JSON，始终满足 `apply(base, diff(base, next)) == next`。
- **全链路确定性**：对象键使用有序映射，拒绝 `NaN`、`Infinity` 与孤立 UTF-16 代理项，保证序列化结果与跨重启重放逐字节一致。
- **路径安全**：拒绝空路径段与危险保留段（`__proto__`、`constructor`、`prototype`），防止跨端原型污染。

## 核心协议设计

### 七种原子操作

序列化标签统一使用完整小写动词（如 `"replace"`、`"append"`），兼顾自解释排障与快照可读性，不使用单字母缩写：

| 操作 | 语义与非法输入边界 |
| --- | --- |
| `Replace` | 整文档替换为新的严格 JSON，同时重置下游传输的路径字典上下文 |
| `Set` | 按非空路径写入值；对象允许新建或覆写键；数组仅允许覆写既有索引或在末尾 `len` 处追加，拒绝跳索引稀疏扩容 |
| `Delete` | 移除对象键或删除数组元素并左移后续元素；对象键缺失或数组索引越界时一律报错 |
| `Append` | 要求目标已是字符串，将后缀拼到尾部，避免流式文本整串重写 |
| `Truncate` | 要求目标已是字符串，按 Unicode 码点（`chars().count()` / 标量值）计数截去前缀保留尾部（用于滚动日志限流）；当 `count` 超过字符串 Unicode 码点总数时报错 |
| `Splice` | 要求目标为数组，在合法位置移除指定数量元素并插入新元素列表；当 `index > len` 或 `index + remove > len` 时报错 |
| `Permute` | 要求目标为数组，索引映射必须是严格双射（长度相等、无重复、无越界） |

当子文档的变更需要挂载到父路径 `prefix` 下时，`Replace(v)` 自动提升为 `Set(prefix, v)`，其余操作在原路径前拼接 `prefix`。

### 流式 `Tracker`、原生 `StreamingJsonParser` 与 `O(delta)` 差异计算

事务写阶段通过 `Tracker` 包装文档基线来收集草稿修改，而不直接暴露可变底层树；对模型流式工具参数增量，`contracts/delta` 额外提供纯状态机 `StreamingJsonParser`，直接按块产出目标路径的 `Vec<Op>`（`Op::Set` / `Op::AppendString`）而不每 chunk 重建整棵 JSON 树，并内置嵌套深度与总字节数上限防 DoS，将流式增量复杂度锁定在 $O(L)$。对于高频文本流，`Tracker` 提供 `append_text` 快速路径直接产出 `Append`；当调用方基于过期基线提交候选值时，`Tracker` 支持安全接管并保证 `apply(base, prepared_ops) == candidate`。

通用 `diff` 在比较数组置换时使用零分配规范化哈希与等价比较（`HashableJson`）替代临时字符串序列化；在比较两个字符串时，优先通过 `overlap` 算法检测两类常见流式模式：

- 新串以旧串为前缀：生成单条 `Append`。
- 新串尾部与旧串头部构成滑动窗口重叠（例如日志超过上限后边裁头边追加）：生成 `Truncate` + `Append`，避免退化为整串 `Set`。

### 慢消费者折叠队列

`Deferred` 内存暂存与 `DocumentWatch` 订阅流都面临同一问题：生产者高频推送增量时，如果消费者或落盘线程来不及消费，简单排队会导致内存无界膨胀。`PendingOps` 用有界折叠状态机解决该问题：

```mermaid
stateDiagram-v2
    [*] --> Empty
    Empty --> Buffering: "push(ops)"
    Buffering --> Buffering: "同叶路径 Set/Append 合并折叠"
    Buffering --> Replaced: "收到 Replace 或累积超过 10,000 op"
    Replaced --> Replaced: "直接覆写最新整文档快照"
    Buffering --> Empty: "take() 输出折叠后批次"
    Replaced --> Empty: "take() 输出 [Replace(latest)]"
```

例如，流式响应连续产生 500 次针对 `["generation", "message", "text"]` 的 `Append`，在消费者尚未拉取前会被折叠为 1 次 `Append`；如果突发超过 `10,000` 条操作，队列直接丢弃中间历史，退化为单条 `[Replace(latest)]`。无论如何折叠，都必须满足语义等价不变量：对基线依次重放 `take()` 产出的结果，与逐条重放全部原始操作完全一致。

### 可选路径字典压缩

跨端或网络流式推送时，绝大多数帧会重复命中少数几条深层路径。`WireCodec` 作为可选传输编码，通过轻量有状态路径字典压缩重复路径：

1. **首次出现**：携带完整路径数组。
2. **第二次出现**：分配单调递增整数路径 ID 并驻留字典。
3. **相邻帧连续命中同一路径**：省略路径字段进入短帧模式，解码器沿用上一帧路径。若流的首帧即为短帧，或帧引用了未知路径 ID，解码器立即拒绝。
4. **遇到 `Replace`**：编解码双方同步清空字典，避免长会话期间字典无限增长。
