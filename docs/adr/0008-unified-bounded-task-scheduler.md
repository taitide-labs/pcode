# 统一参数化有界任务调度核与 Panic 隔离自愈

Status: accepted

合并原先分离的单步执行器与并发驱动循环，收敛为单一参数化调度核（`step_up_to(limit)`），并引入仅驻留非终态任务的有界活跃任务图（`ActiveTaskGraph`）与 `JoinSet` 任务 Panic 捕获自愈机制。

双轨调度实现导致候选筛选、版本迁移与信号消费逻辑重复且出现语义分叉；全量保留历史终态任务的内存镜像在长会话下呈线性内存泄漏与双倍全量克隆；并发驱动忽略 `JoinError::is_panic()` 会令 Panic 任务永久停留在 `Running` 态并导致所有等待方死锁。

## 备选方案

- **继续维护单步与并发两套实现并各自打补丁**：难以保证确定性仿真测试与生产并发驱动走完全一致的状态转移代码路径，未来任何调度语义改动均需双处同步。

## 影响

- 确定性单步模式（`step_once` / `run_until_idle`）与生产并发驱动模式（`resume`）共用同一套候选规划、预留、版本迁移、信号消费与终态清理逻辑，仅以并发上限参数与互斥模式守卫区分。
- `ActiveTaskGraph` 按所有权边维护普通活跃子工作引用计数，子任务终结将父任务引用计数归零时在同一提交事务内联动推进 `Completing -> Terminal`，内存驻留严格受活跃任务数 $O(A_{\text{active}})$ 有界约束。
- 并发执行的任务处理器发生 Panic 时，调度器通过 `tokio::task::Id -> TaskId` 映射自动提交 `TaskOutcome::Faulted`、执行终态清理并向宿主上报 `ReportKind::TaskFaulted`。
