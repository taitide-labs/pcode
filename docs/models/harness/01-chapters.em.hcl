chapter "ch01_session_foundation" {
  title       = "会话、文档与扩展基础"
  description = "会话创建与分叉、单写事务线文档原子变更以及扩展热重载。"
  workflows = [
    workflow.create_conversation,
    workflow.fork_conversation,
    workflow.mutate_document,
    workflow.reload_extensions,
  ]
}

chapter "ch02_submission_and_inbox" {
  title       = "提交准入与收件箱边界"
  description = "带 requestId 幂等保障的提交准入，以及空闲与回合边界上的 Inbox 落位。"
  workflows = [
    workflow.submit_input,
    workflow.admit_queued_submissions,
  ]
}

chapter "ch03_generation_loop" {
  title       = "推理回合与响应分类"
  description = "上下文 10 条规约派生、pcode.system 差量同步、模型流式推理与结果分类。"
  workflows = [
    workflow.prepare_generation_turn,
    workflow.classify_model_response,
  ]
}

chapter "ch04_tool_and_signals" {
  title       = "工具执行、门禁与零进程挂起"
  description = "Effect Sandwich 工具执行、审批 Gate、零进程 Park、外部信号投递与定时唤醒。"
  workflows = [
    workflow.prepare_and_execute_tool,
    workflow.settle_or_park_tool,
    workflow.deliver_external_signal,
    workflow.wake_sleeping_tasks,
  ]
}

chapter "ch05_compaction" {
  title       = "上下文压缩"
  description = "手动、后台阈值、阻塞阈值与溢出触发的上下文摘要压缩与陈旧摘要防护。"
  workflows = [
    workflow.request_manual_compaction,
    workflow.run_compaction_task,
  ]
}

chapter "ch06_abort_recovery_views" {
  title       = "结构化中止、崩溃恢复与视图"
  description = "级联中止与排空、进程重启后的确定性恢复以及零重放 CQRS 只读视图。"
  workflows = [
    workflow.abort_conversation,
    workflow.drain_and_abort_tasks,
    workflow.recover_after_restart,
    workflow.view_conversation,
    workflow.view_task_graph,
  ]
}
