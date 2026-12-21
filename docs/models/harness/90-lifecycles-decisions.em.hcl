evidence_source "pi_durable_spec" {
  kind     = "document"
  location = "/Users/sony/githubs/earendil-works/pi/packages/durable/docs/spec.md"
}

evidence_source "pi_group_commit_doc" {
  kind     = "document"
  location = "/Users/sony/githubs/earendil-works/pi/packages/durable/docs/group-commit.md"
}

evidence_source "pi_suspendable_spec" {
  kind     = "document"
  location = "/Users/sony/githubs/earendil-works/pi/packages/durable/docs/suspendable/spec.md"
}

lifecycle "task" {
  aggregate = aggregate.session.task

  state "pending" {
    path = "main"
  }

  state "running" {
    path = "main"
  }

  state "waiting" {
    path = "main"
  }

  state "sleeping" {
    path = "main"
  }

  state "completing" {
    path = "main"
  }

  state "terminal" {
    end  = true
    path = "main"
  }

  transition "create_task" {
    command = command.admit_queued_submissions.place_submission_and_start_run
    events  = [event.session.task_created]
    before  = []
    after   = state.pending
  }

  transition "reserve_task" {
    command = command.prepare_generation_turn.prepare_generation_request
    events  = [event.session.task_reserved]
    before  = [state.pending]
    after   = state.running
  }

  transition "wait_for_children" {
    command = command.classify_model_response.classify_generation_outcome
    events  = [event.session.task_waiting]
    before  = [state.running]
    after   = state.waiting
  }

  transition "park_sleeping" {
    command = command.prepare_and_execute_tool.commit_tool_intent_or_gate_park
    events  = [event.session.task_sleeping]
    before  = [state.running]
    after   = state.sleeping
  }

  transition "wake_by_signal" {
    command = command.deliver_external_signal.deliver_signal
    events  = [event.session.signal_delivered, event.session.task_reserved]
    before  = [state.sleeping]
    after   = state.running
  }

  transition "wake_by_clock" {
    command = command.wake_sleeping_tasks.wake_due_task
    events  = [event.session.task_reserved]
    before  = [state.sleeping]
    after   = state.running
  }

  transition "hold_completing" {
    command = command.settle_or_park_tool.settle_or_park_tool_task
    events  = [event.session.task_completing_held]
    before  = [state.running]
    after   = state.completing
  }

  transition "terminate_after_drain" {
    command = command.drain_and_abort_tasks.finalize_aborted_task
    events  = [event.session.task_terminated]
    before  = [state.running, state.waiting, state.sleeping, state.completing]
    after   = state.terminal
  }

  invalid_transition "commit_run_after_terminal" {
    command = command.prepare_and_execute_tool.commit_tool_intent_or_gate_park
    reason  = "终态任务不可再提交运行期检查点或挂起。"
    before  = [state.terminal]
  }

  invalid_transition "deliver_signal_to_terminal_task" {
    command = command.deliver_external_signal.deliver_signal
    reason  = "进入 completing 或 terminal 的任务关闭信号接收并返回 closed。"
    before  = [state.completing, state.terminal]
  }
}

lifecycle "submission" {
  aggregate = aggregate.harness.submission

  state "queued" {
    path = "main"
  }

  state "placed" {
    path = "main"
  }

  state "settled" {
    end  = true
    path = "main"
  }

  state "withdrawn" {
    end  = true
    path = "cancel"
  }

  transition "admit_queued" {
    command = command.submit_input.admit_submission
    events  = [event.harness.submission_admitted]
    before  = []
    after   = state.queued
  }

  transition "place_to_transcript" {
    command = command.admit_queued_submissions.place_submission_and_start_run
    events  = [event.harness.submission_placed]
    before  = [state.queued]
    after   = state.placed
  }

  transition "settle_submission" {
    command = command.classify_model_response.classify_generation_outcome
    events  = [event.harness.submission_settled]
    before  = [state.placed]
    after   = state.settled
  }

  transition "withdraw_on_abort" {
    command = command.abort_conversation.abort_conversation
    events  = [event.harness.submission_withdrawn]
    before  = [state.queued]
    after   = state.withdrawn
  }

  invalid_transition "withdraw_already_placed" {
    command = command.abort_conversation.abort_conversation
    reason  = "已落位或已结案的提交不可撤回，运行中的输入须按中止结算为 unanswered。"
    before  = [state.placed, state.settled]
  }
}

evidence "invariants_source" {
  certainty = "stated"
  location  = "spec.md §1, §4, §10.1"
  source    = evidence_source.pi_durable_spec
  on        = workflow.mutate_document
}

evidence "group_commit_source" {
  certainty = "stated"
  location  = "group-commit.md §2-§3"
  source    = evidence_source.pi_group_commit_doc
  on        = aggregate.session.session_line
}

evidence "suspendable_signal_source" {
  certainty = "stated"
  location  = "suspendable/spec.md §2, §5; spec.md §5.6-§5.7"
  source    = evidence_source.pi_suspendable_spec
  on        = lifecycle.task
}

evidence "builtin_tasks_source" {
  certainty = "stated"
  location  = "spec.md §8.3-§8.7"
  source    = evidence_source.pi_durable_spec
  on        = bounded_context.harness
}

decision "dual_language_boundary" {
  kind      = "choice"
  statement = "将通用持久执行引擎（session）与 Agent 执行编排域（harness）在统一语言与模块边界上清晰分离，同时共享同一进程内原子提交线。"
  reason    = "session 不感知 LLM/Tool/Compaction，归属技术底座；harness 负责 Run/Turn/Inbox/三内置任务，避免语言污染并维持单事务原子性。"
  on        = bounded_context.harness
}

decision "complete_five_primitives_three_tasks" {
  kind      = "choice"
  statement = "一期即按完整语义交付五原语（含 Group Commit、Deferred Commit、Document Delta、结构化并发、Signal/Sleep）与三内置任务（generation/tool/compaction），业务工具与高级工作流全部外置为扩展。"
  reason    = "五原语与三内置任务本身即最小完备内核，避免先裁剪后返工破坏持久化 Schema 与不变量。"
}

decision "conversation_view_fan_in" {
  kind      = "accepted_debt"
  signal    = "EM403"
  statement = "会话滑动窗口视图聚合多类会话与运行事件。"
  reason    = "客户端迟到加入时需单次直读完整窗口、实时态与排队态，拆分多个视图会导致客户端拼装出现跨提交撕裂。"
  on        = readmodel.view_conversation.conversation_window
}

decision "atomic_multi_record_commits" {
  kind      = "accepted_debt"
  signal    = "EM402"
  statement = "单次会话事务提交同时产出条目、文档、任务与提交状态变更等多条领域事件。"
  reason    = "依据 spec.md §1 不变量 1，一条 Session 提交必须跨 Entry/Document/Task/Submission 保持全有或全无原子性，不能拆分为最终一致的独立命令。"
  on        = command.admit_queued_submissions.place_submission_and_start_run
}

decision "atomic_abort_withdraw_and_mark" {
  kind      = "accepted_debt"
  signal    = "EM402"
  statement = "abort_conversation 在同一事务内撤回排队输入并级联标记任务中止。"
  reason    = "依据 spec.md §5.4，撤回与标记必须原子完成，防止准备中止期间到达的新输入遗漏。"
  on        = command.abort_conversation.abort_conversation
}

decision "task_graph_view_fan_in" {
  kind      = "accepted_debt"
  signal    = "EM403"
  statement = "任务图与唤醒视图聚合全部任务生命周期事件。"
  reason    = "所有权树与宿主 wake() 闹钟必须基于同一提交前缀保持一致。"
  on        = readmodel.view_task_graph.task_graph_and_wake
}
