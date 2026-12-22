state_change "abort_conversation" {
  title       = "中止会话运行"
  description = "在同一原子提交内撤回未标记 keep 的排队输入，并沿所有权树级联标记任务中止。"
  status      = "planned"

  screen "stop_button" {
    title = "停止运行按钮"
    kind  = "ui"
    actor = actor.user
    to    = [command.abort_conversation]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "include_background" {
      type    = "Boolean"
      example = false
    }
  }

  command "abort_conversation" {
    title     = "原子撤回排队并级联标记中止"
    aggregate = aggregate.session.task
    to        = [event.harness.submission_withdrawn, event.session.task_abort_requested]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "include_background" {
      type    = "Boolean"
      example = false
    }
  }

  scenario "abort_marks_ordinary_subtree_and_withdraws_inbox" {
    title = "普通中止撤回排队输入并跳过 background 子树边界"
    case  = "happy_path"

    given {
      event = event.harness.run_started

      field "conversation_id" {
        type    = "Long"
        example = 1
      }

      field "generation_task_id" {
        type    = "Long"
        example = 14
      }
    }

    when {
      command = command.abort_conversation

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }

      field "include_background" {
        type    = "Boolean"
        example = false
      }
    }

    then {
      event = event.harness.submission_withdrawn

      field "reason" {
        type    = "String"
        example = "conversation_abort"
      }
    }

    then {
      event = event.session.task_abort_requested

      field "task_id" {
        type    = field_type.session.task_id
        example = 14
      }
    }
  }
}

automation "drain_and_abort_tasks" {
  title       = "排空子树与执行中止补偿"
  description = "等待被标记任务的普通子任务全部终结后运行中止处理器与工具 cancel 补偿，退役文档并释放运行。"
  status      = "planned"

  readmodel "tasks_pending_abort_drain" {
    title    = "待排空中止任务队列"
    question = "哪些已标记中止或处于 completing 的任务等待子树排空并终结？"
    from = [
      event.session.task_abort_requested,
      event.session.task_completing_held,
      event.session.task_terminated,
    ]
    to = [processor.abort_drain_processor]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }
  }

  processor "abort_drain_processor" {
    title = "中止排空处理器"
    to    = [command.finalize_aborted_task]
  }

  command "finalize_aborted_task" {
    title     = "执行中止终结并退役文档"
    aggregate = aggregate.session.task
    to = [
      event.session.entry_appended,
      event.session.task_terminated,
      event.session.document_retired,
      event.harness.submission_settled,
      event.harness.run_ended,
    ]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }
  }

  scenario "abort_marked_task_enters_drain_queue" {
    title = "被标记中止的任务进入排空队列"
    case  = "appear"

    given {
      event = event.session.task_abort_requested

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }

    then {
      readmodel = readmodel.tasks_pending_abort_drain

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }
  }

  scenario "terminated_task_leaves_drain_queue" {
    title = "终结后的任务从排空队列移除"
    case  = "disappear"

    given {
      event = event.session.task_abort_requested

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }

    given {
      event = event.session.task_terminated

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }

      field "outcome_status" {
        type    = "String"
        example = "aborted"
      }
    }

    then {
      expect_empty_list = true
      readmodel         = readmodel.tasks_pending_abort_drain
    }
  }

  scenario "drained_tool_commits_aborted_result_and_retires_docs" {
    title = "子树排空后工具运行 cancel 与 afterTool 并写入 aborted 结果"
    case  = "compensation"

    given {
      readmodel = readmodel.tasks_pending_abort_drain

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }

    when {
      processor = processor.abort_drain_processor
    }

    then {
      event = event.session.entry_appended

      field "entry_kind" {
        type    = "String"
        example = "pcode.tool-result"
      }
    }

    then {
      event = event.session.task_terminated

      field "outcome_status" {
        type    = "String"
        example = "aborted"
      }
    }

    then {
      event = event.session.document_retired

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }
    }
  }
}

automation "recover_after_restart" {
  title       = "进程重启后确定性恢复"
  description = "重开存储后扫描未终结任务：保持挂起任务不动，按重放策略恢复中断的运行中任务，超 restartLimit 自动断路。"
  status      = "planned"

  readmodel "unsettled_tasks_after_reopen" {
    title    = "重开后未终结任务清单"
    question = "进程崩溃或关闭重开后，哪些未终结任务需要按检查点恢复或断路？"
    from = [
      event.session.task_created,
      event.session.task_reserved,
      event.session.task_checkpointed,
      event.session.task_sleeping,
      event.session.task_waiting,
      event.session.task_terminated,
    ]
    to = [processor.recovery_scheduler]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "phase" {
      type    = "String"
      example = "execute"
    }
  }

  processor "recovery_scheduler" {
    title = "崩溃恢复调度器"
    to    = [command.recover_interrupted_task]
  }

  command "recover_interrupted_task" {
    title     = "按检查点恢复或断路任务"
    aggregate = aggregate.session.task
    to = [
      event.session.task_reserved,
      event.session.entry_appended,
      event.harness.tool_call_completed,
      event.session.task_sleeping,
      event.session.task_terminated,
    ]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }
  }

  scenario "interrupted_running_task_appears_in_recovery_list" {
    title = "崩溃中断的运行中任务出现在恢复清单"
    case  = "appear"

    given {
      event = event.session.task_checkpointed

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }

      field "phase" {
        type    = "String"
        example = "execute"
      }
    }

    then {
      readmodel = readmodel.unsettled_tasks_after_reopen

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }
  }

  scenario "unsafe_tool_interrupted_in_execute_fails_without_rerun" {
    title = "replay=unsafe 的工具在 execute 意图后崩溃直接写 interrupted 不重复执行"
    case  = "compensation"

    given {
      readmodel = readmodel.unsettled_tasks_after_reopen

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }

      field "phase" {
        type    = "String"
        example = "execute"
      }
    }

    when {
      processor = processor.recovery_scheduler
    }

    then {
      event = event.harness.tool_call_completed

      field "is_error" {
        type    = "Boolean"
        example = true
      }
    }

    then {
      event = event.session.task_terminated

      field "outcome_status" {
        type    = "String"
        example = "failed"
      }
    }
  }

  scenario "restart_limit_exceeded_circuit_breaks_task" {
    title = "连续崩溃达到 restartLimit 时自动断路终结防止无限崩溃循环"
    case  = "limit"

    given {
      readmodel = readmodel.unsettled_tasks_after_reopen

      field "task_id" {
        type    = field_type.session.task_id
        example = 14
      }

      field "phase" {
        type    = "String"
        example = "request"
      }
    }

    when {
      processor = processor.recovery_scheduler
    }

    then {
      event = event.session.task_terminated

      field "outcome_status" {
        type    = "String"
        example = "failed"
      }
    }
  }
}

state_view "view_conversation" {
  title       = "查询会话实时视图"
  description = "提供滑动窗口转录、pcode.live 实时运行态与 pcode.inbox 队列，迟到端零重放直读。"
  status      = "planned"

  readmodel "conversation_window" {
    title    = "会话滑动窗口视图"
    question = "当前会话的最新可见转录窗口、实时生成/工具槽位与排队输入是什么？"
    from = [
      event.session.conversation_created,
      event.session.conversation_forked,
      event.session.entry_appended,
      event.session.document_changed,
      event.harness.run_started,
      event.harness.run_ended,
    ]
    to = [screen.conversation_transcript_view]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "latest_entry_id" {
      type     = field_type.session.entry_id
      optional = true
    }

    field "busy" {
      type    = "Boolean"
      example = true
    }
  }

  screen "conversation_transcript_view" {
    title = "会话转录界面"
    kind  = "ui"
    actor = actor.user
  }

  scenario "empty_conversation_before_any_events" {
    title         = "无事件前视图为空"
    empty_history = true

    then {
      expect_empty_list = true
      readmodel         = readmodel.conversation_window
    }
  }

  scenario "late_joiner_observes_committed_entries_and_live_run" {
    title = "迟到端直读已提交转录与繁忙态"
    case  = "appear"

    given {
      event = event.session.conversation_created

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }
    }

    given {
      event = event.session.entry_appended

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }

      field "entry_id" {
        type    = field_type.session.entry_id
        example = 102
      }
    }

    given {
      event = event.harness.run_started

      field "conversation_id" {
        type    = "Long"
        example = 1
      }
    }

    then {
      readmodel = readmodel.conversation_window

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }

      field "latest_entry_id" {
        type    = field_type.session.entry_id
        example = 102
      }

      field "busy" {
        type    = "Boolean"
        example = true
      }
    }
  }
}

state_view "view_task_graph" {
  title       = "查询任务图与唤醒状态"
  description = "暴露结构化并发所有权树、任务挂起详情（until/signals）与宿主 wake 下次唤醒时间。"
  status      = "planned"

  readmodel "task_graph_and_wake" {
    title    = "任务图与唤醒视图"
    question = "当前有哪些活跃/挂起任务构成所有权树，以及宿主机下一次需要唤醒的时间是什么？"
    from = [
      event.session.task_created,
      event.session.task_reserved,
      event.session.task_waiting,
      event.session.task_sleeping,
      event.session.task_completing_held,
      event.session.task_terminated,
    ]
    to = [screen.task_graph_api]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "active" {
      type    = "Boolean"
      example = false
    }

    field "next_wake_at_ms" {
      type     = "Long"
      optional = true
      example  = 1760003600000
    }
  }

  screen "task_graph_api" {
    title        = "任务图与唤醒接口"
    kind         = "api"
    api_endpoint = "GET /sessions/{sessionId}/task-graph"
    actor        = actor.host_app
  }

  scenario "sleeping_task_reports_inactive_with_wake_deadline" {
    title = "全部任务挂起休眠时报告 active=false 与最早唤醒时间"
    case  = "change"

    given {
      event = event.session.task_created

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }

    given {
      event = event.session.task_sleeping

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }

      field "until_ms" {
        type    = "Long"
        example = 1760003600000
      }
    }

    then {
      readmodel = readmodel.task_graph_and_wake

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }

      field "active" {
        type    = "Boolean"
        example = false
      }

      field "next_wake_at_ms" {
        type    = "Long"
        example = 1760003600000
      }
    }
  }
}
