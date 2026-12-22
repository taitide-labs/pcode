automation "prepare_and_execute_tool" {
  title       = "工具校验、门禁与意图落盘"
  description = "执行 pcode.tool 的 call 阶段：解析工具、参数校验、运行 beforeTool 门禁（可挂起审批）并提交 execute 意图。"
  status      = "planned"

  readmodel "tools_pending_call_phase" {
    title    = "待准备工具任务队列"
    question = "哪些 pcode.tool 任务处于 call 或唤醒后的 parked 阶段等待门禁与意图提交？"
    from = [
      event.harness.tool_round_started,
      event.session.task_reserved,
      event.harness.tool_call_intent_recorded,
      event.harness.tool_call_parked,
      event.harness.tool_call_completed,
    ]
    to = [processor.tool_call_processor]

    field "tool_task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "call_id" {
      type    = "String"
      example = "call_01"
    }
  }

  processor "tool_call_processor" {
    title = "工具准入处理器"
    to    = [command.commit_tool_intent_or_gate_park]
  }

  command "commit_tool_intent_or_gate_park" {
    title     = "提交工具意图或审批门禁挂起"
    aggregate = aggregate.harness.run
    to = [
      event.harness.tool_call_intent_recorded,
      event.session.task_checkpointed,
      event.harness.tool_call_parked,
      event.session.task_sleeping,
    ]

    field "tool_task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "call_id" {
      type    = "String"
      example = "call_01"
    }
  }

  scenario "tool_round_enqueues_tool_tasks" {
    title = "工具回合创建后工具任务进入待准入队列"
    case  = "appear"

    given {
      event = event.harness.tool_round_started

      field "conversation_id" {
        type    = "Long"
        example = 1
      }

      field "tool_task_ids" {
        cardinality = "List"
        type        = "Long"
        example     = [15]
      }
    }

    then {
      readmodel = readmodel.tools_pending_call_phase

      field "tool_task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }
  }

  scenario "validated_tool_commits_execute_intent" {
    title = "通过校验与门禁后原子写入 execute 意图与重放策略"
    case  = "happy_path"

    given {
      readmodel = readmodel.tools_pending_call_phase

      field "tool_task_id" {
        type    = field_type.session.task_id
        example = 15
      }

      field "call_id" {
        type    = "String"
        example = "call_01"
      }
    }

    when {
      processor = processor.tool_call_processor
    }

    then {
      event = event.harness.tool_call_intent_recorded

      field "replay_policy" {
        type    = "String"
        example = "unsafe"
      }
    }

    then {
      event = event.session.task_checkpointed

      field "phase" {
        type    = "String"
        example = "execute"
      }
    }
  }

  scenario "before_tool_gate_parks_for_approval_signal" {
    title = "审批 Gate 将工具零进程挂起在 call 阶段等待信号"
    case  = "authorization"

    given {
      readmodel = readmodel.tools_pending_call_phase

      field "tool_task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }

    when {
      processor = processor.tool_call_processor
    }

    then {
      event = event.harness.tool_call_parked

      field "park_stage" {
        type    = "String"
        example = "gate"
      }
    }

    then {
      event = event.session.task_sleeping

      field "phase" {
        type    = "String"
        example = "call"
      }
    }
  }
}

automation "settle_or_park_tool" {
  title       = "结算或挂起工具调用"
  description = "翻译外部或进程内工具返回：经 afterTool 落盘 pcode.tool-result，或零进程挂起等待外部信号/子任务。"
  status      = "planned"

  readmodel "incoming_tool_outcomes" {
    title    = "待结算工具返回队列"
    question = "哪些工具执行结果或挂起请求需要写入事务线？"
    from     = [event.extension_runtime.tool_execution_finished]
    to       = [processor.tool_outcome_translator]

    field "tool_task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "tool_call_id" {
      type    = "String"
      example = "call_01"
    }

    field "outcome_kind" {
      type    = "String"
      example = "result"
    }
  }

  processor "tool_outcome_translator" {
    title = "工具结果翻译器"
    to    = [command.settle_or_park_tool_task]
  }

  command "settle_or_park_tool_task" {
    title     = "落盘工具结果或进入挂起"
    aggregate = aggregate.harness.run
    to = [
      event.session.entry_appended,
      event.harness.tool_call_completed,
      event.harness.tool_call_parked,
      event.session.task_sleeping,
      event.session.task_waiting,
      event.session.task_completing_held,
      event.session.task_terminated,
      event.session.document_retired,
    ]

    field "tool_task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "call_id" {
      type    = "String"
      example = "call_01"
    }
  }

  scenario "tool_return_appears_in_translation_queue" {
    title = "工具返回事件进入待结算列表"
    case  = "appear"

    given {
      event = event.extension_runtime.tool_execution_finished

      field "tool_task_id" {
        type    = "Long"
        example = 15
      }

      field "outcome_kind" {
        type    = "String"
        example = "result"
      }
    }

    then {
      readmodel = readmodel.incoming_tool_outcomes

      field "tool_task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }
  }

  scenario "tool_result_appends_entry_and_terminates_task" {
    title = "工具完成后写入 pcode.tool-result 并终结任务"
    case  = "happy_path"

    given {
      event = event.extension_runtime.tool_execution_finished

      field "tool_task_id" {
        type    = "Long"
        example = 15
      }

      field "outcome_kind" {
        type    = "String"
        example = "result"
      }

      field "is_error" {
        type    = "Boolean"
        example = false
      }
    }

    when {
      processor = processor.tool_outcome_translator
    }

    then {
      event = event.session.entry_appended

      field "entry_kind" {
        type    = "String"
        example = "pcode.tool-result"
      }
    }

    then {
      event = event.harness.tool_call_completed

      field "is_error" {
        type    = "Boolean"
        example = false
      }
    }

    then {
      event = event.session.task_terminated

      field "outcome_status" {
        type    = "String"
        example = "completed"
      }
    }
  }

  scenario "tool_parks_for_webhook_without_holding_process" {
    title = "工具请求零进程挂起等待外部 Webhook 信号"
    case  = "alternative_path"

    given {
      event = event.extension_runtime.tool_execution_finished

      field "tool_task_id" {
        type    = "Long"
        example = 15
      }

      field "outcome_kind" {
        type    = "String"
        example = "park"
      }

      field "park_kind" {
        type    = "String"
        example = "sleeping"
      }
    }

    when {
      processor = processor.tool_outcome_translator
    }

    then {
      event = event.harness.tool_call_parked

      field "park_stage" {
        type    = "String"
        example = "execute"
      }
    }

    then {
      event = event.session.task_sleeping

      field "phase" {
        type    = "String"
        example = "parked"
      }
    }
  }

  scenario "tool_with_live_owned_subagent_holds_completing" {
    title = "工具仍有活跃普通子会话时进入 completing 排空保持"
    case  = "variant"

    given {
      event = event.extension_runtime.tool_execution_finished

      field "tool_task_id" {
        type    = "Long"
        example = 15
      }

      field "outcome_kind" {
        type    = "String"
        example = "result"
      }
    }

    when {
      processor = processor.tool_outcome_translator
    }

    then {
      event = event.harness.tool_call_completed

      field "is_error" {
        type    = "Boolean"
        example = false
      }
    }

    then {
      event = event.session.task_completing_held

      field "live_owned_count" {
        type    = "Int"
        example = 1
      }
    }
  }
}

automation "deliver_external_signal" {
  title       = "投递外部结构化信号"
  description = "接收外部回调并向活任务投递 typed Signal，遵循先到留存、单键单等与 duplicate/closed 语义。"
  status      = "planned"

  readmodel "incoming_signal_callbacks" {
    title    = "待投递外部信号队列"
    question = "哪些外部回调需要校验并投递到对应任务？"
    from     = [event.external_notifier.webhook_callback_received]
    to       = [processor.signal_delivery_translator]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "signal_name" {
      type    = "String"
      example = "app.approval"
    }

    field "signal_key" {
      type              = "String"
      deduplication_key = true
      example           = "approve-call-01"
    }
  }

  processor "signal_delivery_translator" {
    title = "信号投递翻译器"
    to    = [command.deliver_signal]
  }

  command "deliver_signal" {
    title     = "持久投递信号并按需唤醒任务"
    aggregate = aggregate.session.task
    to        = [event.session.signal_delivered, event.session.task_reserved]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "signal_name" {
      type    = "String"
      example = "app.approval"
    }

    field "signal_key" {
      type              = "String"
      deduplication_key = true
      example           = "approve-call-01"
    }

    field "signal_version" {
      type    = "Int"
      example = 1
    }
  }

  scenario "webhook_callback_enters_signal_queue" {
    title = "外部回调进入待投递信号列表"
    case  = "appear"

    given {
      event = event.external_notifier.webhook_callback_received

      field "task_id" {
        type    = "Long"
        example = 15
      }

      field "signal_key" {
        type    = "String"
        example = "approve-call-01"
      }
    }

    then {
      readmodel = readmodel.incoming_signal_callbacks

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }
  }

  scenario "signal_wakes_sleeping_task" {
    title = "信号命中休眠等待键时持久化并立即唤醒任务"
    case  = "happy_path"

    given {
      event = event.session.task_sleeping

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }
    }

    given {
      event = event.external_notifier.webhook_callback_received

      field "task_id" {
        type    = "Long"
        example = 15
      }

      field "signal_key" {
        type    = "String"
        example = "approve-call-01"
      }
    }

    when {
      processor = processor.signal_delivery_translator
    }

    then {
      event = event.session.signal_delivered

      field "signal_key" {
        type    = "String"
        example = "approve-call-01"
      }
    }

    then {
      event = event.session.task_reserved

      field "wake_reason" {
        type    = "String"
        example = "signal"
      }
    }
  }

  scenario "duplicate_signal_delivery_dispatches_nothing" {
    title = "同一等待键重复投递返回 duplicate 且不重复写入"
    case  = "business_duplicate"

    given {
      event = event.session.signal_delivered

      field "task_id" {
        type    = field_type.session.task_id
        example = 15
      }

      field "signal_key" {
        type    = "String"
        example = "approve-call-01"
      }
    }

    given {
      event = event.external_notifier.webhook_callback_received

      field "task_id" {
        type    = "Long"
        example = 15
      }

      field "signal_key" {
        type    = "String"
        example = "approve-call-01"
      }
    }

    when {
      processor = processor.signal_delivery_translator
    }

    then {
      expect_no_dispatch = true
      command            = command.deliver_signal
    }
  }
}

automation "wake_sleeping_tasks" {
  title       = "时钟到期唤醒休眠任务"
  description = "宿主时钟或闹钟到达最早 until 截止时间后唤醒到期任务，并标记超时信号过期。"
  status      = "planned"

  readmodel "due_wake_alarms" {
    title    = "到期唤醒时钟列表"
    question = "哪些时钟触发事件需要检查并唤醒到期休眠任务？"
    from     = [event.external_notifier.wake_alarm_fired]
    to       = [processor.sleep_wake_processor]

    field "now_ms" {
      type    = "Long"
      example = 1760003600000
    }
  }

  processor "sleep_wake_processor" {
    title = "休眠唤醒处理器"
    to    = [command.wake_due_task]
  }

  command "wake_due_task" {
    title     = "唤醒到期任务"
    aggregate = aggregate.session.task
    to        = [event.session.signal_expired, event.session.task_reserved]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "now_ms" {
      type    = "Long"
      example = 1760003600000
    }
  }

  scenario "alarm_event_enters_due_wake_list" {
    title = "宿主唤醒闹钟进入待处理列表"
    case  = "appear"

    given {
      event = event.external_notifier.wake_alarm_fired

      field "now_ms" {
        type    = "Long"
        example = 1760003600000
      }
    }

    then {
      readmodel = readmodel.due_wake_alarms

      field "now_ms" {
        type    = "Long"
        example = 1760003600000
      }
    }
  }

  scenario "expired_signal_sleep_marks_key_expired_and_wakes" {
    title = "信号等待超时标记过期并以 expired 唤醒任务"
    case  = "happy_path"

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

    given {
      event = event.external_notifier.wake_alarm_fired

      field "now_ms" {
        type    = "Long"
        example = 1760003600000
      }
    }

    when {
      processor = processor.sleep_wake_processor
    }

    then {
      event = event.session.signal_expired

      field "signal_key" {
        type    = "String"
        example = "approve-call-01"
      }
    }

    then {
      event = event.session.task_reserved

      field "wake_reason" {
        type    = "String"
        example = "expired"
      }
    }
  }
}
