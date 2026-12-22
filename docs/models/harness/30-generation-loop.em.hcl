automation "prepare_generation_turn" {
  title       = "准备推理回合与上下文"
  description = "预约 pcode.generation 任务，按 10 条规则派生上下文、检测压缩阈值并同步 pcode.system 差量。"
  status      = "planned"

  readmodel "generations_ready_to_prepare" {
    title    = "待准备推理任务队列"
    question = "哪些 pcode.generation 任务就绪并等待执行 prepare 阶段？"
    from = [
      event.session.task_created,
      event.session.task_reserved,
      event.session.task_checkpointed,
      event.session.task_waiting,
      event.session.task_terminated,
    ]
    to = [processor.generation_prepare_processor]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "phase" {
      type    = "String"
      example = "prepare"
    }
  }

  processor "generation_prepare_processor" {
    title = "推理准备处理器"
    to    = [command.prepare_generation_request]
  }

  command "prepare_generation_request" {
    title     = "提交推理请求意图或触发压缩"
    aggregate = aggregate.harness.run
    to = [
      event.session.task_reserved,
      event.session.entry_appended,
      event.harness.system_prompt_synced,
      event.session.task_checkpointed,
      event.harness.compaction_started,
      event.session.task_waiting,
    ]

    field "task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "run_id" {
      type = field_type.harness.run_id
    }
  }

  scenario "new_generation_appears_in_prepare_queue" {
    title = "新建推理任务进入待准备列表"
    case  = "appear"

    given {
      event = event.session.task_created

      field "task_id" {
        type    = field_type.session.task_id
        example = 14
      }

      field "task_kind" {
        type    = "String"
        example = "pcode.generation"
      }
    }

    then {
      readmodel = readmodel.generations_ready_to_prepare

      field "task_id" {
        type    = field_type.session.task_id
        example = 14
      }
    }
  }

  scenario "system_prompt_synced_and_request_intent_committed" {
    title = "系统提示变化时追加 pcode.system 并推进到 request 意图阶段"
    case  = "happy_path"

    given {
      readmodel = readmodel.generations_ready_to_prepare

      field "task_id" {
        type    = field_type.session.task_id
        example = 14
      }

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }
    }

    when {
      processor = processor.generation_prepare_processor
    }

    then {
      event = event.harness.system_prompt_synced

      field "sections_changed" {
        type    = "Boolean"
        example = true
      }
    }

    then {
      event = event.session.task_checkpointed

      field "task_id" {
        type    = field_type.session.task_id
        example = 14
      }

      field "phase" {
        type    = "String"
        example = "request"
      }
    }
  }

  scenario "blocking_threshold_triggers_owned_compaction" {
    title = "超过阻塞压缩阈值时创建子压缩任务并等待其完成"
    case  = "alternative_path"

    given {
      readmodel = readmodel.generations_ready_to_prepare

      field "task_id" {
        type    = field_type.session.task_id
        example = 14
      }
    }

    when {
      processor = processor.generation_prepare_processor
    }

    then {
      event = event.harness.compaction_started

      field "compaction_reason" {
        type    = "String"
        example = "threshold"
      }

      field "blocking" {
        type    = "Boolean"
        example = true
      }
    }

    then {
      event = event.session.task_waiting

      field "task_id" {
        type    = field_type.session.task_id
        example = 14
      }

      field "join_policy" {
        type    = "String"
        example = "allSettled"
      }
    }
  }
}

automation "classify_model_response" {
  title       = "分类模型响应与回合流转"
  description = "翻译外部模型服务商响应：落盘 pcode.assistant、开启工具回合、退避重试、溢出压缩或结束运行。"
  status      = "planned"

  readmodel "incoming_model_outcomes" {
    title    = "待分类模型返回队列"
    question = "哪些外部模型流式结果或失败事实需要翻译并驱动推理状态机？"
    from = [
      event.model_provider.model_stream_finished,
      event.model_provider.model_request_failed,
    ]
    to = [processor.model_response_classifier]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "generation_task_id" {
      type = field_type.session.task_id
    }

    field "stop_reason" {
      type     = "String"
      optional = true
      example  = "toolUse"
    }

    field "error_kind" {
      type     = "String"
      optional = true
      example  = "context_overflow"
    }
  }

  processor "model_response_classifier" {
    title = "响应分类翻译器"
    to    = [command.classify_generation_outcome]
  }

  command "classify_generation_outcome" {
    title     = "原子分类模型结果"
    aggregate = aggregate.harness.run
    to = [
      event.session.entry_appended,
      event.harness.generation_response_recorded,
      event.session.task_created,
      event.harness.tool_round_started,
      event.session.task_waiting,
      event.session.task_sleeping,
      event.harness.compaction_started,
      event.harness.submission_settled,
      event.harness.run_ended,
      event.session.task_terminated,
    ]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "generation_task_id" {
      type = field_type.session.task_id
    }

    field "run_id" {
      type = field_type.harness.run_id
    }
  }

  scenario "model_outcome_enters_translation_queue" {
    title = "外部模型完成事实进入待分类列表"
    case  = "appear"

    given {
      event = event.model_provider.model_stream_finished

      field "generation_task_id" {
        type    = "Long"
        example = 14
      }

      field "stop_reason" {
        type    = "String"
        example = "toolUse"
      }
    }

    then {
      readmodel = readmodel.incoming_model_outcomes

      field "generation_task_id" {
        type    = field_type.session.task_id
        example = 14
      }
    }
  }

  scenario "tool_use_starts_owned_tool_round_and_waits" {
    title = "模型发出工具调用时创建子任务并进入 waiting"
    case  = "happy_path"

    given {
      event = event.model_provider.model_stream_finished

      field "generation_task_id" {
        type    = "Long"
        example = 14
      }

      field "stop_reason" {
        type    = "String"
        example = "toolUse"
      }

      field "tool_call_count" {
        type    = "Int"
        example = 2
      }
    }

    when {
      processor = processor.model_response_classifier
    }

    then {
      event = event.harness.generation_response_recorded

      field "stop_reason" {
        type    = "String"
        example = "toolUse"
      }
    }

    then {
      event = event.harness.tool_round_started

      field "execution_mode" {
        type    = "String"
        example = "parallel"
      }
    }

    then {
      event = event.session.task_waiting

      field "phase" {
        type    = "String"
        example = "tools"
      }

      field "join_policy" {
        type    = "String"
        example = "allSettled"
      }
    }
  }

  scenario "final_answer_settles_submission_and_ends_run" {
    title = "模型返回最终答复时结案提交并释放运行态"
    case  = "variant"

    given {
      event = event.model_provider.model_stream_finished

      field "generation_task_id" {
        type    = "Long"
        example = 14
      }

      field "stop_reason" {
        type    = "String"
        example = "stop"
      }

      field "tool_call_count" {
        type    = "Int"
        example = 0
      }
    }

    when {
      processor = processor.model_response_classifier
    }

    then {
      event = event.harness.submission_settled

      field "settlement_status" {
        type    = "String"
        example = "done"
      }
    }

    then {
      event = event.harness.run_ended

      field "end_reason" {
        type    = "String"
        example = "answer"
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

  scenario "retryable_error_sleeps_with_backoff" {
    title = "可重试模型错误进入持久化退避休眠"
    case  = "external_failure"

    given {
      event = event.model_provider.model_request_failed

      field "generation_task_id" {
        type    = "Long"
        example = 14
      }

      field "retryable" {
        type    = "Boolean"
        example = true
      }
    }

    when {
      processor = processor.model_response_classifier
    }

    then {
      event = event.session.task_sleeping

      field "phase" {
        type    = "String"
        example = "retry"
      }
    }
  }

  scenario "after_run_hooks_keep_conversation_busy_after_answer" {
    title = "启用 afterRun 时先结案输入但保持运行态直到收尾子任务排空"
    case  = "alternative_path"

    given {
      event = event.model_provider.model_stream_finished

      field "generation_task_id" {
        type    = "Long"
        example = 14
      }

      field "stop_reason" {
        type    = "String"
        example = "stop"
      }

      field "tool_call_count" {
        type    = "Int"
        example = 0
      }
    }

    when {
      processor = processor.model_response_classifier
    }

    then {
      event = event.harness.submission_settled

      field "settlement_status" {
        type    = "String"
        example = "done"
      }
    }

    then {
      event = event.session.task_waiting

      field "phase" {
        type    = "String"
        example = "drain"
      }

      field "join_policy" {
        type    = "String"
        example = "allSettled"
      }
    }
  }

  scenario "context_overflow_starts_blocking_compaction" {
    title = "上下文溢出触发阻塞压缩并等待恢复重发"
    case  = "alternative_path"

    given {
      event = event.model_provider.model_request_failed

      field "generation_task_id" {
        type    = "Long"
        example = 14
      }

      field "error_kind" {
        type    = "String"
        example = "context_overflow"
      }
    }

    when {
      processor = processor.model_response_classifier
    }

    then {
      event = event.harness.compaction_started

      field "compaction_reason" {
        type    = "String"
        example = "overflow"
      }

      field "blocking" {
        type    = "Boolean"
        example = true
      }
    }

    then {
      event = event.session.task_waiting

      field "phase" {
        type    = "String"
        example = "prepare"
      }
    }
  }
}
