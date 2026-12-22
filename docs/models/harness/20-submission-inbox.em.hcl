state_change "submit_input" {
  title       = "提交输入或写入"
  description = "用户向会话提交输入、转录写入或续跑请求，按 requestId 保证幂等。"
  status      = "planned"

  screen "chat_input_box" {
    title = "对话输入框"
    kind  = "ui"
    actor = actor.user
    to    = [command.admit_submission]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "request_id" {
      type              = field_type.harness.request_id
      deduplication_key = true
    }

    field "submission_type" {
      type    = "String"
      example = "input"
    }

    field "when_busy" {
      type     = "String"
      optional = true
      example  = "followUp"
    }

    field "on_abort" {
      type     = "String"
      optional = true
      example  = "withdraw"
    }
  }

  command "admit_submission" {
    title             = "准入提交"
    aggregate         = aggregate.harness.submission
    creates_aggregate = true
    to                = [event.harness.submission_admitted, event.session.entry_appended, event.harness.submission_settled]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "request_id" {
      type              = field_type.harness.request_id
      deduplication_key = true
    }

    field "submission_type" {
      type    = "String"
      example = "input"
    }

    field "when_busy" {
      type     = "String"
      optional = true
      example  = "followUp"
    }

    field "on_abort" {
      type     = "String"
      optional = true
      example  = "withdraw"
    }
  }

  field_source {
    inputs = [screen.chat_input_box.field.request_id]
    target = command.admit_submission.field.request_id
  }

  field_source {
    inputs = [command.admit_submission.field.request_id]
    target = event.harness.submission_admitted.field.request_id
  }

  scenario "input_admitted_and_queued_when_busy" {
    title = "会话繁忙时输入准入并进入 pcode.inbox 队列"
    case  = "happy_path"

    given {
      event = event.harness.run_started

      field "conversation_id" {
        type    = "Long"
        example = 1
      }

      field "run_id" {
        type    = field_type.harness.run_id
        example = 501
      }
    }

    when {
      command = command.admit_submission

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }

      field "request_id" {
        type    = field_type.harness.request_id
        example = "req-follow-02"
      }

      field "submission_type" {
        type    = "String"
        example = "input"
      }

      field "when_busy" {
        type    = "String"
        example = "followUp"
      }
    }

    then {
      event = event.harness.submission_admitted

      field "submission_id" {
        type    = field_type.harness.submission_id
        example = 302
      }

      field "disposition" {
        type    = "String"
        example = "queued"
      }
    }
  }

  scenario "display_only_write_settles_immediately" {
    title = "无排队 reset 时纯展示写入即时落盘并结案"
    case  = "variant"

    when {
      command = command.admit_submission

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }

      field "request_id" {
        type    = field_type.harness.request_id
        example = "req-note-01"
      }

      field "submission_type" {
        type    = "String"
        example = "write"
      }
    }

    then {
      event = event.session.entry_appended

      field "entry_kind" {
        type    = "String"
        example = "app.note"
      }
    }

    then {
      event = event.harness.submission_settled

      field "settlement_status" {
        type    = "String"
        example = "done"
      }
    }
  }

  scenario "busy_conversation_rejects_when_busy_reject" {
    title = "繁忙会话拒绝 whenBusy=reject 的输入"
    case  = "state_violation"

    given {
      event = event.harness.run_started

      field "conversation_id" {
        type    = "Long"
        example = 1
      }
    }

    when {
      command = command.admit_submission

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }

      field "when_busy" {
        type    = "String"
        example = "reject"
      }
    }

    then {
      error = "ConversationBusy"
    }
  }

  scenario "duplicate_request_id_returns_existing_submission" {
    title = "重复 requestId 幂等返回既有提交"
    case  = "business_duplicate"

    given {
      event = event.harness.submission_admitted

      field "submission_id" {
        type    = field_type.harness.submission_id
        example = 301
      }

      field "request_id" {
        type    = field_type.harness.request_id
        example = "req-greeting-01"
      }
    }

    when {
      command = command.admit_submission

      field "request_id" {
        type    = field_type.harness.request_id
        example = "req-greeting-01"
      }
    }

    then {
      error = "DuplicateRequestIdHandledIdempotently"
    }

    comment {
      description = "按 spec §6，相同 requestId 不会写入新记录，直接返回原 submission 句柄。"
    }
  }
}

automation "admit_queued_submissions" {
  title       = "收件箱边界落位与启动运行"
  description = "在会话空闲或回合边界将 pcode.inbox 中的提交写入转录，并启动新 Run 与 pcode.generation 任务。"
  status      = "planned"

  readmodel "pending_inbox_items" {
    title    = "待落位收件箱队列"
    question = "哪些会话在空闲或回合边界上有待落位的排队提交？"
    from = [
      event.harness.submission_admitted,
      event.harness.run_ended,
      event.harness.submission_placed,
      event.harness.submission_withdrawn,
    ]
    to = [processor.inbox_boundary_processor]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "submission_id" {
      type = field_type.harness.submission_id
    }

    field "mode" {
      type    = "String"
      example = "followUp"
    }
  }

  processor "inbox_boundary_processor" {
    title = "收件箱边界处理器"
    to    = [command.place_submission_and_start_run]
  }

  command "place_submission_and_start_run" {
    title     = "落位提交并启动运行"
    aggregate = aggregate.harness.run
    to = [
      event.session.entry_appended,
      event.harness.submission_placed,
      event.session.task_created,
      event.harness.run_started,
    ]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "submission_id" {
      type = field_type.harness.submission_id
    }

    field "mode" {
      type    = "String"
      example = "followUp"
    }
  }

  scenario "admitted_input_appears_in_inbox_queue" {
    title = "已准入的排队提交进入待落位列表"
    case  = "appear"

    given {
      event = event.harness.submission_admitted

      field "submission_id" {
        type    = field_type.harness.submission_id
        example = 301
      }

      field "disposition" {
        type    = "String"
        example = "queued"
      }
    }

    then {
      readmodel = readmodel.pending_inbox_items

      field "submission_id" {
        type    = field_type.harness.submission_id
        example = 301
      }
    }
  }

  scenario "placed_submission_leaves_inbox_queue" {
    title = "已落位提交从待落位列表移除"
    case  = "disappear"

    given {
      event = event.harness.submission_admitted

      field "submission_id" {
        type    = field_type.harness.submission_id
        example = 301
      }
    }

    given {
      event = event.harness.submission_placed

      field "submission_id" {
        type    = field_type.harness.submission_id
        example = 301
      }
    }

    then {
      expect_empty_list = true
      readmodel         = readmodel.pending_inbox_items
    }
  }

  scenario "idle_conversation_starts_run_and_generation" {
    title = "空闲会话落位用户输入并创建首轮推理任务"
    case  = "happy_path"

    given {
      readmodel = readmodel.pending_inbox_items

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }

      field "submission_id" {
        type    = field_type.harness.submission_id
        example = 301
      }
    }

    when {
      processor = processor.inbox_boundary_processor
    }

    then {
      event = event.session.entry_appended

      field "entry_kind" {
        type    = "String"
        example = "pcode.user"
      }
    }

    then {
      event = event.harness.submission_placed

      field "submission_id" {
        type    = field_type.harness.submission_id
        example = 301
      }
    }

    then {
      event = event.session.task_created

      field "task_kind" {
        type    = "String"
        example = "pcode.generation"
      }
    }

    then {
      event = event.harness.run_started

      field "run_id" {
        type    = field_type.harness.run_id
        example = 501
      }
    }
  }
}
