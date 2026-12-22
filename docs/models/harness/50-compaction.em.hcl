state_change "request_manual_compaction" {
  title       = "手动触发上下文压缩"
  description = "用户显式发起非阻塞压缩，不占用当前运行控制权，摘要完成后作为写提交落位。"
  status      = "planned"

  screen "compact_button" {
    title = "压缩上下文入口"
    kind  = "ui"
    actor = actor.user
    to    = [command.start_manual_compaction]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "instructions" {
      type     = "String"
      optional = true
      example  = "保留数据库迁移决策"
    }
  }

  command "start_manual_compaction" {
    title     = "启动手动压缩任务"
    aggregate = aggregate.harness.run
    to        = [event.session.task_created, event.harness.compaction_started]

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "instructions" {
      type     = "String"
      optional = true
      example  = "保留数据库迁移决策"
    }
  }

  scenario "manual_compaction_creates_conversation_owned_task" {
    title = "手动压缩创建由会话拥有的非阻塞压缩任务"
    case  = "happy_path"

    when {
      command = command.start_manual_compaction

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }
    }

    then {
      event = event.session.task_created

      field "task_kind" {
        type    = "String"
        example = "pcode.compaction"
      }

      field "background" {
        type    = "Boolean"
        example = false
      }
    }

    then {
      event = event.harness.compaction_started

      field "compaction_reason" {
        type    = "String"
        example = "manual"
      }

      field "blocking" {
        type    = "Boolean"
        example = false
      }
    }
  }
}

automation "run_compaction_task" {
  title       = "执行上下文压缩与摘要落位"
  description = "运行 pcode.compaction（select → summarize → retry），追加带 head 的摘要条目而不删除历史。"
  status      = "planned"

  readmodel "active_compaction_tasks" {
    title    = "运行中压缩任务队列"
    question = "哪些 pcode.compaction 任务需要执行切点选择、摘要生成或落位？"
    from = [
      event.harness.compaction_started,
      event.session.task_checkpointed,
      event.harness.compaction_summary_placed,
      event.session.task_terminated,
    ]
    to = [processor.compaction_processor]

    field "compaction_task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "blocking" {
      type    = "Boolean"
      example = false
    }
  }

  processor "compaction_processor" {
    title = "上下文压缩处理器"
    to    = [command.place_compaction_summary]
  }

  command "place_compaction_summary" {
    title     = "落位压缩摘要并终结任务"
    aggregate = aggregate.harness.run
    to = [
      event.session.entry_appended,
      event.harness.compaction_summary_placed,
      event.harness.submission_admitted,
      event.session.task_terminated,
    ]

    field "compaction_task_id" {
      type = field_type.session.task_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "first_kept_entry_id" {
      type = field_type.session.entry_id
    }
  }

  field_source {
    inputs = [command.place_compaction_summary.field.first_kept_entry_id]
    target = event.harness.compaction_summary_placed.field.first_kept_entry_id
  }

  scenario "started_compaction_appears_in_queue" {
    title = "启动压缩后任务进入待处理队列"
    case  = "appear"

    given {
      event = event.harness.compaction_started

      field "compaction_task_id" {
        type    = "Long"
        example = 18
      }

      field "blocking" {
        type    = "Boolean"
        example = true
      }
    }

    then {
      readmodel = readmodel.active_compaction_tasks

      field "compaction_task_id" {
        type    = field_type.session.task_id
        example = 18
      }
    }
  }

  scenario "completed_compaction_leaves_queue" {
    title = "摘要落位后压缩任务离开待处理队列"
    case  = "disappear"

    given {
      event = event.harness.compaction_started

      field "compaction_task_id" {
        type    = "Long"
        example = 18
      }
    }

    given {
      event = event.harness.compaction_summary_placed

      field "compaction_task_id" {
        type    = "Long"
        example = 18
      }
    }

    then {
      expect_empty_list = true
      readmodel         = readmodel.active_compaction_tasks
    }
  }

  scenario "blocking_compaction_appends_headed_summary_directly" {
    title = "阻塞压缩直接追加带 head 的 pcode.compaction 摘要"
    case  = "happy_path"

    given {
      readmodel = readmodel.active_compaction_tasks

      field "compaction_task_id" {
        type    = field_type.session.task_id
        example = 18
      }

      field "blocking" {
        type    = "Boolean"
        example = true
      }
    }

    when {
      processor = processor.compaction_processor
    }

    then {
      event = event.session.entry_appended

      field "entry_kind" {
        type    = "String"
        example = "pcode.compaction"
      }

      field "head_entry_id" {
        type    = "Long"
        example = 95
      }
    }

    then {
      event = event.harness.compaction_summary_placed

      field "first_kept_entry_id" {
        type    = "Long"
        example = 95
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

  scenario "stale_background_summary_is_discarded_safely" {
    title = "更新压缩已进一步截断时陈旧后台摘要被拒绝而不破坏上下文"
    case  = "state_violation"

    given {
      readmodel = readmodel.active_compaction_tasks

      field "compaction_task_id" {
        type    = field_type.session.task_id
        example = 18
      }

      field "blocking" {
        type    = "Boolean"
        example = false
      }
    }

    when {
      command = command.place_compaction_summary

      field "first_kept_entry_id" {
        type    = field_type.session.entry_id
        example = 60
      }
    }

    then {
      error = "StaleHeadWriteRejected"
    }
  }
}
