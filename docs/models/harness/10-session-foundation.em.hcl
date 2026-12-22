state_change "create_conversation" {
  title       = "创建会话"
  description = "原子创建根会话或由任务拥有的子会话，并初始化内置文档。"
  status      = "planned"

  screen "create_conversation_api" {
    title        = "创建会话接口"
    kind         = "api"
    api_endpoint = "POST /conversations"
    actor        = actor.host_app
    to           = [command.create_conversation]

    field "owner_kind" {
      type    = "String"
      example = "ownerless"
    }

    field "owner_task_id" {
      type     = "Long"
      optional = true
      example  = 14
    }
  }

  command "create_conversation" {
    title             = "创建会话"
    aggregate         = aggregate.session.conversation
    creates_aggregate = true
    to                = [event.session.conversation_created, event.session.document_created]

    field "owner_kind" {
      type    = "String"
      example = "ownerless"
    }

    field "owner_task_id" {
      type     = "Long"
      optional = true
      example  = 14
    }
  }

  field_source {
    inputs = [screen.create_conversation_api.field.owner_kind]
    target = command.create_conversation.field.owner_kind
  }

  field_source {
    inputs = [command.create_conversation.field.owner_kind]
    target = event.session.conversation_created.field.owner_kind
  }

  scenario "root_conversation_is_created" {
    title = "首次打开创建根会话与内置文档"
    case  = "happy_path"

    when {
      command = command.create_conversation

      field "owner_kind" {
        type    = "String"
        example = "ownerless"
      }
    }

    then {
      event = event.session.conversation_created

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 1
      }

      field "owner_kind" {
        type    = "String"
        example = "ownerless"
      }
    }

    then {
      event = event.session.document_created

      field "document_kind" {
        type    = "String"
        example = "pcode.inbox"
      }

      field "fork_policy" {
        type    = "String"
        example = "initial"
      }
    }
  }

  scenario "task_owned_child_conversation_is_created" {
    title = "任务创建归属自身的子会话并继承一次性 agent 配置副本"
    case  = "variant"

    when {
      command = command.create_conversation

      field "owner_kind" {
        type    = "String"
        example = "task"
      }

      field "owner_task_id" {
        type    = "Long"
        example = 14
      }
    }

    then {
      event = event.session.conversation_created

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 3
      }

      field "owner_kind" {
        type    = "String"
        example = "task"
      }

      field "owner_task_id" {
        type    = "Long"
        example = 14
      }
    }
  }
}

state_change "fork_conversation" {
  title       = "分叉会话"
  description = "从父会话可见条目切点分叉新会话，历史父子树与运行所有权树严格分离，文档按 current/initial/asOf 复制。"
  status      = "planned"

  screen "fork_conversation_api" {
    title        = "分叉会话接口"
    kind         = "api"
    api_endpoint = "POST /conversations/{conversationId}/forks"
    actor        = actor.host_app
    to           = [command.fork_conversation]

    field "parent_conversation_id" {
      type    = "Long"
      example = 1
    }

    field "parent_at_entry_id" {
      type    = "Long"
      example = 88
    }

    field "owner_kind" {
      type    = "String"
      example = "ownerless"
    }
  }

  command "fork_conversation" {
    title             = "分叉会话"
    aggregate         = aggregate.session.conversation
    creates_aggregate = true
    to                = [event.session.conversation_forked, event.session.document_created]

    field "parent_conversation_id" {
      type    = "Long"
      example = 1
    }

    field "parent_at_entry_id" {
      type    = "Long"
      example = 88
    }

    field "owner_kind" {
      type    = "String"
      example = "ownerless"
    }
  }

  field_source {
    inputs = [screen.fork_conversation_api.field.parent_at_entry_id]
    target = command.fork_conversation.field.parent_at_entry_id
  }

  field_source {
    inputs = [command.fork_conversation.field.parent_at_entry_id]
    target = event.session.conversation_forked.field.parent_at_entry_id
  }

  scenario "conversation_is_forked_at_entry" {
    title = "从父会话指定条目分叉并分配独立 provider sessionId"
    case  = "happy_path"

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
        example = 88
      }
    }

    when {
      command = command.fork_conversation

      field "parent_conversation_id" {
        type    = "Long"
        example = 1
      }

      field "parent_at_entry_id" {
        type    = "Long"
        example = 88
      }

      field "owner_kind" {
        type    = "String"
        example = "ownerless"
      }
    }

    then {
      event = event.session.conversation_forked

      field "conversation_id" {
        type    = field_type.session.conversation_id
        example = 2
      }

      field "parent_conversation_id" {
        type    = "Long"
        example = 1
      }

      field "parent_at_entry_id" {
        type    = "Long"
        example = 88
      }
    }
  }

  scenario "fork_at_invisible_entry_is_rejected" {
    title = "父切点条目不可见时拒绝分叉"
    case  = "refused_input"

    when {
      command = command.fork_conversation

      field "parent_conversation_id" {
        type    = "Long"
        example = 1
      }

      field "parent_at_entry_id" {
        type    = "Long"
        example = 9999
      }
    }

    then {
      error = "Parent fork entry is not visible in source conversation"
    }
  }
}

state_change "mutate_document" {
  title       = "提交文档事务变更"
  description = "通过单写提交线（支持 Group Commit、Key Touch Gate 与延迟提交）原子变更文档。"
  status      = "planned"

  screen "document_commit_api" {
    title        = "事务提交接口"
    kind         = "api"
    api_endpoint = "POST /sessions/{sessionId}/commits"
    actor        = actor.host_app
    to           = [command.commit_document_change]

    field "document_id" {
      type = field_type.session.document_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "document_kind" {
      type    = "String"
      example = "pcode.agent"
    }

    field "content_kind" {
      type    = "String"
      example = "delta"
    }

    field "deferred" {
      type    = "Boolean"
      example = false
    }
  }

  command "commit_document_change" {
    title     = "原子提交文档变更"
    aggregate = aggregate.session.document
    to        = [event.session.document_changed, event.session.document_retired, event.session.session_failed]

    field "document_id" {
      type = field_type.session.document_id
    }

    field "conversation_id" {
      type = field_type.session.conversation_id
    }

    field "document_kind" {
      type    = "String"
      example = "pcode.agent"
    }

    field "content_kind" {
      type    = "String"
      example = "delta"
    }

    field "deferred" {
      type    = "Boolean"
      example = false
    }
  }

  field_source {
    inputs = [screen.document_commit_api.field.document_kind]
    target = command.commit_document_change.field.document_kind
  }

  field_source {
    inputs = [command.commit_document_change.field.content_kind]
    target = event.session.document_changed.field.content_kind
  }

  scenario "delta_change_is_committed_and_published" {
    title = "增量文档变更落盘后按序发布"
    case  = "happy_path"

    given {
      event = event.session.document_created

      field "document_id" {
        type    = field_type.session.document_id
        example = 7
      }

      field "document_kind" {
        type    = "String"
        example = "pcode.agent"
      }
    }

    when {
      command = command.commit_document_change

      field "document_id" {
        type    = field_type.session.document_id
        example = 7
      }

      field "content_kind" {
        type    = "String"
        example = "delta"
      }

      field "deferred" {
        type    = "Boolean"
        example = false
      }
    }

    then {
      event = event.session.document_changed

      field "document_id" {
        type    = field_type.session.document_id
        example = 7
      }

      field "content_kind" {
        type    = "String"
        example = "delta"
      }

      field "deferred" {
        type    = "Boolean"
        example = false
      }
    }
  }

  scenario "storage_error_fails_session_fatally" {
    title = "存储写入报错触发会话致命关闭且仅保留已落盘前缀"
    case  = "external_failure"

    given {
      event = event.session.document_created

      field "document_id" {
        type    = field_type.session.document_id
        example = 7
      }
    }

    when {
      command = command.commit_document_change

      field "document_id" {
        type    = field_type.session.document_id
        example = 7
      }
    }

    then {
      event = event.session.session_failed

      field "session_id" {
        type    = field_type.session.session_id
        example = "sess_main"
      }

      field "error_code" {
        type    = "String"
        example = "storage_io_error"
      }
    }
  }

  scenario "deferred_commit_on_non_initial_fork_doc_is_rejected" {
    title = "对非 latest/initial 文档使用延迟提交被拒绝"
    case  = "state_violation"

    when {
      command = command.commit_document_change

      field "document_kind" {
        type    = "String"
        example = "pcode.agent"
      }

      field "deferred" {
        type    = "Boolean"
        example = true
      }
    }

    then {
      error = "Deferred commit is only allowed on existing latest initial-fork conversation documents"
    }
  }
}

state_change "reload_extensions" {
  title       = "热更新扩展注册表"
  description = "安装、替换或卸载进程内或外置扩展，仅对新工作生效且不中断在途调用。"
  status      = "planned"

  screen "extension_registry_api" {
    title        = "扩展管理接口"
    kind         = "api"
    api_endpoint = "PUT /registry/extensions"
    actor        = actor.host_app
    to           = [command.update_extension_registry]

    field "registry_id" {
      type = field_type.harness.registry_id
    }

    field "extension_names" {
      cardinality = "List"
      type        = "String"
      example     = ["coding_tools", "approval_gate"]
    }
  }

  command "update_extension_registry" {
    title     = "更新扩展注册表"
    aggregate = aggregate.harness.extension_registry
    to        = [event.harness.extension_registry_updated]

    field "registry_id" {
      type = field_type.harness.registry_id
    }

    field "extension_names" {
      cardinality = "List"
      type        = "String"
      example     = ["coding_tools", "approval_gate"]
    }
  }

  field_source {
    inputs = [screen.extension_registry_api.field.extension_names]
    target = command.update_extension_registry.field.extension_names
  }

  field_source {
    inputs = [command.update_extension_registry.field.extension_names]
    target = event.harness.extension_registry_updated.field.extension_names
  }

  scenario "extensions_reloaded_without_restarting_harness" {
    title = "无重启更新扩展注册表"
    case  = "happy_path"

    when {
      command = command.update_extension_registry

      field "registry_id" {
        type    = field_type.harness.registry_id
        example = "default"
      }

      field "extension_names" {
        cardinality = "List"
        type        = "String"
        example     = ["coding_tools", "approval_gate"]
      }
    }

    then {
      event = event.harness.extension_registry_updated

      field "registry_id" {
        type    = field_type.harness.registry_id
        example = "default"
      }

      field "revision" {
        type    = "Long"
        example = 2
      }
    }
  }
}
