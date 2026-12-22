board {
  workflows = [
    workflow.create_conversation,
    workflow.fork_conversation,
    workflow.mutate_document,
    workflow.reload_extensions,
    workflow.submit_input,
    workflow.admit_queued_submissions,
    workflow.prepare_generation_turn,
    workflow.classify_model_response,
    workflow.prepare_and_execute_tool,
    workflow.settle_or_park_tool,
    workflow.deliver_external_signal,
    workflow.wake_sleeping_tasks,
    workflow.request_manual_compaction,
    workflow.run_compaction_task,
    workflow.abort_conversation,
    workflow.drain_and_abort_tasks,
    workflow.recover_after_restart,
    workflow.view_conversation,
    workflow.view_task_graph,
  ]
}

team "kernel_team" {
  title       = "内核团队"
  description = "负责持久会话引擎与代理执行编排内核。"
}

actor "user" {
  title         = "用户"
  description   = "发起对话输入、中止运行、触发压缩并查看转录与任务图。"
  auth_required = false
}

actor "host_app" {
  title         = "宿主应用"
  description   = "打开或重开存储、维护扩展注册表、创建分叉会话并投递外部信号。"
  auth_required = false
}

system "model_provider" {
  title       = "模型服务商"
  description = "提供流式推理、延迟结果轮询与上下文摘要能力。"
  external    = true
}

system "extension_runtime" {
  title       = "扩展运行时"
  description = "运行进程内或外置独立升级的工具与自定义扩展处理器。"
  external    = true
}

system "external_notifier" {
  title       = "外部回调与时钟"
  description = "向挂起任务投递 Webhook、审批回调或宿主唤醒闹钟。"
  external    = true
}

bounded_context "model_provider" {
  title       = "模型服务商"
  description = "外部模型推理结果与错误事实边界。"
  owner       = system.model_provider
  external    = true

  field_type "provider_call_id" {
    type         = "String"
    id_attribute = true
    example      = "resp_01j9abc"
  }

  event "model_stream_finished" {
    title       = "模型响应完成"
    description = "模型返回终止消息（stop、length 或 toolUse）或延迟句柄。"

    field "provider_call_id" {
      type = field_type.provider_call_id
    }

    field "conversation_id" {
      type = "Long"
    }

    field "generation_task_id" {
      type = "Long"
    }

    field "stop_reason" {
      type    = "String"
      example = "toolUse"
    }

    field "tool_call_count" {
      type    = "Int"
      example = 2
    }

    field "deferred_handle" {
      type     = "String"
      optional = true
      example  = "def_batch_99"
    }

    field "usage_tokens" {
      type    = "Int"
      example = 1840
    }
  }

  event "model_request_failed" {
    title       = "模型请求失败"
    description = "模型返回可重试错误、上下文溢出错误或不可恢复错误。"

    field "provider_call_id" {
      type = field_type.provider_call_id
    }

    field "conversation_id" {
      type = "Long"
    }

    field "generation_task_id" {
      type = "Long"
    }

    field "error_kind" {
      type    = "String"
      example = "context_overflow"
    }

    field "retryable" {
      type    = "Boolean"
      example = true
    }

    field "error_message" {
      type    = "String"
      example = "context length exceeded"
    }
  }
}

bounded_context "extension_runtime" {
  title       = "扩展运行时"
  description = "外部或进程内工具执行完成后回传结果或挂起请求。"
  owner       = system.extension_runtime
  external    = true

  field_type "tool_call_id" {
    type         = "String"
    id_attribute = true
    example      = "call_01"
  }

  event "tool_execution_finished" {
    title       = "工具执行返回"
    description = "工具处理器返回最终结果、错误或零进程挂起指令。"

    field "tool_call_id" {
      type = field_type.tool_call_id
    }

    field "conversation_id" {
      type = "Long"
    }

    field "tool_task_id" {
      type = "Long"
    }

    field "outcome_kind" {
      type    = "String"
      example = "result"
    }

    field "is_error" {
      type    = "Boolean"
      example = false
    }

    field "park_kind" {
      type     = "String"
      optional = true
      example  = "sleeping"
    }

    field "park_until_ms" {
      type     = "Long"
      optional = true
      example  = 1760003600000
    }

    field "park_signal_keys" {
      cardinality = "List"
      type        = "String"
      optional    = true
      example     = ["ci.webhook/build-42"]
    }
  }
}

bounded_context "external_notifier" {
  title       = "外部回调与时钟"
  description = "来自 Webhook、人工审批或宿主定时器的外部唤醒事件。"
  owner       = system.external_notifier
  external    = true

  event "webhook_callback_received" {
    title       = "外部信号到达"
    description = "外部系统或人工界面向指定任务和等待键投递结构化信号。"

    field "task_id" {
      type            = "Long"
      correlation_key = true
      example         = 14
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

    field "payload_json" {
      type    = "String"
      example = "{\"approved\":true}"
    }
  }

  event "wake_alarm_fired" {
    title       = "唤醒时钟触发"
    description = "宿主定时器或 Durable Object 闹钟到达最早休眠截止时间。"

    field "now_ms" {
      type    = "Long"
      example = 1760003600000
    }
  }
}

bounded_context "session" {
  title       = "持久会话内核"
  description = "业务无关的五原语事务引擎：单写提交线、Entry、Document、结构化并发 Task 与 Signal。"
  owner       = team.kernel_team
  external    = false

  aggregate "session_line" {
    title       = "单写事务线"
    description = "串行执行回调、通过 Group Commit 与 Key Touch Gate 原子落盘并按序发布。"
    identity    = field_type.session_id
  }

  aggregate "conversation" {
    title       = "会话转录"
    description = "不可变 Entry 序列作用域，区分历史父子树与运行所有权树。"
    identity    = field_type.conversation_id
  }

  aggregate "document" {
    title       = "状态文档"
    description = "挂接于会话或任务作用域的 JSON 文档，支持 Base、Delta 与分叉策略。"
    identity    = field_type.document_id
  }

  aggregate "task" {
    title       = "持久任务"
    description = "按 Effect Sandwich 步进并支持结构化并发与零进程挂起的状态机。"
    identity    = field_type.task_id
  }

  field_type "session_id" {
    type         = "String"
    id_attribute = true
    example      = "sess_main"
  }

  field_type "seq" {
    type    = "Long"
    example = 42
  }

  field_type "conversation_id" {
    type         = "Long"
    id_attribute = true
    example      = 1
  }

  field_type "entry_id" {
    type         = "Long"
    id_attribute = true
    example      = 101
  }

  field_type "document_id" {
    type         = "Long"
    id_attribute = true
    example      = 7
  }

  field_type "task_id" {
    type         = "Long"
    id_attribute = true
    example      = 14
  }

  event "conversation_created" {
    title       = "会话已创建"
    description = "原子创建根会话或由某任务拥有的子会话。"
    aggregate   = aggregate.conversation
    fields      = [field_type.conversation_id, field_type.seq]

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

  event "conversation_forked" {
    title       = "会话已分叉"
    description = "从父会话指定条目切点创建新会话，并按策略复制文档。"
    aggregate   = aggregate.conversation
    fields      = [field_type.conversation_id, field_type.seq]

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

  event "entry_appended" {
    title       = "条目已追加"
    description = "向会话不可变转录追加一条带可选 head 或 edits 的记录。"
    aggregate   = aggregate.conversation
    fields      = [field_type.conversation_id, field_type.entry_id, field_type.seq]

    field "entry_kind" {
      type    = "String"
      example = "pcode.user"
    }

    field "head_entry_id" {
      type     = "Long"
      optional = true
      example  = 90
    }

    field "has_edits" {
      type    = "Boolean"
      example = false
    }

    field "by_task_id" {
      type     = "Long"
      optional = true
      example  = 14
    }
  }

  event "document_created" {
    title       = "文档已创建"
    description = "显式创建带初始 Base 内容的会话级或任务级文档。"
    aggregate   = aggregate.document
    fields      = [field_type.document_id, field_type.conversation_id, field_type.seq]

    field "document_kind" {
      type    = "String"
      example = "pcode.live"
    }

    field "scope_kind" {
      type    = "String"
      example = "conversation"
    }

    field "fork_policy" {
      type    = "String"
      example = "initial"
    }

    field "version" {
      type    = "Int"
      example = 1
    }
  }

  event "document_changed" {
    title       = "文档已变更"
    description = "提交文档增量 Delta 或完整 Base 检查点；可标记为延迟提交。"
    aggregate   = aggregate.document
    fields      = [field_type.document_id, field_type.conversation_id, field_type.seq]

    field "document_kind" {
      type    = "String"
      example = "pcode.live"
    }

    field "content_kind" {
      type    = "String"
      example = "delta"
    }

    field "deferred" {
      type    = "Boolean"
      example = false
    }

    field "version" {
      type    = "Int"
      example = 1
    }
  }

  event "document_retired" {
    title       = "文档已退役"
    description = "文档随所属任务终结或显式退役而停止写入。"
    aggregate   = aggregate.document
    fields      = [field_type.document_id, field_type.conversation_id, field_type.seq]
  }

  event "session_failed" {
    title       = "事务线已致命失败"
    description = "存储写入报错或拒绝后关闭会话，仅已落盘前缀保持有效，需重新打开。"
    aggregate   = aggregate.session_line
    fields      = [field_type.session_id]

    field "error_code" {
      type    = "String"
      example = "storage_io_error"
    }

    field "stored_prefix_seq" {
      type    = "Long"
      example = 41
    }
  }

  event "task_created" {
    title       = "任务已创建"
    description = "以 pending 状态创建由会话或父任务拥有的持久任务。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "task_kind" {
      type    = "String"
      example = "pcode.generation"
    }

    field "task_version" {
      type    = "Int"
      example = 3
    }

    field "owner_task_id" {
      type     = "Long"
      optional = true
      example  = 12
    }

    field "background" {
      type    = "Boolean"
      example = false
    }
  }

  event "task_reserved" {
    title       = "任务已预约运行"
    description = "调度器将就绪任务置为 running，并记录首次启动时间与唤醒原因。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "phase" {
      type    = "String"
      example = "prepare"
    }

    field "wake_reason" {
      type     = "String"
      optional = true
      example  = "signal"
    }

    field "resumed" {
      type    = "Boolean"
      example = false
    }
  }

  event "task_checkpointed" {
    title       = "任务检查点已提交"
    description = "任务推进到下一运行阶段或记录 Effect Sandwich 意图。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "phase" {
      type    = "String"
      example = "execute"
    }
  }

  event "task_waiting" {
    title       = "任务等待子任务"
    description = "任务无调用句柄地等待一组目标任务按 failFast、allSettled 或 any 策略终结。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "phase" {
      type    = "String"
      example = "tools"
    }

    field "join_policy" {
      type    = "String"
      example = "allSettled"
    }

    field "waiting_on_task_ids" {
      cardinality = "List"
      type        = "Long"
      example     = [15, 16]
    }
  }

  event "task_sleeping" {
    title       = "任务已挂起休眠"
    description = "任务释放运行句柄，等待截止时间或指定信号键唤醒。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "phase" {
      type    = "String"
      example = "parked"
    }

    field "until_ms" {
      type     = "Long"
      optional = true
      example  = 1760003600000
    }

    field "signal_keys" {
      cardinality = "List"
      type        = "String"
      optional    = true
      example     = ["app.approval/approve-call-01"]
    }
  }

  event "task_abort_requested" {
    title       = "任务已标记中止"
    description = "持久化写入中止意图，阻止运行阶段继续提交并唤醒挂起任务进入中止处理。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "reason" {
      type    = "String"
      example = "conversation_abort"
    }
  }

  event "task_completing_held" {
    title       = "任务进入排空保持"
    description = "任务已产出结果但仍有活跃普通子任务，保持 completing 直到子树全部终结。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "outcome_status" {
      type    = "String"
      example = "completed"
    }

    field "live_owned_count" {
      type    = "Int"
      example = 2
    }
  }

  event "task_terminated" {
    title       = "任务已终结"
    description = "原子写入终态结果收据、退役任务级文档并唤醒等待者。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "outcome_status" {
      type    = "String"
      example = "completed"
    }

    field "result_entry_id" {
      type     = "Long"
      optional = true
      example  = 105
    }
  }

  event "signal_delivered" {
    title       = "信号已持久投递"
    description = "将已校验的结构化信号写入任务备忘，若任务正在等待该键则立即可唤醒。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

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

  event "signal_expired" {
    title       = "信号等待已过期"
    description = "休眠截止时间早于信号到达，标记该等待键过期并关闭后续投递。"
    aggregate   = aggregate.task
    fields      = [field_type.task_id, field_type.conversation_id, field_type.seq]

    field "signal_name" {
      type    = "String"
      example = "app.approval"
    }

    field "signal_key" {
      type    = "String"
      example = "approve-call-01"
    }
  }
}

bounded_context "harness" {
  title       = "代理执行编排"
  description = "基于持久会话内核的 Agent 编排域：提交准入、收件箱、三内置任务、扩展注册与视图。"
  owner       = team.kernel_team
  external    = false

  aggregate "submission" {
    title       = "提交记录"
    description = "带 requestId 幂等保障的用户输入、写入或续跑请求。"
    identity    = field_type.submission_id
  }

  aggregate "run" {
    title       = "代理运行"
    description = "从准入输入到最终答复与 afterRun 收尾的完整多回合执行。"
    identity    = field_type.run_id
  }

  aggregate "extension_registry" {
    title       = "扩展注册表"
    description = "按名称解析工具、系统提示段、Hook 与自定义任务的进程内注册表。"
    identity    = field_type.registry_id
  }

  field_type "submission_id" {
    type         = "Long"
    id_attribute = true
    example      = 301
  }

  field_type "request_id" {
    type    = "String"
    example = "req-greeting-01"
  }

  field_type "run_id" {
    type         = "Long"
    id_attribute = true
    example      = 501
  }

  field_type "registry_id" {
    type         = "String"
    id_attribute = true
    example      = "default"
  }

  event "extension_registry_updated" {
    title       = "扩展注册表已更新"
    description = "安装、升级或卸载扩展；新任务立即使用新注册状态，在途调用不受破坏。"
    aggregate   = aggregate.extension_registry
    fields      = [field_type.registry_id]

    field "extension_names" {
      cardinality = "List"
      type        = "String"
      example     = ["coding_tools", "approval_gate"]
    }

    field "revision" {
      type    = "Long"
      example = 3
    }
  }

  event "submission_admitted" {
    title       = "提交已准入"
    description = "按 requestId 幂等接纳输入、写入或续跑请求，决定立即执行或进入 pcode.inbox。"
    aggregate   = aggregate.submission
    fields      = [field_type.submission_id, field_type.request_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "submission_type" {
      type    = "String"
      example = "input"
    }

    field "disposition" {
      type    = "String"
      example = "queued"
    }
  }

  event "submission_placed" {
    title       = "提交已落位转录"
    description = "在会话空闲或回合边界将排队项写入不可变转录条目。"
    aggregate   = aggregate.submission
    fields      = [field_type.submission_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "run_id" {
      type    = "Long"
      example = 501
    }

    field "entry_id" {
      type    = "Long"
      example = 102
    }

    field "mode" {
      type    = "String"
      example = "steer"
    }
  }

  event "submission_settled" {
    title       = "提交已结案"
    description = "提交以 done 或 unanswered 终结，并按需触发 SubmissionSettled 信号通知。"
    aggregate   = aggregate.submission
    fields      = [field_type.submission_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "settlement_status" {
      type    = "String"
      example = "done"
    }

    field "answer_entry_id" {
      type     = "Long"
      optional = true
      example  = 108
    }

    field "reason" {
      type     = "String"
      optional = true
      example  = "aborted"
    }
  }

  event "submission_withdrawn" {
    title       = "排队提交已撤回"
    description = "会话中止时同一事务内撤回未标记 onAbort=keep 的排队输入。"
    aggregate   = aggregate.submission
    fields      = [field_type.submission_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "reason" {
      type    = "String"
      example = "conversation_abort"
    }
  }

  event "run_started" {
    title       = "代理运行已启动"
    description = "会话进入 busy 状态并创建首轮 pcode.generation 任务。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "generation_task_id" {
      type    = "Long"
      example = 14
    }

    field "first_entry_id" {
      type    = "Long"
      example = 102
    }
  }

  event "system_prompt_synced" {
    title       = "系统提示差量已记录"
    description = "仅当提示段文本或工具声明真实变化时追加 pcode.system 条目以保护 Prompt Cache。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "entry_id" {
      type    = "Long"
      example = 103
    }

    field "sections_changed" {
      type    = "Boolean"
      example = true
    }

    field "tools_changed" {
      type    = "Boolean"
      example = true
    }
  }

  event "generation_response_recorded" {
    title       = "推理响应已落盘"
    description = "将模型应答、错误或中断残片转为 pcode.assistant 条目并计入用量。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "generation_task_id" {
      type    = "Long"
      example = 14
    }

    field "assistant_entry_id" {
      type    = "Long"
      example = 104
    }

    field "stop_reason" {
      type    = "String"
      example = "toolUse"
    }

    field "attempt" {
      type    = "Int"
      example = 1
    }
  }

  event "tool_round_started" {
    title       = "工具回合已启动"
    description = "为模型发出的工具调用创建由当前 generation 拥有的 pcode.tool 子任务。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "assistant_entry_id" {
      type    = "Long"
      example = 104
    }

    field "execution_mode" {
      type    = "String"
      example = "parallel"
    }

    field "tool_task_ids" {
      cardinality = "List"
      type        = "Long"
      example     = [15, 16]
    }
  }

  event "tool_call_intent_recorded" {
    title       = "工具执行意图已落盘"
    description = "通过参数校验与 beforeTool 门禁后提交 execute 意图并锁定重放策略。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "tool_task_id" {
      type    = "Long"
      example = 15
    }

    field "call_id" {
      type    = "String"
      example = "call_01"
    }

    field "tool_name" {
      type    = "String"
      example = "read_file"
    }

    field "replay_policy" {
      type    = "String"
      example = "unsafe"
    }
  }

  event "tool_call_parked" {
    title       = "工具调用已挂起"
    description = "工具在审批门禁或执行阶段返回挂起，释放运行句柄等待信号、时间或子任务。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "tool_task_id" {
      type    = "Long"
      example = 15
    }

    field "call_id" {
      type    = "String"
      example = "call_01"
    }

    field "park_stage" {
      type    = "String"
      example = "gate"
    }
  }

  event "tool_call_completed" {
    title       = "工具结果已落盘"
    description = "经 afterTool 链与输出限流后写入 pcode.tool-result 条目或嵌套结果文档。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "tool_task_id" {
      type    = "Long"
      example = 15
    }

    field "call_id" {
      type    = "String"
      example = "call_01"
    }

    field "result_entry_id" {
      type     = "Long"
      optional = true
      example  = 105
    }

    field "is_error" {
      type    = "Boolean"
      example = false
    }

    field "duration_ms" {
      type    = "Long"
      example = 320
    }
  }

  event "compaction_started" {
    title       = "上下文压缩已启动"
    description = "因手动请求、后台阈值、阻塞阈值或上下文溢出创建 pcode.compaction 任务。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "compaction_task_id" {
      type    = "Long"
      example = 18
    }

    field "compaction_reason" {
      type    = "String"
      example = "threshold"
    }

    field "blocking" {
      type    = "Boolean"
      example = false
    }
  }

  event "compaction_summary_placed" {
    title       = "压缩摘要已落位"
    description = "追加带 head=firstKept 的 pcode.compaction 摘要条目，逻辑截断上下文而不删历史。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "compaction_task_id" {
      type    = "Long"
      example = 18
    }

    field "summary_entry_id" {
      type    = "Long"
      example = 110
    }

    field "first_kept_entry_id" {
      type    = "Long"
      example = 95
    }

    field "compaction_reason" {
      type    = "String"
      example = "threshold"
    }
  }

  event "run_ended" {
    title       = "代理运行已结束"
    description = "释放 pcode.live.run 繁忙态，结案本轮输入并通知 onRunEnd 观察者。"
    aggregate   = aggregate.run
    fields      = [field_type.run_id]

    field "conversation_id" {
      type    = "Long"
      example = 1
    }

    field "end_reason" {
      type    = "String"
      example = "answer"
    }

    field "answer_entry_id" {
      type     = "Long"
      optional = true
      example  = 108
    }
  }
}
