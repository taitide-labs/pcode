use crate::support::{TestEnv, input_draft, text_response};
use insta::assert_json_snapshot;
use pcode_delta::JsonValue;
use pcode_durable_engine::{
    CommitOptions, ConversationOwnership, TaskCreateOptions, TaskOwnership,
};
use pcode_harness_public::{ConversationWindow, HarnessSettings, OnAbortPolicy, WhenBusy};
use serde_json::json;

async fn build_single_turn_view_json(
    env: &TestEnv,
) -> Result<(pcode_durable_engine::ConversationId, JsonValue), pcode_harness_domain::HarnessError> {
    env.provider
        .push_response(Ok(text_response("Hello from durable harness.")));

    let cid = env
        .harness
        .create_conversation(ConversationOwnership::Ownerless, None)
        .await?;
    let _ = env
        .harness
        .submit(
            cid,
            input_draft(
                "ping",
                Some("req-snap-1"),
                WhenBusy::FollowUp,
                OnAbortPolicy::Withdraw,
            ),
        )
        .await?;
    env.harness.run_until_idle().await?;

    let view = env
        .harness
        .conversation_view(
            cid,
            ConversationWindow {
                from: None,
                min: 10,
                max: 20,
            },
        )
        .await?;
    let mut view_json = serde_json::to_value(view).unwrap_or(JsonValue::Null);
    if let Some(provider_doc) = view_json
        .get_mut("docs")
        .and_then(JsonValue::as_object_mut)
        .and_then(|docs| docs.get_mut("sys.provider"))
        .and_then(JsonValue::as_object_mut)
        && provider_doc.contains_key("sessionId")
    {
        provider_doc.insert("sessionId".to_owned(), json!("<redacted-uuidv7>"));
    }
    Ok((cid, view_json))
}

#[tokio::test]
async fn conversation_view_wire_snapshot_matches_sys_protocol() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let (cid, view_json) = build_single_turn_view_json(&env)
            .await
            .expect("build single-turn view");

        assert_json_snapshot!(
            view_json,
            @r###"
    {
      "before": null,
      "conversation": {
        "id": 1,
        "owner": null,
        "parent": null
      },
      "docs": {
        "sys.agent": {},
        "sys.inbox": {
          "items": []
        },
        "sys.live": {
          "compactions": [],
          "tools": []
        },
        "sys.provider": {
          "sessionId": "<redacted-uuidv7>"
        },
        "sys.usage": {
          "models": {
            "default/model": {
              "calls": 1,
              "inputTokens": 12,
              "outputTokens": 6
            }
          }
        }
      },
      "entries": [
        {
          "byTaskId": null,
          "conversationId": 1,
          "data": null,
          "edits": [],
          "head": null,
          "id": 8,
          "kind": "sys.user",
          "model": [
            {
              "content": "ping",
              "role": "user"
            }
          ]
        },
        {
          "byTaskId": 9,
          "conversationId": 1,
          "data": null,
          "edits": [],
          "head": null,
          "id": 10,
          "kind": "sys.assistant",
          "model": [
            {
              "content": "Hello from durable harness.",
              "role": "assistant",
              "stopReason": "stop"
            }
          ]
        }
      ]
    }
    "###
        );
        (env, cid)
    })
    .await;
}

#[tokio::test]
async fn task_graph_wire_snapshot_exposes_blocked_reason_and_state() {
    TestEnv::run_scenario(HarnessSettings::default(), |env| async move {
        let cid = env
            .harness
            .create_conversation(ConversationOwnership::Ownerless, None)
            .await
            .expect("create conversation");

        let blocked_tid = env
            .harness
            .session()
            .commit(CommitOptions::default(), async move |tx| {
                tx.write(|w| {
                    w.create_task(
                        "ext.uninstalled",
                        1,
                        json!({ "job": "audit" }),
                        json!({ "phase": "init" }),
                        &TaskCreateOptions {
                            ownership: TaskOwnership::Conversation,
                            conversation_id: cid,
                            background: true,
                            abandon_on_restart: false,
                        },
                    )
                })
            })
            .await
            .expect("seed blocked task");

        let graph_json = serde_json::to_value(env.harness.inspect().await.expect("inspect graph"))
            .expect("serialize task graph");

        assert_json_snapshot!(
            json!({
                "blockedTaskId": blocked_tid.get(),
                "taskGraph": graph_json,
            }),
            @r###"
    {
      "blockedTaskId": 7,
      "taskGraph": {
        "tasks": {
          "7": {
            "abortRequested": false,
            "background": true,
            "blocked": "missing_task",
            "conversationId": 1,
            "conversations": [],
            "id": 7,
            "kind": "ext.uninstalled",
            "owner": null,
            "state": {
              "phase": "init",
              "status": "pending"
            }
          }
        }
      }
    }
    "###
        );
        (env, cid)
    })
    .await;
}
