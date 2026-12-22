//! Black-box BDD tests for document cache retention, watch PendingOps coalescing,
//! same-tx fork+mutate rejection, and identity text validation.

use pcode_backend_core::{Clock, SimClock};
use pcode_delta::{JsonObject, JsonValue, MAX_PENDING_OPS, Op};
use pcode_session::{
    CommitOptions, ConversationDocPolicy, ConversationId, ConversationOwnership, DocumentAddress,
    DocumentScope, DocumentScopeKey, DocumentScopeKind, DocumentSpec, EntryDraft, LatestForkPolicy,
    MemoryStorage, Persistence, RewindableForkPolicy, Session, SessionError, SessionOptions,
    Storage,
};
use serde_json::json;
use std::sync::Arc;

fn latest_spec(kind: &str) -> DocumentSpec {
    DocumentSpec {
        kind: kind.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Latest {
            fork: LatestForkPolicy::Initial,
        }),
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 16),
    }
}

fn rewindable_spec(kind: &str) -> DocumentSpec {
    DocumentSpec {
        kind: kind.to_owned(),
        version: 1,
        scope_kind: DocumentScopeKind::Conversation(ConversationDocPolicy::Rewindable {
            fork: RewindableForkPolicy::AsOf,
        }),
        initial: JsonObject::new(),
        checkpoint_when: Arc::new(|_, _, info| info.deltas_since_base >= 16),
    }
}

fn conv_addr(kind: &str, cid: ConversationId) -> DocumentAddress {
    DocumentAddress {
        kind: kind.to_owned(),
        scope: DocumentScopeKey::Conversation(cid),
        key: None,
    }
}

#[tokio::test]
async fn document_retention_evicts_unobserved_idle_docs_while_preserving_watched_and_deferred() {
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(
        Arc::new(MemoryStorage::new()) as Arc<dyn Storage>,
        SessionOptions {
            clock: Arc::clone(&clock) as Arc<dyn Clock>,
            read_only: false,
            document_retention_ms: 5_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let idle_spec = latest_spec("app.idle");
    let watched_spec = latest_spec("app.watched");
    let deferred_spec = latest_spec("app.deferred");

    let (cid, _idle_id, _watched_id, deferred_id) = session
        .commit(CommitOptions::default(), async move |tx| {
            let s1 = idle_spec.clone();
            let s2 = watched_spec.clone();
            let s3 = deferred_spec.clone();
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let scope = DocumentScope::Conversation {
                    conversation_id: cid,
                    policy: ConversationDocPolicy::Latest {
                        fork: LatestForkPolicy::Initial,
                    },
                };
                let d1 = w.create_doc(&s1, scope.clone(), None)?;
                let d2 = w.create_doc(&s2, scope.clone(), None)?;
                let d3 = w.create_doc(&s3, scope, None)?;
                Ok((cid, d1, d2, d3))
            })
        })
        .await
        .expect("create docs");

    let watched_addr = conv_addr("app.watched", cid);
    let _watch = session
        .watch_doc(&watched_addr)
        .await
        .expect("watch doc")
        .expect("watched doc exists");

    let d_spec = latest_spec("app.deferred");
    session
        .commit(
            CommitOptions {
                persistence: Persistence::Deferred { within_ms: 60_000 },
            },
            async move |tx| {
                tx.write(move |w| {
                    w.change_doc(deferred_id, &d_spec, |c| {
                        if let Some(obj) = c.state_mut().as_object_mut() {
                            obj.insert("dirty".to_owned(), json!(true));
                        }
                        Ok(())
                    })
                })
            },
        )
        .await
        .expect("defer doc change");

    assert_eq!(session.cached_doc_count(), 3);
    clock.advance_ms(10_000);
    let evicted = session.evict_idle_docs().expect("evict idle docs");
    assert_eq!(
        evicted, 1,
        "only unobserved non-deferred doc must be evicted"
    );
    assert_eq!(session.cached_doc_count(), 2);
}

#[tokio::test]
async fn document_watch_coalesces_bursts_and_falls_back_to_replace_past_max_pending_ops() {
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(
        Arc::new(MemoryStorage::new()),
        SessionOptions {
            clock: Arc::clone(&clock) as Arc<dyn Clock>,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let spec = latest_spec("app.stream");
    let (cid, doc_id) = session
        .commit(CommitOptions::default(), async move |tx| {
            let s = spec.clone();
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let doc_id = w.create_doc(
                    &s,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Latest {
                            fork: LatestForkPolicy::Initial,
                        },
                    },
                    None,
                )?;
                Ok((cid, doc_id))
            })
        })
        .await
        .expect("create stream doc");

    let addr = conv_addr("app.stream", cid);
    let mut watch = session
        .watch_doc(&addr)
        .await
        .expect("watch")
        .expect("doc exists");

    for chunk in ["a", "b", "c"] {
        let s = latest_spec("app.stream");
        let piece = chunk.to_owned();
        session
            .commit(
                CommitOptions {
                    persistence: Persistence::Deferred { within_ms: 1_000 },
                },
                async move |tx| {
                    tx.write(move |w| {
                        w.change_doc(doc_id, &s, |c| {
                            if let Some(obj) = c.state_mut().as_object_mut() {
                                let cur = obj
                                    .get("text")
                                    .and_then(JsonValue::as_str)
                                    .unwrap_or("")
                                    .to_owned();
                                obj.insert("text".to_owned(), json!(format!("{cur}{piece}")));
                            }
                            Ok(())
                        })
                    })
                },
            )
            .await
            .expect("push chunk");
    }

    let frame = watch
        .try_next_frame()
        .expect("coalesced frame available")
        .expect("frame ok");
    assert_eq!(
        frame.value.get("text").and_then(JsonValue::as_str),
        Some("abc")
    );
    assert_eq!(
        frame.ops.len(),
        1,
        "burst updates on same leaf coalesce into 1 op"
    );

    push_overflow_ops(&session, doc_id).await;
    let overflow_frame = watch
        .try_next_frame()
        .expect("overflow frame available")
        .expect("frame ok");
    assert_eq!(overflow_frame.ops.len(), 1);
    assert!(
        matches!(overflow_frame.ops.first(), Some(Op::ReplaceRoot(_))),
        "exceeding MAX_PENDING_OPS must collapse to single ReplaceRoot"
    );
}

#[expect(clippy::expect_used, reason = "test helper")]
async fn push_overflow_ops(session: &Session, doc_id: pcode_session::DocumentId) {
    let s = latest_spec("app.stream");
    session
        .commit(
            CommitOptions {
                persistence: Persistence::Deferred { within_ms: 1_000 },
            },
            async move |tx| {
                tx.write(move |w| {
                    w.change_doc(doc_id, &s, |c| {
                        if let Some(obj) = c.state_mut().as_object_mut() {
                            for i in 0..=MAX_PENDING_OPS {
                                obj.insert(format!("k{i}"), json!(i));
                            }
                        }
                        Ok(())
                    })
                })
            },
        )
        .await
        .expect("push overflow ops");
}

#[tokio::test]
async fn fork_and_mutate_same_source_doc_in_same_tx_is_rejected() {
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(
        Arc::new(MemoryStorage::new()),
        SessionOptions {
            clock: clock as Arc<dyn Clock>,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let spec = rewindable_spec("app.cfg");
    let (cid, doc_id, eid) = session
        .commit(CommitOptions::default(), async move |tx| {
            let s = spec.clone();
            tx.write(move |w| {
                let cid = w.create_conversation(ConversationOwnership::Ownerless)?;
                let doc_id = w.create_doc(
                    &s,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Rewindable {
                            fork: RewindableForkPolicy::AsOf,
                        },
                    },
                    None,
                )?;
                let eid = w.append_entry(
                    cid,
                    EntryDraft {
                        kind: "pcode.user".to_owned(),
                        model: None,
                        data: None,
                        head: None,
                        edits: Vec::new(),
                        by_task_id: None,
                    },
                )?;
                Ok((cid, doc_id, eid))
            })
        })
        .await
        .expect("seed conversation");

    let spec2 = rewindable_spec("app.cfg");
    let res = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                let _child = w.fork_conversation(cid, eid, ConversationOwnership::Ownerless)?;
                w.change_doc(doc_id, &spec2, |c| {
                    if let Some(obj) = c.state_mut().as_object_mut() {
                        obj.insert("x".to_owned(), json!(1));
                    }
                    Ok(())
                })?;
                Ok(())
            })
        })
        .await;
    assert!(matches!(res, Err(SessionError::Refused(_))));
}

#[tokio::test]
async fn document_creation_rejects_empty_or_nul_identity_text() {
    let clock = Arc::new(SimClock::new(1_000));
    let session = Session::open(
        Arc::new(MemoryStorage::new()),
        SessionOptions {
            clock: clock as Arc<dyn Clock>,
            read_only: false,
            document_retention_ms: 600_000,
            default_persist_within_ms: 500,
        },
    )
    .expect("open session");

    let cid = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(|w| w.create_conversation(ConversationOwnership::Ownerless))
        })
        .await
        .expect("create conversation");

    let bad_kind = latest_spec("bad\0kind");
    let res1 = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                w.create_doc(
                    &bad_kind,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Latest {
                            fork: LatestForkPolicy::Initial,
                        },
                    },
                    None,
                )
            })
        })
        .await;
    assert!(matches!(res1, Err(SessionError::DocumentMismatch { .. })));

    let ok_kind = latest_spec("app.keyed");
    let res2 = session
        .commit(CommitOptions::default(), async move |tx| {
            tx.write(move |w| {
                w.create_doc(
                    &ok_kind,
                    DocumentScope::Conversation {
                        conversation_id: cid,
                        policy: ConversationDocPolicy::Latest {
                            fork: LatestForkPolicy::Initial,
                        },
                    },
                    Some(String::new()),
                )
            })
        })
        .await;
    assert!(matches!(res2, Err(SessionError::DocumentMismatch { .. })));
}
