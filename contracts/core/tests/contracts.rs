use pcode_contracts_core::{
    ContractError, SignalKey, SignalSpec, TaskBlockedReason, TaskOutcome, TaskOutcomeError,
    signal_memo_key,
};
use pcode_delta::{JsonObject, JsonValue};
use std::sync::Arc;

fn approved_object(value: bool) -> JsonValue {
    let mut obj = JsonObject::new();
    obj.insert("approved".to_owned(), JsonValue::Bool(value));
    JsonValue::Object(obj)
}

#[test]
fn signal_memo_key_uses_neutral_sys_signal_namespace() {
    assert_eq!(
        signal_memo_key("approval", "req-42"),
        "sys.signal.approval/req-42"
    );
}

#[test]
fn signal_key_rejects_empty_or_slash_in_name_and_empty_key() {
    assert!(matches!(
        SignalKey::new("", "k"),
        Err(ContractError::InvalidSignalSpec { .. })
    ));
    assert!(matches!(
        SignalKey::new("a/b", "k"),
        Err(ContractError::InvalidSignalSpec { .. })
    ));
    assert!(matches!(
        SignalKey::new("approval", ""),
        Err(ContractError::InvalidSignalSpec { .. })
    ));
}

#[test]
fn signal_spec_validates_version_and_migrates_same_and_older_payloads() {
    assert!(matches!(
        SignalSpec::new("approval", 0, Arc::new(|_| true), None),
        Err(ContractError::InvalidSignalSpec { .. })
    ));

    let spec = SignalSpec::new(
        "approval",
        2,
        Arc::new(|v| v.get("approved").and_then(JsonValue::as_bool).is_some()),
        Some(Arc::new(|v, from| {
            if from == 1 {
                Ok(approved_object(v.as_bool().unwrap_or(false)))
            } else {
                Err(ContractError::InvalidSignalPayload {
                    detail: format!("unsupported version {from}"),
                })
            }
        })),
    )
    .expect("valid v2 signal spec");

    assert_eq!(spec.name(), "approval");
    assert_eq!(spec.version(), 2);
    assert_eq!(
        spec.key("req-1").expect("valid key"),
        SignalKey {
            signal: "approval".to_owned(),
            key: "req-1".to_owned(),
        }
    );

    let same_version = spec
        .migrate_value(approved_object(false), 2)
        .expect("current version passes validation without invoking migrator");
    assert_eq!(same_version, approved_object(false));

    let upgraded = spec
        .migrate_value(JsonValue::Bool(true), 1)
        .expect("v1 payload migrates to v2");
    assert_eq!(upgraded, approved_object(true));

    assert!(matches!(
        spec.migrate_value(approved_object(true), 3),
        Err(ContractError::InvalidSignalPayload { .. })
    ));
    assert!(matches!(
        spec.migrate_value(JsonValue::Object(JsonObject::new()), 2),
        Err(ContractError::InvalidSignalPayload { .. })
    ));
}

#[test]
fn task_outcome_and_blocked_reason_expose_stable_predicates_and_codes() {
    assert!(
        TaskOutcome::Completed {
            result: JsonValue::Null
        }
        .is_completed()
    );
    assert!(
        !TaskOutcome::Failed {
            error: TaskOutcomeError {
                message: "err".to_owned(),
                detail: None,
            },
            result: None,
        }
        .is_completed()
    );
    assert!(
        !TaskOutcome::Aborted {
            reason: None,
            result: None,
        }
        .is_completed()
    );
    assert!(
        !TaskOutcome::Orphaned {
            reason: "missing_task".to_owned(),
        }
        .is_completed()
    );
    assert!(
        !TaskOutcome::Faulted {
            error: TaskOutcomeError {
                message: "boom".to_owned(),
                detail: None,
            },
        }
        .is_completed()
    );

    assert_eq!(TaskBlockedReason::MissingTask.as_str(), "missing_task");
    assert_eq!(TaskBlockedReason::TaskTooOld.as_str(), "task_too_old");
    assert_eq!(
        TaskBlockedReason::MigrationFailed.as_str(),
        "migration_failed"
    );
}
