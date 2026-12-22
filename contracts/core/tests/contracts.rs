use pcode_contracts_core::{ContractError, SignalKey, SignalSpec, signal_memo_key};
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
fn signal_spec_migrates_older_versions_and_rejects_newer_or_invalid_payloads() {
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
