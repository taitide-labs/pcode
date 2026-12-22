use pcode_contracts_core::{ContractError, SignalKey};
use pcode_extension::{
    CompositeParkGuard, ExtensionError, ReplayPolicy, ToolCaller, ToolControl, ToolDescriptor,
    ToolExecutionOutput, ToolPark,
};
use serde_json::json;
use std::error::Error;

#[test]
fn composite_park_guard_blocks_forged_park_from_outer_wrapper() {
    let guard = CompositeParkGuard::new();
    let forged = ToolExecutionOutput::Park(ToolPark::Sleep {
        checkpoint: json!({}),
        until: Some(1_000),
        signals: Vec::new(),
    });
    assert!(
        matches!(
            guard.validate_outer(forged.clone()),
            Err(ExtensionError::Unsupported { .. })
        ),
        "outer wrapper must not forge ToolPark when inner tool did not park"
    );

    let recorded = guard.record_inner(forged);
    assert!(guard.validate_outer(recorded).is_ok());

    let normal = ToolExecutionOutput::Result {
        content: "ok".to_owned(),
        details: None,
        is_error: false,
        control: ToolControl::default(),
    };
    assert!(guard.validate_outer(normal).is_ok());
}

#[test]
fn extension_error_preserves_structured_variants_and_contract_error_source() {
    let contract_err = SignalKey::new("", "k").expect_err("empty signal name fails");
    let from_contract: ExtensionError = contract_err.into();
    assert!(matches!(
        from_contract,
        ExtensionError::Contract(ContractError::InvalidSignalSpec { .. })
    ));
    assert!(from_contract.source().is_some());

    let json_err =
        serde_json::from_str::<serde_json::Value>("{invalid").expect_err("invalid json fails");
    let from_json: ExtensionError = json_err.into();
    assert!(matches!(from_json, ExtensionError::Serialization { .. }));

    assert!(matches!(
        ExtensionError::invalid_input("bad arg"),
        ExtensionError::InvalidInput { .. }
    ));
    assert!(matches!(
        ExtensionError::unavailable("missing tool"),
        ExtensionError::Unavailable { .. }
    ));
    assert!(matches!(
        ExtensionError::unsupported("cannot park"),
        ExtensionError::Unsupported { .. }
    ));
    assert!(matches!(
        ExtensionError::execution("boom"),
        ExtensionError::Execution { .. }
    ));
}

#[test]
fn tool_descriptor_defaults_to_unsafe_replay_and_both_callers() {
    let desc = ToolDescriptor::default();
    assert_eq!(desc.replay_policy, ReplayPolicy::Unsafe);
    assert_eq!(desc.callers, vec![ToolCaller::Model, ToolCaller::Tools]);
    assert!(!desc.deferred);
    assert_eq!(desc.namespace, None);
}
