use pcode_contracts_core::{ContractError, SignalKey};
use pcode_extension::{ExtensionError, ReplayPolicy, ToolCaller, ToolDescriptor};
use std::error::Error;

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
