use pcode_extension::{
    BeforeToolDecision, BoxFuture, ExtensionBundle, ExtensionError, ExtensionHooks,
    ExtensionMetadata, HookContext, SignalKey, SignalSpec, ToolHookCall,
};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub struct ApprovalGateExtension {
    target_tools: BTreeSet<String>,
    observed_calls: Arc<Mutex<Vec<ToolHookCall>>>,
}

impl ApprovalGateExtension {
    pub const SIGNAL_APPROVE: &'static str = "approve";
    pub const DIRECT_SIGNAL_KEY: &'static str = "direct";
    pub const NESTED_SIGNAL_KEY: &'static str = "nested";

    #[must_use]
    pub fn new(target_tool: impl Into<String>) -> Self {
        Self::for_tools(vec![target_tool.into()])
    }

    #[must_use]
    pub fn for_tools(targets: Vec<String>) -> Self {
        Self {
            target_tools: targets.into_iter().collect(),
            observed_calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    #[must_use]
    pub fn observed_calls(&self) -> Vec<ToolHookCall> {
        self.observed_calls
            .lock()
            .map_or_else(|_| Vec::new(), |calls| calls.clone())
    }
}

struct ApprovalHooks {
    target_tools: BTreeSet<String>,
    observed_calls: Arc<Mutex<Vec<ToolHookCall>>>,
}

impl ExtensionHooks for ApprovalHooks {
    fn before_tool<'a>(
        &'a self,
        call: &'a ToolHookCall,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<BeforeToolDecision, ExtensionError>> {
        let needs_gate = self.target_tools.contains(&call.name);
        let signal_key = if call.parent.is_some() {
            ApprovalGateExtension::NESTED_SIGNAL_KEY
        } else {
            ApprovalGateExtension::DIRECT_SIGNAL_KEY
        };
        let observed = Arc::clone(&self.observed_calls);
        let call_snapshot = call.clone();
        Box::pin(async move {
            if !needs_gate {
                return Ok(BeforeToolDecision::Allow { arguments: None });
            }
            if let Ok(mut guard) = observed.lock() {
                guard.push(call_snapshot);
            }
            let spec = SignalSpec::new(
                ApprovalGateExtension::SIGNAL_APPROVE,
                1,
                Arc::new(|_| true),
                None,
            )
            .map_err(|err| ExtensionError::invalid_input(err.to_string()))?;
            if ctx.read_signal(&spec, signal_key).await?.is_some() {
                return Ok(BeforeToolDecision::Allow { arguments: None });
            }
            let key = SignalKey::new(ApprovalGateExtension::SIGNAL_APPROVE, signal_key)
                .map_err(|err| ExtensionError::invalid_input(err.to_string()))?;
            Ok(BeforeToolDecision::Sleep {
                until: None,
                signals: vec![key],
                batch: None,
            })
        })
    }
}

impl ExtensionBundle for ApprovalGateExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "approval-gate".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ApprovalHooks {
            target_tools: self.target_tools.clone(),
            observed_calls: Arc::clone(&self.observed_calls),
        }))
    }
}
