use crate::{ExtensionError, ToolExecutionOutput};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Default)]
pub struct CompositeParkGuard {
    inner_parked: AtomicBool,
}

impl CompositeParkGuard {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            inner_parked: AtomicBool::new(false),
        }
    }

    #[must_use]
    pub fn record_inner(&self, output: ToolExecutionOutput) -> ToolExecutionOutput {
        if matches!(output, ToolExecutionOutput::Park(_)) {
            self.inner_parked.store(true, Ordering::Release);
        }
        output
    }

    pub fn validate_outer(
        &self,
        output: ToolExecutionOutput,
    ) -> Result<ToolExecutionOutput, ExtensionError> {
        if matches!(output, ToolExecutionOutput::Park(_))
            && !self.inner_parked.load(Ordering::Acquire)
        {
            return Err(ExtensionError::unsupported(
                "wrapper tool attempted to synthesize a park outcome without a parked inner tool",
            ));
        }
        Ok(output)
    }
}
