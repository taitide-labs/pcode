use std::sync::atomic::{AtomicBool, Ordering};

use crate::{ExtensionError, ToolExecutionOutput};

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

    pub fn record_inner(&self, output: ToolExecutionOutput) -> ToolExecutionOutput {
        if matches!(output, ToolExecutionOutput::Park(_)) {
            self.inner_parked.store(true, Ordering::SeqCst);
        }
        output
    }

    pub fn validate_outer(
        &self,
        output: ToolExecutionOutput,
    ) -> Result<ToolExecutionOutput, ExtensionError> {
        if matches!(output, ToolExecutionOutput::Park(_))
            && !self.inner_parked.load(Ordering::SeqCst)
        {
            return Err(ExtensionError::unsupported(
                "outer tool wrapper forged ToolPark without inner tool parking",
            ));
        }
        Ok(output)
    }
}
