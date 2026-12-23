use std::fmt;
use std::future::pending;
use std::sync::Arc;

use crate::BoxFuture;

pub trait CancelSignal: Send + Sync {
    fn is_cancelled(&self) -> bool;

    fn cancelled(&self) -> BoxFuture<'_, ()>;
}

#[derive(Clone, Default)]
pub struct CancelToken {
    inner: Option<Arc<dyn CancelSignal>>,
}

impl CancelToken {
    #[must_use]
    pub const fn never() -> Self {
        Self { inner: None }
    }

    #[must_use]
    pub fn from_signal(signal: Arc<dyn CancelSignal>) -> Self {
        Self {
            inner: Some(signal),
        }
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|signal| signal.is_cancelled())
    }

    pub fn cancelled(&self) -> BoxFuture<'_, ()> {
        match self.inner {
            Some(ref signal) => signal.cancelled(),
            None => Box::pin(pending()),
        }
    }
}

impl fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelToken")
            .field("is_cancelled", &self.is_cancelled())
            .finish()
    }
}
