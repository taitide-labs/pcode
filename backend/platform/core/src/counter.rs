use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum CounterOverflowError {
    #[error("monotonic counter overflowed u64::MAX")]
    Overflow,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MonotonicCounter {
    value: u64,
}

impl MonotonicCounter {
    #[must_use]
    pub const fn new(initial: u64) -> Self {
        Self { value: initial }
    }

    #[must_use]
    pub const fn current(&self) -> u64 {
        self.value
    }

    pub const fn next_id(&mut self) -> Result<u64, CounterOverflowError> {
        let Some(next) = self.value.checked_add(1) else {
            return Err(CounterOverflowError::Overflow);
        };
        self.value = next;
        Ok(next)
    }
}
