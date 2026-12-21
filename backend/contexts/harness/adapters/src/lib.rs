//! Outbound adapters, deterministic test fakes, and Composition Root for the Harness bounded context.

pub mod composition;
pub mod fakes;

pub use composition::Harness;
pub use fakes::FakeModelProvider;
