//! Outbound adapters, deterministic test fakes, and Composition Root for the Harness bounded context.

pub mod composition;
pub mod fakes;

pub use composition::{AbortSubmissionResult, Harness, HarnessHostOptions, OnReportFn};
pub use fakes::FakeModelProvider;
