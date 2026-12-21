//! Top-level backend Composition Root assembling durable storage, clock, Harness, and extensions.

pub mod composition;
pub mod wiring;

pub use composition::BackendRuntime;
pub use wiring::wire_extensions;
