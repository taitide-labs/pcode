//! Standalone formal verification (Kani, Stateright), storage conformance, and simulation tests.

#[cfg(kani)]
mod kani_proofs;
#[cfg(test)]
mod tests;

/// Re-export of crates under verification so integration suites share one entry point.
pub use pcode_backend_core as core_primitives;
pub use pcode_backend_infra as infra_adapters;
pub use pcode_delta as delta_contract;
pub use pcode_session as session_engine;
