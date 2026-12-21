//! Extension bundle registration wiring for [`pcode_harness_adapters::Harness`].

use pcode_extension::ExtensionBundle;
use pcode_harness_adapters::Harness;
use std::sync::Arc;

/// Registers an ordered collection of external [`ExtensionBundle`]s onto `harness`.
pub fn wire_extensions(harness: &Harness, bundles: Vec<Arc<dyn ExtensionBundle>>) {
    for bundle in bundles {
        harness.register_extension(bundle);
    }
}
