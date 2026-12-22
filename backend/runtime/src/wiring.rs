use pcode_extension::ExtensionBundle;
use pcode_harness_adapters::Harness;
use pcode_harness_domain::HarnessError;
use std::sync::Arc;

pub fn wire_extensions(
    harness: &Harness,
    bundles: impl IntoIterator<Item = Arc<dyn ExtensionBundle>>,
) -> Result<(), HarnessError> {
    for bundle in bundles {
        harness.register_extension(bundle)?;
    }
    Ok(())
}
