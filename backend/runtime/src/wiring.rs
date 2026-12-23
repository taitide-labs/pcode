use pcode_extension::ExtensionBundle;
use pcode_harness_adapters::Harness;
use pcode_harness_domain::HarnessError;
use pcode_model::ModelProvider;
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

pub fn wire_models(
    harness: &Harness,
    providers: impl IntoIterator<Item = (String, Arc<dyn ModelProvider>)>,
) -> Result<(), HarnessError> {
    for (name, provider) in providers {
        let _prev = harness.models().register(name, provider).map_err(|err| {
            HarnessError::ModelProvider {
                detail: err.to_string(),
            }
        })?;
    }
    Ok(())
}
