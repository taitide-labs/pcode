use pcode_delta::JsonValue;
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionError, ExtensionHooks, ExtensionMetadata, HookContext,
};
use pcode_model::ModelInfo;
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub struct ProviderPayloadHookExtension {
    tag: String,
    observed_models: Arc<Mutex<Vec<ModelInfo>>>,
}

impl ProviderPayloadHookExtension {
    #[must_use]
    pub fn new(tag: impl Into<String>) -> Self {
        Self {
            tag: tag.into(),
            observed_models: Arc::new(Mutex::new(Vec::new())),
        }
    }

    #[must_use]
    pub fn observed_models(&self) -> Vec<ModelInfo> {
        self.observed_models
            .lock()
            .map_or_else(|_| Vec::new(), |models| models.clone())
    }
}

struct ProviderPayloadHooks {
    tag: String,
    observed_models: Arc<Mutex<Vec<ModelInfo>>>,
}

impl ExtensionHooks for ProviderPayloadHooks {
    fn before_provider_request<'a>(
        &'a self,
        model: &'a ModelInfo,
        mut payload: JsonValue,
        ctx: &'a dyn HookContext,
    ) -> BoxFuture<'a, Result<JsonValue, ExtensionError>> {
        let tag = self.tag.clone();
        let observed = Arc::clone(&self.observed_models);
        let model_snapshot = model.clone();
        let cid = ctx.conversation_id().get();
        Box::pin(async move {
            if let Ok(mut guard) = observed.lock() {
                guard.push(model_snapshot.clone());
            }
            if let Some(obj) = payload.as_object_mut() {
                obj.insert("extensionTag".to_owned(), json!(tag));
                obj.insert("hookedProvider".to_owned(), json!(model_snapshot.provider));
                obj.insert("hookedModelId".to_owned(), json!(model_snapshot.model_id));
                obj.insert(
                    "hookedContextWindow".to_owned(),
                    json!(model_snapshot.context_window),
                );
                obj.insert("hookedConversationId".to_owned(), json!(cid));
            }
            Ok(payload)
        })
    }
}

impl ExtensionBundle for ProviderPayloadHookExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "provider-payload-hook".to_owned(),
            version: 1,
            mandatory: false,
        }
    }

    fn hooks(&self) -> Option<Arc<dyn ExtensionHooks>> {
        Some(Arc::new(ProviderPayloadHooks {
            tag: self.tag.clone(),
            observed_models: Arc::clone(&self.observed_models),
        }))
    }
}
