use pcode_delta::JsonValue;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) fn serialize<S: Serializer>(
    memos: &Arc<BTreeMap<String, JsonValue>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    (**memos).serialize(serializer)
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Arc<BTreeMap<String, JsonValue>>, D::Error> {
    BTreeMap::<String, JsonValue>::deserialize(deserializer).map(Arc::new)
}
