use jsonschema::error::{TypeKind, ValidationErrorKind};
use jsonschema::paths::{Location, LocationSegment};
use jsonschema::{JsonType, Validator};
use pcode_delta::{JsonObject, JsonValue};
use std::collections::BTreeMap;
use std::fmt::{self, Write};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ToolArgumentError {
    #[error("invalid_arguments: missing required field `{field}`")]
    MissingRequired { field: String },
    #[error("invalid_arguments: field `{field}` expected type `{expected}`")]
    TypeMismatch { field: String, expected: String },
    #[error("invalid_arguments: field `{field}` violates constraint: {detail}")]
    ConstraintViolation { field: String, detail: String },
}

#[derive(Clone)]
pub struct CompiledJsonSchema(Arc<Validator>);

impl CompiledJsonSchema {
    pub fn compile(schema: &JsonValue) -> Result<Self, ToolArgumentError> {
        compile_tool_schema(schema).map(Self)
    }

    #[must_use]
    pub const fn from_validator(validator: Arc<Validator>) -> Self {
        Self(validator)
    }

    #[must_use]
    pub fn validator(&self) -> &Validator {
        self.0.as_ref()
    }

    #[must_use]
    pub const fn as_arc(&self) -> &Arc<Validator> {
        &self.0
    }

    #[must_use]
    pub fn into_arc(self) -> Arc<Validator> {
        self.0
    }

    pub fn validate_arguments(&self, args: &JsonObject) -> Result<(), ToolArgumentError> {
        validate_arguments_with_compiled(args, self.validator())
    }

    pub fn validate_value(&self, value: &JsonValue) -> Result<(), ToolArgumentError> {
        validate_value_with_compiled(value, self.validator())
    }
}

impl From<Arc<Validator>> for CompiledJsonSchema {
    fn from(validator: Arc<Validator>) -> Self {
        Self(validator)
    }
}

impl fmt::Debug for CompiledJsonSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledJsonSchema").finish_non_exhaustive()
    }
}

const MAX_SCHEMA_BYTES: usize = 64 * 1024;
const MAX_SCHEMA_DEPTH: usize = 64;
const MAX_SCHEMA_NODES: usize = 4_096;

fn is_schema_map_keyword(key: &str) -> bool {
    matches!(
        key,
        "properties" | "patternProperties" | "$defs" | "definitions" | "dependentSchemas"
    )
}

fn check_schema_bounds(schema: &JsonValue) -> Result<(), ToolArgumentError> {
    let mut stack: Vec<(&JsonValue, usize)> = vec![(schema, 0)];
    let mut node_count = 0usize;

    while let Some((node, depth)) = stack.pop() {
        node_count = node_count.saturating_add(1);
        if node_count > MAX_SCHEMA_NODES {
            return Err(ToolArgumentError::ConstraintViolation {
                field: String::new(),
                detail: format!("JSON schema exceeds maximum node count ({MAX_SCHEMA_NODES})"),
            });
        }
        if depth > MAX_SCHEMA_DEPTH {
            return Err(ToolArgumentError::ConstraintViolation {
                field: String::new(),
                detail: format!("JSON schema exceeds maximum nesting depth ({MAX_SCHEMA_DEPTH})"),
            });
        }
        let next_depth = depth.saturating_add(1);
        match node {
            JsonValue::Array(items) => {
                for item in items {
                    stack.push((item, next_depth));
                }
            }
            JsonValue::Object(map) => {
                for (key, value) in map {
                    let child_depth = if is_schema_map_keyword(key) {
                        depth
                    } else {
                        next_depth
                    };
                    stack.push((value, child_depth));
                }
            }
            JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_) | JsonValue::String(_) => {}
        }
    }

    let serialized_bytes =
        serde_json::to_string(schema).map_or(usize::MAX, |encoded| encoded.len());
    if serialized_bytes > MAX_SCHEMA_BYTES {
        return Err(ToolArgumentError::ConstraintViolation {
            field: String::new(),
            detail: format!(
                "JSON schema exceeds maximum serialized size ({serialized_bytes} > {MAX_SCHEMA_BYTES} bytes)"
            ),
        });
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum VisitState {
    Visiting,
    Visited,
}

fn unescape_json_pointer_token(token: &str) -> String {
    let mut out = String::with_capacity(token.len());
    let mut chars = token.chars();
    while let Some(ch) = chars.next() {
        if ch == '~' {
            match chars.next() {
                Some('0') | None => out.push('~'),
                Some('1') => out.push('/'),
                Some(other) => {
                    out.push('~');
                    out.push(other);
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn parse_local_json_pointer(raw_ref: &str) -> Option<Vec<String>> {
    if raw_ref == "#" {
        return Some(Vec::new());
    }
    let rest = raw_ref.strip_prefix("#/")?;
    Some(rest.split('/').map(unescape_json_pointer_token).collect())
}

fn resolve_json_pointer<'a>(root: &'a JsonValue, path: &[String]) -> Option<&'a JsonValue> {
    let mut current = root;
    for segment in path {
        current = match current {
            JsonValue::Object(map) => map.get(segment)?,
            JsonValue::Array(items) => {
                let idx: usize = segment.parse().ok()?;
                items.get(idx)?
            }
            JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_) | JsonValue::String(_) => {
                return None;
            }
        };
    }
    Some(current)
}

fn check_ref_cycles(schema: &JsonValue) -> Result<(), ToolArgumentError> {
    let mut states: BTreeMap<Vec<String>, VisitState> = BTreeMap::new();
    let mut stack: Vec<(Vec<String>, bool, bool)> = vec![(Vec::new(), false, true)];

    while let Some((path, is_schema_map, entering)) = stack.pop() {
        if !entering {
            states.insert(path, VisitState::Visited);
            continue;
        }
        if let Some(state) = states.get(&path) {
            if *state == VisitState::Visiting {
                let pointer = if path.is_empty() {
                    "#".to_owned()
                } else {
                    format!("#/{}", path.join("/"))
                };
                return Err(ToolArgumentError::ConstraintViolation {
                    field: pointer.clone(),
                    detail: format!("circular $ref detected involving `{pointer}`"),
                });
            }
            continue;
        }
        let Some(node) = resolve_json_pointer(schema, &path) else {
            continue;
        };
        states.insert(path.clone(), VisitState::Visiting);
        stack.push((path.clone(), is_schema_map, false));

        match node {
            JsonValue::Object(map) => {
                for (key, value) in map {
                    if matches!(value, JsonValue::Object(_) | JsonValue::Array(_)) {
                        let mut child_path = path.clone();
                        child_path.push(key.clone());
                        let child_is_map = !is_schema_map && is_schema_map_keyword(key);
                        stack.push((child_path, child_is_map, true));
                    }
                }
                if !is_schema_map
                    && let Some(raw_ref) = map.get("$ref").and_then(JsonValue::as_str)
                    && let Some(target_path) = parse_local_json_pointer(raw_ref)
                    && resolve_json_pointer(schema, &target_path).is_some()
                {
                    stack.push((target_path, false, true));
                }
            }
            JsonValue::Array(items) => {
                for (idx, item) in items.iter().enumerate() {
                    if matches!(item, JsonValue::Object(_) | JsonValue::Array(_)) {
                        let mut child_path = path.clone();
                        child_path.push(idx.to_string());
                        stack.push((child_path, false, true));
                    }
                }
            }
            JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_) | JsonValue::String(_) => {}
        }
    }
    Ok(())
}

pub fn compile_tool_schema(schema: &JsonValue) -> Result<Arc<Validator>, ToolArgumentError> {
    check_schema_bounds(schema)?;
    check_ref_cycles(schema)?;
    jsonschema::options()
        .build(schema)
        .map(Arc::new)
        .map_err(|err| ToolArgumentError::ConstraintViolation {
            field: format_instance_path(err.instance_path()),
            detail: format!("invalid JSON schema: {err}"),
        })
}

fn format_instance_path(location: &Location) -> String {
    let mut out = String::new();
    for segment in location.segments() {
        match segment {
            LocationSegment::Property(prop) => {
                if !out.is_empty() {
                    out.push('.');
                }
                out.push_str(&prop);
            }
            LocationSegment::Index(idx) => {
                let _ignored = write!(out, "[{idx}]");
            }
        }
    }
    out
}

fn join_field_path(prefix: &str, prop: &str) -> String {
    if prefix.is_empty() {
        prop.to_owned()
    } else {
        format!("{prefix}.{prop}")
    }
}

fn format_type_kind(kind: &TypeKind) -> String {
    match kind {
        TypeKind::Single(ty) => ty.as_str().to_owned(),
        TypeKind::Multiple(types) => {
            let mut names: Vec<&str> = types
                .iter()
                .filter(|ty| *ty != JsonType::Null)
                .map(JsonType::as_str)
                .collect();
            if types.contains(JsonType::Null) {
                names.push(JsonType::Null.as_str());
            }
            names.join(" | ")
        }
    }
}

fn map_validation_error(err: &jsonschema::ValidationError<'_>) -> ToolArgumentError {
    let prefix = format_instance_path(err.instance_path());
    match err.kind() {
        ValidationErrorKind::Required { property } => {
            let prop_name = property
                .as_str()
                .map_or_else(|| property.to_string(), str::to_owned);
            ToolArgumentError::MissingRequired {
                field: join_field_path(&prefix, &prop_name),
            }
        }
        ValidationErrorKind::Type { kind } => ToolArgumentError::TypeMismatch {
            field: prefix,
            expected: format_type_kind(kind),
        },
        ValidationErrorKind::AdditionalProperties { unexpected } => {
            let field = unexpected
                .first()
                .map_or(prefix.clone(), |prop| join_field_path(&prefix, prop));
            ToolArgumentError::ConstraintViolation {
                field,
                detail: err.to_string(),
            }
        }
        ValidationErrorKind::AdditionalItems { .. }
        | ValidationErrorKind::AnyOf { .. }
        | ValidationErrorKind::BacktrackLimitExceeded { .. }
        | ValidationErrorKind::Constant { .. }
        | ValidationErrorKind::Contains
        | ValidationErrorKind::ContentEncoding { .. }
        | ValidationErrorKind::ContentMediaType { .. }
        | ValidationErrorKind::Custom { .. }
        | ValidationErrorKind::Enum { .. }
        | ValidationErrorKind::ExclusiveMaximum { .. }
        | ValidationErrorKind::ExclusiveMinimum { .. }
        | ValidationErrorKind::FalseSchema
        | ValidationErrorKind::Format { .. }
        | ValidationErrorKind::FromUtf8 { .. }
        | ValidationErrorKind::MaxContains { .. }
        | ValidationErrorKind::MaxItems { .. }
        | ValidationErrorKind::Maximum { .. }
        | ValidationErrorKind::MaxLength { .. }
        | ValidationErrorKind::MaxProperties { .. }
        | ValidationErrorKind::MinContains { .. }
        | ValidationErrorKind::MinItems { .. }
        | ValidationErrorKind::Minimum { .. }
        | ValidationErrorKind::MinLength { .. }
        | ValidationErrorKind::MinProperties { .. }
        | ValidationErrorKind::MultipleOf { .. }
        | ValidationErrorKind::Not { .. }
        | ValidationErrorKind::OneOfMultipleValid { .. }
        | ValidationErrorKind::OneOfNotValid { .. }
        | ValidationErrorKind::Pattern { .. }
        | ValidationErrorKind::PropertyNames { .. }
        | ValidationErrorKind::UnevaluatedItems { .. }
        | ValidationErrorKind::UnevaluatedProperties { .. }
        | ValidationErrorKind::UniqueItems
        | ValidationErrorKind::Referencing(_) => ToolArgumentError::ConstraintViolation {
            field: prefix,
            detail: err.to_string(),
        },
    }
}

pub fn validate_value_with_compiled(
    value: &JsonValue,
    validator: &Validator,
) -> Result<(), ToolArgumentError> {
    validator
        .validate(value)
        .map_err(|err| map_validation_error(&err))
}

pub fn validate_arguments_with_compiled(
    args: &JsonObject,
    validator: &Validator,
) -> Result<(), ToolArgumentError> {
    let wrapped = JsonValue::Object(args.clone());
    validate_value_with_compiled(&wrapped, validator)
}

pub fn validate_value_against_schema(
    value: &JsonValue,
    schema: &JsonValue,
) -> Result<(), ToolArgumentError> {
    let validator = compile_tool_schema(schema)?;
    validate_value_with_compiled(value, validator.as_ref())
}

pub fn validate_arguments_against_schema(
    args: &JsonObject,
    schema: &JsonValue,
) -> Result<(), ToolArgumentError> {
    let validator = compile_tool_schema(schema)?;
    validate_arguments_with_compiled(args, validator.as_ref())
}
