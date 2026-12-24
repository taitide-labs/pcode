use jsonschema::error::{TypeKind, ValidationErrorKind};
use jsonschema::paths::{Location, LocationSegment};
use jsonschema::{JsonType, Validator};
use pcode_delta::{JsonObject, JsonValue};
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

pub fn compile_tool_schema(schema: &JsonValue) -> Result<Arc<Validator>, ToolArgumentError> {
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
