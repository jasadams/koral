use crate::binding::{ConnectorRole, VersionKind};
use koral_table_factory::ValidationException;
use koral_types::Invalid;
use std::error::Error;
use std::fmt;

/// Why a plan or binding could not be built. Callers match the variant; the text is
/// for people. No variant carries an option value of its own; a factory's refusal is
/// kept as the cause, and the table factory hides sensitive values in it.
#[derive(Debug)]
pub enum PlanError {
    /// A connector definition has an empty identifier.
    EmptyIdentifier,
    /// Two definitions share one identifier.
    DuplicateDefinition { identifier: String },
    /// The table names a connector that no definition declares.
    UnknownBinding { identifier: String },
    /// The table options do not contain the `connector` key.
    MissingConnectorOption,
    /// The connector is defined, but not for this role.
    RoleNotDefined {
        identifier: String,
        role: ConnectorRole,
    },
    /// The factory registry has no usable factory for a definition, or the factory
    /// refused the table.
    Factory {
        identifier: String,
        role: ConnectorRole,
        cause: ValidationException,
    },
    /// The created source is not a scan table source.
    NotScanSource { identifier: String },
    /// The expected identity differs from the registry's definition or from the
    /// configuration.
    VersionMismatch {
        identifier: String,
        kind: VersionKind,
        expected: u64,
        actual: u64,
    },
    /// The configuration of the registry could not be read.
    Configuration(String),
    /// The expected identity names another connector or role.
    IdentityMismatch { identifier: String },
    /// The created source or sink disagrees with the capability its definition declares.
    CapabilityMismatch {
        identifier: String,
        role: ConnectorRole,
        declared: String,
        actual: String,
    },
    /// The sink does not accept the kinds of change the source produces.
    UnsupportedChangeMode { source: String, sink: String },
    /// A schema is not a valid bound schema.
    InvalidSchema(Invalid),
    /// A column name is not in the schema.
    UnknownColumn(String),
    /// A column name matches more than one column.
    AmbiguousColumn(String),
    /// A column index is outside the schema.
    ColumnOutOfRange(usize),
    /// A column is selected or mapped twice.
    DuplicateColumn(String),
    /// Two columns map to one external field.
    DuplicateExternalField(String),
    /// A projection or mapping has no columns, or a mapping misses a column.
    IncompleteColumns(String),
    /// Two schemas that must line up across an edge do not.
    SchemaMismatch(String),
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configuration(detail) => write!(f, "invalid configuration: {detail}"),
            Self::EmptyIdentifier => f.write_str("a connector definition needs an identifier"),
            Self::DuplicateDefinition { identifier } => {
                write!(f, "connector '{identifier}' is defined more than once")
            }
            Self::UnknownBinding { identifier } => {
                write!(f, "connector '{identifier}' has no binding definition")
            }
            Self::MissingConnectorOption => {
                f.write_str("table options do not contain the 'connector' option")
            }
            Self::RoleNotDefined { identifier, role } => {
                write!(f, "connector '{identifier}' is not defined as a {role}")
            }
            Self::Factory {
                identifier, role, ..
            } => write!(f, "connector '{identifier}' has no usable {role} factory"),
            Self::NotScanSource { identifier } => {
                write!(f, "source of connector '{identifier}' is not a scan source")
            }
            Self::VersionMismatch {
                identifier,
                kind,
                expected,
                actual,
            } => write!(
                f,
                "connector '{identifier}' {kind} is {actual}, the plan expects {expected}"
            ),
            Self::IdentityMismatch { identifier } => write!(
                f,
                "the expected binding identity is not the one of connector '{identifier}'"
            ),
            Self::CapabilityMismatch {
                identifier,
                role,
                declared,
                actual,
            } => write!(
                f,
                "connector '{identifier}' declares {declared} as a {role}, but the {role} has {actual}"
            ),
            Self::UnsupportedChangeMode { source, sink } => {
                write!(f, "the sink accepts {sink}, the source produces {source}")
            }
            Self::InvalidSchema(cause) => write!(f, "invalid schema: {cause}"),
            Self::UnknownColumn(name) => write!(f, "unknown column '{name}'"),
            Self::AmbiguousColumn(name) => write!(f, "column '{name}' is ambiguous"),
            Self::ColumnOutOfRange(index) => write!(f, "column index {index} is out of range"),
            Self::DuplicateColumn(name) => write!(f, "column '{name}' is used more than once"),
            Self::DuplicateExternalField(name) => {
                write!(f, "external field '{name}' is mapped more than once")
            }
            Self::IncompleteColumns(detail) => f.write_str(detail),
            Self::SchemaMismatch(detail) => write!(f, "schema mismatch: {detail}"),
        }
    }
}

impl Error for PlanError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Factory { cause, .. } => Some(cause),
            Self::InvalidSchema(cause) => Some(cause),
            _ => None,
        }
    }
}

impl From<Invalid> for PlanError {
    fn from(cause: Invalid) -> Self {
        Self::InvalidSchema(cause)
    }
}
