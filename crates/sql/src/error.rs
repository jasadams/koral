use koral_plan::PlanError;
use std::error::Error;
use std::fmt;

/// Why a script could not be turned into a plan. Callers match the variant; the text
/// is for people. No variant carries an option value: keys are named, values are not,
/// and a syntax error reports what was expected and where, never the text found.
#[derive(Debug)]
pub enum SqlError {
    /// The script is not valid SQL.
    Syntax {
        expected: String,
        line: u64,
        column: u64,
    },
    /// Valid SQL that this front end does not plan. The text names the construct.
    Unsupported(String),
    /// A column type with no exact Arrow counterpart in the type vocabulary.
    UnsupportedType { sql: String, reason: String },
    /// A `WITH` option whose value is not a string literal.
    InvalidOption { key: String },
    /// A `WITH` option key given more than once.
    DuplicateOption { key: String },
    /// Two columns of one table share a name.
    DuplicateColumn { table: String, column: String },
    /// The session already holds a table of this name.
    DuplicateTable { table: String },
    /// No table of this name in the session catalog.
    UnknownTable { table: String },
    /// No column of this name in the table read.
    UnknownColumn { column: String },
    /// A column qualifier that names neither the source's alias nor, without an
    /// alias, the source table.
    UnknownQualifier { qualifier: String },
    /// The script has no `INSERT`.
    NoInsert,
    /// The script has more than one `INSERT`; a script is one job.
    MultipleInserts,
    /// A watermark declaration that Flink's schema resolver refuses, with Flink's message.
    Watermark(String),
    /// The typed plan refused the job: connector binding or schema.
    Plan(PlanError),
    /// The sink does not accept the kinds of change the source produces (changelog-mode
    /// inference).
    UnsupportedChangeMode { source: String, sink: String },
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Syntax {
                expected,
                line,
                column,
            } => write!(
                f,
                "syntax error at line {line}, column {column}: {expected}"
            ),
            Self::Unsupported(what) => write!(f, "unsupported: {what}"),
            Self::UnsupportedType { sql, reason } => {
                write!(f, "unsupported column type {sql}: {reason}")
            }
            Self::InvalidOption { key } => {
                write!(f, "option '{key}' must have a string literal value")
            }
            Self::DuplicateOption { key } => write!(f, "option '{key}' is given more than once"),
            Self::DuplicateColumn { table, column } => {
                write!(f, "table '{table}' has column '{column}' more than once")
            }
            Self::DuplicateTable { table } => write!(f, "table '{table}' already exists"),
            Self::UnknownTable { table } => write!(f, "table '{table}' does not exist"),
            Self::UnknownColumn { column } => write!(f, "unknown column '{column}'"),
            Self::UnknownQualifier { qualifier } => {
                write!(
                    f,
                    "'{qualifier}' is not the name or alias of the source table"
                )
            }
            Self::NoInsert => f.write_str("the script has no INSERT INTO ... SELECT"),
            Self::MultipleInserts => {
                f.write_str("a script is one job: it has more than one INSERT")
            }
            Self::Watermark(message) => f.write_str(message),
            Self::Plan(cause) => write!(f, "plan: {cause}"),
            Self::UnsupportedChangeMode { source, sink } => {
                write!(f, "the sink accepts {sink}, the source produces {source}")
            }
        }
    }
}

impl Error for SqlError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Plan(cause) => Some(cause),
            _ => None,
        }
    }
}

impl From<PlanError> for SqlError {
    fn from(cause: PlanError) -> Self {
        match cause {
            PlanError::InvalidWatermark(message) => Self::Watermark(message),
            other => Self::Plan(other),
        }
    }
}
