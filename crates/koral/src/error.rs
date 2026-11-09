//! The typed failures of building and running a job. No variant carries an option value;
//! causes from other components are rendered by their own (secret-hiding) `Display`.

use koral_runtime::chain::ExceptionInChainedOperatorException;
use koral_sql::SqlError;
use std::error::Error;
use std::fmt;
use std::io;
use std::path::PathBuf;

/// Why a job directory could not be owned.
#[derive(Debug)]
pub enum OwnershipError {
    /// Another process holds the job directory's lock.
    Owned(PathBuf),
    /// The persisted identity is unreadable or not what this build writes.
    CorruptIdentity(PathBuf),
    /// The checkpoint to restore was written under a different plan.
    PlanChanged,
    /// The checkpoint to restore is not under this job directory's checkpoints, so the plan
    /// it was written under cannot be established.
    ForeignCheckpoint(PathBuf),
    /// The named checkpoint is under this job directory but holds no published metadata.
    NoCheckpoint(PathBuf),
    /// The generation holding the named checkpoint has no readable plan record.
    MissingPlanRecord(PathBuf),
    /// The generation counter would overflow.
    GenerationExhausted,
    Io {
        operation: &'static str,
        source: io::Error,
    },
}

impl fmt::Display for OwnershipError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Owned(path) => write!(
                f,
                "job directory {} is owned by another process",
                path.display()
            ),
            Self::CorruptIdentity(path) => {
                write!(f, "job identity in {} is unreadable", path.display())
            }
            Self::PlanChanged => f.write_str("the checkpoint was written under a different plan"),
            Self::ForeignCheckpoint(path) => write!(
                f,
                "checkpoint {} is not under this job directory",
                path.display()
            ),
            Self::NoCheckpoint(path) => write!(f, "no completed checkpoint at {}", path.display()),
            Self::MissingPlanRecord(path) => {
                write!(f, "plan record {} is missing or unreadable", path.display())
            }
            Self::GenerationExhausted => f.write_str("the job generation is exhausted"),
            Self::Io { operation, source } => {
                write!(f, "job directory {operation} failed: {source}")
            }
        }
    }
}

impl std::error::Error for OwnershipError {}

/// Why a job did not run to completion.
#[derive(Debug)]
pub enum RunError {
    /// The script did not parse or bind.
    Script(SqlError),
    /// The plan names a connector for which the composition root has no runtime, or whose
    /// created source or sink is not the type that runtime was registered for.
    Binding {
        identifier: String,
        reason: &'static str,
    },
    Ownership(OwnershipError),
    /// Writing, reading or completing a checkpoint failed.
    Checkpoint {
        operation: &'static str,
        cause: String,
    },
    /// Restoring from the given checkpoint path failed.
    Restore(String),
    Source(String),
    /// An operator of the chain failed in `operation`, with the failure's own cause. Flink reports
    /// the operator's exception to the task and does not say which side of a sink it was.
    Operator {
        operation: &'static str,
        cause: String,
    },
    /// The job configuration is not usable.
    Config(&'static str),
    /// An invariant between the operators and the checkpoint coordinator did not hold.
    Internal(&'static str),
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Script(error) => write!(f, "script: {error}"),
            Self::Binding { identifier, reason } => {
                write!(f, "connector '{identifier}': {reason}")
            }
            Self::Ownership(error) => write!(f, "{error}"),
            Self::Checkpoint { operation, cause } => write!(f, "checkpoint {operation}: {cause}"),
            Self::Restore(cause) => write!(f, "restore: {cause}"),
            Self::Source(cause) => write!(f, "source: {cause}"),
            Self::Operator { operation, cause } => write!(f, "operator {operation}: {cause}"),
            Self::Config(what) => write!(f, "configuration: {what}"),
            Self::Internal(what) => write!(f, "internal: {what}"),
        }
    }
}

impl std::error::Error for RunError {}

impl From<SqlError> for RunError {
    fn from(error: SqlError) -> Self {
        Self::Script(error)
    }
}

impl From<OwnershipError> for RunError {
    fn from(error: OwnershipError) -> Self {
        Self::Ownership(error)
    }
}

/// The chain of messages of `error` and its causes, outermost first.
///
/// A chained operator wraps what the operator after it threw (Flink's
/// `ExceptionInChainedOperatorException`); an `io::Error` that holds another error prints that
/// error, and its `source` does not return it, so it is read explicitly.
pub(crate) fn cause_chain(error: &(dyn Error + 'static)) -> String {
    fn messages(error: &(dyn Error + 'static), out: &mut Vec<String>) {
        if let Some(wrapped) = error
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
        {
            messages(wrapped, out);
            return;
        }
        out.push(error.to_string());
        if let Some(source) = error.source() {
            messages(source, out);
        }
    }
    let mut parts = Vec::new();
    messages(error, &mut parts);
    parts.join(": ")
}

/// Whether `error` came back through a chaining output, that is, an operator after the one that
/// emitted failed.
pub(crate) fn failed_in_chain(error: &(dyn Error + 'static)) -> bool {
    if error.is::<ExceptionInChainedOperatorException>() {
        return true;
    }
    if let Some(wrapped) = error
        .downcast_ref::<io::Error>()
        .and_then(io::Error::get_ref)
        && failed_in_chain(wrapped)
    {
        return true;
    }
    error.source().is_some_and(failed_in_chain)
}
