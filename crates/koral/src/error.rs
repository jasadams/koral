//! The typed failures of building and running a job. No variant carries an option value;
//! causes from other components are rendered by their own (secret-hiding) `Display`.

use koral_connector_api::SinkError;
use koral_runtime::committable::CollectorError;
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
    Sink(String),
    /// The committer failed or left a checkpoint uncommitted.
    Commit(String),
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
            Self::Sink(cause) => write!(f, "sink: {cause}"),
            Self::Commit(cause) => write!(f, "commit: {cause}"),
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

/// Marks a failure of the sink's writer or committer, which the job reports as
/// [`RunError::Sink`] or [`RunError::Commit`].
///
/// The chain's operators fail with the connector's own error, as Flink's do, and the failure
/// reaches the task through the operators that emitted into the failing one. The composition
/// root wraps the sink it hands to the runtime so that it can still say which side failed.
/// A typed runtime error model (a later ticket) replaces this.
#[derive(Debug)]
pub(crate) enum SinkFailure {
    Writer(SinkError),
    Committer(SinkError),
}

impl fmt::Display for SinkFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Writer(cause) | Self::Committer(cause) => write!(f, "{cause}"),
        }
    }
}

impl Error for SinkFailure {}

/// The first failure in `error` and its causes that names a side of the sink, or `default`
/// with the whole chain of messages when it names none.
///
/// A chained operator wraps what the operator after it threw; an `io::Error` holds the failure
/// of an operator that was reached through a reader's output, and its `source` does not
/// return that failure, so it is read explicitly.
pub(crate) fn classify(
    error: &(dyn Error + 'static),
    default: impl FnOnce(String) -> RunError,
) -> RunError {
    fn find(error: &(dyn Error + 'static)) -> Option<RunError> {
        if let Some(failure) = error.downcast_ref::<SinkFailure>() {
            return Some(match failure {
                SinkFailure::Writer(cause) => RunError::Sink(cause.to_string()),
                SinkFailure::Committer(cause) => RunError::Commit(cause.to_string()),
            });
        }
        if let Some(collector) = error.downcast_ref::<CollectorError>() {
            return Some(RunError::Commit(collector.to_string()));
        }
        if let Some(wrapped) = error
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
            && let Some(found) = find(wrapped)
        {
            return Some(found);
        }
        error.source().and_then(find)
    }

    fn messages(error: &(dyn Error + 'static), out: &mut Vec<String>) {
        // An `io::Error` that wraps another error prints that error: its own text is not repeated.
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

    find(error).unwrap_or_else(|| {
        let mut parts = Vec::new();
        messages(error, &mut parts);
        default(parts.join(": "))
    })
}
