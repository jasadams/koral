//! Machine classifications remain independent of diagnostic text.
use super::*;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Retryable describes a known no-effect operational failure, never permission
/// to resubmit accepted mutation input against uncertain/partially changed state.
/// PossibleEffects and Fatal stop admission; cancellation retains native ownership
/// until completion exactly as on the undecorated execution ports.
pub enum FailureClass {
    Invalid(InvalidCode),
    PossibleEffects,
    StaleFence,
    Cancelled,
    Closed,
    Retryable,
    Fatal,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalClass {
    Closed,
    NotReady,
    Invalid(InvalidCode),
    Unsupported,
    Oversized { required_rows: usize },
    DuplicateOperation,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolutionClass {
    Committed,
    AlreadyCommitted,
    Retryable,
    InDoubt,
    Fatal,
}
impl AttemptFailure {
    pub fn class(&self) -> FailureClass {
        match self {
            Self::Invalid(error) => FailureClass::Invalid(error.code()),
            Self::PossibleEffects => FailureClass::PossibleEffects,
            Self::StaleFence => FailureClass::StaleFence,
            Self::Cancelled => FailureClass::Cancelled,
            Self::Closed => FailureClass::Closed,
            Self::Diagnosed(context) => *context.class(),
        }
    }
    pub fn diagnosed(class: FailureClass, diagnostic: Diagnostic) -> Self {
        Self::Diagnosed(Box::new(Contextual::new(class, diagnostic)))
    }
    pub fn with_diagnostic(self, diagnostic: Diagnostic) -> Self {
        Self::diagnosed(self.class(), diagnostic)
    }
    pub fn diagnostic(&self) -> Option<&Diagnostic> {
        match self {
            Self::Invalid(e) => e.diagnostic(),
            Self::Diagnosed(c) => Some(c.diagnostic()),
            _ => None,
        }
    }
}
impl Refusal {
    pub fn class(&self) -> RefusalClass {
        match self {
            Self::Closed => RefusalClass::Closed,
            Self::NotReady => RefusalClass::NotReady,
            Self::Invalid(e) => RefusalClass::Invalid(e.code()),
            Self::Unsupported => RefusalClass::Unsupported,
            Self::Oversized { required_rows } => RefusalClass::Oversized {
                required_rows: *required_rows,
            },
            Self::DuplicateOperation => RefusalClass::DuplicateOperation,
            Self::Diagnosed(c) => *c.class(),
        }
    }
    pub fn with_diagnostic(self, diagnostic: Diagnostic) -> Self {
        Self::Diagnosed(Box::new(Contextual::new(self.class(), diagnostic)))
    }
    pub fn diagnostic(&self) -> Option<&Diagnostic> {
        match self {
            Self::Invalid(e) => e.diagnostic(),
            Self::Diagnosed(c) => Some(c.diagnostic()),
            _ => None,
        }
    }
}
impl CommitResolution {
    pub fn class(&self) -> ResolutionClass {
        match self {
            Self::Committed => ResolutionClass::Committed,
            Self::AlreadyCommitted => ResolutionClass::AlreadyCommitted,
            Self::Retryable => ResolutionClass::Retryable,
            Self::InDoubt => ResolutionClass::InDoubt,
            Self::Fatal => ResolutionClass::Fatal,
            Self::Diagnosed(c) => *c.class(),
        }
    }
    pub fn with_diagnostic(self, diagnostic: Diagnostic) -> Self {
        Self::Diagnosed(Box::new(Contextual::new(self.class(), diagnostic)))
    }
    pub fn diagnostic(&self) -> Option<&Diagnostic> {
        match self {
            Self::Diagnosed(c) => Some(c.diagnostic()),
            _ => None,
        }
    }
}
