//! Connector-authored safe diagnostics, never native error objects or chains.
use super::*;

pub const MAX_DIAGNOSTIC_BYTES: usize = 256;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Configure,
    Describe,
    BindSource,
    BindSink,
    Discover,
    CreateSource,
    CreateWriter,
    CreateCommitter,
    Acquire,
    Decode,
    Encode,
    Write,
    Capture,
    Restore,
    Commit,
    Abandon,
    Close,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureCause {
    Authentication,
    Permission,
    Unavailable,
    Timeout,
    InvalidInput,
    IncompatibleState,
    ResourceLimit,
    Integrity,
    Unsupported,
    Internal,
}
/// Only static, reviewed connector-authored text is accepted. Implementations
/// MUST NOT embed credentials, endpoint/user data, recovery payloads or raw client
/// messages in these literals. This abstraction prevents dynamic error forwarding;
/// it does NOT automatically detect/redact arbitrary secrets in authored text.
/// Oversize text refuses rather than truncating UTF-8 or silently losing causes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Diagnostic {
    component: ComponentType,
    operation: Operation,
    cause: FailureCause,
    detail: &'static str,
}
impl Diagnostic {
    pub fn new(
        component: ComponentType,
        operation: Operation,
        cause: FailureCause,
        detail: &'static str,
    ) -> Result<Self, Invalid> {
        if detail.len() > MAX_DIAGNOSTIC_BYTES || detail.chars().any(char::is_control) {
            return Err(Invalid::Bounds);
        }
        Ok(Self {
            component,
            operation,
            cause,
            detail,
        })
    }
    pub fn component(&self) -> ComponentType {
        self.component
    }
    pub fn operation(&self) -> Operation {
        self.operation
    }
    pub fn cause(&self) -> FailureCause {
        self.cause
    }
    pub fn detail(&self) -> &'static str {
        self.detail
    }
}
impl std::fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "component {:?} {:?}: {:?}: {}",
            self.component, self.operation, self.cause, self.detail
        )
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contextual<C> {
    class: C,
    diagnostic: Diagnostic,
}
impl<C> Contextual<C> {
    pub fn new(class: C, diagnostic: Diagnostic) -> Self {
        Self { class, diagnostic }
    }
    pub fn class(&self) -> &C {
        &self.class
    }
    pub fn diagnostic(&self) -> &Diagnostic {
        &self.diagnostic
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidCode {
    Bounds,
    Schema,
    Nullability,
    Reference,
    Change,
    Version,
    Identity,
    Integrity,
    State,
    Unsupported,
}
impl Invalid {
    pub fn code(&self) -> InvalidCode {
        match self {
            Self::Bounds => InvalidCode::Bounds,
            Self::Schema => InvalidCode::Schema,
            Self::Nullability => InvalidCode::Nullability,
            Self::Reference => InvalidCode::Reference,
            Self::Change => InvalidCode::Change,
            Self::Version => InvalidCode::Version,
            Self::Identity => InvalidCode::Identity,
            Self::Integrity => InvalidCode::Integrity,
            Self::State => InvalidCode::State,
            Self::Unsupported => InvalidCode::Unsupported,
            Self::Diagnosed(context) => *context.class(),
        }
    }
    pub fn with_diagnostic(self, diagnostic: Diagnostic) -> Self {
        Self::Diagnosed(Box::new(Contextual::new(self.code(), diagnostic)))
    }
    pub fn diagnostic(&self) -> Option<&Diagnostic> {
        match self {
            Self::Diagnosed(context) => Some(context.diagnostic()),
            _ => None,
        }
    }
}
