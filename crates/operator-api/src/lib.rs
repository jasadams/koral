//! Borrow-safe execution ports. Runtime owns scheduling/alignment, not transport state.
#![forbid(unsafe_code)]
use koral_checkpoint::*;
use koral_types::*;
use std::task::{Context, Poll};
/// Attempt-local execution identity, never a logical row/change identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ActorId {
    pub owner: Owner,
    pub component: ComponentId,
    pub role: ActorRole,
    pub instance: u128,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    Closed,
    NotReady,
    Invalid(Invalid),
    Unsupported,
    Oversized { required_rows: usize },
    DuplicateOperation,
    Diagnosed(Box<Contextual<RefusalClass>>),
}
#[derive(Debug)]
pub enum Submit<T> {
    /// Caller transfers ownership exactly once. Pending completion is not resubmission.
    Accepted(OperationId),
    /// No effects, allocation/lease retained or acceptance; input is unchanged.
    Busy(T),
    /// Deterministic no-effect refusal; input is unchanged.
    Refused { input: T, reason: Refusal },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lifecycle {
    Restoring,
    Ready,
    Paused,
    Capturing,
    Prepared,
    Ended,
    Closing,
    Closed,
    Poisoned,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttemptFailure {
    Invalid(Invalid),
    PossibleEffects,
    StaleFence,
    Cancelled,
    Closed,
    Diagnosed(Box<Contextual<FailureClass>>),
}
mod diagnostics;
pub use diagnostics::*;
impl std::fmt::Display for AttemptFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for AttemptFailure {}
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Refusal {}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelReason {
    Requested,
    SupervisionFailure,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CloseReport {
    pub completed_operations: usize,
    pub outstanding_resources: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CaptureRequest {
    pub operation: OperationId,
    pub checkpoint: CheckpointId,
}
#[derive(Clone, Debug)]
pub struct Barrier {
    pub checkpoint: CheckpointId,
    pub through: DeliverySeq,
}
#[derive(Clone, Debug)]
pub struct SourceCaptured {
    pub barrier: Barrier,
    pub state: SourceRecovery,
}
#[derive(Clone, Debug)]
pub struct PreparedSink {
    pub checkpoint: CheckpointId,
    pub through: DeliverySeq,
    pub preparation: PreparationId,
    pub writer_state: WriterRecovery,
    pub committables: Vec<Committable>,
}
#[derive(Debug)]
pub enum CommitResolution {
    /// The requested disposition succeeded. For Resolution::Abandon this means
    /// abandonment completed, not that rows became committed/visible.
    Committed,
    /// Verified terminal evidence proves the requested disposition already
    /// succeeded; for Abandon, already abandoned (never unknown preparation).
    AlreadyCommitted,
    Retryable,
    InDoubt,
    Fatal,
    Diagnosed(Box<Contextual<ResolutionClass>>),
}
#[derive(Debug)]
pub enum Notice {
    Ready,
    Controlled(OperationId),
    Written(OperationId),
    SourceCaptured {
        operation: OperationId,
        capture: SourceCaptured,
    },
    WriterCaptured {
        operation: OperationId,
        state: WriterRecovery,
    },
    Prepared {
        operation: OperationId,
        prepared: PreparedSink,
    },
    Resolved {
        operation: OperationId,
        key: CommitKey,
        resolution: CommitResolution,
    },
}

/// Implementations bound admission and reserve independent control capacity.
/// Operation tickets are allocated per participant/attempt with a monotonic
/// retirement frontier; stale/duplicate tickets refuse without effects. Bounded
/// pending/completion queues must backpressure admission, not drop notices or
/// retain every historical ticket. Outstanding tickets cannot be retired by a
/// completed-ticket frontier; completions and close accounting belong to the
/// exact ActorId, never merely the current owner or a reused operation number.
/// Fatal outcomes latch before further admission,
/// independently of whether the caller has polled the completion notice.
/// Waker registrations belong to the particular participant/operation; polling
/// an unrelated idle port must not replace another operation's wakeup.
/// Poll calls never block or keep a Rust borrow across Pending; Pending registers
/// a waker. request_cancel is an idempotent, unrefusable latch, even under pressure.
/// Failure and close are independent latches: late failure remains reportable but
/// cannot undo a requested close or prevent draining this actor's native work.
/// Possible effects poison the attempt: no new work or capture may succeed.
/// Drop is neither commit nor abort. Native work must have a supervised owner
/// retaining resources after cancellation/drop until actual completion.
pub trait Participant: Send {
    fn status(&self) -> Lifecycle;
    fn request_cancel(&mut self, reason: CancelReason);
    fn poll_notice(&mut self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>>;
    /// Completion means no queued/running operation or lease remains. Durable
    /// recovery descriptors may remain referenced after all live resources close.
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>>;
}
#[derive(Debug)]
pub enum SourceOutput {
    Data {
        sequence: DeliverySeq,
        changes: LeasedBatch,
    },
    Progress {
        sequence: DeliverySeq,
        progress: Progress,
    },
    /// Bounded acquisition ended; final capture/publication/commit still required.
    End { sequence: DeliverySeq },
}
#[derive(Clone, Debug)]
pub enum CaptureRelease {
    Published {
        checkpoint: CheckpointId,
        proof: PublicationProof,
    },
    /// Failed/uncertain cut cannot resume: poison and recover under supervision.
    Failed { checkpoint: CheckpointId },
}
#[derive(Clone, Debug)]
pub enum SourceCommand {
    Pause(OperationId),
    Resume(OperationId),
    Capture(CaptureRequest),
    Release {
        operation: OperationId,
        release: CaptureRelease,
    },
    /// Graceful close is accepted only after final capture was released.
    Finish(OperationId),
}
pub trait SourceReader: Participant {
    /// Controls can be submitted/polled with zero data credit and idle acquisition.
    /// Capture stops post-cut emission until explicit release. Its out-of-band
    /// barrier MUST be routed after all accepted outputs through barrier.through;
    /// completion is not permission to overtake a blocked downstream queue.
    fn submit_control(&mut self, command: SourceCommand) -> Submit<SourceCommand>;
    /// Borrows credit only for this call. Pending consumes neither input nor rows.
    /// Data returns an owned row lease; Progress/End require zero data credit.
    /// Oversized complete changes refuse without splitting, advancing or busy-polling.
    /// When credit is temporarily insufficient, scheduler wakes on queue capacity;
    /// acquisition/control readiness independently wakes the registered task.
    fn poll_output(
        &mut self,
        cx: &mut Context<'_>,
        credit: &mut RowCredit,
    ) -> Poll<Result<SourceOutput, Refusal>>;
}
#[derive(Debug)]
pub struct WriteInput {
    pub operation: OperationId,
    pub sequence: DeliverySeq,
    pub changes: LeasedBatch,
}
#[derive(Clone, Debug)]
pub enum WriterCommand {
    /// Standalone writer capture is offered only when its profile can recover
    /// all effects without separate preparation (otherwise reject Unsupported).
    Capture(CaptureRequest),
    Prepare {
        request: CaptureRequest,
        preparation: PreparationId,
    },
    /// Explicit Prepared -> Ready transition. Evidence covers this captured state
    /// and all required commit acknowledgements; no implicit resume on commit.
    Release {
        operation: OperationId,
        checkpoint: CheckpointId,
        evidence: EpochRelease,
    },
    FailCapture {
        operation: OperationId,
        checkpoint: CheckpointId,
    },
    /// Graceful close is separate from cancellation and never authorizes commit.
    Finish(OperationId),
}
pub trait SinkWriter: Participant {
    /// Accepted input/lease remains owned until actual write completion, even
    /// after cancellation. Busy/refused input must be returned intact, no effects.
    fn submit_write(&mut self, input: WriteInput) -> Submit<WriteInput>;
    fn submit_control(&mut self, command: WriterCommand) -> Submit<WriterCommand>;
}
#[derive(Clone, Debug)]
pub enum Resolution {
    Commit {
        material: Committable,
        authorization: CommitAuthorization,
    },
    Abandon {
        material: Committable,
        authorization: AbandonAuthorization,
    },
}
#[derive(Clone, Debug)]
pub struct ResolutionRequest {
    pub operation: OperationId,
    pub resolution: Resolution,
}
pub trait Committer: Participant {
    /// Retry uses identical material/authorization, never replays rows as a new
    /// transaction. Authorization is validated against the current external fence.
    /// InDoubt gates new work; it is not permission to abort.
    /// Both Commit and Abandon must be idempotent after a lost completion,
    /// including reconstruction under a fresh fence. Retain verified terminal
    /// identity/token evidence until a protocol proves retries no longer need it.
    /// Bound that inventory by refusing new preparations before effects when
    /// full, never by silently expiring unresolved retry evidence.
    fn submit_resolution(&mut self, request: ResolutionRequest) -> Submit<ResolutionRequest>;
    /// Explicit graceful close, distinct from cancellation and external commitment.
    fn finish(&mut self, operation: OperationId) -> Submit<OperationId>;
}
