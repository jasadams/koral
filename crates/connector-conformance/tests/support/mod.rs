pub mod file;
pub mod kafka;
pub mod store;
pub mod text;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use koral_checkpoint::*;
use koral_connector_api::*;
use koral_operator_api::*;
use koral_types::*;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
};

pub const LIMITS: Limits = Limits {
    bytes: 16384,
    rows: 32,
    changes: 32,
    transitions: 32,
    elements: 1024,
};
pub const RECOVERY: RecoveryLimits = RecoveryLimits {
    encoded: 4096,
    inline: 2048,
    references: 4,
    artifact_bytes: 65536,
    commits: 4,
};
pub const MANIFEST: ManifestLimits = ManifestLimits {
    encoded: 65536,
    participants: 16,
    materials: 16,
    recovery: RECOVERY,
};
pub const RESTART: RecoveryBounds = RecoveryBounds {
    manifests: 64,
    bytes: 64 * 65536,
    materials: 256,
};
pub fn owner(attempt: u128) -> Owner {
    Owner {
        job: JobId(1),
        generation: Generation(1),
        attempt: AttemptId(attempt),
        fence: attempt,
    }
}
pub fn schema() -> Arc<BoundSchema> {
    Arc::new(
        BoundSchema::new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )])),
            vec![FieldId(1)],
            1,
            4096,
        )
        .unwrap(),
    )
}
pub fn binding() -> Fingerprint {
    Fingerprint::of(b"conformance-binding-v1")
}
pub fn identity(
    owner: Owner,
    checkpoint: CheckpointId,
    component: ComponentId,
    implementation: ComponentType,
    preparation: Option<PreparationId>,
) -> RecoveryIdentity {
    RecoveryIdentity {
        job: owner.job,
        generation: owner.generation,
        checkpoint,
        component,
        implementation,
        captured_by: owner.attempt,
        preparation,
        binding: binding(),
        codec: CodecId(1),
        version: 1,
    }
}
pub fn batch(values: &[i64], ordinal: u128) -> ChangeBatch {
    let schema = schema();
    let values_batch = RecordBatch::try_new(
        schema.arrow().clone(),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )
    .unwrap();
    let changes = values
        .iter()
        .enumerate()
        .map(|(i, _)| AcceptedChange {
            id: LogicalChangeId(ordinal + i as u128),
            trigger: TriggerContext::Single {
                origin: ComponentId(1),
                clock: EventClock {
                    timeline: TimelineId(1),
                    timestamp_nanos: 3,
                },
            },
            order: LogicalOrder(ordinal + i as u128),
            transitions: vec![RowTransition {
                row_id: LogicalRowId(ordinal + i as u128),
                before: None,
                after: Some(RowImage {
                    value: RowRef { batch: 0, row: i },
                    original_clock: Some(EventClock {
                        timeline: TimelineId(1),
                        timestamp_nanos: 3,
                    }),
                    order: LogicalOrder(ordinal + i as u128),
                }),
            }],
        })
        .collect();
    ChangeBatch::new(schema, vec![values_batch], changes, LIMITS).unwrap()
}
pub fn values(batch: &ChangeBatch) -> Vec<i64> {
    batch
        .values()
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}
pub fn inline<K: RecoveryKind>(state: &Recovery<K>) -> Result<&[u8], Invalid> {
    match state.payload() {
        Payload::Inline(b) => Ok(b),
        _ => Err(Invalid::Unsupported),
    }
}
pub fn config_schema() -> ConfigSchema {
    ConfigSchema::new(
        vec![ConfigField {
            name: "mode".into(),
            kind: ConfigType::Text,
            required: true,
        }],
        128,
    )
    .unwrap()
}
pub fn model_config_schema(kind: ComponentType) -> ConfigSchema {
    ConfigSchema::for_connector(
        kind,
        vec![
            ConfigField {
                name: "mode".into(),
                kind: ConfigType::Text,
                required: true,
            },
            ConfigField {
                name: "input".into(),
                kind: ConfigType::Text,
                required: false,
            },
            ConfigField {
                name: "credential".into(),
                kind: ConfigType::Text,
                required: false,
            },
            ConfigField {
                name: "tuning".into(),
                kind: ConfigType::Integer,
                required: false,
            },
        ],
        1024,
        vec!["credential".into(), "tuning".into()],
    )
    .unwrap()
}
pub fn default_config(definition: &dyn ConnectorDefinition) -> ValidatedConfig {
    definition
        .config_schema()
        .validate([("mode".into(), ConfigValue::Text("explicit".into()))].into())
        .unwrap()
}
pub fn setup_auth(
    config: &ValidatedConfig,
    kind: ComponentType,
    operation: Operation,
) -> Result<(), Invalid> {
    if config.get("credential") == Some(&ConfigValue::Text("denied-secret".into())) {
        return Err(Invalid::Identity.with_diagnostic(
            Diagnostic::new(
                kind,
                operation,
                FailureCause::Authentication,
                "authentication rejected; verify connector credentials",
            )
            .unwrap(),
        ));
    }
    Ok(())
}
pub fn source_profile(boundedness: Boundedness) -> SourceProfile {
    SourceProfile {
        recovery: RecoveryRepresentation::InlineOnly,
        boundedness,
        replay: if boundedness == Boundedness::Bounded {
            Replay::StableInputRequired
        } else {
            Replay::RetainedLogRequired
        },
        identities: IdentitySupport::ReplayStableGenerated,
        changes: ChangeMode::Append,
        clocks: ClockSupport::PreservedTriggerAndProgress,
        capture: true,
        prerequisites: vec![Requirement {
            name: "fixture-stability".into(),
            value: "verified".into(),
        }],
    }
}
pub fn sink_profile(commitment: Commitment) -> SinkProfile {
    SinkProfile {
        recovery: RecoveryRepresentation::InlineOnly,
        changes: ChangeMode::Append,
        recoverable_writer: true,
        commitment,
        visibility: if commitment == Commitment::RecoverableTransaction {
            Visibility::AtomicPerPreparation
        } else {
            Visibility::NonTransactional
        },
        durability: Durability::Host,
        fencing: if commitment == Commitment::RecoverableTransaction {
            Fencing::ExternalProducer
        } else {
            Fencing::ExclusiveOwner
        },
        gate_until_acknowledged: true,
        prerequisites: vec![],
    }
}
pub fn bind_identity(kind: ComponentType) -> BindingIdentity {
    BindingIdentity {
        component_type: kind,
        version: 1,
        layout: 1,
        format: Fingerprint::of(b"line-integer-v1"),
    }
}

#[derive(Default)]
pub struct Signal(Mutex<Option<Waker>>);
impl Signal {
    pub fn register(&self, cx: &Context<'_>) {
        *self.0.lock().unwrap() = Some(cx.waker().clone());
    }
    pub fn wake(&self) {
        let wake = self.0.lock().unwrap().take();
        if let Some(w) = wake {
            w.wake();
        }
    }
}
#[derive(Default)]
pub struct Counter(pub std::sync::atomic::AtomicUsize);
impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
pub fn task() -> (Arc<Counter>, Waker) {
    let count = Arc::new(Counter::default());
    let w = Waker::from(count.clone());
    (count, w)
}

pub struct Life {
    pub instance: u128,
    pub lease: Arc<()>,
    pub state: Lifecycle,
    pub notices: VecDeque<Notice>,
    pub signal: Arc<Signal>,
    pub completed: usize,
    pub seen: std::collections::BTreeSet<OperationId>,
    retired: Option<OperationId>,
    pending: std::collections::BTreeSet<OperationId>,
    closing: bool,
    failed: bool,
    failure: Option<AttemptFailure>,
}
impl Life {
    pub fn new() -> Self {
        static NEXT_INSTANCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self {
            instance: u128::from(NEXT_INSTANCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
            lease: Arc::new(()),
            state: Lifecycle::Restoring,
            notices: VecDeque::from([Notice::Ready]),
            signal: Arc::new(Signal::default()),
            completed: 0,
            seen: Default::default(),
            retired: None,
            pending: Default::default(),
            closing: false,
            failed: false,
            failure: None,
        }
    }
    pub fn accept(&mut self, op: OperationId) -> Result<(), Refusal> {
        if matches!(
            self.state,
            Lifecycle::Closing | Lifecycle::Closed | Lifecycle::Poisoned
        ) {
            return Err(Refusal::Closed);
        }
        if self.notices.len() >= 2 {
            return Err(Refusal::NotReady);
        }
        if self.retired.is_some_and(|retired| op <= retired)
            || self.seen.contains(&op)
            || self.pending.contains(&op)
        {
            return Err(Refusal::DuplicateOperation);
        }
        if self.pending.len() >= 2 {
            return Err(Refusal::NotReady);
        }
        self.pending.insert(op);
        Ok(())
    }
    pub fn owns(&self, op: OperationId) -> bool {
        self.pending.contains(&op)
    }
    pub fn retire(&mut self, op: OperationId) {
        self.pending.remove(&op);
        self.seen.insert(op);
        if self.seen.len() > 32 {
            let expired = self.seen.pop_first().unwrap();
            self.retired = Some(self.retired.map_or(expired, |old| old.max(expired)));
        }
    }
    pub fn request_close(&mut self) {
        self.closing = true;
        if self.state != Lifecycle::Closed {
            self.state = Lifecycle::Closing;
        }
        self.signal.wake();
    }
    pub fn poison(&mut self) {
        self.poison_with(AttemptFailure::PossibleEffects);
    }
    pub fn poison_with(&mut self, failure: AttemptFailure) {
        self.failed = true;
        self.failure = Some(failure);
        self.closing |= matches!(self.state, Lifecycle::Closing | Lifecycle::Closed);
        if !self.closing {
            self.state = Lifecycle::Poisoned;
        }
        self.signal.wake();
    }
    pub fn notify(&mut self, n: Notice) {
        self.notices.push_back(n);
        self.signal.wake();
    }
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        if let Some(n) = self.notices.pop_front() {
            let op = match &n {
                Notice::Controlled(o) | Notice::Written(o) => Some(*o),
                Notice::SourceCaptured { operation, .. }
                | Notice::WriterCaptured { operation, .. }
                | Notice::Prepared { operation, .. }
                | Notice::Resolved { operation, .. } => Some(*operation),
                Notice::Ready => None,
            };
            if let Some(op) = op {
                self.retire(op);
            }
            if matches!(n, Notice::Ready) && self.state == Lifecycle::Restoring {
                self.state = Lifecycle::Ready;
            }
            return Poll::Ready(Ok(n));
        }
        if self.failed || self.state == Lifecycle::Poisoned {
            return Poll::Ready(Err(self
                .failure
                .clone()
                .unwrap_or(AttemptFailure::PossibleEffects)));
        }
        if self.state == Lifecycle::Closed {
            return Poll::Ready(Err(AttemptFailure::Closed));
        }
        self.signal.register(cx);
        Poll::Pending
    }
    pub fn close(
        &mut self,
        pending: bool,
        cx: &Context<'_>,
    ) -> Poll<Result<CloseReport, AttemptFailure>> {
        if !self.closing && self.state != Lifecycle::Closing && self.state != Lifecycle::Closed {
            return Poll::Ready(Err(AttemptFailure::Invalid(Invalid::State)));
        }
        if pending {
            self.signal.register(cx);
            return Poll::Pending;
        }
        self.state = Lifecycle::Closed;
        self.closing = true;
        self.pending.clear();
        self.notices.clear();
        Poll::Ready(Ok(CloseReport {
            completed_operations: self.completed,
            outstanding_resources: 0,
        }))
    }
}
/// Completion ownership is checked before mutation. Dead actors' notifications
/// may be reclaimed, but live actors' accepted outcomes are never overwritten.
pub struct Mailbox<T> {
    values: std::collections::BTreeMap<ActorId, (OperationId, T, std::sync::Weak<()>)>,
}
impl<T> Default for Mailbox<T> {
    fn default() -> Self {
        Self {
            values: Default::default(),
        }
    }
}
impl<T> Mailbox<T> {
    pub fn has_capacity(&mut self) -> bool {
        self.values
            .retain(|_, (_, _, live)| live.strong_count() != 0);
        self.values.len() < 16
    }
    pub fn contains(&self, actor: ActorId) -> bool {
        self.values.contains_key(&actor)
    }
    pub fn take(&mut self, actor: ActorId) -> Option<(OperationId, T)> {
        self.values.remove(&actor).map(|(op, value, _)| (op, value))
    }
    pub fn insert(&mut self, actor: ActorId, op: OperationId, value: T, lease: &Arc<()>) {
        if Arc::strong_count(lease) > 1 {
            assert!(!self.values.contains_key(&actor));
            assert!(self.has_capacity());
            self.values
                .insert(actor, (op, value, Arc::downgrade(lease)));
        }
    }
}
#[derive(Default)]
pub struct ActorClaims(std::collections::BTreeMap<ActorRole, (Owner, ComponentId)>);
impl ActorClaims {
    pub fn check(&self, owner: Owner, role: ActorRole) -> Result<(), Invalid> {
        if self
            .0
            .get(&role)
            .is_some_and(|(old, _)| old.fence >= owner.fence)
        {
            return Err(Invalid::State);
        }
        Ok(())
    }
    pub fn claim(&mut self, actor: ActorId) -> Result<(), Invalid> {
        self.check(actor.owner, actor.role)?;
        self.0.insert(actor.role, (actor.owner, actor.component));
        Ok(())
    }
}

/// Fault injection belongs to fixtures, not execution ports. The shared driver
/// never inspects a model name, recovery payload or private external representation.
pub trait Fixture {
    /// Reopen from simulated external storage only: no actors, pending native
    /// tasks, completion mailboxes, constructor claims or wakers survive.
    fn restart_external(&self) -> Box<dyn Fixture>;
    fn corrupt_source_capture(&self, state: SourceRecovery) -> SourceRecovery;
    fn inject_bad_input(&self);
    fn definition(&self) -> Arc<dyn ConnectorDefinition>;
    /// Install independent rotation-continuation input before actor construction:
    /// accepted 1, retained fragment 2, then 23, retained 4, then 45 and 6.
    fn rotation_input(&self);
    fn source(&self, current: Owner, restore: Option<SourceRecovery>) -> Box<dyn SourceReader> {
        self.source_with_permit(current, restore, None)
    }
    fn source_with_permit(
        &self,
        current: Owner,
        restore: Option<SourceRecovery>,
        restoration: Option<RestorePermit>,
    ) -> Box<dyn SourceReader>;
    fn writer(
        &self,
        current: Owner,
        restore: Option<WriterRecovery>,
        pending: Vec<Committable>,
    ) -> Box<dyn SinkWriter> {
        self.writer_with_permit(current, restore, pending, None)
    }
    fn writer_with_permit(
        &self,
        current: Owner,
        restore: Option<WriterRecovery>,
        pending: Vec<Committable>,
        restoration: Option<RestorePermit>,
    ) -> Box<dyn SinkWriter>;
    fn committer(&self, current: Owner) -> Box<dyn Committer>;
    fn signal_input(&self);
    fn complete_write(&self);
    fn fail_write_after_effect(&self);
    fn complete_resolution(&self, lose_ack: bool);
    fn visible(&self) -> Vec<i64>;
    fn fence(&self, current: Owner);
    fn resources(&self) -> usize;
    fn completed_transactions(&self) -> usize;
    fn progress(&self);
    fn partial_progress(&self);
    fn expected_boundedness(&self) -> Boundedness;
    fn commitment(&self) -> Commitment;
    fn invalidate_input(&self);
}
pub fn restore_permit(recovered: &mut Recovered, role: ActorRole) -> RestorePermit {
    let index = recovered
        .restores
        .iter()
        .position(|p| p.role() == role)
        .expect("selected participant permit");
    recovered.restores.remove(index)
}

pub struct ModelDiscovery {
    pub schema: Arc<BoundSchema>,
    pub cancelled: bool,
    pub signal: Arc<Signal>,
    pub polled: bool,
}
impl Discovery for ModelDiscovery {
    fn request_cancel(&mut self) {
        self.cancelled = true;
        self.signal.wake();
    }
    fn poll_result(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Arc<BoundSchema>, AttemptFailure>> {
        if self.cancelled {
            return Poll::Ready(Err(AttemptFailure::Cancelled));
        }
        if !self.polled {
            self.polled = true;
            self.signal.register(cx);
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(Ok(self.schema.clone()))
    }
}
