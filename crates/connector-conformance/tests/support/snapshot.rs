//! Independent test-only immutable snapshot pages and immediate nontransactional sink.
//! Imports only public contracts; no file/Kafka/format/fixture implementation reuse.
use koral_checkpoint::*;
use koral_connector_api::*;
use koral_operator_api::*;
use koral_types::*;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

pub const KIND: ComponentType = ComponentType(703);
const RECOVERY: RecoveryLimits = RecoveryLimits {
    encoded: 512,
    inline: 128,
    references: 0,
    artifact_bytes: 0,
    commits: 0,
};
// Simulated persistent inventory, not a production retention/throughput claim.
const PAGE_LIMITS: Limits = Limits {
    bytes: 16384,
    rows: 32,
    changes: 32,
    transitions: 32,
    elements: 1024,
};
/// Tokens are opaque, nonzero, unique identifiers, not ordinal positions.
#[derive(Clone)]
pub struct Page {
    pub token: [u8; 16],
    pub rows: ChangeBatch,
}
struct Shared {
    owner: Option<Owner>,
    claims: BTreeMap<(ComponentId, ActorRole), Owner>,
    visible: Vec<ChangeBatch>,
    live: usize,
}
#[derive(Clone)]
pub struct Snapshot {
    schema: Arc<BoundSchema>,
    identity: Fingerprint,
    pages: Arc<Vec<Page>>,
    shared: Arc<Mutex<Shared>>,
    before_write: Arc<Mutex<Option<BeforeWrite>>>,
}
type BeforeWrite = Box<dyn FnOnce() + Send>;
impl Snapshot {
    pub fn new(
        schema: Arc<BoundSchema>,
        identity: Fingerprint,
        pages: Vec<Page>,
    ) -> Result<Self, Invalid> {
        if pages.len() > 16 {
            return Err(Invalid::Bounds);
        }
        let mut tokens = std::collections::BTreeSet::new();
        for page in &pages {
            page.rows.check_limits(PAGE_LIMITS)?;
            if page.token == [0; 16] || !tokens.insert(page.token) {
                return Err(Invalid::Identity);
            }
            if page.rows.schema().fingerprint() != schema.fingerprint() {
                return Err(Invalid::Schema);
            }
            ChangeMode::Append.validate_batch(&page.rows)?;
        }
        Ok(Self {
            schema,
            identity,
            pages: Arc::new(pages),
            shared: Arc::new(Mutex::new(Shared {
                owner: None,
                claims: BTreeMap::new(),
                visible: vec![],
                live: 0,
            })),
            before_write: Arc::new(Mutex::new(None)),
        })
    }
    pub fn fence(&self, owner: Owner) {
        let mut s = self.shared.lock().unwrap();
        assert!(s.owner.is_none_or(|old| old.fence < owner.fence));
        s.owner = Some(owner);
        s.claims.clear();
    }
    pub fn visible(&self) -> Vec<ChangeBatch> {
        self.shared.lock().unwrap().visible.clone()
    }
    pub fn live(&self) -> usize {
        self.shared.lock().unwrap().live
    }
    /// One-shot deterministic interleaving hook, invoked without any shared lock.
    pub fn before_next_write(&self, hook: impl FnOnce() + Send + 'static) {
        let mut slot = self.before_write.lock().unwrap();
        assert!(slot.is_none());
        *slot = Some(Box::new(hook));
    }
    pub fn definition(&self) -> Arc<dyn ConnectorDefinition> {
        Arc::new(Definition {
            model: self.clone(),
            descriptor: DefinitionDescriptor {
                identity: KIND,
                name: "snapshot-model".into(),
                aliases: vec!["paged".into()],
                version: 1,
            },
            config: ConfigSchema::for_connector(
                KIND,
                vec![
                    ConfigField {
                        name: "snapshot".into(),
                        kind: ConfigType::Text,
                        required: true,
                    },
                    ConfigField {
                        name: "credential".into(),
                        kind: ConfigType::Text,
                        required: true,
                    },
                    ConfigField {
                        name: "page_prefetch".into(),
                        kind: ConfigType::Integer,
                        required: true,
                    },
                ],
                1024,
                vec!["credential".into(), "page_prefetch".into()],
            )
            .unwrap(),
        })
    }
    fn claim(&self, owner: Owner, component: ComponentId, role: ActorRole) -> Result<(), Invalid> {
        let mut s = self.shared.lock().unwrap();
        if s.owner != Some(owner) {
            return Err(Invalid::Identity);
        }
        if s.claims.contains_key(&(component, role)) {
            return Err(Invalid::State);
        }
        if s.claims.len() >= 16 {
            return Err(Invalid::Bounds);
        }
        s.claims.insert((component, role), owner);
        s.live += 1;
        Ok(())
    }
}
fn identity() -> BindingIdentity {
    BindingIdentity {
        component_type: KIND,
        version: 1,
        layout: 1,
        format: Fingerprint::of(b"typed-snapshot-pages-v1"),
    }
}
fn source_profile() -> SourceProfile {
    SourceProfile {
        recovery: RecoveryRepresentation::InlineOnly,
        boundedness: Boundedness::Bounded,
        replay: Replay::StableInputRequired,
        changes: ChangeMode::Append,
        identities: IdentitySupport::PreservedExternal,
        clocks: ClockSupport::PreservedTrigger,
        capture: true,
        prerequisites: vec![Requirement {
            name: "immutable-snapshot".into(),
            value: "pinned".into(),
        }],
    }
}
fn sink_profile() -> SinkProfile {
    SinkProfile {
        recovery: RecoveryRepresentation::InlineOnly,
        changes: ChangeMode::Append,
        recoverable_writer: false,
        commitment: Commitment::None,
        visibility: Visibility::NonTransactional,
        durability: Durability::Process,
        fencing: Fencing::ExclusiveOwner,
        gate_until_acknowledged: false,
        prerequisites: vec![],
    }
}
fn diagnostic(operation: Operation, cause: FailureCause, detail: &'static str) -> Diagnostic {
    Diagnostic::new(KIND, operation, cause, detail).unwrap()
}
fn authenticate(config: &ValidatedConfig, operation: Operation) -> Result<(), Invalid> {
    if config.get("credential") == Some(&ConfigValue::Text("reject-this-secret".into())) {
        return Err(Invalid::Identity.with_diagnostic(diagnostic(
            operation,
            FailureCause::Authentication,
            "snapshot access denied; replace the access credential",
        )));
    }
    Ok(())
}
struct Definition {
    model: Snapshot,
    descriptor: DefinitionDescriptor,
    config: ConfigSchema,
}
impl Definition {
    fn check(&self, config: &ValidatedConfig, schema: &BoundSchema) -> Result<(), Invalid> {
        self.config.check(config)?;
        if schema.fingerprint() != self.model.schema.fingerprint() {
            return Err(Invalid::Schema);
        }
        if !matches!(
            config.get("page_prefetch"),
            Some(ConfigValue::Integer(1..=4))
        ) {
            return Err(Invalid::Bounds);
        }
        Ok(())
    }
}
impl ConnectorDefinition for Definition {
    fn descriptor(&self) -> &DefinitionDescriptor {
        &self.descriptor
    }
    fn config_schema(&self) -> &ConfigSchema {
        &self.config
    }
    fn source_profiles(
        &self,
        config: &ValidatedConfig,
        schema: &Arc<BoundSchema>,
    ) -> Result<OfferedProfiles<SourceProfile>, Invalid> {
        self.check(config, schema)?;
        OfferedProfiles::new(identity(), config, schema, vec![source_profile()])
    }
    fn sink_profiles(
        &self,
        config: &ValidatedConfig,
        schema: &Arc<BoundSchema>,
    ) -> Result<OfferedProfiles<SinkProfile>, Invalid> {
        self.check(config, schema)?;
        OfferedProfiles::new(identity(), config, schema, vec![sink_profile()])
    }
    fn start_discovery(&self, request: DiscoveryRequest) -> Result<Box<dyn Discovery>, Invalid> {
        self.config.check(&request.config)?;
        authenticate(&request.config, Operation::Discover)?;
        Err(Invalid::Unsupported)
    }
    fn bind_source(&self, r: SourceBindRequest) -> Result<BoundSource, Invalid> {
        self.source_profiles(&r.config, &r.schema)?;
        let binding = SourceBinding::bind(
            identity(),
            r.config,
            r.schema,
            r.profile,
            &[source_profile()],
            &r.verified,
        )?;
        Ok(BoundSource {
            factory: Arc::new(SourceBuilder {
                model: self.model.clone(),
                binding: binding.clone(),
            }),
            binding,
        })
    }
    fn bind_sink(&self, r: SinkBindRequest) -> Result<BoundSink, Invalid> {
        self.sink_profiles(&r.config, &r.schema)?;
        let binding = SinkBinding::bind(
            identity(),
            r.config,
            r.schema,
            r.profile,
            &[sink_profile()],
            &r.verified,
        )?;
        Ok(BoundSink {
            factory: Arc::new(SinkBuilder {
                model: self.model.clone(),
                binding: binding.clone(),
            }),
            binding,
        })
    }
}
struct SourceBuilder {
    model: Snapshot,
    binding: SourceBinding,
}
impl SourceFactory for SourceBuilder {
    fn create(&self, init: SourceInit) -> Result<Box<dyn SourceReader>, Invalid> {
        if init.binding != self.binding.fingerprint() {
            return Err(Invalid::Identity);
        }
        authenticate(self.binding.config(), Operation::CreateSource)?;
        for page in self.model.pages.iter() {
            page.rows.check_limits(init.limits)?;
        }
        let mut next = 0;
        let mut sequence = 0;
        let mut ended = false;
        let lease = match (init.restore, init.restoration) {
            (None, None) => None,
            (Some(state), Some(permit)) => {
                state.check_limits(RECOVERY)?;
                let id = state.identity();
                if id.job != init.owner.job
                    || id.generation != init.owner.generation
                    || id.component != init.component
                    || id.implementation != KIND
                    || id.codec != CodecId(703)
                    || id.version != 1
                    || id.binding != self.binding.recovery_fingerprint()
                {
                    return Err(Invalid::Identity);
                }
                let bytes = match state.payload() {
                    Payload::Inline(b) => b,
                    _ => return Err(Invalid::Unsupported),
                };
                if bytes.len() != 68 || &bytes[..3] != b"SP1" {
                    return Err(Invalid::Version);
                }
                if &bytes[3..35] != self.model.identity.bytes() {
                    return Err(Invalid::Identity);
                }
                let token: [u8; 16] = bytes[35..51].try_into().unwrap();
                next = if token == [0; 16] {
                    self.model.pages.len()
                } else {
                    self.model
                        .pages
                        .iter()
                        .position(|p| p.token == token)
                        .ok_or(Invalid::Identity)?
                };
                sequence = u128::from_le_bytes(bytes[51..67].try_into().unwrap());
                ended = match bytes[67] {
                    0 => false,
                    1 => true,
                    _ => return Err(Invalid::State),
                };
                if sequence != next as u128 + u128::from(ended)
                    || (ended && next != self.model.pages.len())
                {
                    return Err(Invalid::Identity);
                }
                Some(permit.consume(
                    init.owner,
                    init.component,
                    ActorRole::Source,
                    self.binding.recovery_fingerprint(),
                    state.digest(),
                )?)
            }
            _ => return Err(Invalid::State),
        };
        if let Some(lease) = &lease {
            lease.validate_current()?;
        }
        self.model
            .claim(init.owner, init.component, ActorRole::Source)?;
        Ok(Box::new(Reader {
            life: Life::new(self.model.clone(), init.owner, Operation::Acquire),
            binding: self.binding.recovery_fingerprint(),
            component: init.component,
            next,
            sequence,
            ended,
            final_released: false,
            captured: None,
            output: None,
            _lease: lease,
        }))
    }
}
/// A single completion slot and monotonic retirement frontier bound the lifecycle.
struct Life {
    model: Snapshot,
    owner: Owner,
    state: Lifecycle,
    notice: Option<Notice>,
    wake: Option<Waker>,
    retired: Option<OperationId>,
    completed: usize,
    live: bool,
    operation: Operation,
    failure: Option<AttemptFailure>,
}
impl Life {
    fn new(model: Snapshot, owner: Owner, operation: Operation) -> Self {
        Self {
            model,
            owner,
            state: Lifecycle::Restoring,
            notice: Some(Notice::Ready),
            wake: None,
            retired: None,
            completed: 0,
            live: true,
            operation,
            failure: None,
        }
    }
    fn admit(&self, op: OperationId) -> Result<(), Refusal> {
        if self.model.shared.lock().unwrap().owner != Some(self.owner) {
            return Err(Refusal::Invalid(Invalid::Identity));
        }
        if self.failure.is_some()
            || matches!(
                self.state,
                Lifecycle::Closing | Lifecycle::Closed | Lifecycle::Poisoned
            )
        {
            return Err(Refusal::Closed);
        }
        if self.notice.is_some() {
            return Err(Refusal::NotReady);
        }
        if self.retired.is_some_and(|old| op <= old) {
            return Err(Refusal::DuplicateOperation);
        }
        Ok(())
    }
    fn notify(&mut self, op: OperationId, notice: Notice) {
        self.retired = Some(op);
        self.completed += 1;
        self.notice = Some(notice);
        if let Some(w) = self.wake.take() {
            w.wake();
        }
    }
    fn close(&mut self) {
        if self.state != Lifecycle::Closed {
            self.state = Lifecycle::Closing;
        }
        if matches!(self.notice, Some(Notice::Ready)) {
            self.notice = None;
        }
        if let Some(w) = self.wake.take() {
            w.wake();
        }
    }
    fn poison(&mut self, failure: AttemptFailure) {
        if self.failure.is_none() {
            self.failure = Some(failure);
        }
        if !matches!(self.state, Lifecycle::Closing | Lifecycle::Closed) {
            self.state = Lifecycle::Poisoned;
        }
        if let Some(w) = self.wake.take() {
            w.wake();
        }
    }
    fn release(&mut self) {
        if self.live {
            self.model.shared.lock().unwrap().live -= 1;
            self.live = false;
        }
    }
    fn poll_notice(&mut self, cx: &Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        if self.model.shared.lock().unwrap().owner != Some(self.owner) {
            self.poison(AttemptFailure::StaleFence.with_diagnostic(diagnostic(
                self.operation,
                FailureCause::IncompatibleState,
                "snapshot owner changed; restart from the selected checkpoint",
            )));
            if matches!(self.notice, Some(Notice::Ready)) {
                self.notice = None;
            }
        }
        if let Some(n) = self.notice.take() {
            if matches!(n, Notice::Ready) && self.state == Lifecycle::Restoring {
                self.state = Lifecycle::Ready;
            }
            return Poll::Ready(Ok(n));
        }
        if let Some(failure) = &self.failure {
            return Poll::Ready(Err(failure.clone()));
        }
        if self.state == Lifecycle::Closed {
            return Poll::Ready(Err(AttemptFailure::Closed));
        }
        self.wake = Some(cx.waker().clone());
        Poll::Pending
    }
    fn poll_closed(&mut self) -> Poll<Result<CloseReport, AttemptFailure>> {
        if !matches!(self.state, Lifecycle::Closing | Lifecycle::Closed) {
            return Poll::Ready(Err(AttemptFailure::Invalid(Invalid::State)));
        }
        // All work is synchronous: accepted completion DTOs own no live row or
        // native leases. Close may release the actor, but must keep the bounded
        // completion slot available through poll_notice after Closed. A latched
        // failure is likewise independent of cleanup and remains reportable.
        self.release();
        self.state = Lifecycle::Closed;
        Poll::Ready(Ok(CloseReport {
            completed_operations: self.completed,
            outstanding_resources: 0,
        }))
    }
}
impl Drop for Life {
    fn drop(&mut self) {
        self.release();
    }
}
struct Reader {
    life: Life,
    binding: Fingerprint,
    component: ComponentId,
    next: usize,
    sequence: u128,
    ended: bool,
    final_released: bool,
    captured: Option<SourceRecovery>,
    output: Option<Waker>,
    _lease: Option<RestoreLease>,
}
impl Reader {
    fn wake_output(&mut self) {
        if let Some(w) = self.output.take() {
            w.wake();
        }
    }
    fn capture(&self, checkpoint: CheckpointId) -> Result<SourceRecovery, Invalid> {
        let mut bytes = b"SP1".to_vec();
        bytes.extend_from_slice(self.life.model.identity.bytes());
        bytes.extend_from_slice(
            &self
                .life
                .model
                .pages
                .get(self.next)
                .map_or([0; 16], |p| p.token),
        );
        bytes.extend_from_slice(&self.sequence.to_le_bytes());
        bytes.push(u8::from(self.ended));
        SourceRecovery::new(
            RecoveryIdentity {
                job: self.life.owner.job,
                generation: self.life.owner.generation,
                checkpoint,
                component: self.component,
                implementation: KIND,
                captured_by: self.life.owner.attempt,
                preparation: None,
                binding: self.binding,
                codec: CodecId(703),
                version: 1,
            },
            Payload::Inline(bytes),
            RECOVERY,
        )
    }
}
impl Participant for Reader {
    fn status(&self) -> Lifecycle {
        self.life.state
    }
    fn request_cancel(&mut self, _: CancelReason) {
        self.life.close();
        self.wake_output();
    }
    fn poll_notice(&mut self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        let restoring = self.life.state == Lifecycle::Restoring;
        let notice = self.life.poll_notice(cx);
        if restoring
            && matches!(notice, Poll::Ready(Ok(Notice::Ready)))
            && self.life.state == Lifecycle::Ready
        {
            if self.ended {
                self.life.state = Lifecycle::Ended;
            }
            self.wake_output();
        }
        if matches!(notice, Poll::Ready(Err(_))) {
            self.wake_output();
        }
        notice
    }
    fn poll_closed(&mut self, _: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        self.life.poll_closed()
    }
}
impl SourceReader for Reader {
    fn submit_control(&mut self, command: SourceCommand) -> Submit<SourceCommand> {
        let op = match &command {
            SourceCommand::Pause(o) | SourceCommand::Resume(o) | SourceCommand::Finish(o) => *o,
            SourceCommand::Capture(r) => r.operation,
            SourceCommand::Release { operation, .. } => *operation,
        };
        if let Err(reason) = self.life.admit(op) {
            return Submit::Refused {
                input: command,
                reason,
            };
        }
        let valid = match &command {
            SourceCommand::Pause(_) => self.life.state == Lifecycle::Ready,
            SourceCommand::Resume(_) => self.life.state == Lifecycle::Paused,
            SourceCommand::Capture(_) => matches!(
                self.life.state,
                Lifecycle::Ready | Lifecycle::Paused | Lifecycle::Ended
            ),
            SourceCommand::Finish(_) => {
                self.ended && self.final_released && self.captured.is_none()
            }
            SourceCommand::Release { release, .. } => {
                self.captured.as_ref().is_some_and(|s| match release {
                    CaptureRelease::Published { checkpoint, proof } => {
                        *checkpoint == s.identity().checkpoint
                            && proof
                                .validate_capture(
                                    self.life.owner,
                                    *checkpoint,
                                    self.component,
                                    s.digest(),
                                )
                                .is_ok()
                    }
                    CaptureRelease::Failed { checkpoint } => *checkpoint == s.identity().checkpoint,
                })
            }
        };
        if !valid {
            return Submit::Refused {
                input: command,
                reason: Refusal::NotReady,
            };
        }
        let notice = match &command {
            SourceCommand::Pause(_) => {
                self.life.state = Lifecycle::Paused;
                Notice::Controlled(op)
            }
            SourceCommand::Resume(_) => {
                self.life.state = Lifecycle::Ready;
                self.wake_output();
                Notice::Controlled(op)
            }
            SourceCommand::Capture(r) => {
                let state = match self.capture(r.checkpoint) {
                    Ok(s) => s,
                    Err(e) => {
                        return Submit::Refused {
                            input: command,
                            reason: Refusal::Invalid(e),
                        };
                    }
                };
                self.captured = Some(state.clone());
                self.life.state = Lifecycle::Capturing;
                Notice::SourceCaptured {
                    operation: op,
                    capture: SourceCaptured {
                        state,
                        barrier: Barrier {
                            checkpoint: r.checkpoint,
                            through: DeliverySeq(self.sequence),
                        },
                    },
                }
            }
            SourceCommand::Release { release, .. } => {
                self.captured = None;
                match release {
                    CaptureRelease::Failed { .. } => {
                        self.life.poison(AttemptFailure::PossibleEffects)
                    }
                    _ if self.ended => {
                        self.final_released = true;
                        self.life.state = Lifecycle::Ended;
                    }
                    _ => self.life.state = Lifecycle::Ready,
                }
                self.wake_output();
                Notice::Controlled(op)
            }
            SourceCommand::Finish(_) => {
                self.life.close();
                self.wake_output();
                Notice::Controlled(op)
            }
        };
        self.life.notify(op, notice);
        Submit::Accepted(op)
    }
    fn poll_output(
        &mut self,
        cx: &mut Context<'_>,
        credit: &mut RowCredit,
    ) -> Poll<Result<SourceOutput, Refusal>> {
        self.output = Some(cx.waker().clone());
        if self.life.model.shared.lock().unwrap().owner != Some(self.life.owner) {
            return Poll::Ready(Err(Refusal::Invalid(Invalid::Identity)));
        }
        if matches!(
            self.life.state,
            Lifecycle::Closing | Lifecycle::Closed | Lifecycle::Poisoned
        ) {
            return Poll::Ready(Err(Refusal::Closed));
        }
        if self.life.state != Lifecycle::Ready {
            return Poll::Pending;
        }
        if let Some(page) = self.life.model.pages.get(self.next) {
            if page.rows.rows() > credit.capacity() {
                return Poll::Ready(Err(Refusal::Oversized {
                    required_rows: page.rows.rows(),
                }));
            }
            credit.register(cx);
            if page.rows.rows() > credit.available() {
                return Poll::Pending;
            }
            let rows = credit.lease(page.rows.clone()).unwrap();
            self.next += 1;
            self.sequence += 1;
            Poll::Ready(Ok(SourceOutput::Data {
                sequence: DeliverySeq(self.sequence),
                changes: rows,
            }))
        } else {
            self.ended = true;
            self.sequence += 1;
            self.life.state = Lifecycle::Ended;
            Poll::Ready(Ok(SourceOutput::End {
                sequence: DeliverySeq(self.sequence),
            }))
        }
    }
}
struct SinkBuilder {
    model: Snapshot,
    binding: SinkBinding,
}
impl SinkFactory for SinkBuilder {
    fn create_writer(&self, init: WriterInit) -> Result<Box<dyn SinkWriter>, Invalid> {
        if init.binding != self.binding.fingerprint() {
            return Err(Invalid::Identity);
        }
        authenticate(self.binding.config(), Operation::CreateWriter)?;
        if init.restore.is_some()
            || init.restoration.is_some()
            || !init.pending.is_empty()
            || init.resolved.is_some()
        {
            return Err(Invalid::Unsupported);
        }
        self.model
            .claim(init.owner, init.component, ActorRole::Writer)?;
        Ok(Box::new(Writer {
            life: Life::new(self.model.clone(), init.owner, Operation::Write),
            schema: self.binding.schema().clone(),
            limits: init.limits,
            sequence: DeliverySeq(0),
        }))
    }
    fn create_committer(&self, init: CommitterInit) -> Result<Box<dyn Committer>, Invalid> {
        if init.binding != self.binding.fingerprint() {
            return Err(Invalid::Identity);
        }
        Err(Invalid::Unsupported)
    }
}
struct Writer {
    life: Life,
    schema: Arc<BoundSchema>,
    limits: Limits,
    sequence: DeliverySeq,
}
impl Participant for Writer {
    fn status(&self) -> Lifecycle {
        self.life.state
    }
    fn request_cancel(&mut self, _: CancelReason) {
        self.life.close();
    }
    fn poll_notice(&mut self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        self.life.poll_notice(cx)
    }
    fn poll_closed(&mut self, _: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        self.life.poll_closed()
    }
}
impl SinkWriter for Writer {
    fn submit_write(&mut self, input: WriteInput) -> Submit<WriteInput> {
        let check = self.life.admit(input.operation).and_then(|()| {
            if self.life.state != Lifecycle::Ready {
                return Err(Refusal::NotReady);
            }
            if input.sequence <= self.sequence {
                return Err(Refusal::Invalid(Invalid::Change));
            }
            if input.changes.batch().schema().fingerprint() != self.schema.fingerprint() {
                return Err(Refusal::Invalid(Invalid::Schema));
            }
            input
                .changes
                .batch()
                .check_limits(self.limits)
                .map_err(Refusal::Invalid)?;
            input
                .changes
                .batch()
                .check_limits(PAGE_LIMITS)
                .map_err(Refusal::Invalid)?;
            ChangeMode::Append
                .validate_batch(input.changes.batch())
                .map_err(Refusal::Invalid)
        });
        if let Err(reason) = check {
            return Submit::Refused { input, reason };
        }
        let hook = self.life.model.before_write.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        let mut s = self.life.model.shared.lock().unwrap();
        // Linearize fence validation with the effect, not with the earlier
        // read-only admission check. Refusal consumes neither input nor ticket.
        if s.owner != Some(self.life.owner) {
            return Submit::Refused {
                input,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        if s.visible.len() >= 16 {
            return Submit::Refused {
                input,
                reason: Refusal::Invalid(Invalid::Bounds),
            };
        }
        s.visible.push(input.changes.batch().clone());
        drop(s);
        self.sequence = input.sequence;
        self.life
            .notify(input.operation, Notice::Written(input.operation));
        Submit::Accepted(input.operation)
    }
    fn submit_control(&mut self, command: WriterCommand) -> Submit<WriterCommand> {
        let WriterCommand::Finish(op) = command else {
            return Submit::Refused {
                input: command,
                reason: Refusal::Unsupported,
            };
        };
        if let Err(reason) = self.life.admit(op) {
            return Submit::Refused {
                input: command,
                reason,
            };
        }
        if self.life.state != Lifecycle::Ready {
            return Submit::Refused {
                input: command,
                reason: Refusal::NotReady,
            };
        }
        self.life.close();
        self.life.notify(op, Notice::Controlled(op));
        Submit::Accepted(op)
    }
}
