//! Independently implemented bounded file-like model. All external state is simulated.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

const KIND: ComponentType = ComponentType(11);
// External preparation inventory, including terminal retry evidence. No entry
// is evicted: this model has no protocol proving that future retries are over.
const PREPARATION_CAPACITY: usize = 32;
#[derive(Default)]
struct Disk {
    object: u64,
    frames: Vec<Vec<u8>>,
    readable: bool,
    progress: Option<Progress>,
    bytes: Vec<u8>,
    marker: BTreeSet<PreparationId>,
    abandoned: BTreeSet<PreparationId>,
    owner: Option<Owner>,
    write: Option<WriteInput>,
    write_owner: Option<ActorId>,
    write_lease: Option<Arc<()>>,
    written: Mailbox<bool>,
    write_signal: Arc<Signal>,
    resolve_signal: Arc<Signal>,
    failed_owner: Option<Owner>,
    write_cursor: usize,
    target_component: Option<ComponentId>,
    resolve: Option<ResolutionRequest>,
    resolve_actor: Option<ActorId>,
    resolve_lease: Option<Arc<()>>,
    resolved: Mailbox<(CommitKey, CommitResolution)>,
    claims: ActorClaims,
    prepared: BTreeMap<PreparationId, usize>,
    tokens: BTreeMap<PreparationId, Fingerprint>,
    signal: Arc<Signal>,
}
#[derive(Clone)]
pub struct FileModel(Arc<Mutex<Disk>>);
impl FileModel {
    /// Composition supplies transport input; generic drivers never inspect Disk.
    pub fn with_input(frames: Vec<Vec<u8>>) -> Self {
        let model = Self::new();
        model.0.lock().unwrap().frames = frames;
        model
    }
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Disk {
            object: 71,
            frames: vec![b"1".to_vec(), b"2\n3\n".to_vec()],
            ..Default::default()
        })))
    }
    fn definition_value(&self) -> Definition {
        Definition {
            descriptor: DefinitionDescriptor {
                identity: KIND,
                name: "file-model".into(),
                aliases: vec!["bounded".into()],
                version: 1,
            },
            config: model_config_schema(KIND),
            disk: self.0.clone(),
        }
    }
    fn bound_source(&self) -> BoundSource {
        let p = source_profile(Boundedness::Bounded);
        self.definition_value()
            .bind_source(SourceBindRequest {
                config: default_config(&self.definition_value()),
                schema: schema(),
                verified: p.prerequisites.clone(),
                profile: p,
            })
            .unwrap()
    }
    fn bound_sink(&self) -> BoundSink {
        self.definition_value()
            .bind_sink(SinkBindRequest {
                config: default_config(&self.definition_value()),
                schema: schema(),
                profile: sink_profile(Commitment::RecoverableMarker),
                verified: vec![],
            })
            .unwrap()
    }
}
struct Definition {
    descriptor: DefinitionDescriptor,
    config: ConfigSchema,
    disk: Arc<Mutex<Disk>>,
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
        bound: &Arc<BoundSchema>,
    ) -> Result<OfferedProfiles<SourceProfile>, Invalid> {
        self.config.check(config)?;
        if bound.fingerprint() != schema().fingerprint() {
            return Err(Invalid::Unsupported);
        }
        OfferedProfiles::new(
            bind_identity(KIND),
            config,
            bound,
            vec![source_profile(Boundedness::Bounded)],
        )
    }
    fn sink_profiles(
        &self,
        config: &ValidatedConfig,
        bound: &Arc<BoundSchema>,
    ) -> Result<OfferedProfiles<SinkProfile>, Invalid> {
        self.config.check(config)?;
        if bound.fingerprint() != schema().fingerprint() {
            return Err(Invalid::Unsupported);
        }
        OfferedProfiles::new(
            bind_identity(KIND),
            config,
            bound,
            vec![sink_profile(Commitment::RecoverableMarker)],
        )
    }
    fn start_discovery(&self, request: DiscoveryRequest) -> Result<Box<dyn Discovery>, Invalid> {
        self.config.check(&request.config)?;
        setup_auth(&request.config, KIND, Operation::Discover)?;
        if request.max_fields < 1 || request.max_bytes < 64 {
            return Err(Invalid::Bounds);
        }
        Ok(Box::new(ModelDiscovery {
            schema: schema(),
            cancelled: false,
            signal: Arc::new(Signal::default()),
            polled: false,
        }))
    }
    fn bind_source(&self, request: SourceBindRequest) -> Result<BoundSource, Invalid> {
        let offered = self.source_profiles(&request.config, &request.schema)?;
        let offered: Vec<_> = offered
            .entries()
            .iter()
            .map(|p| p.profile().clone())
            .collect();
        let binding = SourceBinding::bind(
            bind_identity(KIND),
            request.config,
            request.schema,
            request.profile,
            &offered,
            &request.verified,
        )?;
        let factory = Arc::new(Factory {
            disk: self.disk.clone(),
            config: binding.config().clone(),
            exact: binding.fingerprint(),
            binding: binding.recovery_fingerprint(),
        });
        Ok(BoundSource { binding, factory })
    }
    fn bind_sink(&self, request: SinkBindRequest) -> Result<BoundSink, Invalid> {
        let offered = self.sink_profiles(&request.config, &request.schema)?;
        let offered: Vec<_> = offered
            .entries()
            .iter()
            .map(|p| p.profile().clone())
            .collect();
        let binding = SinkBinding::bind(
            bind_identity(KIND),
            request.config,
            request.schema,
            request.profile,
            &offered,
            &request.verified,
        )?;
        let factory = Arc::new(Factory {
            disk: self.disk.clone(),
            config: binding.config().clone(),
            exact: binding.fingerprint(),
            binding: binding.recovery_fingerprint(),
        });
        Ok(BoundSink { binding, factory })
    }
}
struct Factory {
    disk: Arc<Mutex<Disk>>,
    config: ValidatedConfig,
    exact: Fingerprint,
    binding: Fingerprint,
}
impl SourceFactory for Factory {
    fn create(&self, init: SourceInit) -> Result<Box<dyn SourceReader>, Invalid> {
        if init.binding != self.exact {
            return Err(Invalid::Identity);
        }
        setup_auth(&self.config, KIND, Operation::CreateSource)?;
        if let Some(state) = &init.restore {
            inline(state)?;
        }
        let restoration = match (&init.restore, init.restoration) {
            (Some(state), Some(permit)) => Some(permit.consume(
                init.owner,
                init.component,
                ActorRole::Source,
                self.binding,
                state.digest(),
            )?),
            (None, None) => None,
            _ => return Err(Invalid::State),
        };
        self.disk
            .lock()
            .unwrap()
            .claims
            .check(init.owner, ActorRole::Source)?;
        let mut source = Reader {
            disk: self.disk.clone(),
            owner: init.owner,
            component: init.component,
            binding: self.binding,
            life: Life::new(),
            output: Arc::new(Signal::default()),
            cursor: 0,
            decoder: text::Lines::new(),
            sequence: 0,
            ordinal: 1,
            captured: None,
            ended: false,
            released_final: false,
            limits: init.limits,
        };
        if let Some(state) = init.restore {
            check_state(&state, init.owner, init.component, self.binding)?;
            let b = inline(&state)?;
            if b.len() < 60 || &b[..3] != b"FL1" {
                return Err(Invalid::Version);
            }
            let object = u64::from_le_bytes(b[3..11].try_into().unwrap());
            source.cursor = usize::try_from(u64::from_le_bytes(b[11..19].try_into().unwrap()))
                .map_err(|_| Invalid::Bounds)?;
            source.sequence = u128::from_le_bytes(b[19..35].try_into().unwrap());
            source.ordinal = u128::from_le_bytes(b[35..51].try_into().unwrap());
            let partial_len = usize::from(b[51]);
            if b.len() != 60usize.checked_add(partial_len).ok_or(Invalid::Bounds)?
                || b[52..60] != [0; 8]
            {
                return Err(Invalid::Bounds);
            }
            source.decoder = text::Lines::restore(&b[60..])?;
            let disk = self.disk.lock().unwrap();
            if object != disk.object || source.cursor > disk.frames.len() {
                return Err(Invalid::Identity);
            }
            if text::captured_tail(
                disk.frames[..source.cursor].iter().map(Vec::as_slice),
                init.limits.elements,
            )? != source.decoder.partial
            {
                return Err(Invalid::Identity);
            }
        }
        if let Some(lease) = restoration {
            lease.validate_current()?;
        }
        self.disk.lock().unwrap().claims.claim(ActorId {
            owner: init.owner,
            component: init.component,
            role: ActorRole::Source,
            instance: source.life.instance,
        })?;
        Ok(Box::new(source))
    }
}
fn check_state<K: RecoveryKind>(
    state: &Recovery<K>,
    current: Owner,
    component: ComponentId,
    fp: Fingerprint,
) -> Result<(), Invalid> {
    let i = state.identity();
    if i.job != current.job
        || i.generation != current.generation
        || i.component != component
        || i.implementation != KIND
        || i.binding != fp
        || i.codec != CodecId(1)
        || i.version != 1
    {
        return Err(Invalid::Identity);
    }
    Recovery::<K>::decode(&state.encode(), i, RECOVERY)?;
    Ok(())
}
struct Reader {
    disk: Arc<Mutex<Disk>>,
    owner: Owner,
    component: ComponentId,
    binding: Fingerprint,
    life: Life,
    output: Arc<Signal>,
    cursor: usize,
    decoder: text::Lines,
    sequence: u128,
    ordinal: u128,
    captured: Option<SourceRecovery>,
    ended: bool,
    released_final: bool,
    limits: Limits,
}
impl Participant for Reader {
    fn status(&self) -> Lifecycle {
        self.life.state
    }
    fn request_cancel(&mut self, _: CancelReason) {
        if self.life.state != Lifecycle::Closed {
            self.life.request_close();
            self.output.wake();
        }
    }
    fn poll_notice(&mut self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        self.life.poll(cx)
    }
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        self.life.close(false, cx)
    }
}
impl SourceReader for Reader {
    fn submit_control(&mut self, command: SourceCommand) -> Submit<SourceCommand> {
        let op = match &command {
            SourceCommand::Pause(o) | SourceCommand::Resume(o) | SourceCommand::Finish(o) => *o,
            SourceCommand::Capture(r) => r.operation,
            SourceCommand::Release { operation, .. } => *operation,
        };
        let valid = match &command {
            SourceCommand::Pause(_) => self.life.state == Lifecycle::Ready,
            SourceCommand::Resume(_) => {
                self.life.state == Lifecycle::Paused && self.captured.is_none()
            }
            SourceCommand::Capture(_) => {
                matches!(
                    self.life.state,
                    Lifecycle::Ready | Lifecycle::Paused | Lifecycle::Ended
                ) && self.captured.is_none()
            }
            SourceCommand::Release { release, .. } => match (self.captured.as_ref(), release) {
                (Some(s), CaptureRelease::Published { checkpoint, proof }) => {
                    proof
                        .validate_capture(self.owner, *checkpoint, self.component, s.digest())
                        .is_ok()
                        && s.identity().checkpoint == *checkpoint
                }
                (Some(s), CaptureRelease::Failed { checkpoint }) => {
                    s.identity().checkpoint == *checkpoint
                }
                _ => false,
            },
            SourceCommand::Finish(_) => {
                self.ended && self.released_final && self.captured.is_none()
            }
        };
        if !valid {
            return Submit::Refused {
                input: command,
                reason: Refusal::NotReady,
            };
        }
        if let Err(reason) = self.life.accept(op) {
            return Submit::Refused {
                input: command,
                reason,
            };
        }
        match &command {
            SourceCommand::Pause(_) => self.life.state = Lifecycle::Paused,
            SourceCommand::Resume(_) => {
                self.life.state = Lifecycle::Ready;
                self.output.wake();
            }
            SourceCommand::Capture(request) => {
                let mut bytes = b"FL1".to_vec();
                bytes.extend_from_slice(&self.disk.lock().unwrap().object.to_le_bytes());
                bytes.extend_from_slice(&(self.cursor as u64).to_le_bytes());
                bytes.extend_from_slice(&self.sequence.to_le_bytes());
                bytes.extend_from_slice(&self.ordinal.to_le_bytes());
                bytes.push(self.decoder.partial.len() as u8);
                bytes.extend_from_slice(&[0; 8]);
                bytes.extend_from_slice(&self.decoder.partial);
                let mut id = identity(self.owner, request.checkpoint, self.component, KIND, None);
                id.binding = self.binding;
                let state = SourceRecovery::new(id, Payload::Inline(bytes), RECOVERY).unwrap();
                self.captured = Some(state.clone());
                self.life.state = Lifecycle::Capturing;
                self.life.notify(Notice::SourceCaptured {
                    operation: op,
                    capture: SourceCaptured {
                        barrier: Barrier {
                            checkpoint: request.checkpoint,
                            through: DeliverySeq(self.sequence),
                        },
                        state,
                    },
                });
                return Submit::Accepted(op);
            }
            SourceCommand::Release { release, .. } => {
                self.captured = None;
                self.life.state = if matches!(release, CaptureRelease::Failed { .. }) {
                    Lifecycle::Poisoned
                } else if self.ended {
                    self.released_final = true;
                    Lifecycle::Ended
                } else {
                    Lifecycle::Ready
                };
                self.output.wake();
            }
            SourceCommand::Finish(_) => {
                self.life.state = Lifecycle::Closing;
                self.output.wake();
            }
        }
        self.life.notify(Notice::Controlled(op));
        Submit::Accepted(op)
    }
    fn poll_output(
        &mut self,
        cx: &mut Context<'_>,
        credit: &mut RowCredit,
    ) -> Poll<Result<SourceOutput, Refusal>> {
        if matches!(
            self.life.state,
            Lifecycle::Closed | Lifecycle::Closing | Lifecycle::Poisoned
        ) {
            return Poll::Ready(Err(Refusal::Closed));
        }
        let mut disk = self.disk.lock().unwrap();
        self.output.register(cx);
        disk.signal.register(cx);
        if self.life.state != Lifecycle::Ready {
            return Poll::Pending;
        }
        if let Some(progress) = disk.progress.take() {
            self.sequence += 1;
            return Poll::Ready(Ok(SourceOutput::Progress {
                sequence: DeliverySeq(self.sequence),
                progress,
            }));
        }
        if self.cursor == disk.frames.len() {
            self.ended = true;
            self.life.state = Lifecycle::Ended;
            self.sequence += 1;
            return Poll::Ready(Ok(SourceOutput::End {
                sequence: DeliverySeq(self.sequence),
            }));
        }
        if !disk.readable {
            return Poll::Pending;
        }
        let mut decoder = text::Lines::restore(&self.decoder.partial).unwrap();
        if disk.frames[self.cursor].len() > self.limits.bytes {
            return Poll::Ready(Err(Refusal::Invalid(Invalid::Bounds)));
        }
        let rows = match text::decoded(&mut decoder, &disk.frames[self.cursor]) {
            Ok(rows) => rows,
            Err(error) => {
                self.life.poison_with(AttemptFailure::Invalid(
                    error.with_diagnostic(
                        Diagnostic::new(
                            KIND,
                            Operation::Decode,
                            FailureCause::InvalidInput,
                            "invalid integer record; input position was not advanced",
                        )
                        .unwrap(),
                    ),
                ));
                return Poll::Pending;
            }
        };
        if !rows.is_empty() {
            if rows.len() > credit.capacity() {
                return Poll::Ready(Err(Refusal::Oversized {
                    required_rows: rows.len(),
                }));
            }
            credit.register(cx);
            if rows.len() > credit.available() {
                return Poll::Pending;
            }
            let data = batch(&rows, self.ordinal);
            if data.check_limits(self.limits).is_err() {
                return Poll::Ready(Err(Refusal::Invalid(Invalid::Bounds)));
            }
            self.ordinal += rows.len() as u128;
            self.cursor += 1;
            self.decoder = decoder;
            disk.readable = false;
            self.sequence += 1;
            return Poll::Ready(Ok(SourceOutput::Data {
                sequence: DeliverySeq(self.sequence),
                changes: credit.lease(data).unwrap(),
            }));
        }
        self.cursor += 1;
        self.decoder = decoder;
        disk.readable = false;
        Poll::Pending
    }
}

impl SinkFactory for Factory {
    fn create_writer(&self, init: WriterInit) -> Result<Box<dyn SinkWriter>, Invalid> {
        setup_auth(&self.config, KIND, Operation::CreateWriter)?;
        if init.restore.is_none() && init.restoration.is_some() {
            return Err(Invalid::State);
        }
        if let Some(state) = &init.restore {
            inline(state)?;
        }
        self.disk
            .lock()
            .unwrap()
            .claims
            .check(init.owner, ActorRole::Writer)?;
        let invalid_owner = {
            let d = self.disk.lock().unwrap();
            d.owner != Some(init.owner)
                || d.failed_owner == Some(init.owner)
                || d.target_component.is_some_and(|c| c != init.component)
        };
        if invalid_owner {
            return Err(Invalid::Identity);
        }
        if init.binding != self.exact {
            return Err(Invalid::Identity);
        }
        let life = Life::new();
        let actor = ActorId {
            owner: init.owner,
            component: init.component,
            role: ActorRole::Writer,
            instance: life.instance,
        };
        let mut writer = Writer {
            actor,
            disk: self.disk.clone(),
            owner: init.owner,
            component: init.component,
            binding: self.binding,
            life,
            through: DeliverySeq(0),
            prepared: None,
            encoder_tail: vec![],
            released: false,
            limits: init.limits,
            restored_pending: false,
            restoration: None,
        };
        if let Some(state) = init.restore {
            check_state(&state, init.owner, init.component, self.binding)?;
            writer.restoration = Some(init.restoration.ok_or(Invalid::State)?.consume(
                init.owner,
                init.component,
                ActorRole::Writer,
                self.binding,
                state.digest(),
            )?);
            let b = inline(&state)?;
            if b.len() < 58 || b[0] != 1 {
                return Err(Invalid::Version);
            }
            if state.required_commits().len() != 1
                || state.identity().captured_by == init.owner.attempt
            {
                return Err(Invalid::Identity);
            }
            let length = usize::try_from(u64::from_le_bytes(b[1..9].try_into().unwrap()))
                .map_err(|_| Invalid::Bounds)?;
            writer.through = DeliverySeq(u128::from_le_bytes(b[9..25].try_into().unwrap()));
            if usize::from(b[25]).checked_add(58) != Some(b.len()) {
                return Err(Invalid::Bounds);
            }
            writer.encoder_tail = b[58..].to_vec();
            if writer.encoder_tail.len() > 16 {
                return Err(Invalid::Bounds);
            }
            let mut disk = self.disk.lock().unwrap();
            if length > disk.bytes.len()
                || Fingerprint::of(&disk.bytes[..length]).bytes() != &b[26..58]
                || disk.owner != Some(init.owner)
            {
                return Err(Invalid::Identity);
            }
            if init.pending.is_empty() {
                init.resolved.as_ref().ok_or(Invalid::State)?.validate(
                    init.owner,
                    state.identity().checkpoint,
                    init.component,
                    state.digest(),
                )?;
                writer.released = true;
                // Only selected, resolved durable state plus current ownership
                // permits reclaiming an unpublished nontransactional tail.
                disk.claims.claim(actor)?;
                writer
                    .restoration
                    .as_ref()
                    .ok_or(Invalid::State)?
                    .validate_current()?;
                disk.bytes.truncate(length);
            } else {
                if init.pending.len() != 1 {
                    return Err(Invalid::Bounds);
                }
                for material in &init.pending {
                    check_state(material, init.owner, init.component, self.binding)?;
                    if material.identity().checkpoint != state.identity().checkpoint
                        || !disk.prepared.contains_key(&material.key().preparation)
                    {
                        return Err(Invalid::Identity);
                    }
                }
                if init
                    .pending
                    .iter()
                    .map(Committable::key)
                    .collect::<Vec<_>>()
                    != state.required_commits()
                {
                    return Err(Invalid::Identity);
                }
                writer.life.state = Lifecycle::Prepared;
                writer.life.notices.clear();
                writer.restored_pending = true;
                writer.prepared = Some(state);
            }
        }
        if !init.pending.is_empty() && writer.prepared.is_none() {
            return Err(Invalid::State);
        }
        {
            let mut d = self.disk.lock().unwrap();
            if d.owner != Some(init.owner)
                || d.target_component.is_some_and(|c| c != init.component)
            {
                return Err(Invalid::Identity);
            }
            d.target_component = Some(init.component);
            if !writer.released {
                d.claims.claim(actor)?;
            }
        }
        Ok(Box::new(writer))
    }
    fn create_committer(&self, init: CommitterInit) -> Result<Box<dyn Committer>, Invalid> {
        setup_auth(&self.config, KIND, Operation::CreateCommitter)?;
        self.disk
            .lock()
            .unwrap()
            .claims
            .check(init.owner, ActorRole::Committer)?;
        let life = Life::new();
        let actor = ActorId {
            owner: init.owner,
            component: init.component,
            role: ActorRole::Committer,
            instance: life.instance,
        };
        let invalid_owner = {
            let d = self.disk.lock().unwrap();
            d.owner != Some(init.owner)
                || d.failed_owner == Some(init.owner)
                || d.target_component.is_some_and(|c| c != init.component)
        };
        if invalid_owner {
            return Err(Invalid::Identity);
        }
        if init.binding != self.exact {
            return Err(Invalid::Identity);
        }
        {
            let mut d = self.disk.lock().unwrap();
            if d.owner != Some(init.owner)
                || d.target_component.is_some_and(|c| c != init.component)
            {
                return Err(Invalid::Identity);
            }
            d.target_component = Some(init.component);
            d.claims.claim(actor)?;
        }
        Ok(Box::new(Marker {
            actor,
            disk: self.disk.clone(),
            owner: init.owner,
            binding: self.binding,
            component: init.component,
            life,
        }))
    }
}
struct Writer {
    actor: ActorId,
    disk: Arc<Mutex<Disk>>,
    owner: Owner,
    component: ComponentId,
    binding: Fingerprint,
    life: Life,
    through: DeliverySeq,
    prepared: Option<WriterRecovery>,
    encoder_tail: Vec<u8>,
    released: bool,
    limits: Limits,
    restored_pending: bool,
    restoration: Option<RestoreLease>,
}
impl Participant for Writer {
    fn status(&self) -> Lifecycle {
        if matches!(self.life.state, Lifecycle::Closing | Lifecycle::Closed) {
            self.life.state
        } else if self.disk.lock().unwrap().failed_owner == Some(self.owner) {
            Lifecycle::Poisoned
        } else {
            self.life.state
        }
    }
    fn request_cancel(&mut self, _: CancelReason) {
        if self.life.state != Lifecycle::Closed {
            self.life.request_close();
        }
    }
    fn poll_notice(&mut self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        let mut d = self.disk.lock().unwrap();
        if let Some((op, success)) = d.written.take(self.actor) {
            assert!(self.life.owns(op));
            if success {
                self.life.completed += 1;
                self.life.notify(Notice::Written(op));
            } else {
                self.life.poison();
            }
        }
        self.life.signal.register(cx);
        drop(d);
        self.life.poll(cx)
    }
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        let mut d = self.disk.lock().unwrap();
        self.life.signal.register(cx);
        if d.written.take(self.actor).is_some() {
            self.life.completed += 1;
        }
        self.life.close(d.write_owner == Some(self.actor), cx)
    }
}
impl SinkWriter for Writer {
    fn submit_write(&mut self, input: WriteInput) -> Submit<WriteInput> {
        if self.life.state != Lifecycle::Ready {
            return Submit::Refused {
                input,
                reason: Refusal::NotReady,
            };
        }
        if let Err(error) = input.changes.batch().check_limits(self.limits) {
            return Submit::Refused {
                input,
                reason: Refusal::Invalid(error),
            };
        }
        if let Err(error) = text::validate_encoding(input.changes.batch()) {
            return Submit::Refused {
                input,
                reason: Refusal::Invalid(error),
            };
        }
        if input.changes.batch().schema().fingerprint() != schema().fingerprint()
            || input.sequence <= self.through
            || ChangeMode::Append
                .validate_batch(input.changes.batch())
                .is_err()
        {
            return Submit::Refused {
                input,
                reason: Refusal::Invalid(Invalid::Schema),
            };
        }
        let mut d = self.disk.lock().unwrap();
        if d.failed_owner == Some(self.owner) {
            self.life.state = Lifecycle::Poisoned;
            return Submit::Refused {
                input,
                reason: Refusal::NotReady,
            };
        }
        if d.write.is_some() || d.written.contains(self.actor) || !d.written.has_capacity() {
            return Submit::Busy(input);
        }
        if d.owner != Some(self.owner) {
            return Submit::Refused {
                input,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        if let Err(reason) = self.life.accept(input.operation) {
            return Submit::Refused { input, reason };
        }
        self.released = false;
        self.through = input.sequence;
        let op = input.operation;
        d.write_owner = Some(self.actor);
        d.write_lease = Some(self.life.lease.clone());
        d.write_cursor = 0;
        d.write_signal = self.life.signal.clone();
        d.write = Some(input);
        Submit::Accepted(op)
    }
    fn submit_control(&mut self, command: WriterCommand) -> Submit<WriterCommand> {
        if matches!(command, WriterCommand::Capture(_)) {
            return Submit::Refused {
                input: command,
                reason: Refusal::Unsupported,
            };
        }
        let op = match &command {
            WriterCommand::Capture(r) => r.operation,
            WriterCommand::Prepare { request, .. } => request.operation,
            WriterCommand::Release { operation, .. }
            | WriterCommand::FailCapture { operation, .. } => *operation,
            WriterCommand::Finish(o) => *o,
        };
        let mut d = self.disk.lock().unwrap();
        if d.owner != Some(self.owner) || d.failed_owner == Some(self.owner) {
            return Submit::Refused {
                input: command,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        if d.write.is_some() || d.written.contains(self.actor) {
            return Submit::Busy(command);
        }
        if let WriterCommand::Prepare { preparation, .. } = &command
            && d.prepared.contains_key(preparation)
        {
            return Submit::Refused {
                input: command,
                reason: Refusal::Invalid(Invalid::State),
            };
        }
        if matches!(&command, WriterCommand::Prepare { .. })
            && d.prepared.len() >= PREPARATION_CAPACITY
        {
            return Submit::Refused {
                input: command,
                reason: Refusal::Invalid(Invalid::Bounds),
            };
        }
        let valid = match &command {
            WriterCommand::Capture(_) | WriterCommand::Prepare { .. } => {
                self.life.state == Lifecycle::Ready
            }
            WriterCommand::Release {
                checkpoint,
                evidence,
                ..
            } => self.prepared.as_ref().is_some_and(|s| {
                s.identity().checkpoint == *checkpoint
                    && evidence
                        .validate(self.owner, *checkpoint, self.component, s.digest())
                        .is_ok()
                    && (!self.restored_pending
                        || self
                            .restoration
                            .as_ref()
                            .is_some_and(|lease| lease.validate_current().is_ok()))
            }),
            WriterCommand::FailCapture { checkpoint, .. } => self
                .prepared
                .as_ref()
                .is_some_and(|s| s.identity().checkpoint == *checkpoint),
            WriterCommand::Finish(_) => {
                self.life.state == Lifecycle::Ready
                    && (self.through == DeliverySeq(0) || self.released)
            }
        };
        if !valid {
            return Submit::Refused {
                input: command,
                reason: Refusal::NotReady,
            };
        }
        if let Err(reason) = self.life.accept(op) {
            return Submit::Refused {
                input: command,
                reason,
            };
        }
        match command {
            WriterCommand::Prepare {
                request,
                preparation,
            } => {
                let length = d.bytes.len();
                d.prepared.insert(preparation, length);
                let mut bytes = vec![1];
                bytes.extend_from_slice(&(length as u64).to_le_bytes());
                bytes.extend_from_slice(&self.through.0.to_le_bytes());
                bytes.push(self.encoder_tail.len() as u8);
                bytes.extend_from_slice(Fingerprint::of(&d.bytes[..length]).bytes());
                bytes.extend_from_slice(&self.encoder_tail);
                let mut id = identity(self.owner, request.checkpoint, self.component, KIND, None);
                id.binding = self.binding;
                let state_id = id.clone();
                id.preparation = Some(preparation);
                let material = Committable::new(
                    id,
                    Payload::Inline((length as u64).to_le_bytes().to_vec()),
                    RECOVERY,
                )
                .unwrap();
                d.tokens.insert(preparation, material.digest());
                let writer_state = WriterRecovery::prepared(
                    state_id,
                    Payload::Inline(bytes),
                    std::slice::from_ref(&material),
                    RECOVERY,
                )
                .unwrap();
                self.prepared = Some(writer_state.clone());
                self.life.state = Lifecycle::Prepared;
                self.life.notify(Notice::Prepared {
                    operation: op,
                    prepared: PreparedSink {
                        checkpoint: request.checkpoint,
                        through: self.through,
                        preparation,
                        writer_state,
                        committables: vec![material],
                    },
                });
            }
            WriterCommand::Capture(_) => {
                unreachable!("standalone capture rejected before admission")
            }
            WriterCommand::Release { .. } => {
                if self.restored_pending {
                    let state = self.prepared.as_ref().unwrap();
                    if self
                        .restoration
                        .as_ref()
                        .ok_or(Invalid::State)
                        .and_then(RestoreLease::validate_current)
                        .is_err()
                    {
                        self.life.poison();
                        return Submit::Accepted(op);
                    }
                    let b = inline(state).expect("validated inline writer recovery");
                    let length = usize::try_from(u64::from_le_bytes(b[1..9].try_into().unwrap()))
                        .expect("validated length");
                    if d.prepared.iter().any(|(id, size)| {
                        *size > length
                            && !state
                                .required_commits()
                                .iter()
                                .any(|k| k.preparation == *id)
                            && d.marker.contains(id)
                    }) {
                        self.life.state = Lifecycle::Poisoned;
                        return Submit::Accepted(op);
                    }
                    d.bytes.truncate(length);
                }
                self.prepared = None;
                self.released = true;
                self.life.state = Lifecycle::Ready;
                let notice = if self.restored_pending {
                    self.restored_pending = false;
                    self.life.retire(op);
                    Notice::Ready
                } else {
                    Notice::Controlled(op)
                };
                self.life.notify(notice);
            }
            WriterCommand::FailCapture { .. } => {
                self.life.state = Lifecycle::Poisoned;
            }
            WriterCommand::Finish(_) => {
                self.life.state = Lifecycle::Closing;
                self.life.notify(Notice::Controlled(op));
            }
        }
        Submit::Accepted(op)
    }
}
struct Marker {
    actor: ActorId,
    disk: Arc<Mutex<Disk>>,
    owner: Owner,
    binding: Fingerprint,
    component: ComponentId,
    life: Life,
}
impl Participant for Marker {
    fn status(&self) -> Lifecycle {
        if matches!(self.life.state, Lifecycle::Closing | Lifecycle::Closed) {
            self.life.state
        } else if self.disk.lock().unwrap().failed_owner == Some(self.owner) {
            Lifecycle::Poisoned
        } else {
            self.life.state
        }
    }
    fn request_cancel(&mut self, _: CancelReason) {
        if self.life.state != Lifecycle::Closed {
            self.life.request_close();
        }
    }
    fn poll_notice(&mut self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        let mut d = self.disk.lock().unwrap();
        self.life.signal.register(cx);
        if let Some((operation, (key, resolution))) = d.resolved.take(self.actor) {
            assert!(self.life.owns(operation));
            if resolution.class() == ResolutionClass::Fatal {
                self.life.poison();
            } else if resolution.class() == ResolutionClass::InDoubt {
                self.life.state = Lifecycle::Prepared;
            }
            self.life.notify(Notice::Resolved {
                operation,
                key,
                resolution,
            });
        }
        drop(d);
        self.life.poll(cx)
    }
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        let mut d = self.disk.lock().unwrap();
        self.life.signal.register(cx);
        d.resolved.take(self.actor);
        self.life.close(d.resolve_actor == Some(self.actor), cx)
    }
}
impl Committer for Marker {
    fn submit_resolution(&mut self, request: ResolutionRequest) -> Submit<ResolutionRequest> {
        if self.life.state != Lifecycle::Ready {
            return Submit::Refused {
                input: request,
                reason: Refusal::NotReady,
            };
        }
        let valid = match &request.resolution {
            Resolution::Commit {
                material,
                authorization,
            } => check_state(material, self.owner, self.component, self.binding)
                .and_then(|_| authorization.validate(material, self.owner)),
            Resolution::Abandon {
                material,
                authorization,
            } => check_state(material, self.owner, self.component, self.binding)
                .and_then(|_| authorization.validate(material, self.owner)),
        };
        if valid.is_err() {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        let mut d = self.disk.lock().unwrap();
        if d.owner != Some(self.owner) {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        if d.failed_owner == Some(self.owner) {
            return Submit::Refused {
                input: request,
                reason: Refusal::NotReady,
            };
        }
        let material = match &request.resolution {
            Resolution::Commit { material, .. } | Resolution::Abandon { material, .. } => material,
        };
        let parsed = inline(material).and_then(|bytes| {
            if bytes.len() != 8 {
                return Err(Invalid::State);
            }
            let length = usize::try_from(u64::from_le_bytes(
                bytes.try_into().map_err(|_| Invalid::State)?,
            ))
            .map_err(|_| Invalid::Bounds)?;
            let key = material.key();
            if d.prepared.get(&key.preparation) != Some(&length)
                || d.tokens.get(&key.preparation) != Some(&material.digest())
            {
                return Err(Invalid::Identity);
            }
            Ok(())
        });
        if let Err(error) = parsed {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(error),
            };
        }
        if d.resolve.is_some() || d.resolved.contains(self.actor) || !d.resolved.has_capacity() {
            return Submit::Busy(request);
        }
        if let Err(reason) = self.life.accept(request.operation) {
            return Submit::Refused {
                input: request,
                reason,
            };
        }
        let op = request.operation;
        d.resolve_signal = self.life.signal.clone();
        d.resolve_actor = Some(self.actor);
        d.resolve_lease = Some(self.life.lease.clone());
        d.resolve = Some(request);
        Submit::Accepted(op)
    }
    fn finish(&mut self, operation: OperationId) -> Submit<OperationId> {
        if self.disk.lock().unwrap().resolve_actor == Some(self.actor) {
            return Submit::Busy(operation);
        }
        if let Err(reason) = self.life.accept(operation) {
            return Submit::Refused {
                input: operation,
                reason,
            };
        }
        self.life.state = Lifecycle::Closing;
        Submit::Accepted(operation)
    }
}
impl Fixture for FileModel {
    fn restart_external(&self) -> Box<dyn Fixture> {
        let disk = self.0.lock().unwrap();
        assert!(disk.write.is_none() && disk.resolve.is_none());
        Box::new(Self(Arc::new(Mutex::new(Disk {
            object: disk.object,
            frames: disk.frames.clone(),
            bytes: disk.bytes.clone(),
            marker: disk.marker.clone(),
            abandoned: disk.abandoned.clone(),
            owner: disk.owner,
            target_component: disk.target_component,
            prepared: disk.prepared.clone(),
            tokens: disk.tokens.clone(),
            ..Default::default()
        }))))
    }
    fn corrupt_source_capture(&self, state: SourceRecovery) -> SourceRecovery {
        let mut bytes = inline(&state).expect("fixture inline").to_vec();
        bytes[51] = 20;
        bytes.truncate(60);
        bytes.extend_from_slice(b"-9223372036854775808");
        SourceRecovery::new(state.identity().clone(), Payload::Inline(bytes), RECOVERY).unwrap()
    }
    fn inject_bad_input(&self) {
        let mut d = self.0.lock().unwrap();
        d.frames[0] = b"x\n".to_vec();
        d.readable = true;
        d.signal.wake();
    }
    fn definition(&self) -> Arc<dyn ConnectorDefinition> {
        Arc::new(self.definition_value())
    }
    fn rotation_input(&self) {
        let mut disk = self.0.lock().unwrap();
        disk.frames = [b"1\n".as_slice(), b"2", b"3\n", b"4", b"5\n", b"6\n"]
            .into_iter()
            .map(<[u8]>::to_vec)
            .collect();
    }
    fn source_with_permit(
        &self,
        current: Owner,
        restore: Option<SourceRecovery>,
        restoration: Option<RestorePermit>,
    ) -> Box<dyn SourceReader> {
        let bound = self.bound_source();
        bound
            .factory
            .create(SourceInit {
                restoration,
                owner: current,
                component: ComponentId(1),
                binding: bound.binding.fingerprint(),
                restore,
                limits: LIMITS,
            })
            .unwrap()
    }
    fn writer_with_permit(
        &self,
        current: Owner,
        restore: Option<WriterRecovery>,
        pending: Vec<Committable>,
        restoration: Option<RestorePermit>,
    ) -> Box<dyn SinkWriter> {
        let bound = self.bound_sink();
        bound
            .factory
            .create_writer(WriterInit {
                restoration,
                owner: current,
                component: ComponentId(2),
                binding: bound.binding.fingerprint(),
                restore,
                pending,
                resolved: None,
                limits: LIMITS,
            })
            .unwrap()
    }
    fn committer(&self, current: Owner) -> Box<dyn Committer> {
        let bound = self.bound_sink();
        bound
            .factory
            .create_committer(CommitterInit {
                owner: current,
                component: ComponentId(2),
                binding: bound.binding.fingerprint(),
            })
            .unwrap()
    }
    fn signal_input(&self) {
        let mut d = self.0.lock().unwrap();
        d.readable = true;
        d.signal.wake();
    }
    fn complete_write(&self) {
        let mut d = self.0.lock().unwrap();
        let input = d.write.take().expect("accepted write");
        let owner = d.write_owner.unwrap();
        let success = d.owner == Some(owner.owner);
        let mut encoder = text::Lines::new();
        let encoded = koral_connector_api::format::Encoder::encode(
            &mut encoder,
            input.changes.batch(),
            d.write_cursor,
            text::budget(),
        )
        .unwrap();
        assert!(encoded.bytes.len() <= text::budget().output_bytes);
        if success {
            d.bytes.extend(encoded.bytes);
        }
        if success && encoded.status != koral_connector_api::format::StepStatus::Complete {
            assert!(encoded.next_change > d.write_cursor);
            d.write_cursor = encoded.next_change;
            d.write = Some(input);
            return;
        }
        d.write_owner = None;
        let lease = d.write_lease.take().expect("owned native task");
        d.written.insert(owner, input.operation, success, &lease);
        drop(input);
        d.write_signal.wake();
    }
    fn complete_resolution(&self, lose_ack: bool) {
        let mut d = self.0.lock().unwrap();
        let request = d.resolve.take().expect("accepted resolution");
        let actor = d.resolve_actor.take().expect("accepted resolution actor");
        let lease = d.resolve_lease.take().expect("owned native task");
        let operation_owner = match &request.resolution {
            Resolution::Commit { authorization, .. } => authorization.owner(),
            Resolution::Abandon { authorization, .. } => authorization.owner(),
        };
        if d.owner != Some(operation_owner) {
            let key = match &request.resolution {
                Resolution::Commit { material, .. } | Resolution::Abandon { material, .. } => {
                    material.key()
                }
            };
            d.resolved.insert(
                actor,
                request.operation,
                (key, CommitResolution::Fatal),
                &lease,
            );
            d.resolve_signal.wake();
            return;
        }
        let (key, result) = match request.resolution {
            Resolution::Commit {
                material,
                authorization,
            } => {
                let key = material.key();
                let result = if authorization.owner() != d.owner.unwrap()
                    || d.abandoned.contains(&key.preparation)
                {
                    CommitResolution::Fatal
                } else if d.marker.contains(&key.preparation) {
                    CommitResolution::AlreadyCommitted
                } else if d
                    .prepared
                    .get(&key.preparation)
                    .is_some_and(|length| *length <= d.bytes.len())
                {
                    d.marker.insert(key.preparation);
                    if lose_ack {
                        CommitResolution::Retryable
                    } else {
                        CommitResolution::Committed
                    }
                } else {
                    CommitResolution::Fatal
                };
                (key, result)
            }
            Resolution::Abandon { material, .. } => {
                let key = material.key();
                if d.marker.contains(&key.preparation) {
                    (key, CommitResolution::Fatal)
                } else if d.abandoned.contains(&key.preparation) {
                    (key, CommitResolution::AlreadyCommitted)
                } else {
                    let existed = d.prepared.contains_key(&key.preparation);
                    if existed {
                        d.abandoned.insert(key.preparation);
                    }
                    (
                        key,
                        if existed {
                            CommitResolution::Committed
                        } else {
                            CommitResolution::Fatal
                        },
                    )
                }
            }
        };
        if matches!(
            result.class(),
            ResolutionClass::Fatal | ResolutionClass::InDoubt
        ) {
            d.failed_owner = Some(operation_owner);
        }
        d.resolved
            .insert(actor, request.operation, (key, result), &lease);
        d.resolve_signal.wake();
    }
    fn fail_write_after_effect(&self) {
        let mut d = self.0.lock().unwrap();
        let input = d.write.take().unwrap();
        let owner = d.write_owner.take().unwrap();
        if d.owner == Some(owner.owner) {
            d.bytes
                .extend_from_slice(format!("{}\n", values(input.changes.batch())[0]).as_bytes());
            d.failed_owner = Some(owner.owner);
        }
        let lease = d.write_lease.take().expect("owned native task");
        d.written.insert(owner, input.operation, false, &lease);
        drop(input);
        d.write_signal.wake();
    }
    fn visible(&self) -> Vec<i64> {
        let d = self.0.lock().unwrap();
        std::str::from_utf8(&d.bytes)
            .unwrap()
            .lines()
            .map(|s| s.parse().unwrap())
            .collect()
    }
    fn fence(&self, current: Owner) {
        self.0.lock().unwrap().owner = Some(current);
    }
    fn resources(&self) -> usize {
        let d = self.0.lock().unwrap();
        usize::from(d.write.is_some()) + usize::from(d.resolve.is_some())
    }
    fn completed_transactions(&self) -> usize {
        self.0.lock().unwrap().marker.len()
    }
    fn progress(&self) {
        let mut d = self.0.lock().unwrap();
        d.progress = Some(Progress {
            timeline: TimelineId(1),
            complete_through_nanos: 2,
        });
        d.signal.wake();
    }
    fn partial_progress(&self) {
        self.0.lock().unwrap().signal.wake();
    }
    fn expected_boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }
    fn commitment(&self) -> Commitment {
        Commitment::RecoverableMarker
    }
    fn invalidate_input(&self) {
        self.0.lock().unwrap().object += 1;
    }
}
