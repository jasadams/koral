//! Independently implemented multipartition log and transactional producer model.
//! No Kafka library, network, real broker or native durability is involved.
use super::*;
use std::collections::BTreeMap;

const KIND: ComponentType = ComponentType(22);
// Retain terminal broker identities for every authorized retry. Without a safe
// retirement protocol, bound admission instead of expiring or evicting evidence.
const TRANSACTION_CAPACITY: usize = 32;
#[derive(Clone)]
struct Partition {
    id: u32,
    records: Vec<Vec<u8>>,
    completeness: Option<i64>,
}
#[derive(Clone)]
struct Transaction {
    token: Fingerprint,
    rows: Vec<i64>,
    committed: bool,
    abandoned: bool,
}
struct Broker {
    incarnation: u64,
    partitions: Vec<Partition>,
    available: bool,
    owner: Owner,
    active: Vec<i64>,
    transactions: BTreeMap<PreparationId, Transaction>,
    visible: Vec<i64>,
    writing: Option<WriteInput>,
    writing_owner: Option<ActorId>,
    writing_lease: Option<Arc<()>>,
    write_done: Mailbox<bool>,
    write_signal: Arc<Signal>,
    commit_signal: Arc<Signal>,
    failed_owner: Option<Owner>,
    write_cursor: usize,
    target_component: Option<ComponentId>,
    committing: Option<ResolutionRequest>,
    commit_actor: Option<ActorId>,
    commit_lease: Option<Arc<()>>,
    commit_done: Mailbox<(CommitKey, CommitResolution)>,
    claims: ActorClaims,
    signal: Arc<Signal>,
}
#[derive(Clone)]
pub struct KafkaModel(Arc<Mutex<Broker>>);
impl KafkaModel {
    /// Composition supplies transport input; generic drivers never inspect Broker.
    pub fn with_input(partitions: Vec<(u32, Vec<Vec<u8>>)>) -> Self {
        let model = Self::new();
        model.0.lock().unwrap().partitions = partitions
            .into_iter()
            .map(|(id, records)| Partition {
                id,
                records,
                completeness: None,
            })
            .collect();
        model
    }
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Broker {
            incarnation: 29,
            partitions: vec![
                Partition {
                    id: 4,
                    records: vec![b"1".to_vec(), b"2\n".to_vec()],
                    completeness: None,
                },
                Partition {
                    id: 9,
                    records: vec![b"3\n".to_vec()],
                    completeness: None,
                },
            ],
            available: false,
            owner: owner(0),
            active: vec![],
            transactions: BTreeMap::new(),
            visible: vec![],
            writing: None,
            writing_owner: None,
            writing_lease: None,
            write_done: Default::default(),
            write_signal: Arc::new(Signal::default()),
            commit_signal: Arc::new(Signal::default()),
            failed_owner: None,
            write_cursor: 0,
            target_component: None,
            committing: None,
            commit_actor: None,
            commit_lease: None,
            commit_done: Default::default(),
            claims: Default::default(),
            signal: Arc::new(Signal::default()),
        })))
    }
    fn definition_value(&self) -> Definition {
        Definition {
            descriptor: DefinitionDescriptor {
                identity: KIND,
                name: "kafka-model".into(),
                aliases: vec!["partitioned".into()],
                version: 1,
            },
            config: model_config_schema(KIND),
            broker: self.0.clone(),
        }
    }
    fn source_binding(&self) -> BoundSource {
        let p = source_profile(Boundedness::Unbounded);
        self.definition_value()
            .bind_source(SourceBindRequest {
                config: default_config(&self.definition_value()),
                schema: schema(),
                verified: p.prerequisites.clone(),
                profile: p,
            })
            .unwrap()
    }
    fn sink_binding(&self) -> BoundSink {
        self.definition_value()
            .bind_sink(SinkBindRequest {
                config: default_config(&self.definition_value()),
                schema: schema(),
                profile: sink_profile(Commitment::RecoverableTransaction),
                verified: vec![],
            })
            .unwrap()
    }
}
struct Definition {
    descriptor: DefinitionDescriptor,
    config: ConfigSchema,
    broker: Arc<Mutex<Broker>>,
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
            vec![source_profile(Boundedness::Unbounded)],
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
            vec![sink_profile(Commitment::RecoverableTransaction)],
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
        Ok(BoundSource {
            factory: Arc::new(Factory {
                broker: self.broker.clone(),
                config: binding.config().clone(),
                exact: binding.fingerprint(),
                binding: binding.recovery_fingerprint(),
            }),
            binding,
        })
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
        Ok(BoundSink {
            factory: Arc::new(Factory {
                broker: self.broker.clone(),
                config: binding.config().clone(),
                exact: binding.fingerprint(),
                binding: binding.recovery_fingerprint(),
            }),
            binding,
        })
    }
}
struct Factory {
    broker: Arc<Mutex<Broker>>,
    config: ValidatedConfig,
    exact: Fingerprint,
    binding: Fingerprint,
}
fn validate<K: RecoveryKind>(
    state: &Recovery<K>,
    current: Owner,
    component: ComponentId,
    expected: Fingerprint,
) -> Result<(), Invalid> {
    let meta = state.identity();
    if (
        meta.job,
        meta.generation,
        meta.component,
        meta.implementation,
        meta.binding,
        meta.codec,
        meta.version,
    ) != (
        current.job,
        current.generation,
        component,
        KIND,
        expected,
        CodecId(1),
        1,
    ) {
        return Err(Invalid::Identity);
    }
    Recovery::<K>::decode(&state.encode(), meta, RECOVERY)?;
    Ok(())
}
struct PartitionCursor {
    id: u32,
    index: usize,
    decoder: text::Lines,
}
struct Reader {
    broker: Arc<Mutex<Broker>>,
    owner: Owner,
    component: ComponentId,
    binding: Fingerprint,
    life: Life,
    output: Arc<Signal>,
    positions: Vec<PartitionCursor>,
    next_order: u128,
    sequence: u128,
    cut: Option<SourceRecovery>,
    watermark: Option<i64>,
    limits: Limits,
    released: Option<DeliverySeq>,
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
        let broker = self.broker.lock().unwrap();
        broker.claims.check(init.owner, ActorRole::Source)?;
        let mut reader = Reader {
            broker: self.broker.clone(),
            owner: init.owner,
            component: init.component,
            binding: self.binding,
            life: Life::new(),
            output: Arc::new(Signal::default()),
            positions: broker
                .partitions
                .iter()
                .map(|p| PartitionCursor {
                    id: p.id,
                    index: 0,
                    decoder: text::Lines::new(),
                })
                .collect(),
            next_order: 1,
            sequence: 0,
            cut: None,
            watermark: None,
            limits: init.limits,
            released: None,
        };
        if let Some(state) = init.restore {
            validate(&state, init.owner, init.component, self.binding)?;
            let bytes = inline(&state)?;
            if bytes.len() < 53 || &bytes[..3] != b"KB1" {
                return Err(Invalid::Version);
            }
            let incarnation = u64::from_le_bytes(bytes[3..11].try_into().unwrap());
            if incarnation != broker.incarnation {
                return Err(Invalid::Identity);
            }
            reader.next_order = u128::from_le_bytes(bytes[11..27].try_into().unwrap());
            reader.sequence = u128::from_le_bytes(bytes[27..43].try_into().unwrap());
            reader.watermark = match bytes[43] {
                0 => None,
                1 => Some(i64::from_le_bytes(bytes[44..52].try_into().unwrap())),
                _ => return Err(Invalid::Version),
            };
            let count = usize::from(bytes[52]);
            if count != broker.partitions.len() {
                return Err(Invalid::Identity);
            }
            let mut offset = 53usize;
            for (cursor, partition) in reader.positions.iter_mut().zip(&broker.partitions) {
                if offset.checked_add(13).is_none_or(|n| n > bytes.len()) {
                    return Err(Invalid::Bounds);
                }
                let id = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap());
                let index = usize::try_from(u64::from_le_bytes(
                    bytes[offset + 4..offset + 12].try_into().unwrap(),
                ))
                .map_err(|_| Invalid::Bounds)?;
                let len = usize::from(bytes[offset + 12]);
                offset += 13;
                if id != partition.id || index > partition.records.len() {
                    return Err(Invalid::Identity);
                }
                let end = offset.checked_add(len).ok_or(Invalid::Bounds)?;
                if end > bytes.len() {
                    return Err(Invalid::Bounds);
                }
                cursor.index = index;
                cursor.decoder = text::Lines::restore(&bytes[offset..end])?;
                if text::captured_tail(
                    partition.records[..index].iter().map(Vec::as_slice),
                    init.limits.elements,
                )? != cursor.decoder.partial
                {
                    return Err(Invalid::Identity);
                }
                offset = end;
            }
            if offset != bytes.len() {
                return Err(Invalid::Bounds);
            }
        }
        drop(broker);
        if let Some(lease) = restoration {
            lease.validate_current()?;
        }
        self.broker.lock().unwrap().claims.claim(ActorId {
            owner: init.owner,
            component: init.component,
            role: ActorRole::Source,
            instance: reader.life.instance,
        })?;
        Ok(Box::new(reader))
    }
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
            SourceCommand::Resume(_) => self.life.state == Lifecycle::Paused && self.cut.is_none(),
            SourceCommand::Capture(_) => {
                matches!(self.life.state, Lifecycle::Ready | Lifecycle::Paused)
                    && self.cut.is_none()
            }
            SourceCommand::Release { release, .. } => {
                self.cut.as_ref().is_some_and(|cut| match release {
                    CaptureRelease::Published { checkpoint, proof } => {
                        *checkpoint == cut.identity().checkpoint
                            && proof
                                .validate_capture(
                                    self.owner,
                                    *checkpoint,
                                    self.component,
                                    cut.digest(),
                                )
                                .is_ok()
                    }
                    CaptureRelease::Failed { checkpoint } => {
                        *checkpoint == cut.identity().checkpoint
                    }
                })
            }
            SourceCommand::Finish(_) => {
                self.life.state == Lifecycle::Paused
                    && self.cut.is_none()
                    && self.released == Some(DeliverySeq(self.sequence))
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
            SourceCommand::Pause(_) => self.life.state = Lifecycle::Paused,
            SourceCommand::Resume(_) => {
                self.life.state = Lifecycle::Ready;
                self.output.wake();
            }
            SourceCommand::Finish(_) => {
                self.life.state = Lifecycle::Closing;
                self.output.wake();
            }
            SourceCommand::Capture(request) => {
                let mut bytes = b"KB1".to_vec();
                bytes.extend_from_slice(&self.broker.lock().unwrap().incarnation.to_le_bytes());
                bytes.extend_from_slice(&self.next_order.to_le_bytes());
                bytes.extend_from_slice(&self.sequence.to_le_bytes());
                bytes.push(u8::from(self.watermark.is_some()));
                bytes.extend_from_slice(&self.watermark.unwrap_or(0).to_le_bytes());
                bytes.push(u8::try_from(self.positions.len()).unwrap());
                for position in &self.positions {
                    bytes.extend_from_slice(&position.id.to_le_bytes());
                    bytes.extend_from_slice(&(position.index as u64).to_le_bytes());
                    bytes.push(position.decoder.partial.len() as u8);
                    bytes.extend_from_slice(&position.decoder.partial);
                }
                let mut meta = identity(self.owner, request.checkpoint, self.component, KIND, None);
                meta.binding = self.binding;
                let state = SourceRecovery::new(meta, Payload::Inline(bytes), RECOVERY).unwrap();
                self.cut = Some(state.clone());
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
                self.cut = None;
                self.released = Some(DeliverySeq(self.sequence));
                self.life.state = if matches!(release, CaptureRelease::Failed { .. }) {
                    Lifecycle::Poisoned
                } else {
                    Lifecycle::Ready
                };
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
            Lifecycle::Closing | Lifecycle::Closed | Lifecycle::Poisoned
        ) {
            return Poll::Ready(Err(Refusal::Closed));
        }
        let mut broker = self.broker.lock().unwrap();
        self.output.register(cx);
        broker.signal.register(cx);
        if self.life.state != Lifecycle::Ready {
            return Poll::Pending;
        }
        if broker.partitions.iter().all(|p| p.completeness.is_some()) {
            let min = broker
                .partitions
                .iter()
                .filter_map(|p| p.completeness)
                .min()
                .unwrap();
            if self.watermark.is_none_or(|old| old < min) {
                self.watermark = Some(min);
                self.sequence += 1;
                return Poll::Ready(Ok(SourceOutput::Progress {
                    sequence: DeliverySeq(self.sequence),
                    progress: Progress {
                        timeline: TimelineId(1),
                        complete_through_nanos: min,
                    },
                }));
            }
        }
        if !broker.available {
            return Poll::Pending;
        }
        for (position, partition) in self.positions.iter_mut().zip(&broker.partitions) {
            let Some(record) = partition.records.get(position.index) else {
                continue;
            };
            if record.len() > self.limits.bytes {
                return Poll::Ready(Err(Refusal::Invalid(Invalid::Bounds)));
            }
            let mut decoder = text::Lines::restore(&position.decoder.partial).unwrap();
            let rows = match text::decoded(&mut decoder, record) {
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
                let data = batch(&rows, self.next_order);
                if data.check_limits(self.limits).is_err() {
                    return Poll::Ready(Err(Refusal::Invalid(Invalid::Bounds)));
                }
                self.next_order += rows.len() as u128;
                position.index += 1;
                position.decoder = decoder;
                broker.available = false;
                self.sequence += 1;
                return Poll::Ready(Ok(SourceOutput::Data {
                    sequence: DeliverySeq(self.sequence),
                    changes: credit.lease(data).unwrap(),
                }));
            }
            position.index += 1;
            position.decoder = decoder;
            broker.available = false;
            return Poll::Pending;
        }
        // All currently discovered partitions caught up is NOT unbounded EOF.
        broker.available = false;
        Poll::Pending
    }
}

struct Writer {
    actor: ActorId,
    broker: Arc<Mutex<Broker>>,
    owner: Owner,
    component: ComponentId,
    binding: Fingerprint,
    life: Life,
    sequence: DeliverySeq,
    capture: Option<WriterRecovery>,
    released: bool,
    limits: Limits,
    restored_pending: bool,
    restoration: Option<RestoreLease>,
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
        self.broker
            .lock()
            .unwrap()
            .claims
            .check(init.owner, ActorRole::Writer)?;
        let invalid_owner = {
            let b = self.broker.lock().unwrap();
            b.owner != init.owner
                || b.failed_owner == Some(init.owner)
                || b.target_component.is_some_and(|c| c != init.component)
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
            broker: self.broker.clone(),
            owner: init.owner,
            component: init.component,
            binding: self.binding,
            life,
            sequence: DeliverySeq(0),
            capture: None,
            released: false,
            limits: init.limits,
            restored_pending: false,
            restoration: None,
        };
        if let Some(state) = init.restore {
            validate(&state, init.owner, init.component, self.binding)?;
            writer.restoration = Some(init.restoration.ok_or(Invalid::State)?.consume(
                init.owner,
                init.component,
                ActorRole::Writer,
                self.binding,
                state.digest(),
            )?);
            let bytes = inline(&state)?;
            if bytes.len() != 34 || bytes[0] != 2 || bytes[33] != 0 {
                return Err(Invalid::Version);
            }
            if state.required_commits().len() != 1
                || state.identity().captured_by == init.owner.attempt
            {
                return Err(Invalid::Identity);
            }
            writer.sequence = DeliverySeq(u128::from_le_bytes(bytes[17..33].try_into().unwrap()));
            if init.pending.is_empty() {
                init.resolved.as_ref().ok_or(Invalid::State)?.validate(
                    init.owner,
                    state.identity().checkpoint,
                    init.component,
                    state.digest(),
                )?;
                let mut broker = self.broker.lock().unwrap();
                if broker.owner != init.owner {
                    return Err(Invalid::Identity);
                }
                broker.claims.claim(actor)?;
                writer
                    .restoration
                    .as_ref()
                    .ok_or(Invalid::State)?
                    .validate_current()?;
                broker.active.clear();
                writer.released = true;
            } else {
                let broker = self.broker.lock().unwrap();
                if init.pending.len() != 1 {
                    return Err(Invalid::Bounds);
                }
                for material in &init.pending {
                    validate(material, init.owner, init.component, self.binding)?;
                    if material.identity().checkpoint != state.identity().checkpoint
                        || !broker
                            .transactions
                            .contains_key(&material.key().preparation)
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
                writer.capture = Some(state);
            }
        }
        if !init.pending.is_empty() && writer.capture.is_none() {
            return Err(Invalid::State);
        }
        {
            let mut b = self.broker.lock().unwrap();
            if b.owner != init.owner || b.target_component.is_some_and(|c| c != init.component) {
                return Err(Invalid::Identity);
            }
            b.target_component = Some(init.component);
            if !writer.released {
                b.claims.claim(actor)?;
            }
        }
        Ok(Box::new(writer))
    }
    fn create_committer(&self, init: CommitterInit) -> Result<Box<dyn Committer>, Invalid> {
        setup_auth(&self.config, KIND, Operation::CreateCommitter)?;
        self.broker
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
            let b = self.broker.lock().unwrap();
            b.owner != init.owner
                || b.failed_owner == Some(init.owner)
                || b.target_component.is_some_and(|c| c != init.component)
        };
        if invalid_owner {
            return Err(Invalid::Identity);
        }
        if init.binding != self.exact {
            return Err(Invalid::Identity);
        }
        {
            let mut b = self.broker.lock().unwrap();
            if b.owner != init.owner || b.target_component.is_some_and(|c| c != init.component) {
                return Err(Invalid::Identity);
            }
            b.target_component = Some(init.component);
            b.claims.claim(actor)?;
        }
        Ok(Box::new(CommitterModel {
            actor,
            broker: self.broker.clone(),
            owner: init.owner,
            component: init.component,
            binding: self.binding,
            life,
        }))
    }
}
impl Participant for Writer {
    fn status(&self) -> Lifecycle {
        if matches!(self.life.state, Lifecycle::Closing | Lifecycle::Closed) {
            self.life.state
        } else if self.broker.lock().unwrap().failed_owner == Some(self.owner) {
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
        let mut b = self.broker.lock().unwrap();
        self.life.signal.register(cx);
        if let Some((op, success)) = b.write_done.take(self.actor) {
            assert!(self.life.owns(op));
            if success {
                self.life.completed += 1;
                self.life.notify(Notice::Written(op));
            } else {
                self.life.poison();
            }
        }
        drop(b);
        self.life.poll(cx)
    }
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        let mut b = self.broker.lock().unwrap();
        self.life.signal.register(cx);
        if b.write_done.take(self.actor).is_some() {
            self.life.completed += 1;
        }
        self.life.close(b.writing_owner == Some(self.actor), cx)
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
        if input.sequence <= self.sequence
            || input.changes.batch().schema().fingerprint() != schema().fingerprint()
            || ChangeMode::Append
                .validate_batch(input.changes.batch())
                .is_err()
        {
            return Submit::Refused {
                input,
                reason: Refusal::Invalid(Invalid::Schema),
            };
        }
        let mut broker = self.broker.lock().unwrap();
        if broker.failed_owner == Some(self.owner) {
            self.life.state = Lifecycle::Poisoned;
            return Submit::Refused {
                input,
                reason: Refusal::NotReady,
            };
        }
        if broker.writing.is_some()
            || broker.write_done.contains(self.actor)
            || !broker.write_done.has_capacity()
        {
            return Submit::Busy(input);
        }
        if broker.owner != self.owner {
            return Submit::Refused {
                input,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        if let Err(reason) = self.life.accept(input.operation) {
            return Submit::Refused { input, reason };
        }
        self.released = false;
        self.sequence = input.sequence;
        let op = input.operation;
        broker.writing_owner = Some(self.actor);
        broker.writing_lease = Some(self.life.lease.clone());
        broker.write_cursor = 0;
        broker.write_signal = self.life.signal.clone();
        broker.writing = Some(input);
        Submit::Accepted(op)
    }
    fn submit_control(&mut self, command: WriterCommand) -> Submit<WriterCommand> {
        if matches!(command, WriterCommand::Capture(_)) {
            return Submit::Refused {
                input: command,
                reason: Refusal::Unsupported,
            };
        }
        let mut broker = self.broker.lock().unwrap();
        if broker.owner != self.owner || broker.failed_owner == Some(self.owner) {
            return Submit::Refused {
                input: command,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        if broker.writing.is_some() || broker.write_done.contains(self.actor) {
            return Submit::Busy(command);
        }
        let op = match &command {
            WriterCommand::Prepare { request, .. } | WriterCommand::Capture(request) => {
                request.operation
            }
            WriterCommand::Release { operation, .. }
            | WriterCommand::FailCapture { operation, .. } => *operation,
            WriterCommand::Finish(o) => *o,
        };
        let valid = match &command {
            WriterCommand::Capture(_) | WriterCommand::Prepare { .. } => {
                self.life.state == Lifecycle::Ready
            }
            WriterCommand::Release {
                checkpoint,
                evidence,
                ..
            } => self.capture.as_ref().is_some_and(|s| {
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
                .capture
                .as_ref()
                .is_some_and(|s| s.identity().checkpoint == *checkpoint),
            WriterCommand::Finish(_) => {
                self.life.state == Lifecycle::Ready
                    && (self.released || self.sequence == DeliverySeq(0))
            }
        };
        if !valid {
            return Submit::Refused {
                input: command,
                reason: Refusal::NotReady,
            };
        }
        if matches!(&command, WriterCommand::Prepare { .. })
            && broker.transactions.len() >= TRANSACTION_CAPACITY
        {
            return Submit::Refused {
                input: command,
                reason: Refusal::Invalid(Invalid::Bounds),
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
                if broker.transactions.contains_key(&preparation) {
                    self.life.state = Lifecycle::Poisoned;
                    return Submit::Accepted(op);
                }
                let rows = std::mem::take(&mut broker.active);
                broker.transactions.insert(
                    preparation,
                    Transaction {
                        token: Fingerprint::of(&[]),
                        rows,
                        committed: false,
                        abandoned: false,
                    },
                );
                let mut bytes = vec![2];
                bytes.extend_from_slice(&self.owner.fence.to_le_bytes());
                bytes.extend_from_slice(&self.sequence.0.to_le_bytes());
                bytes.push(0);
                let mut meta = identity(self.owner, request.checkpoint, self.component, KIND, None);
                meta.binding = self.binding;
                let state_id = meta.clone();
                meta.preparation = Some(preparation);
                let mut token = preparation.0.to_le_bytes().to_vec();
                token.extend_from_slice(&self.owner.fence.to_le_bytes());
                let material = Committable::new(meta, Payload::Inline(token), RECOVERY).unwrap();
                broker
                    .transactions
                    .get_mut(&preparation)
                    .expect("just prepared")
                    .token = material.digest();
                let state = WriterRecovery::prepared(
                    state_id,
                    Payload::Inline(bytes),
                    std::slice::from_ref(&material),
                    RECOVERY,
                )
                .unwrap();
                self.capture = Some(state.clone());
                self.life.state = Lifecycle::Prepared;
                self.life.notify(Notice::Prepared {
                    operation: op,
                    prepared: PreparedSink {
                        checkpoint: request.checkpoint,
                        through: self.sequence,
                        preparation,
                        writer_state: state,
                        committables: vec![material],
                    },
                });
            }
            WriterCommand::Capture(request) => {
                let mut bytes = vec![2];
                bytes.extend_from_slice(&self.owner.fence.to_le_bytes());
                bytes.extend_from_slice(&self.sequence.0.to_le_bytes());
                bytes.push(0);
                let mut meta = identity(self.owner, request.checkpoint, self.component, KIND, None);
                meta.binding = self.binding;
                let state = WriterRecovery::new(meta, Payload::Inline(bytes), RECOVERY).unwrap();
                self.capture = Some(state.clone());
                self.life.state = Lifecycle::Prepared;
                self.life.notify(Notice::WriterCaptured {
                    operation: op,
                    state,
                });
            }
            WriterCommand::Release { .. } => {
                if self.restored_pending {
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
                    broker.active.clear();
                }
                self.capture = None;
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
            WriterCommand::FailCapture { .. } => self.life.state = Lifecycle::Poisoned,
            WriterCommand::Finish(_) => {
                self.life.state = Lifecycle::Closing;
                self.life.notify(Notice::Controlled(op));
            }
        }
        Submit::Accepted(op)
    }
}
struct CommitterModel {
    actor: ActorId,
    broker: Arc<Mutex<Broker>>,
    owner: Owner,
    component: ComponentId,
    binding: Fingerprint,
    life: Life,
}
impl Participant for CommitterModel {
    fn status(&self) -> Lifecycle {
        if matches!(self.life.state, Lifecycle::Closing | Lifecycle::Closed) {
            self.life.state
        } else if self.broker.lock().unwrap().failed_owner == Some(self.owner) {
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
        let mut b = self.broker.lock().unwrap();
        self.life.signal.register(cx);
        if let Some((operation, (key, resolution))) = b.commit_done.take(self.actor) {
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
        drop(b);
        self.life.poll(cx)
    }
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        let mut b = self.broker.lock().unwrap();
        self.life.signal.register(cx);
        b.commit_done.take(self.actor);
        self.life.close(b.commit_actor == Some(self.actor), cx)
    }
}
impl Committer for CommitterModel {
    fn submit_resolution(&mut self, request: ResolutionRequest) -> Submit<ResolutionRequest> {
        if self.life.state != Lifecycle::Ready {
            return Submit::Refused {
                input: request,
                reason: Refusal::NotReady,
            };
        }
        let checked = match &request.resolution {
            Resolution::Commit {
                material,
                authorization,
            } => validate(material, self.owner, self.component, self.binding)
                .and_then(|_| authorization.validate(material, self.owner)),
            Resolution::Abandon {
                material,
                authorization,
            } => validate(material, self.owner, self.component, self.binding)
                .and_then(|_| authorization.validate(material, self.owner)),
        };
        if checked.is_err() {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        let mut b = self.broker.lock().unwrap();
        if b.owner != self.owner {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        if b.failed_owner == Some(self.owner) {
            return Submit::Refused {
                input: request,
                reason: Refusal::NotReady,
            };
        }
        let material = match &request.resolution {
            Resolution::Commit { material, .. } | Resolution::Abandon { material, .. } => material,
        };
        let parsed = inline(material).and_then(|bytes| {
            if bytes.len() != 32 {
                return Err(Invalid::State);
            }
            let key = material.key();
            if bytes[..16] != key.preparation.0.to_le_bytes()
                || b.transactions
                    .get(&key.preparation)
                    .is_none_or(|tx| tx.token != material.digest())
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
        if b.committing.is_some()
            || b.commit_done.contains(self.actor)
            || !b.commit_done.has_capacity()
        {
            return Submit::Busy(request);
        }
        if let Err(reason) = self.life.accept(request.operation) {
            return Submit::Refused {
                input: request,
                reason,
            };
        }
        let op = request.operation;
        b.commit_signal = self.life.signal.clone();
        b.commit_actor = Some(self.actor);
        b.commit_lease = Some(self.life.lease.clone());
        b.committing = Some(request);
        Submit::Accepted(op)
    }
    fn finish(&mut self, operation: OperationId) -> Submit<OperationId> {
        if self.broker.lock().unwrap().commit_actor == Some(self.actor) {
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
impl Fixture for KafkaModel {
    fn restart_external(&self) -> Box<dyn Fixture> {
        let broker = self.0.lock().unwrap();
        assert!(broker.writing.is_none() && broker.committing.is_none());
        let fresh = Self::new();
        {
            let mut reopened = fresh.0.lock().unwrap();
            reopened.incarnation = broker.incarnation;
            reopened.partitions = broker.partitions.clone();
            reopened.owner = broker.owner;
            reopened.active = broker.active.clone();
            reopened.transactions = broker.transactions.clone();
            reopened.visible = broker.visible.clone();
            reopened.target_component = broker.target_component;
        }
        Box::new(fresh)
    }
    fn corrupt_source_capture(&self, state: SourceRecovery) -> SourceRecovery {
        let mut bytes = inline(&state).expect("fixture inline").to_vec();
        let old = usize::from(bytes[65]);
        bytes[65] = 20;
        bytes.splice(66..66 + old, b"-9223372036854775808".iter().copied());
        SourceRecovery::new(state.identity().clone(), Payload::Inline(bytes), RECOVERY).unwrap()
    }
    fn inject_bad_input(&self) {
        let mut b = self.0.lock().unwrap();
        b.partitions[0].records[0] = b"x\n".to_vec();
        b.available = true;
        b.signal.wake();
    }
    fn definition(&self) -> Arc<dyn ConnectorDefinition> {
        Arc::new(self.definition_value())
    }
    fn rotation_input(&self) {
        let mut broker = self.0.lock().unwrap();
        broker.partitions[0].records = [b"1\n".as_slice(), b"2", b"3\n", b"4", b"5\n"]
            .into_iter()
            .map(<[u8]>::to_vec)
            .collect();
        broker.partitions[1].records = vec![b"6\n".to_vec()];
    }
    fn source_with_permit(
        &self,
        current: Owner,
        restore: Option<SourceRecovery>,
        restoration: Option<RestorePermit>,
    ) -> Box<dyn SourceReader> {
        let bound = self.source_binding();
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
        let bound = self.sink_binding();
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
        let bound = self.sink_binding();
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
        let mut b = self.0.lock().unwrap();
        b.available = true;
        b.signal.wake();
    }
    fn complete_write(&self) {
        let mut b = self.0.lock().unwrap();
        let input = b.writing.take().expect("accepted producer work");
        let owner = b.writing_owner.unwrap();
        let success = b.owner == owner.owner;
        let mut finished = true;
        if success {
            let mut encoder = text::Lines::new();
            let encoded = koral_connector_api::format::Encoder::encode(
                &mut encoder,
                input.changes.batch(),
                b.write_cursor,
                text::budget(),
            )
            .unwrap();
            assert!(encoded.bytes.len() <= text::budget().output_bytes);
            b.active.extend(
                std::str::from_utf8(&encoded.bytes)
                    .unwrap()
                    .lines()
                    .map(|line| line.parse::<i64>().unwrap()),
            );
            finished = encoded.status == koral_connector_api::format::StepStatus::Complete;
            if !finished {
                assert!(encoded.next_change > b.write_cursor);
                b.write_cursor = encoded.next_change;
            }
        }
        if !finished {
            b.writing = Some(input);
            return;
        }
        b.writing_owner = None;
        let lease = b.writing_lease.take().expect("owned native task");
        b.write_done.insert(owner, input.operation, success, &lease);
        drop(input);
        b.write_signal.wake();
    }
    fn complete_resolution(&self, lose_ack: bool) {
        let mut b = self.0.lock().unwrap();
        let request = b.committing.take().expect("accepted commit");
        let actor = b.commit_actor.take().expect("accepted commit actor");
        let lease = b.commit_lease.take().expect("owned native task");
        let operation_owner = match &request.resolution {
            Resolution::Commit { authorization, .. } => authorization.owner(),
            Resolution::Abandon { authorization, .. } => authorization.owner(),
        };
        if b.owner != operation_owner {
            let key = match &request.resolution {
                Resolution::Commit { material, .. } | Resolution::Abandon { material, .. } => {
                    material.key()
                }
            };
            b.commit_done.insert(
                actor,
                request.operation,
                (key, CommitResolution::Fatal),
                &lease,
            );
            b.commit_signal.wake();
            return;
        }
        let (key, result) = match request.resolution {
            Resolution::Commit {
                material,
                authorization,
            } => {
                let key = material.key();
                if authorization.owner() != b.owner {
                    (key, CommitResolution::Fatal)
                } else {
                    let Some(transaction) = b.transactions.get_mut(&key.preparation) else {
                        b.commit_done.insert(
                            actor,
                            request.operation,
                            (key, CommitResolution::Fatal),
                            &lease,
                        );
                        b.failed_owner = Some(operation_owner);
                        b.commit_signal.wake();
                        return;
                    };
                    let (result, rows) = if transaction.abandoned {
                        (CommitResolution::Fatal, vec![])
                    } else if transaction.committed {
                        (CommitResolution::AlreadyCommitted, vec![])
                    } else {
                        transaction.committed = true;
                        (
                            if lose_ack {
                                CommitResolution::Retryable
                            } else {
                                CommitResolution::Committed
                            },
                            transaction.rows.clone(),
                        )
                    };
                    b.visible.extend(rows);
                    (key, result)
                }
            }
            Resolution::Abandon { material, .. } => {
                let key = material.key();
                let Some(tx) = b.transactions.get_mut(&key.preparation) else {
                    b.commit_done.insert(
                        actor,
                        request.operation,
                        (key, CommitResolution::Fatal),
                        &lease,
                    );
                    b.failed_owner = Some(operation_owner);
                    b.commit_signal.wake();
                    return;
                };
                let result = if tx.committed {
                    CommitResolution::Fatal
                } else if tx.abandoned {
                    CommitResolution::AlreadyCommitted
                } else {
                    tx.abandoned = true;
                    tx.rows.clear();
                    CommitResolution::Committed
                };
                (key, result)
            }
        };
        if matches!(
            result.class(),
            ResolutionClass::Fatal | ResolutionClass::InDoubt
        ) {
            b.failed_owner = Some(operation_owner);
        }
        b.commit_done
            .insert(actor, request.operation, (key, result), &lease);
        b.commit_signal.wake();
    }
    fn fail_write_after_effect(&self) {
        let mut b = self.0.lock().unwrap();
        let input = b.writing.take().unwrap();
        let owner = b.writing_owner.take().unwrap();
        if b.owner == owner.owner {
            b.active.push(values(input.changes.batch())[0]);
            b.failed_owner = Some(owner.owner);
        }
        let lease = b.writing_lease.take().expect("owned native task");
        b.write_done.insert(owner, input.operation, false, &lease);
        drop(input);
        b.write_signal.wake();
    }
    fn visible(&self) -> Vec<i64> {
        self.0.lock().unwrap().visible.clone()
    }
    fn fence(&self, current: Owner) {
        let mut b = self.0.lock().unwrap();
        assert!(current.fence >= b.owner.fence);
        b.owner = current;
    }
    fn resources(&self) -> usize {
        let b = self.0.lock().unwrap();
        usize::from(b.writing.is_some()) + usize::from(b.committing.is_some())
    }
    fn completed_transactions(&self) -> usize {
        self.0
            .lock()
            .unwrap()
            .transactions
            .values()
            .filter(|t| t.committed)
            .count()
    }
    fn progress(&self) {
        let mut b = self.0.lock().unwrap();
        for p in &mut b.partitions {
            p.completeness = Some(2);
        }
        b.signal.wake();
    }
    fn partial_progress(&self) {
        let mut b = self.0.lock().unwrap();
        b.partitions[0].completeness = Some(2);
        b.signal.wake();
    }
    fn expected_boundedness(&self) -> Boundedness {
        Boundedness::Unbounded
    }
    fn commitment(&self) -> Commitment {
        Commitment::RecoverableTransaction
    }
    fn invalidate_input(&self) {
        self.0.lock().unwrap().incarnation += 1;
    }
}
