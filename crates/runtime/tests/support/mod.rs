//! Test-only supervision fixture. Models implement distinct external protocols
//! solely through public checkpoint/operator contracts; no conformance imports.
pub mod store;

use koral_checkpoint::*;
use koral_operator_api::*;
use koral_types::*;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
};

pub fn actor(attempt: u128) -> ActorId {
    ActorId {
        owner: Owner {
            job: JobId(1),
            generation: Generation(2),
            attempt: AttemptId(attempt),
            fence: attempt,
        },
        component: ComponentId(3),
        role: ActorRole::Committer,
        instance: attempt + 100,
    }
}
pub fn binding() -> Fingerprint {
    Fingerprint::of(b"test durable binding")
}
pub fn material(
    owner: Owner,
    checkpoint: u128,
    preparation: u128,
    payload: Vec<u8>,
) -> Committable {
    Committable::new(
        identity(owner, checkpoint, Some(preparation)),
        Payload::Inline(payload),
        limits(),
    )
    .unwrap()
}
pub fn identity(owner: Owner, checkpoint: u128, preparation: Option<u128>) -> RecoveryIdentity {
    RecoveryIdentity {
        job: owner.job,
        generation: owner.generation,
        checkpoint: CheckpointId(checkpoint),
        component: ComponentId(3),
        implementation: ComponentType(4),
        captured_by: owner.attempt,
        preparation: preparation.map(PreparationId),
        binding: binding(),
        codec: CodecId(5),
        version: 1,
    }
}
pub fn limits() -> RecoveryLimits {
    RecoveryLimits {
        encoded: 64 * 1024,
        inline: 16 * 1024,
        references: 8,
        artifact_bytes: 1 << 20,
        commits: 64,
    }
}
pub fn manifest_limits() -> ManifestLimits {
    ManifestLimits {
        encoded: 128 * 1024,
        participants: 8,
        materials: 64,
        recovery: limits(),
    }
}
pub fn publication(
    owner: Owner,
    cp: u128,
    predecessor: Option<u128>,
    materials: Vec<Committable>,
) -> Publication {
    let state = if materials.is_empty() {
        WriterRecovery::new(identity(owner, cp, None), Payload::Inline(vec![]), limits()).unwrap()
    } else {
        WriterRecovery::prepared(
            identity(owner, cp, None),
            Payload::Inline(vec![]),
            &materials,
            limits(),
        )
        .unwrap()
    };
    Publication::new(
        owner,
        CheckpointId(cp),
        predecessor.map(CheckpointId),
        vec![ParticipantRecord::Writer(state)],
        materials,
        manifest_limits(),
    )
    .unwrap()
}

#[derive(Default)]
pub struct Probe(std::sync::atomic::AtomicUsize);
impl Wake for Probe {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
impl Probe {
    pub fn count(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
    pub fn waker(self: &Arc<Self>) -> Waker {
        Waker::from(self.clone())
    }
}

type Effect = Box<dyn FnOnce() -> CommitResolution + Send>;
struct Work {
    request: ResolutionRequest,
    effect: Effect,
}
struct Mail {
    actor: ActorId,
    notices: VecDeque<Result<Notice, AttemptFailure>>,
    notice_waker: Option<Waker>,
    close_waker: Option<Waker>,
    work: Option<Work>,
    executing: bool,
    completed: usize,
    last: u128,
    closing: bool,
    poisoned: bool,
    busy: bool,
    refusal: Option<Refusal>,
    outcomes: VecDeque<ResolutionClass>,
    submitted: Vec<(OperationId, CommitKey)>,
    dropped: bool,
}

/// The sidecar is the supervised owner: dropping a port never drops native work.
#[derive(Clone)]
pub struct Signal(Arc<Mutex<Mail>>);
impl Signal {
    fn new(actor: ActorId) -> Self {
        Self(Arc::new(Mutex::new(Mail {
            actor,
            notices: VecDeque::new(),
            notice_waker: None,
            close_waker: None,
            work: None,
            executing: false,
            completed: 0,
            last: 0,
            closing: false,
            poisoned: false,
            busy: false,
            refusal: None,
            outcomes: VecDeque::new(),
            submitted: vec![],
            dropped: false,
        })))
    }
    pub fn complete(&self, actor: ActorId, operation: OperationId) -> bool {
        let work = {
            let mut mail = self.0.lock().unwrap();
            if actor != mail.actor
                || mail
                    .work
                    .as_ref()
                    .is_none_or(|w| w.request.operation != operation)
            {
                return false;
            }
            mail.executing = true;
            mail.work.take().unwrap()
        };
        let key = match &work.request.resolution {
            Resolution::Commit { material, .. } => material.key(),
            _ => panic!("no abandon in driver"),
        };
        let resolution = (work.effect)();
        let (notice, close) = {
            let mut mail = self.0.lock().unwrap();
            mail.poisoned |= matches!(
                resolution.class(),
                ResolutionClass::InDoubt | ResolutionClass::Fatal
            );
            mail.completed += 1;
            mail.notices.push_back(Ok(Notice::Resolved {
                operation,
                key,
                resolution,
            }));
            mail.executing = false;
            (mail.notice_waker.take(), mail.close_waker.take())
        };
        if let Some(w) = notice {
            w.wake();
        }
        if let Some(w) = close {
            w.wake();
        }
        true
    }
    pub fn operation(&self) -> OperationId {
        self.0
            .lock()
            .unwrap()
            .work
            .as_ref()
            .unwrap()
            .request
            .operation
    }
    pub fn resources(&self) -> usize {
        let mail = self.0.lock().unwrap();
        usize::from(mail.work.is_some() || mail.executing)
    }
    pub fn submitted(&self) -> Vec<(OperationId, CommitKey)> {
        self.0.lock().unwrap().submitted.clone()
    }
    pub fn outcomes(&self, outcomes: impl IntoIterator<Item = ResolutionClass>) {
        self.0.lock().unwrap().outcomes.extend(outcomes);
    }
    fn outcome(&self) -> ResolutionClass {
        self.0
            .lock()
            .unwrap()
            .outcomes
            .pop_front()
            .unwrap_or(ResolutionClass::Committed)
    }
    pub fn busy(&self, busy: bool) {
        self.0.lock().unwrap().busy = busy;
    }
    pub fn refuse(&self, reason: Refusal) {
        self.0.lock().unwrap().refusal = Some(reason);
    }
    pub fn dropped(&self) -> bool {
        self.0.lock().unwrap().dropped
    }
    pub fn notice(&self, notice: Result<Notice, AttemptFailure>) {
        let waker = {
            let mut mail = self.0.lock().unwrap();
            mail.notices.push_back(notice);
            mail.notice_waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
    fn submit(&self, request: ResolutionRequest, effect: Effect) -> Submit<ResolutionRequest> {
        let mut mail = self.0.lock().unwrap();
        let reason = if mail.closing {
            Some(Refusal::Closed)
        } else if mail.poisoned {
            Some(Refusal::NotReady)
        } else if request.operation.0 <= mail.last {
            Some(Refusal::DuplicateOperation)
        } else {
            mail.refusal.take()
        };
        if let Some(reason) = reason {
            return Submit::Refused {
                input: request,
                reason,
            };
        }
        if mail.busy || mail.work.is_some() || mail.executing {
            return Submit::Busy(request);
        }
        let key = match &request.resolution {
            Resolution::Commit { material, .. } => material.key(),
            _ => panic!("unexpected abandon"),
        };
        mail.last = request.operation.0;
        mail.submitted.push((request.operation, key));
        let operation = request.operation;
        mail.work = Some(Work { request, effect });
        Submit::Accepted(operation)
    }
    fn status(&self) -> Lifecycle {
        let mail = self.0.lock().unwrap();
        if mail.closing {
            Lifecycle::Closing
        } else if mail.poisoned {
            Lifecycle::Poisoned
        } else {
            Lifecycle::Ready
        }
    }
    fn cancel(&self) {
        self.0.lock().unwrap().closing = true;
    }
    fn poll_notice(&self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        let mut mail = self.0.lock().unwrap();
        match mail.notices.pop_front() {
            Some(n) => Poll::Ready(n),
            None => {
                mail.notice_waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
    fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        let mut mail = self.0.lock().unwrap();
        mail.closing = true;
        if mail.work.is_some() || mail.executing {
            mail.close_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        Poll::Ready(Ok(CloseReport {
            completed_operations: mail.completed,
            outstanding_resources: 0,
        }))
    }
    fn finish(&self, operation: OperationId) -> Submit<OperationId> {
        let waker = {
            let mut mail = self.0.lock().unwrap();
            if operation.0 <= mail.last {
                return Submit::Refused {
                    input: operation,
                    reason: Refusal::DuplicateOperation,
                };
            }
            mail.last = operation.0;
            mail.closing = true;
            mail.completed += 1;
            mail.notices.push_back(Ok(Notice::Controlled(operation)));
            mail.notice_waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
        Submit::Accepted(operation)
    }
}

fn resolution(class: ResolutionClass) -> CommitResolution {
    match class {
        ResolutionClass::Committed => CommitResolution::Committed,
        ResolutionClass::AlreadyCommitted => CommitResolution::AlreadyCommitted,
        ResolutionClass::Retryable => CommitResolution::Retryable,
        ResolutionClass::InDoubt => CommitResolution::InDoubt,
        ResolutionClass::Fatal => CommitResolution::Fatal,
    }
    .with_diagnostic(
        Diagnostic::new(
            ComponentType(4),
            Operation::Commit,
            FailureCause::Unavailable,
            "fixture resolution",
        )
        .unwrap(),
    )
}

/// Marker protocol: opaque UTF-8 object names, exact envelope identity and a
/// persistent terminal-name set. Does not use transaction IDs or writer state.
#[derive(Default)]
pub struct Markers {
    prepared: BTreeMap<String, Fingerprint>,
    committed: BTreeSet<String>,
}
struct Marker {
    owner: Owner,
    signal: Signal,
    external: Arc<Mutex<Markers>>,
}
impl Committer for Marker {
    fn submit_resolution(&mut self, request: ResolutionRequest) -> Submit<ResolutionRequest> {
        let Resolution::Commit {
            material,
            authorization,
        } = &request.resolution
        else {
            return Submit::Refused {
                input: request,
                reason: Refusal::Unsupported,
            };
        };
        if authorization.validate(material, self.owner).is_err() {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        let Payload::Inline(bytes) = material.payload() else {
            return Submit::Refused {
                input: request,
                reason: Refusal::Unsupported,
            };
        };
        let name = match String::from_utf8(bytes.clone()) {
            Ok(s) => s,
            Err(_) => {
                return Submit::Refused {
                    input: request,
                    reason: Refusal::Invalid(Invalid::Integrity),
                };
            }
        };
        if self.external.lock().unwrap().prepared.get(&name) != Some(&material.digest()) {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        let external = self.external.clone();
        let signal = self.signal.clone();
        self.signal.submit(
            request,
            Box::new(move || {
                let outcome = signal.outcome();
                if !matches!(
                    outcome,
                    ResolutionClass::Committed | ResolutionClass::AlreadyCommitted
                ) {
                    return resolution(outcome);
                }
                let inserted = external.lock().unwrap().committed.insert(name);
                resolution(if inserted {
                    ResolutionClass::Committed
                } else {
                    ResolutionClass::AlreadyCommitted
                })
            }),
        )
    }
    fn finish(&mut self, operation: OperationId) -> Submit<OperationId> {
        self.signal.finish(operation)
    }
}

/// Transaction protocol: binary transaction numbers and staged->visible states,
/// with exact stored token digest. No marker-name storage or UTF-8 decoding.
#[derive(Default)]
pub struct Transactions {
    staged: BTreeMap<u64, (Fingerprint, bool)>,
}
struct Transaction {
    owner: Owner,
    signal: Signal,
    external: Arc<Mutex<Transactions>>,
}
impl Committer for Transaction {
    fn submit_resolution(&mut self, request: ResolutionRequest) -> Submit<ResolutionRequest> {
        let Resolution::Commit {
            material,
            authorization,
        } = &request.resolution
        else {
            return Submit::Refused {
                input: request,
                reason: Refusal::Unsupported,
            };
        };
        let token = match material.payload() {
            Payload::Inline(bytes) => <[u8; 8]>::try_from(bytes.as_slice())
                .ok()
                .map(u64::from_le_bytes),
            _ => None,
        };
        let Some(token) = token else {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(Invalid::Integrity),
            };
        };
        let known = self
            .external
            .lock()
            .unwrap()
            .staged
            .get(&token)
            .map(|(digest, _)| *digest);
        if authorization.validate(material, self.owner).is_err() || known != Some(material.digest())
        {
            return Submit::Refused {
                input: request,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        let external = self.external.clone();
        let signal = self.signal.clone();
        self.signal.submit(
            request,
            Box::new(move || {
                let outcome = signal.outcome();
                if !matches!(
                    outcome,
                    ResolutionClass::Committed | ResolutionClass::AlreadyCommitted
                ) {
                    return resolution(outcome);
                }
                let mut external = external.lock().unwrap();
                let (_, visible) = external.staged.get_mut(&token).unwrap();
                let class = if *visible {
                    ResolutionClass::AlreadyCommitted
                } else {
                    *visible = true;
                    ResolutionClass::Committed
                };
                resolution(class)
            }),
        )
    }
    fn finish(&mut self, operation: OperationId) -> Submit<OperationId> {
        self.signal.finish(operation)
    }
}

macro_rules! participant {
    ($name:ident) => {
        impl Participant for $name {
            fn status(&self) -> Lifecycle {
                self.signal.status()
            }
            fn request_cancel(&mut self, _: CancelReason) {
                self.signal.cancel();
            }
            fn poll_notice(
                &mut self,
                cx: &mut Context<'_>,
            ) -> Poll<Result<Notice, AttemptFailure>> {
                self.signal.poll_notice(cx)
            }
            fn poll_closed(
                &mut self,
                cx: &mut Context<'_>,
            ) -> Poll<Result<CloseReport, AttemptFailure>> {
                self.signal.poll_closed(cx)
            }
        }
        impl Drop for $name {
            fn drop(&mut self) {
                self.signal.cancel();
                self.signal.0.lock().unwrap().dropped = true;
            }
        }
    };
}
participant!(Marker);
participant!(Transaction);

pub struct Port(Box<dyn Committer>);
impl Participant for Port {
    fn status(&self) -> Lifecycle {
        self.0.status()
    }
    fn request_cancel(&mut self, reason: CancelReason) {
        self.0.request_cancel(reason);
    }
    fn poll_notice(&mut self, cx: &mut Context<'_>) -> Poll<Result<Notice, AttemptFailure>> {
        self.0.poll_notice(cx)
    }
    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Result<CloseReport, AttemptFailure>> {
        self.0.poll_closed(cx)
    }
}
impl Committer for Port {
    fn submit_resolution(&mut self, request: ResolutionRequest) -> Submit<ResolutionRequest> {
        self.0.submit_resolution(request)
    }
    fn finish(&mut self, operation: OperationId) -> Submit<OperationId> {
        self.0.finish(operation)
    }
}

pub enum External {
    Marker(Arc<Mutex<Markers>>),
    Transaction(Arc<Mutex<Transactions>>),
}
impl External {
    pub fn models() -> [Self; 2] {
        [
            Self::Marker(Arc::default()),
            Self::Transaction(Arc::default()),
        ]
    }
    pub fn prepare(&self, owner: Owner, cp: u128, token: u64) -> Committable {
        match self {
            Self::Marker(external) => {
                let name = format!("object-{token}");
                let material = material(owner, cp, token.into(), name.as_bytes().to_vec());
                assert!(
                    external
                        .lock()
                        .unwrap()
                        .prepared
                        .insert(name, material.digest())
                        .is_none()
                );
                material
            }
            Self::Transaction(external) => {
                let material = material(owner, cp, token.into(), token.to_le_bytes().to_vec());
                assert!(
                    external
                        .lock()
                        .unwrap()
                        .staged
                        .insert(token, (material.digest(), false))
                        .is_none()
                );
                material
            }
        }
    }
    pub fn port(&self, actor: ActorId) -> (Port, Signal) {
        let signal = Signal::new(actor);
        let port: Box<dyn Committer> = match self {
            Self::Marker(external) => Box::new(Marker {
                owner: actor.owner,
                signal: signal.clone(),
                external: external.clone(),
            }),
            Self::Transaction(external) => Box::new(Transaction {
                owner: actor.owner,
                signal: signal.clone(),
                external: external.clone(),
            }),
        };
        (Port(port), signal)
    }
    pub fn visible(&self) -> usize {
        match self {
            Self::Marker(e) => e.lock().unwrap().committed.len(),
            Self::Transaction(e) => e
                .lock()
                .unwrap()
                .staged
                .values()
                .filter(|(_, visible)| *visible)
                .count(),
        }
    }
}

#[cfg(test)]
mod review_tests {
    use super::*;
    use std::sync::{Barrier, mpsc};

    #[test]
    fn review_minor_m2_executing_effect_retains_resource_close_and_slot_reservations() {
        for external in External::models() {
            let a = actor(10);
            let material = external.prepare(a.owner, 0, 1);
            let mut store = store::Store::default();
            let Decision::Published { authorizations, .. } =
                store.publish(publication(a.owner, 0, None, vec![material.clone()]))
            else {
                unreachable!()
            };
            let authorization = authorizations[0].clone();
            let mut observations = vec![];
            for invariant in ["resource", "close", "replacement"] {
                let (mut port, signal) = external.port(a);
                let request = ResolutionRequest {
                    operation: OperationId(1),
                    resolution: Resolution::Commit {
                        material: material.clone(),
                        authorization: authorization.clone(),
                    },
                };
                assert!(matches!(
                    port.submit_resolution(request),
                    Submit::Accepted(OperationId(1))
                ));
                let (entered, entering) = mpsc::sync_channel(0);
                let release = Arc::new(Barrier::new(2));
                // Test-only instrumentation blocks INSIDE the existing model effect,
                // not before Signal::complete removes the queued work.
                {
                    let mut mail = signal.0.lock().unwrap();
                    let effect = std::mem::replace(
                        &mut mail.work.as_mut().unwrap().effect,
                        Box::new(|| unreachable!("replaced before completion")),
                    );
                    let release = release.clone();
                    mail.work.as_mut().unwrap().effect = Box::new(move || {
                        entered.send(()).unwrap();
                        release.wait();
                        effect()
                    });
                }
                let notice_probe = Arc::new(Probe::default());
                let notice_waker = notice_probe.waker();
                let close_probe = Arc::new(Probe::default());
                let close_waker = close_probe.waker();
                assert!(
                    port.poll_notice(&mut Context::from_waker(&notice_waker))
                        .is_pending()
                );
                let worker = signal.clone();
                let completion = std::thread::spawn(move || worker.complete(a, OperationId(1)));
                entering.recv().unwrap(); // effect is executing and cannot leave its barrier
                let scoped = !signal.complete(
                    ActorId {
                        instance: a.instance + 1,
                        ..a
                    },
                    OperationId(1),
                ) && !signal.complete(a, OperationId(2));
                let held = match invariant {
                    "resource" => signal.resources() == 1,
                    "close" => port
                        .poll_closed(&mut Context::from_waker(&close_waker))
                        .is_pending(),
                    "replacement" => {
                        let replacement = ResolutionRequest {
                            operation: OperationId(2),
                            resolution: Resolution::Commit {
                                material: material.clone(),
                                authorization: authorization.clone(),
                            },
                        };
                        !matches!(port.submit_resolution(replacement), Submit::Accepted(_))
                    }
                    _ => unreachable!(),
                };
                release.wait();
                assert!(completion.join().unwrap());
                let close_woke = invariant != "close" || close_probe.count() == 1;
                let resource_released = signal.resources() == 0;
                let result = port.poll_notice(&mut Context::from_waker(&notice_waker));
                let exact_notice = matches!(result, Poll::Ready(Ok(Notice::Resolved { operation: OperationId(1), key, .. })) if key == material.key());
                // A broken fixture can admit the replacement; drain it only after
                // recording the executing-interval defect so the test never leaks work.
                if !resource_released {
                    assert!(signal.complete(a, OperationId(2)));
                }
                let report = port.poll_closed(&mut Context::from_waker(&close_waker));
                let exact_close = matches!(
                    report,
                    Poll::Ready(Ok(CloseReport {
                        completed_operations: 1,
                        outstanding_resources: 0
                    }))
                );
                observations.push((
                    invariant,
                    held,
                    scoped,
                    close_woke,
                    resource_released,
                    exact_notice,
                    exact_close,
                    notice_probe.count(),
                ));
            }
            assert_eq!(
                observations,
                vec![
                    ("resource", true, true, true, true, true, true, 1),
                    ("close", true, true, true, true, true, true, 1),
                    ("replacement", true, true, true, true, true, true, 1),
                ],
                "executing native effect was reported free, closed or replaceable"
            );
        }
    }
}
