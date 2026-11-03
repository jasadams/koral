// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Rust ownership, Koral authorization, bounded admission and explicit retry.
//! Port of Flink CommitterOperator and its checkpoint collection/retry collaborators.
//! See the crate README for pinned sources, test mappings and integration obligations.

use koral_checkpoint::*;
use koral_operator_api::*;
use koral_types::*;
use std::{
    collections::VecDeque,
    task::{Context, Poll, Waker},
};

#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    pub materials: usize,
    /// Caps input manifest/list bytes and retained envelope bytes, not native resources.
    pub bytes: usize,
    /// Includes the first accepted attempt. Busy does not consume an attempt.
    pub attempts: u32,
}

#[derive(Debug)]
pub enum Materials {
    Published {
        publication: Publication,
        authorizations: Vec<CommitAuthorization>,
    },
    /// Complete Decision::Recovered list/frontier, never remembered IDs or permission.
    Recovered {
        frontier: Option<CheckpointId>,
        commits: Vec<AuthorizedCommit>,
    },
}

/// Decision evidence for ONE exact actor; coordinator retains other actors' obligations.
#[derive(Debug)]
pub struct Batch {
    pub actor: ActorId,
    pub materials: Materials,
}

#[derive(Debug)]
pub enum Admission {
    Accepted,
    Busy(Batch),
    Refused { input: Batch, reason: Refusal },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retry {
    pub actor: ActorId,
    pub operation: OperationId,
    pub key: CommitKey,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    Participant(AttemptFailure),
    Refused(Refusal),
    Resolution(ResolutionClass, Option<Diagnostic>),
    RetryExhausted(Option<Diagnostic>),
    Protocol,
    OperationsExhausted,
}
impl Failure {
    pub fn diagnostic(&self) -> Option<&Diagnostic> {
        match self {
            Self::Participant(error) => error.diagnostic(),
            Self::Refused(reason) => reason.diagnostic(),
            Self::Resolution(_, diagnostic) | Self::RetryExhausted(diagnostic) => {
                diagnostic.as_ref()
            }
            _ => None,
        }
    }
}

/// Ownership of the material AND its durable-ack obligation transfers on delivery.
/// The recipient must retain it until Decisions acknowledges the exact key. This
/// is neither a durable acknowledgement nor an epoch-release proof.
#[derive(Debug)]
pub struct Completion {
    pub actor: ActorId,
    pub operation: OperationId,
    pub commit: AuthorizedCommit,
    pub already_committed: bool,
}

#[derive(Debug)]
pub enum Event {
    Ready,
    Completed(Box<Completion>),
    /// Runtime must arrange a timer/control and explicitly call next_attempt.
    RetryNeeded {
        retry: Box<Retry>,
        attempts: u32,
    },
    Finished(OperationId),
}

/// Handoff inventory. Receiver must join the participant's native work, not resubmit it.
#[derive(Debug)]
pub struct Outstanding {
    pub actor: ActorId,
    pub resolution: Option<OperationId>,
    pub finish: Option<OperationId>,
    pub commits: Vec<AuthorizedCommit>,
}

pub struct CommitterOperator<C> {
    committer: C,
    actor: ActorId,
    binding: Fingerprint,
    bounds: Bounds,
    pending: VecDeque<AuthorizedCommit>,
    bytes: usize,
    initialized: bool,
    frontier: Option<CheckpointId>,
    last_operation: u128,
    active: Option<OperationId>,
    retry: Option<Retry>,
    attempts: u32,
    finish: Option<OperationId>,
    closing: bool,
    closed: Option<CloseReport>,
    failure: Option<Failure>,
    waker: Option<Waker>,
}

impl<C: Committer> CommitterOperator<C> {
    /// Composition supplies the participant constructed for this full ActorId.
    /// Its private callback registration must enforce that identity (Notice has
    /// no actor field). No old participant may be rebound to a replacement driver.
    pub fn new(
        committer: C,
        actor: ActorId,
        binding: Fingerprint,
        bounds: Bounds,
    ) -> Result<Self, Invalid> {
        if actor.role != ActorRole::Committer {
            return Err(Invalid::Identity);
        }
        if bounds.materials == 0 || bounds.bytes == 0 || bounds.attempts == 0 {
            return Err(Invalid::Bounds);
        }
        Ok(Self {
            committer,
            actor,
            binding,
            bounds,
            pending: VecDeque::new(),
            bytes: 0,
            initialized: false,
            frontier: None,
            last_operation: 0,
            active: None,
            retry: None,
            attempts: 0,
            finish: None,
            closing: false,
            closed: None,
            failure: None,
            waker: None,
        })
    }

    pub fn failure(&self) -> Option<&Failure> {
        self.failure.as_ref()
    }
    pub fn pending(&self) -> impl Iterator<Item = &AuthorizedCommit> {
        self.pending.iter()
    }

    pub fn admit(&mut self, input: Batch) -> Admission {
        let refusal = if input.actor != self.actor {
            Some(Refusal::Invalid(Invalid::Identity))
        } else if self.closing {
            Some(Refusal::Closed)
        } else if self.failure.is_some() || self.committer.status() == Lifecycle::Poisoned {
            Some(Refusal::NotReady)
        } else {
            None
        };
        if let Some(reason) = refusal {
            return Admission::Refused { input, reason };
        }
        let (frontier, count, bytes) = match self.validate(&input.materials) {
            Ok(v) => v,
            Err(e) => {
                return Admission::Refused {
                    input,
                    reason: Refusal::Invalid(e),
                };
            }
        };
        if self
            .pending
            .len()
            .checked_add(count)
            .is_none_or(|n| n > self.bounds.materials)
            || self
                .bytes
                .checked_add(bytes)
                .is_none_or(|n| n > self.bounds.bytes)
        {
            return Admission::Busy(input);
        }
        let mut commits: Vec<_> = match input.materials {
            Materials::Published {
                publication,
                authorizations,
            } => publication
                .materials()
                .iter()
                .cloned()
                .zip(authorizations)
                .map(|(material, authorization)| AuthorizedCommit {
                    material,
                    authorization,
                })
                .collect(),
            Materials::Recovered { commits, .. } => commits,
        };
        commits.retain(|c| c.material.identity().component == self.actor.component);
        commits.sort_by_key(|c| c.material.key());
        self.pending.extend(commits);
        self.bytes += bytes;
        self.frontier = frontier;
        self.initialized = true;
        self.wake();
        Admission::Accepted
    }

    fn validate(
        &self,
        materials: &Materials,
    ) -> Result<(Option<CheckpointId>, usize, usize), Invalid> {
        let (frontier, len, encoded) = match materials {
            Materials::Published {
                publication,
                authorizations,
            } => {
                if publication.materials().len() != authorizations.len() {
                    return Err(Invalid::State);
                }
                if publication.owner().job != self.actor.owner.job
                    || publication.owner().generation != self.actor.owner.generation
                    || publication.predecessor() != self.frontier
                    || self.frontier.is_some_and(|p| publication.checkpoint() <= p)
                    || (publication.materials().is_empty()
                        && publication.owner() != self.actor.owner)
                {
                    return Err(Invalid::Identity);
                }
                (
                    Some(publication.checkpoint()),
                    authorizations.len(),
                    publication.encoded_len(),
                )
            }
            Materials::Recovered { frontier, commits } => {
                if self.initialized || (frontier.is_none() && !commits.is_empty()) {
                    return Err(Invalid::State);
                }
                let encoded = commits.iter().try_fold(0usize, |n, c| {
                    n.checked_add(c.material.encoded_len())
                        .ok_or(Invalid::Bounds)
                })?;
                (*frontier, commits.len(), encoded)
            }
        };
        if len > self.bounds.materials || encoded > self.bounds.bytes {
            return Err(Invalid::Bounds);
        }
        let mut seen = std::collections::BTreeSet::new();
        let (mut count, mut bytes) = (0usize, 0usize);
        let mut check = |material: &Committable, authorization: &CommitAuthorization| {
            authorization.validate(material, self.actor.owner)?;
            let key = material.key();
            if key.job != self.actor.owner.job
                || key.generation != self.actor.owner.generation
                || frontier.is_none_or(|f| key.checkpoint > f)
                || !seen.insert(key.preparation_identity())
                || self
                    .pending
                    .iter()
                    .any(|c| c.material.key().preparation_identity() == key.preparation_identity())
            {
                return Err(Invalid::Identity);
            }
            if key.component == self.actor.component {
                if key.binding != self.binding {
                    return Err(Invalid::Identity);
                }
                count += 1;
                bytes += material.encoded_len(); // bounded by the checked complete input above
            }
            Ok(())
        };
        match materials {
            Materials::Published {
                publication,
                authorizations,
            } => {
                for (material, auth) in publication.materials().iter().zip(authorizations) {
                    if auth.predecessor() != publication.predecessor() {
                        return Err(Invalid::Identity);
                    }
                    check(material, auth)?;
                }
            }
            Materials::Recovered { commits, .. } => {
                for c in commits {
                    check(&c.material, &c.authorization)?;
                }
            }
        }
        Ok((frontier, count, bytes))
    }

    pub fn next_attempt(&mut self, retry: &Retry) -> Result<(), Refusal> {
        if self.closing || self.failure.is_some() {
            return Err(Refusal::NotReady);
        }
        if self.retry.as_ref() != Some(retry) {
            return Err(Refusal::Invalid(Invalid::Identity));
        }
        self.retry = None;
        self.wake();
        Ok(())
    }

    /// At most one submission and one notice per call; never loops on Retryable,
    /// Busy, Ready or a connector error. Pending always registers a wake target.
    pub fn poll_event(&mut self, cx: &mut Context<'_>) -> Poll<Result<Event, Failure>> {
        self.waker = Some(cx.waker().clone());
        if self.failure.is_some() {
            return Poll::Pending;
        }
        if !self.closing
            && self.active.is_none()
            && self.retry.is_none()
            && !self.pending.is_empty()
            && self.committer.status() == Lifecycle::Ready
        {
            let operation = match self.operation() {
                Ok(op) => op,
                Err(e) => return self.fail(e),
            };
            let commit = &self.pending[0];
            let request = ResolutionRequest {
                operation,
                resolution: Resolution::Commit {
                    material: commit.material.clone(),
                    authorization: commit.authorization.clone(),
                },
            };
            match self.committer.submit_resolution(request) {
                Submit::Accepted(actual) if actual == operation => {
                    self.active = Some(operation);
                    self.attempts += 1;
                }
                Submit::Accepted(_) => {
                    self.active = Some(operation);
                    return self.fail(Failure::Protocol);
                }
                Submit::Busy(_) => return Poll::Ready(Ok(self.wait_retry(operation))),
                Submit::Refused { reason, .. } => return self.fail(Failure::Refused(reason)),
            }
        }
        match self.committer.poll_notice(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => self.fail(Failure::Participant(e)),
            Poll::Ready(Ok(Notice::Ready)) => Poll::Ready(Ok(Event::Ready)),
            Poll::Ready(Ok(Notice::Controlled(operation))) if self.finish == Some(operation) => {
                self.finish = None;
                Poll::Ready(Ok(Event::Finished(operation)))
            }
            Poll::Ready(Ok(Notice::Resolved {
                operation,
                key,
                resolution,
            })) => {
                if self.active != Some(operation)
                    || self.pending.front().is_none_or(|c| c.material.key() != key)
                {
                    return self.fail(Failure::Protocol);
                }
                self.active = None;
                match resolution.class() {
                    ResolutionClass::Committed | ResolutionClass::AlreadyCommitted => {
                        let commit = self.pending.pop_front().expect("validated active material");
                        self.bytes -= commit.material.encoded_len();
                        self.attempts = 0;
                        Poll::Ready(Ok(Event::Completed(Box::new(Completion {
                            actor: self.actor,
                            operation,
                            commit,
                            already_committed: resolution.class()
                                == ResolutionClass::AlreadyCommitted,
                        }))))
                    }
                    ResolutionClass::Retryable if self.attempts < self.bounds.attempts => {
                        Poll::Ready(Ok(self.wait_retry(operation)))
                    }
                    ResolutionClass::Retryable => {
                        self.fail(Failure::RetryExhausted(resolution.diagnostic().cloned()))
                    }
                    class => {
                        self.fail(Failure::Resolution(class, resolution.diagnostic().cloned()))
                    }
                }
            }
            Poll::Ready(Ok(_)) => self.fail(Failure::Protocol),
        }
    }

    fn wait_retry(&mut self, operation: OperationId) -> Event {
        let retry = Retry {
            actor: self.actor,
            operation,
            key: self.pending[0].material.key(),
        };
        self.retry = Some(retry.clone());
        Event::RetryNeeded {
            retry: Box::new(retry),
            attempts: self.attempts,
        }
    }
    fn operation(&mut self) -> Result<OperationId, Failure> {
        self.last_operation = self
            .last_operation
            .checked_add(1)
            .ok_or(Failure::OperationsExhausted)?;
        Ok(OperationId(self.last_operation))
    }
    fn fail(&mut self, failure: Failure) -> Poll<Result<Event, Failure>> {
        self.failure.get_or_insert(failure.clone());
        Poll::Ready(Err(failure))
    }
    fn wake(&mut self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    pub fn request_cancel(&mut self, reason: CancelReason) {
        self.closing = true;
        self.committer.request_cancel(reason);
        self.wake();
    }

    /// Freeze dispatch, but never resolve or discard queued obligations. Even on
    /// refusal the generated operation is not reused. Refusal returns ActorId.
    pub fn finish(&mut self, actor: ActorId) -> Submit<ActorId> {
        if actor != self.actor {
            return Submit::Refused {
                input: actor,
                reason: Refusal::Invalid(Invalid::Identity),
            };
        }
        if self.closing {
            return Submit::Refused {
                input: actor,
                reason: Refusal::Closed,
            };
        }
        let operation = match self.operation() {
            Ok(op) => op,
            Err(e) => {
                self.failure.get_or_insert(e);
                return Submit::Refused {
                    input: actor,
                    reason: Refusal::NotReady,
                };
            }
        };
        match self.committer.finish(operation) {
            Submit::Accepted(actual) => {
                self.closing = true;
                self.finish = Some(operation);
                if actual != operation {
                    self.failure.get_or_insert(Failure::Protocol);
                }
                self.wake();
                Submit::Accepted(operation)
            }
            Submit::Busy(_) => Submit::Busy(actor),
            Submit::Refused { reason, .. } => Submit::Refused {
                input: actor,
                reason,
            },
        }
    }

    /// Only delegates joining to the participant. Closed is independent of any
    /// latched failure and of serialized obligations still retained here.
    pub fn poll_closed(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<CloseReport, AttemptFailure>> {
        self.closing = true;
        if let Some(report) = self.closed {
            return Poll::Ready(Ok(report));
        }
        let result = self.committer.poll_closed(cx);
        if let Poll::Ready(Ok(report)) = result {
            self.closed = Some(report);
        }
        if let Poll::Ready(Err(ref e)) = result {
            self.failure.get_or_insert(Failure::Participant(e.clone()));
        }
        result
    }

    /// Transfer, never silently clear, ALL remaining descriptors and the live
    /// participant. Drop itself is not commit/abandon/ack; cold recovery still
    /// obtains unacknowledged material from the authoritative store.
    pub fn into_parts(self) -> (C, Outstanding) {
        (
            self.committer,
            Outstanding {
                actor: self.actor,
                resolution: self.active,
                finish: self.finish,
                commits: self.pending.into_iter().collect(),
            },
        )
    }
}
