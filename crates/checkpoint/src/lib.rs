//! Bounded recovery DTOs and a pure, fenced durable-decision client.
//! Storage implementations are trusted to attest durability; this is not a runtime coordinator.
#![forbid(unsafe_code)]

use koral_types::*;
use std::{
    marker::PhantomData,
    sync::Arc,
    task::{Context, Poll},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Owner {
    pub job: JobId,
    pub generation: Generation,
    pub attempt: AttemptId,
    pub fence: u128,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ActorRole {
    Source,
    Writer,
    Committer,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreClaim {
    pub owner: Owner,
    pub checkpoint: CheckpointId,
    pub component: ComponentId,
    pub role: ActorRole,
    pub binding: Fingerprint,
    pub state: Fingerprint,
    pub manifest: Fingerprint,
}
/// Trusted storage/ownership port. Claim must atomically verify the current fenced
/// selection and record exclusive, one-time participant bootstrap for this attempt.
/// Validation must consult current authority, not a cached selection boolean.
/// Verify owner/fence, selected checkpoint and exact manifest/participant identity
/// before issuing a claim. Bound claim bookkeeping; repeated Recover calls cannot
/// grant a second bootstrap for the same owner/component/role. Implementations
/// are trusted ports, like CheckpointStore, not a defense against malicious Rust.
pub trait RestoreAuthority: Send + Sync + std::fmt::Debug {
    fn claim(&self, claim: &RestoreClaim) -> Result<(), Invalid>;
    fn validate(&self, claim: &RestoreClaim) -> Result<(), Invalid>;
}
/// Selected participant bootstrap permission. Neither Clone nor serializable;
/// only an authoritative Recover decision can create one.
#[derive(Debug)]
pub struct RestorePermit {
    claim: RestoreClaim,
    authority: Arc<dyn RestoreAuthority>,
}
impl RestorePermit {
    pub fn component(&self) -> ComponentId {
        self.claim.component
    }
    pub fn role(&self) -> ActorRole {
        self.claim.role
    }
    pub fn consume(
        self,
        owner: Owner,
        component: ComponentId,
        role: ActorRole,
        binding: Fingerprint,
        state: Fingerprint,
    ) -> Result<RestoreLease, Invalid> {
        if (owner, component, role, binding, state)
            != (
                self.claim.owner,
                self.claim.component,
                self.claim.role,
                self.claim.binding,
                self.claim.state,
            )
        {
            return Err(Invalid::Identity);
        }
        self.authority.claim(&self.claim)?;
        Ok(RestoreLease {
            claim: self.claim,
            authority: self.authority,
        })
    }
}
/// Non-cloneable live ownership of a selected participant restore. The factory
/// revalidates it immediately before any destructive reconciliation, including
/// deferred reconciliation after published pending commits resolve.
#[derive(Debug)]
pub struct RestoreLease {
    claim: RestoreClaim,
    authority: Arc<dyn RestoreAuthority>,
}
impl RestoreLease {
    pub fn validate_current(&self) -> Result<(), Invalid> {
        self.authority.validate(&self.claim)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryIdentity {
    pub job: JobId,
    pub generation: Generation,
    pub checkpoint: CheckpointId,
    pub component: ComponentId,
    pub implementation: ComponentType,
    pub captured_by: AttemptId,
    pub preparation: Option<PreparationId>,
    /// Connector-declared durable compatibility identity, not an exact attempt's
    /// credential/tuning fingerprint. Selected permits, leases and fencing remain
    /// mandatory; the connector validates its semantic projection.
    pub binding: Fingerprint,
    pub codec: CodecId,
    pub version: u32,
}
#[derive(Clone, Copy, Debug)]
pub struct RecoveryLimits {
    pub encoded: usize,
    pub inline: usize,
    pub references: usize,
    pub artifact_bytes: u64,
    pub commits: usize,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactRef {
    pub id: Fingerprint,
    pub digest: Fingerprint,
    pub bytes: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Payload {
    Inline(Vec<u8>),
    Artifacts(Vec<ArtifactRef>),
}

mod sealed {
    pub trait Sealed {}
}
pub trait RecoveryKind: sealed::Sealed + Clone + std::fmt::Debug {
    const TAG: u8;
}
macro_rules! kinds { ($($name:ident = $tag:literal),+) => {$ (
    #[derive(Clone, Debug)] pub struct $name;
    impl sealed::Sealed for $name {}
    impl RecoveryKind for $name { const TAG: u8 = $tag; }
)+}; }
kinds!(SourceState = 1, WriterState = 2, CommitMaterial = 3);
pub type SourceRecovery = Recovery<SourceState>;
pub type WriterRecovery = Recovery<WriterState>;
pub type Committable = Recovery<CommitMaterial>;

/// Validated, immutable envelope. Decode checks lengths before allocating payloads.
#[derive(Clone)]
pub struct Recovery<K: RecoveryKind> {
    identity: RecoveryIdentity,
    payload: Payload,
    digest: Fingerprint,
    kind: PhantomData<K>,
    required: Vec<CommitKey>,
}
impl<K: RecoveryKind> PartialEq for Recovery<K> {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity
            && self.payload == other.payload
            && self.required == other.required
    }
}
impl<K: RecoveryKind> Eq for Recovery<K> {}
impl<K: RecoveryKind> std::fmt::Debug for Recovery<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recovery")
            .field("identity", &self.identity)
            .field("payload", &"[redacted]")
            .field("digest", &self.digest)
            .finish()
    }
}
impl<K: RecoveryKind> Recovery<K> {
    pub fn new(
        identity: RecoveryIdentity,
        payload: Payload,
        limits: RecoveryLimits,
    ) -> Result<Self, Invalid> {
        Self::build(identity, payload, vec![], limits)
    }
    fn build(
        identity: RecoveryIdentity,
        payload: Payload,
        required: Vec<CommitKey>,
        limits: RecoveryLimits,
    ) -> Result<Self, Invalid> {
        if identity.version == 0 || (K::TAG == 3) != identity.preparation.is_some() {
            return Err(Invalid::Version);
        }
        validate_payload(&payload, limits)?;
        if required.len() > limits.commits || (K::TAG != 2 && !required.is_empty()) {
            return Err(Invalid::Bounds);
        }
        let mut seen = std::collections::BTreeSet::new();
        for key in &required {
            if key.job != identity.job
                || key.generation != identity.generation
                || key.checkpoint != identity.checkpoint
                || key.component != identity.component
                || key.binding != identity.binding
                || !seen.insert(key.preparation)
            {
                return Err(Invalid::Identity);
            }
        }
        let payload_len = match &payload {
            Payload::Inline(b) => b.len(),
            Payload::Artifacts(r) => r.len().checked_mul(72).ok_or(Invalid::Bounds)?,
        };
        if payload_len
            .checked_add(216)
            .and_then(|n| {
                required
                    .len()
                    .checked_mul(144)
                    .and_then(|m| n.checked_add(m))
            })
            .is_none_or(|n| n > limits.encoded)
        {
            return Err(Invalid::Bounds);
        }
        let mut value = Self {
            identity,
            payload,
            digest: Fingerprint::of(&[]),
            kind: PhantomData,
            required,
        };
        let bytes = value.body();
        if bytes
            .len()
            .checked_add(32)
            .is_none_or(|n| n > limits.encoded)
        {
            return Err(Invalid::Bounds);
        }
        value.digest = Fingerprint::of(&bytes);
        Ok(value)
    }
    pub fn identity(&self) -> &RecoveryIdentity {
        &self.identity
    }
    pub fn payload(&self) -> &Payload {
        &self.payload
    }
    pub fn digest(&self) -> Fingerprint {
        self.digest
    }
    pub fn required_commits(&self) -> &[CommitKey] {
        &self.required
    }
    pub fn check_limits(&self, limits: RecoveryLimits) -> Result<(), Invalid> {
        validate_payload(&self.payload, limits)?;
        if self.encoded_len() > limits.encoded || self.required.len() > limits.commits {
            return Err(Invalid::Bounds);
        }
        Ok(())
    }
    pub fn encoded_len(&self) -> usize {
        216 + self.required.len() * 144
            + match &self.payload {
                Payload::Inline(b) => b.len(),
                Payload::Artifacts(r) => r.len() * 72,
            }
    }
    fn body(&self) -> Vec<u8> {
        let i = &self.identity;
        let mut out = vec![2, K::TAG];
        for n in [
            i.job.0,
            i.generation.0,
            i.checkpoint.0,
            i.component.0,
            i.implementation.0,
            i.captured_by.0,
            i.codec.0,
        ] {
            out.extend_from_slice(&n.to_le_bytes());
        }
        out.extend_from_slice(&i.version.to_le_bytes());
        out.extend_from_slice(i.binding.bytes());
        out.push(u8::from(i.preparation.is_some()));
        out.extend_from_slice(&i.preparation.map_or(0, |p| p.0).to_le_bytes());
        out.extend_from_slice(&(self.required.len() as u64).to_le_bytes());
        for key in &self.required {
            encode_key(key, &mut out);
        }
        match &self.payload {
            Payload::Inline(bytes) => {
                out.push(0);
                out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                out.extend_from_slice(bytes);
            }
            Payload::Artifacts(refs) => {
                out.push(1);
                out.extend_from_slice(&(refs.len() as u64).to_le_bytes());
                for r in refs {
                    out.extend_from_slice(r.id.bytes());
                    out.extend_from_slice(r.digest.bytes());
                    out.extend_from_slice(&r.bytes.to_le_bytes());
                }
            }
        }
        out
    }
    pub fn encode(&self) -> Vec<u8> {
        let mut b = self.body();
        b.extend_from_slice(self.digest.bytes());
        b
    }
    /// `expected` identifies the historical capture, not the fresh execution attempt.
    pub fn decode(
        bytes: &[u8],
        expected: &RecoveryIdentity,
        limits: RecoveryLimits,
    ) -> Result<Self, Invalid> {
        let value = Self::inspect(bytes, limits)?;
        if value.identity() != expected {
            return Err(Invalid::Identity);
        }
        Ok(value)
    }
    /// Decode a manifest-carried envelope before resolving its registered component.
    /// Validates wire kind/version/integrity/bounds; the component still validates payload semantics.
    pub fn inspect(bytes: &[u8], limits: RecoveryLimits) -> Result<Self, Invalid> {
        if bytes.len() > limits.encoded || bytes.len() < 32 {
            return Err(Invalid::Bounds);
        }
        let (body, digest) = bytes.split_at(bytes.len() - 32);
        if Fingerprint::of(body).bytes() != digest {
            return Err(Invalid::Integrity);
        }
        let mut r = Reader(body);
        if r.u8()? != 2 || r.u8()? != K::TAG {
            return Err(Invalid::Version);
        }
        let job = JobId(r.u128()?);
        let generation = Generation(r.u128()?);
        let checkpoint = CheckpointId(r.u128()?);
        let component = ComponentId(r.u128()?);
        let implementation = ComponentType(r.u128()?);
        let captured_by = AttemptId(r.u128()?);
        let codec = CodecId(r.u128()?);
        let version = r.u32()?;
        let binding = fingerprint(r.take(32)?);
        let preparation = match r.u8()? {
            0 => {
                if r.u128()? != 0 {
                    return Err(Invalid::Identity);
                }
                None
            }
            1 => Some(PreparationId(r.u128()?)),
            _ => return Err(Invalid::Identity),
        };
        let identity = RecoveryIdentity {
            job,
            generation,
            checkpoint,
            component,
            implementation,
            captured_by,
            preparation,
            binding,
            codec,
            version,
        };
        if identity.version == 0 || (K::TAG == 3) != identity.preparation.is_some() {
            return Err(Invalid::Version);
        }
        let count = usize::try_from(r.u64()?).map_err(|_| Invalid::Bounds)?;
        if count > limits.commits || count.checked_mul(144).is_none_or(|n| n > r.0.len()) {
            return Err(Invalid::Bounds);
        }
        let mut required = Vec::with_capacity(count);
        for _ in 0..count {
            required.push(r.key()?);
        }
        let tag = r.u8()?;
        let n = usize::try_from(r.u64()?).map_err(|_| Invalid::Bounds)?;
        let payload = match tag {
            0 => {
                if n > limits.inline {
                    return Err(Invalid::Bounds);
                }
                Payload::Inline(r.take(n)?.to_vec())
            }
            1 => {
                if n > limits.references || n.checked_mul(72).is_none_or(|size| size > r.0.len()) {
                    return Err(Invalid::Bounds);
                }
                // Validate total artifact sizes before allocating a descriptor vector.
                let mut scan = Reader(r.0);
                let mut total = 0u64;
                for _ in 0..n {
                    scan.take(64)?;
                    total = total.checked_add(scan.u64()?).ok_or(Invalid::Bounds)?;
                }
                if total > limits.artifact_bytes {
                    return Err(Invalid::Bounds);
                }
                let mut refs = Vec::with_capacity(n);
                for _ in 0..n {
                    // Digests are wire values, not hashes of the wire digest.
                    let id = fingerprint(r.take(32)?);
                    let digest = fingerprint(r.take(32)?);
                    let bytes = r.u64()?;
                    refs.push(ArtifactRef { id, digest, bytes });
                }
                Payload::Artifacts(refs)
            }
            _ => return Err(Invalid::Version),
        };
        if !r.0.is_empty() {
            return Err(Invalid::Bounds);
        }
        Self::build(identity, payload, required, limits)
    }
}
impl WriterRecovery {
    /// Seal the exact preparation obligations into the writer envelope's integrity
    /// identity. A coordinator cannot omit/substitute materials while preserving this state digest.
    pub fn prepared(
        identity: RecoveryIdentity,
        payload: Payload,
        materials: &[Committable],
        limits: RecoveryLimits,
    ) -> Result<Self, Invalid> {
        if materials.is_empty() || materials.len() > limits.commits {
            return Err(Invalid::Bounds);
        }
        Self::build(
            identity,
            payload,
            materials.iter().map(Committable::key).collect(),
            limits,
        )
    }
}
fn encode_key(key: &CommitKey, out: &mut Vec<u8>) {
    for n in [
        key.job.0,
        key.generation.0,
        key.checkpoint.0,
        key.component.0,
        key.preparation.0,
    ] {
        out.extend_from_slice(&n.to_le_bytes());
    }
    out.extend_from_slice(key.binding.bytes());
    out.extend_from_slice(key.digest.bytes());
}
// Fingerprint has no unchecked constructor: wire digests use the explicit fixed-size conversion.
fn fingerprint(bytes: &[u8]) -> Fingerprint {
    Fingerprint::from_digest(bytes.try_into().expect("reader checked digest size"))
}
fn validate_payload(payload: &Payload, limits: RecoveryLimits) -> Result<(), Invalid> {
    match payload {
        Payload::Inline(b) if b.len() > limits.inline => Err(Invalid::Bounds),
        Payload::Artifacts(refs) => {
            if refs.len() > limits.references {
                return Err(Invalid::Bounds);
            }
            let total = refs
                .iter()
                .try_fold(0u64, |n, r| n.checked_add(r.bytes).ok_or(Invalid::Bounds))?;
            if total > limits.artifact_bytes {
                return Err(Invalid::Bounds);
            }
            Ok(())
        }
        _ => Ok(()),
    }
}
struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn key(&mut self) -> Result<CommitKey, Invalid> {
        Ok(CommitKey {
            job: JobId(self.u128()?),
            generation: Generation(self.u128()?),
            checkpoint: CheckpointId(self.u128()?),
            component: ComponentId(self.u128()?),
            preparation: PreparationId(self.u128()?),
            binding: fingerprint(self.take(32)?),
            digest: fingerprint(self.take(32)?),
        })
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], Invalid> {
        if n > self.0.len() {
            return Err(Invalid::Bounds);
        }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    fn u8(&mut self) -> Result<u8, Invalid> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32, Invalid> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().map_err(|_| Invalid::Bounds)?,
        ))
    }
    fn u64(&mut self) -> Result<u64, Invalid> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().map_err(|_| Invalid::Bounds)?,
        ))
    }
    fn u128(&mut self) -> Result<u128, Invalid> {
        Ok(u128::from_le_bytes(
            self.take(16)?.try_into().map_err(|_| Invalid::Bounds)?,
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CommitKey {
    pub job: JobId,
    pub generation: Generation,
    pub checkpoint: CheckpointId,
    pub component: ComponentId,
    pub preparation: PreparationId,
    pub binding: Fingerprint,
    pub digest: Fingerprint,
}
impl CommitKey {
    /// Storage decisions are exclusive by preparation identity, not by digest.
    /// Changing payload/checkpoint cannot create a second decision for a preparation.
    pub fn preparation_identity(&self) -> (JobId, Generation, ComponentId, PreparationId) {
        (self.job, self.generation, self.component, self.preparation)
    }
}
impl Committable {
    pub fn key(&self) -> CommitKey {
        let i = self.identity();
        CommitKey {
            job: i.job,
            generation: i.generation,
            checkpoint: i.checkpoint,
            component: i.component,
            preparation: i.preparation.expect("committable validated"),
            binding: i.binding,
            digest: self.digest(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParticipantRecord {
    Source(SourceRecovery),
    Writer(WriterRecovery),
}
impl ParticipantRecord {
    pub fn identity(&self) -> &RecoveryIdentity {
        match self {
            Self::Source(s) => s.identity(),
            Self::Writer(s) => s.identity(),
        }
    }
    pub fn digest(&self) -> Fingerprint {
        match self {
            Self::Source(s) => s.digest(),
            Self::Writer(s) => s.digest(),
        }
    }
    fn encoded_len(&self) -> usize {
        match self {
            Self::Source(s) => s.encoded_len(),
            Self::Writer(s) => s.encoded_len(),
        }
    }
    fn encode(&self) -> Vec<u8> {
        match self {
            Self::Source(s) => s.encode(),
            Self::Writer(s) => s.encode(),
        }
    }
    fn check_limits(&self, limits: RecoveryLimits) -> Result<(), Invalid> {
        match self {
            Self::Source(s) => s.check_limits(limits),
            Self::Writer(s) => s.check_limits(limits),
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub struct ManifestLimits {
    pub encoded: usize,
    pub participants: usize,
    pub materials: usize,
    pub recovery: RecoveryLimits,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    owner: Owner,
    checkpoint: CheckpointId,
    predecessor: Option<CheckpointId>,
    participants: Vec<ParticipantRecord>,
    commits: Vec<CommitKey>,
    materials: Vec<Committable>,
    encoded_len: usize,
}
impl Publication {
    pub fn new(
        owner: Owner,
        checkpoint: CheckpointId,
        predecessor: Option<CheckpointId>,
        participants: Vec<ParticipantRecord>,
        materials: Vec<Committable>,
        limits: ManifestLimits,
    ) -> Result<Self, Invalid> {
        if participants.is_empty()
            || participants.len() > limits.participants
            || materials.len() > limits.materials
            || predecessor.is_some_and(|p| p >= checkpoint)
        {
            return Err(Invalid::Bounds);
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut required = std::collections::BTreeSet::new();
        let mut encoded_len = 146usize;
        for p in &participants {
            let i = p.identity();
            if !seen.insert(i.component)
                || i.job != owner.job
                || i.generation != owner.generation
                || i.checkpoint != checkpoint
                || i.captured_by != owner.attempt
            {
                return Err(Invalid::Identity);
            }
            p.check_limits(limits.recovery)?;
            encoded_len = encoded_len
                .checked_add(9)
                .and_then(|n| n.checked_add(p.encoded_len()))
                .ok_or(Invalid::Bounds)?;
            if let ParticipantRecord::Writer(s) = p {
                required.extend(s.required_commits().iter().cloned());
            }
            if required.len() > limits.materials {
                return Err(Invalid::Bounds);
            }
        }
        let commits: Vec<_> = materials.iter().map(Committable::key).collect();
        let mut keys = std::collections::BTreeSet::new();
        for k in &commits {
            if k.job != owner.job
                || k.generation != owner.generation
                || k.checkpoint != checkpoint
                || !keys.insert((k.component, k.preparation))
                || !participants.iter().any(|p| {
                    p.identity().component == k.component && p.identity().binding == k.binding
                })
            {
                return Err(Invalid::Identity);
            }
        }
        if required != commits.iter().cloned().collect() {
            return Err(Invalid::State);
        }
        for material in &materials {
            material.check_limits(limits.recovery)?;
            encoded_len = encoded_len
                .checked_add(8)
                .and_then(|n| n.checked_add(material.encoded_len()))
                .ok_or(Invalid::Bounds)?;
        }
        if encoded_len > limits.encoded {
            return Err(Invalid::Bounds);
        }
        Ok(Self {
            owner,
            checkpoint,
            predecessor,
            participants,
            commits,
            materials,
            encoded_len,
        })
    }
    pub fn owner(&self) -> Owner {
        self.owner
    }
    pub fn checkpoint(&self) -> CheckpointId {
        self.checkpoint
    }
    pub fn predecessor(&self) -> Option<CheckpointId> {
        self.predecessor
    }
    pub fn participants(&self) -> &[ParticipantRecord] {
        &self.participants
    }
    pub fn commits(&self) -> &[CommitKey] {
        &self.commits
    }
    pub fn materials(&self) -> &[Committable] {
        &self.materials
    }
    pub fn encoded_len(&self) -> usize {
        self.encoded_len
    }
    /// Complete bounded immutable manifest, not live captures or a digest-only inventory.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![1];
        for n in [
            self.owner.job.0,
            self.owner.generation.0,
            self.owner.attempt.0,
            self.owner.fence,
            self.checkpoint.0,
        ] {
            out.extend_from_slice(&n.to_le_bytes());
        }
        out.push(u8::from(self.predecessor.is_some()));
        out.extend_from_slice(&self.predecessor.map_or(0, |p| p.0).to_le_bytes());
        out.extend_from_slice(&(self.participants.len() as u64).to_le_bytes());
        for record in &self.participants {
            out.push(match record {
                ParticipantRecord::Source(_) => 1,
                ParticipantRecord::Writer(_) => 2,
            });
            let bytes = record.encode();
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend(bytes);
        }
        out.extend_from_slice(&(self.materials.len() as u64).to_le_bytes());
        for material in &self.materials {
            let bytes = material.encode();
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend(bytes);
        }
        let digest = Fingerprint::of(&out);
        out.extend_from_slice(digest.bytes());
        debug_assert_eq!(out.len(), self.encoded_len);
        out
    }
    pub fn decode(bytes: &[u8], limits: ManifestLimits) -> Result<Self, Invalid> {
        if bytes.len() > limits.encoded || bytes.len() < 146 {
            return Err(Invalid::Bounds);
        }
        let (body, digest) = bytes.split_at(bytes.len() - 32);
        if Fingerprint::of(body).bytes() != digest {
            return Err(Invalid::Integrity);
        }
        let mut r = Reader(body);
        if r.u8()? != 1 {
            return Err(Invalid::Version);
        }
        let owner = Owner {
            job: JobId(r.u128()?),
            generation: Generation(r.u128()?),
            attempt: AttemptId(r.u128()?),
            fence: r.u128()?,
        };
        let checkpoint = CheckpointId(r.u128()?);
        let tag = r.u8()?;
        let prior = r.u128()?;
        let predecessor = match tag {
            0 if prior == 0 => None,
            1 => Some(CheckpointId(prior)),
            _ => return Err(Invalid::Identity),
        };
        let count = usize::try_from(r.u64()?).map_err(|_| Invalid::Bounds)?;
        if count > limits.participants || count.checked_mul(9).is_none_or(|n| n > r.0.len()) {
            return Err(Invalid::Bounds);
        }
        let mut participants = Vec::with_capacity(count);
        for _ in 0..count {
            let kind = r.u8()?;
            let len = usize::try_from(r.u64()?).map_err(|_| Invalid::Bounds)?;
            if len > limits.recovery.encoded {
                return Err(Invalid::Bounds);
            }
            let b = r.take(len)?;
            participants.push(match kind {
                1 => ParticipantRecord::Source(SourceRecovery::inspect(b, limits.recovery)?),
                2 => ParticipantRecord::Writer(WriterRecovery::inspect(b, limits.recovery)?),
                _ => return Err(Invalid::Version),
            });
        }
        let count = usize::try_from(r.u64()?).map_err(|_| Invalid::Bounds)?;
        if count > limits.materials || count.checked_mul(8).is_none_or(|n| n > r.0.len()) {
            return Err(Invalid::Bounds);
        }
        let mut materials = Vec::with_capacity(count);
        for _ in 0..count {
            let len = usize::try_from(r.u64()?).map_err(|_| Invalid::Bounds)?;
            if len > limits.recovery.encoded {
                return Err(Invalid::Bounds);
            }
            materials.push(Committable::inspect(r.take(len)?, limits.recovery)?);
        }
        if !r.0.is_empty() {
            return Err(Invalid::Bounds);
        }
        Self::new(
            owner,
            checkpoint,
            predecessor,
            participants,
            materials,
            limits,
        )
    }
}

/// Constructors are private. Only validated trusted-store outcomes issue this token.
/// A malicious storage adapter can lie about durability; Rust privacy is not disk proof.
/// ```compile_fail
/// use koral_checkpoint::CommitAuthorization;
/// let forged = CommitAuthorization { key: todo!(), owner: todo!(), predecessor: None };
/// ```
#[derive(Clone, Debug)]
pub struct CommitAuthorization {
    key: CommitKey,
    owner: Owner,
    predecessor: Option<CheckpointId>,
}
impl CommitAuthorization {
    pub fn validate(&self, material: &Committable, current: Owner) -> Result<(), Invalid> {
        if self.key != material.key() || self.owner != current {
            return Err(Invalid::Identity);
        }
        Ok(())
    }
    pub fn owner(&self) -> Owner {
        self.owner
    }
    pub fn predecessor(&self) -> Option<CheckpointId> {
        self.predecessor
    }
}
#[derive(Clone, Debug)]
pub struct AbandonAuthorization {
    key: CommitKey,
    owner: Owner,
}
impl AbandonAuthorization {
    pub fn owner(&self) -> Owner {
        self.owner
    }
    pub fn validate(&self, material: &Committable, current: Owner) -> Result<(), Invalid> {
        if self.key != material.key() || self.owner != current {
            return Err(Invalid::Identity);
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub enum StoreRequest {
    Publish(Publication),
    /// Authoritatively select the frontier and all retained unresolved commitments.
    /// No checkpoint ID or in-memory envelope is required after process loss.
    Recover {
        owner: Owner,
        bounds: RecoveryBounds,
    },
    Resolve {
        owner: Owner,
        checkpoint: CheckpointId,
    },
    Abandon {
        owner: Owner,
        key: CommitKey,
    },
    Acknowledge {
        owner: Owner,
        key: CommitKey,
    },
}
/// Trusted storage attestations must follow a fenced durable conditional decision.
/// Recover attests the authoritative frontier AND every unacknowledged historical
/// publication, with complete bounded envelopes and durable acknowledgements.
/// Resolve returns a retained publication for commit resolution, not a restore frontier.
#[derive(Clone, Debug)]
pub enum StoreReceipt {
    Recovered {
        owner: Owner,
        selected: Option<Publication>,
        pending: Vec<Publication>,
        acknowledged: Vec<CommitKey>,
        authority: Arc<dyn RestoreAuthority>,
    },
    Published {
        owner: Owner,
        publication: Publication,
    },
    Abandoned {
        owner: Owner,
        key: CommitKey,
    },
    Acknowledged {
        owner: Owner,
        key: CommitKey,
    },
    Missing,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreFailure {
    Bounds,
    Busy,
    Conflict,
    StaleFence,
    Ambiguous,
    Fatal,
}
impl std::fmt::Display for StoreFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for StoreFailure {}
pub trait CheckpointStore: Send {
    /// Full manifests are durable before publication acknowledgement. Recovery
    /// must select without a caller-supplied checkpoint ID. Enforce requested
    /// response bounds before loading/allocating; refuse rather than omit pending
    /// obligations. Reclaim references only after durable acknowledgements and
    /// exclusion from the selected frontier. Compact exclusive decisions outlive
    /// reclaimed manifests. Store adapters attest actual durability and fencing.
    /// Publication/abandonment are mutually exclusive for preparation_identity(),
    /// even if a caller supplies a different digest. Acknowledgement must preserve
    /// unresolved material across frontier advancement until safe reclamation.
    /// Busy/refused submission must return the request without effects.
    #[expect(
        clippy::result_large_err,
        reason = "Bounded control-plane refusal returns the original owned request without allocating a failure wrapper"
    )]
    fn submit(&mut self, request: StoreRequest) -> Result<(), (StoreRequest, StoreFailure)>;
    /// Pending registers a waker and retains the one accepted operation.
    fn poll_result(&mut self, cx: &mut Context<'_>) -> Poll<Result<StoreReceipt, StoreFailure>>;
}
#[derive(Debug)]
pub enum Decision {
    Recovered(Recovered),
    Published {
        publication: Publication,
        proof: PublicationProof,
        authorizations: Vec<CommitAuthorization>,
    },
    Abandoned(AbandonAuthorization),
    Acknowledged(CommitAcknowledgement),
    Missing,
}
#[derive(Clone, Copy, Debug)]
pub struct RecoveryBounds {
    pub manifests: usize,
    pub bytes: usize,
    pub materials: usize,
}
#[derive(Debug)]
pub struct AuthorizedCommit {
    pub material: Committable,
    pub authorization: CommitAuthorization,
}
/// Complete restart information, reconstructed only from a bounded trusted-store
/// receipt. Historical obligations survive frontier advancement until durable ack.
#[derive(Debug)]
pub struct Recovered {
    pub selected: Option<Publication>,
    pub proof: Option<PublicationProof>,
    pub commits: Vec<AuthorizedCommit>,
    pub acknowledgements: Vec<CommitAcknowledgement>,
    pub restores: Vec<RestorePermit>,
}
#[derive(Clone, Debug)]
pub struct PublicationProof {
    publication: Arc<Publication>,
    owner: Owner,
}
impl PublicationProof {
    pub fn publication(&self) -> &Publication {
        &self.publication
    }
    pub fn validate_capture(
        &self,
        owner: Owner,
        checkpoint: CheckpointId,
        component: ComponentId,
        digest: Fingerprint,
    ) -> Result<(), Invalid> {
        if self.owner != owner
            || self.publication.checkpoint != checkpoint
            || !self
                .publication
                .participants
                .iter()
                .any(|p| p.identity().component == component && p.digest() == digest)
        {
            return Err(Invalid::Identity);
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct CommitAcknowledgement {
    key: CommitKey,
    owner: Owner,
}
/// Explicit continuation proof; construction requires acknowledgement of every
/// published committable. Profiles may impose this conservative epoch gate.
#[derive(Clone, Debug)]
pub struct EpochRelease {
    proof: PublicationProof,
}
impl EpochRelease {
    pub fn new(proof: PublicationProof, acks: &[CommitAcknowledgement]) -> Result<Self, Invalid> {
        if !proof.publication.commits.iter().all(|key| {
            acks.iter()
                .any(|ack| &ack.key == key && ack.owner == proof.owner)
        }) {
            return Err(Invalid::State);
        }
        Ok(Self { proof })
    }
    pub fn validate(
        &self,
        owner: Owner,
        checkpoint: CheckpointId,
        component: ComponentId,
        digest: Fingerprint,
    ) -> Result<(), Invalid> {
        self.proof
            .validate_capture(owner, checkpoint, component, digest)
    }
}
/// One outstanding bounded storage request. Ambiguity poisons this client; a fresh
/// attempt must resolve the authoritative store, never infer rollback from absence locally.
pub struct Decisions<S> {
    store: S,
    pending: Option<StoreRequest>,
    poisoned: bool,
}
impl<S: CheckpointStore> Decisions<S> {
    pub fn new(store: S) -> Self {
        Self {
            store,
            pending: None,
            poisoned: false,
        }
    }
    #[expect(
        clippy::result_large_err,
        reason = "Preserve bounded owned requests on no-effect refusal without an extra failure allocation"
    )]
    pub fn submit(&mut self, request: StoreRequest) -> Result<(), (StoreRequest, StoreFailure)> {
        if let StoreRequest::Abandon { owner, key } | StoreRequest::Acknowledge { owner, key } =
            &request
            && (key.job != owner.job || key.generation != owner.generation)
        {
            return Err((request, StoreFailure::Conflict));
        }
        if self.poisoned {
            return Err((request, StoreFailure::Fatal));
        }
        if self.pending.is_some() {
            return Err((request, StoreFailure::Busy));
        }
        if let Err((request, failure)) = self.store.submit(request.clone()) {
            if matches!(failure, StoreFailure::Ambiguous | StoreFailure::Fatal) {
                self.poisoned = true;
            }
            return Err((request, failure));
        }
        self.pending = Some(request);
        Ok(())
    }
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Decision, StoreFailure>> {
        if self.poisoned {
            return Poll::Ready(Err(StoreFailure::Fatal));
        }
        let Some(request) = self.pending.as_ref() else {
            return Poll::Ready(Err(StoreFailure::Conflict));
        };
        let receipt = match self.store.poll_result(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(r) => r,
        };
        let result = receipt.and_then(|receipt| validate_receipt(request, receipt));
        self.pending = None;
        if result.is_err() {
            self.poisoned = true;
        }
        Poll::Ready(result)
    }
}
fn validate_receipt(
    request: &StoreRequest,
    receipt: StoreReceipt,
) -> Result<Decision, StoreFailure> {
    match (request, receipt) {
        (
            StoreRequest::Recover { owner, bounds },
            StoreReceipt::Recovered {
                owner: actual,
                selected,
                pending,
                acknowledged,
                authority,
            },
        ) if *owner == actual => {
            recover_decision(actual, selected, pending, acknowledged, *bounds, authority)
                .map(Decision::Recovered)
        }
        (StoreRequest::Publish(expected), StoreReceipt::Published { owner, publication })
            if expected == &publication && owner == expected.owner =>
        {
            publish_decision(owner, publication)
        }
        (
            StoreRequest::Resolve { owner, checkpoint },
            StoreReceipt::Published {
                owner: actual,
                publication,
            },
        ) if owner == &actual
            && publication.owner.job == owner.job
            && publication.owner.generation == owner.generation
            && publication.checkpoint == *checkpoint
            && publication.owner.fence <= owner.fence =>
        {
            publish_decision(actual, publication)
        }
        (
            StoreRequest::Abandon { owner, key },
            StoreReceipt::Abandoned {
                owner: actual,
                key: found,
            },
        ) if owner == &actual && key == &found => Ok(Decision::Abandoned(AbandonAuthorization {
            key: found,
            owner: actual,
        })),
        (
            StoreRequest::Acknowledge { owner, key },
            StoreReceipt::Acknowledged {
                owner: actual,
                key: found,
            },
        ) if owner == &actual && key == &found => {
            Ok(Decision::Acknowledged(CommitAcknowledgement {
                key: found,
                owner: actual,
            }))
        }
        (StoreRequest::Resolve { .. }, StoreReceipt::Missing) => Ok(Decision::Missing),
        _ => Err(StoreFailure::Conflict),
    }
}
fn recover_decision(
    owner: Owner,
    selected: Option<Publication>,
    pending: Vec<Publication>,
    acknowledged: Vec<CommitKey>,
    bounds: RecoveryBounds,
    authority: Arc<dyn RestoreAuthority>,
) -> Result<Recovered, StoreFailure> {
    if pending
        .len()
        .checked_add(usize::from(selected.is_some()))
        .is_none_or(|n| n > bounds.manifests)
        || acknowledged.len() > bounds.materials
    {
        return Err(StoreFailure::Conflict);
    }
    let mut bytes = 0usize;
    let mut count = 0usize;
    for p in selected.iter().chain(&pending) {
        if p.owner.job != owner.job
            || p.owner.generation != owner.generation
            || p.owner.fence > owner.fence
            || selected
                .as_ref()
                .is_some_and(|s| p.checkpoint > s.checkpoint)
        {
            return Err(StoreFailure::Conflict);
        }
        bytes = bytes
            .checked_add(p.encoded_len())
            .ok_or(StoreFailure::Conflict)?;
        count = count
            .checked_add(p.materials.len())
            .ok_or(StoreFailure::Conflict)?;
        if bytes > bounds.bytes || count > bounds.materials {
            return Err(StoreFailure::Conflict);
        }
    }
    let mut known = std::collections::BTreeMap::new();
    for p in selected.iter().chain(&pending) {
        for material in &p.materials {
            if let Some(old) = known.insert(material.key(), (material, p.predecessor))
                && old.0 != material
            {
                return Err(StoreFailure::Conflict);
            }
        }
    }
    let mut acked = std::collections::BTreeSet::new();
    for key in &acknowledged {
        if !known.contains_key(key) || !acked.insert(key.clone()) {
            return Err(StoreFailure::Conflict);
        }
    }
    let commits = known
        .into_iter()
        .filter(|(key, _)| !acked.contains(key))
        .map(|(key, (material, predecessor))| AuthorizedCommit {
            material: material.clone(),
            authorization: CommitAuthorization {
                key,
                owner,
                predecessor,
            },
        })
        .collect();
    let acknowledgements = acknowledged
        .into_iter()
        .map(|key| CommitAcknowledgement { key, owner })
        .collect();
    if selected.is_none() && !pending.is_empty() {
        return Err(StoreFailure::Conflict);
    }
    let proof = selected.as_ref().map(|p| PublicationProof {
        publication: Arc::new(p.clone()),
        owner,
    });
    let restores = selected
        .iter()
        .flat_map(|publication| {
            let manifest = Fingerprint::of(&publication.encode());
            publication.participants().iter().map(move |record| {
                let role = match record {
                    ParticipantRecord::Source(_) => ActorRole::Source,
                    ParticipantRecord::Writer(_) => ActorRole::Writer,
                };
                RestoreClaim {
                    owner,
                    checkpoint: publication.checkpoint(),
                    component: record.identity().component,
                    role,
                    binding: record.identity().binding,
                    state: record.digest(),
                    manifest,
                }
            })
        })
        .map(|claim| RestorePermit {
            claim,
            authority: authority.clone(),
        })
        .collect();
    Ok(Recovered {
        selected,
        proof,
        commits,
        acknowledgements,
        restores,
    })
}
fn publish_decision(owner: Owner, publication: Publication) -> Result<Decision, StoreFailure> {
    let authorizations = publication
        .commits
        .iter()
        .map(|key| CommitAuthorization {
            key: key.clone(),
            owner,
            predecessor: publication.predecessor,
        })
        .collect();
    let proof = PublicationProof {
        publication: Arc::new(publication.clone()),
        owner,
    };
    Ok(Decision::Published {
        publication,
        proof,
        authorizations,
    })
}
