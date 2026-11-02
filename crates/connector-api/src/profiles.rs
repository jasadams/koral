//! Bounded complete offerings and job requirements, without enum-order semantics.
use super::*;

pub const MAX_PROFILES: usize = 16;
/// Sum of prerequisite UTF-8 and key-ID logical bytes per profile. Collection
/// counts are separately capped (16 prerequisites, 64 keys); allocator overhead
/// is not part of this logical description budget.
pub const MAX_PROFILE_BYTES: usize = 4096;

mod sealed {
    pub trait Sealed {}
}
pub trait CapabilityProfile: sealed::Sealed + Clone + std::fmt::Debug + PartialEq {
    fn validate_profile(&self, schema: &BoundSchema) -> Result<(), Invalid>;
    fn prerequisites(&self) -> &[Requirement];
    /// Canonical v2 role-tagged profile encoding. Called only after validation by
    /// the binding/description constructors; does not assert prerequisites.
    #[doc(hidden)]
    fn encode_identity(&self, out: &mut Vec<u8>) -> Result<(), Invalid>;
}
fn bounds(requirements: &[Requirement], changes: &ChangeMode) -> Result<(), Invalid> {
    let keys = match changes {
        ChangeMode::Append => 0,
        ChangeMode::KeyedUpsert(keys) | ChangeMode::CompleteReplace(keys) => keys.len(),
    };
    if requirements.len() > 16 || keys > 64 {
        return Err(Invalid::Bounds);
    }
    let key_bytes = keys.checked_mul(16).ok_or(Invalid::Bounds)?;
    let bytes = requirements
        .iter()
        .try_fold(key_bytes, |n, r| {
            n.checked_add(r.name.len())?.checked_add(r.value.len())
        })
        .ok_or(Invalid::Bounds)?;
    if bytes > MAX_PROFILE_BYTES {
        return Err(Invalid::Bounds);
    }
    let mut names = std::collections::BTreeSet::new();
    if requirements
        .iter()
        .any(|r| r.name.is_empty() || !names.insert(&r.name))
    {
        return Err(Invalid::Identity);
    }
    Ok(())
}
impl sealed::Sealed for SourceProfile {}
impl CapabilityProfile for SourceProfile {
    fn validate_profile(&self, schema: &BoundSchema) -> Result<(), Invalid> {
        bounds(&self.prerequisites, &self.changes)?;
        check_keys(&self.changes, schema)?;
        if self.replay != Replay::None
            && (!self.capture || self.identities == IdentitySupport::AttemptLocal)
        {
            return Err(Invalid::Unsupported);
        }
        Ok(())
    }
    fn prerequisites(&self) -> &[Requirement] {
        &self.prerequisites
    }
    fn encode_identity(&self, out: &mut Vec<u8>) -> Result<(), Invalid> {
        bounds(&self.prerequisites, &self.changes)?;
        out.push(0); // source role
        out.push(identity::representation(self.recovery));
        out.push(match self.boundedness {
            Boundedness::Bounded => 0,
            Boundedness::Unbounded => 1,
        });
        out.push(match self.replay {
            Replay::None => 0,
            Replay::StableInputRequired => 1,
            Replay::RetainedLogRequired => 2,
        });
        identity::changes(&self.changes, out);
        out.push(match self.identities {
            IdentitySupport::AttemptLocal => 0,
            IdentitySupport::ReplayStableGenerated => 1,
            IdentitySupport::PreservedExternal => 2,
        });
        out.push(match self.clocks {
            ClockSupport::None => 0,
            ClockSupport::PreservedTrigger => 1,
            ClockSupport::PreservedTriggerAndProgress => 2,
        });
        out.push(u8::from(self.capture));
        identity::prerequisites(&self.prerequisites, out);
        Ok(())
    }
}
impl sealed::Sealed for SinkProfile {}
impl CapabilityProfile for SinkProfile {
    fn validate_profile(&self, schema: &BoundSchema) -> Result<(), Invalid> {
        bounds(&self.prerequisites, &self.changes)?;
        check_keys(&self.changes, schema)?;
        self.validate()
    }
    fn prerequisites(&self) -> &[Requirement] {
        &self.prerequisites
    }
    fn encode_identity(&self, out: &mut Vec<u8>) -> Result<(), Invalid> {
        bounds(&self.prerequisites, &self.changes)?;
        out.push(1); // sink role
        out.push(identity::representation(self.recovery));
        identity::changes(&self.changes, out);
        out.push(u8::from(self.recoverable_writer));
        out.push(match self.commitment {
            Commitment::None => 0,
            Commitment::RecoverableMarker => 1,
            Commitment::RecoverableTransaction => 2,
        });
        out.push(match self.visibility {
            Visibility::NonTransactional => 0,
            Visibility::AtomicPerPreparation => 1,
        });
        out.push(match self.durability {
            Durability::Process => 0,
            Durability::Host => 1,
            Durability::SharedExternal => 2,
        });
        out.push(match self.fencing {
            Fencing::ExclusiveOwner => 0,
            Fencing::ExternalProducer => 1,
        });
        out.push(u8::from(self.gate_until_acknowledged));
        identity::prerequisites(&self.prerequisites, out);
        Ok(())
    }
}

pub(super) fn offered_contains<P: CapabilityProfile>(
    requested: &P,
    offered: &[P],
    schema: &BoundSchema,
) -> Result<bool, Invalid> {
    if offered.len() > MAX_PROFILES {
        return Err(Invalid::Bounds);
    }
    let mut wanted = Vec::new();
    requested.encode_identity(&mut wanted)?;
    let mut seen = std::collections::BTreeSet::new();
    let mut found = false;
    for profile in offered {
        profile.validate_profile(schema)?;
        let mut bytes = Vec::new();
        profile.encode_identity(&mut bytes)?;
        found |= bytes == wanted;
        if !seen.insert(bytes) {
            return Err(Invalid::Identity);
        }
    }
    Ok(found)
}

/// Immutable deterministic profile identity seals exact configuration, definition,
/// schema and complete combination. Not an assertion of external prerequisites.
///
/// ```compile_fail
/// use koral_connector_api::OfferedProfile;
/// fn mutate<P>(selection: &mut OfferedProfile<P>) {
///     selection.id = koral_types::Fingerprint::of(b"forged");
/// }
/// ```
#[derive(Clone, Debug)]
pub struct OfferedProfile<P> {
    id: Fingerprint,
    profile: P,
}
impl<P> OfferedProfile<P> {
    pub fn id(&self) -> Fingerprint {
        self.id
    }
    pub fn profile(&self) -> &P {
        &self.profile
    }
}
#[derive(Clone, Debug)]
pub struct OfferedProfiles<P> {
    entries: Vec<OfferedProfile<P>>,
}
impl<P: CapabilityProfile> OfferedProfiles<P> {
    /// Called by definitions after their config/schema validation. Duplicates and
    /// excess descriptions refuse, never truncate or synthesize cross-products.
    pub fn new(
        identity: BindingIdentity,
        config: &ValidatedConfig,
        schema: &Arc<BoundSchema>,
        profiles: Vec<P>,
    ) -> Result<Self, Invalid> {
        if profiles.len() > MAX_PROFILES {
            return Err(Invalid::Bounds);
        }
        let mut entries: Vec<OfferedProfile<P>> = Vec::new();
        for profile in profiles {
            profile.validate_profile(schema)?;
            if entries.iter().any(|entry| entry.profile == profile) {
                return Err(Invalid::Identity);
            }
            let id = descriptor(
                identity.clone(),
                config.clone(),
                schema.clone(),
                profile.clone(),
            )?
            .fingerprint();
            if entries.iter().any(|entry| entry.id == id) {
                return Err(Invalid::Identity);
            }
            entries.push(OfferedProfile { id, profile });
        }
        Ok(Self { entries })
    }
    pub fn entries(&self) -> &[OfferedProfile<P>] {
        &self.entries
    }
    /// Validate an immutable selection against freshly computed offerings.
    pub fn check(&self, selection: &OfferedProfile<P>) -> Result<(), Invalid> {
        // Identity seals the canonical complete profile. Structural Vec equality
        // would incorrectly make prerequisite-set order observable here.
        if self.entries.iter().any(|p| p.id == selection.id) {
            Ok(())
        } else {
            Err(Invalid::Identity)
        }
    }
}

/// Generic job constraints. `None` means unconstrained, not a delivery downgrade.
/// Constraints use exact semantics; stronger alternatives must be explicit.
#[derive(Clone, Debug, Default)]
pub struct SourceRequirements {
    pub boundedness: Option<Boundedness>,
    pub replay: Option<Replay>,
    pub changes: Option<ChangeMode>,
    pub identities: Option<IdentitySupport>,
    pub clocks: Option<ClockSupport>,
    pub capture: Option<bool>,
    pub recovery: Option<RecoveryRepresentation>,
}
#[derive(Clone, Debug, Default)]
pub struct SinkRequirements {
    pub changes: Option<ChangeMode>,
    pub commitment: Option<Commitment>,
    pub visibility: Option<Visibility>,
    pub durability: Option<Durability>,
    pub fencing: Option<Fencing>,
    pub recoverable_writer: Option<bool>,
    pub gate_until_acknowledged: Option<bool>,
    pub recovery: Option<RecoveryRepresentation>,
}
impl SourceRequirements {
    pub fn compatible(&self, p: &SourceProfile) -> bool {
        self.boundedness.is_none_or(|x| x == p.boundedness)
            && self.replay.is_none_or(|x| x == p.replay)
            && self.changes.as_ref().is_none_or(|x| x == &p.changes)
            && self.identities.is_none_or(|x| x == p.identities)
            && self.clocks.is_none_or(|x| x == p.clocks)
            && self.capture.is_none_or(|x| x == p.capture)
            && self.recovery.is_none_or(|x| x == p.recovery)
    }
}
impl SinkRequirements {
    pub fn compatible(&self, p: &SinkProfile) -> bool {
        self.changes.as_ref().is_none_or(|x| x == &p.changes)
            && self.commitment.is_none_or(|x| x == p.commitment)
            && self.visibility.is_none_or(|x| x == p.visibility)
            && self.durability.is_none_or(|x| x == p.durability)
            && self.fencing.is_none_or(|x| x == p.fencing)
            && self
                .recoverable_writer
                .is_none_or(|x| x == p.recoverable_writer)
            && self
                .gate_until_acknowledged
                .is_none_or(|x| x == p.gate_until_acknowledged)
            && self.recovery.is_none_or(|x| x == p.recovery)
    }
}
impl OfferedProfiles<SourceProfile> {
    pub fn select(
        &self,
        required: &SourceRequirements,
    ) -> Result<&OfferedProfile<SourceProfile>, Invalid> {
        self.entries
            .iter()
            .find(|p| required.compatible(&p.profile))
            .ok_or(Invalid::Unsupported)
    }
}
impl OfferedProfiles<SinkProfile> {
    pub fn select(
        &self,
        required: &SinkRequirements,
    ) -> Result<&OfferedProfile<SinkProfile>, Invalid> {
        self.entries
            .iter()
            .find(|p| required.compatible(&p.profile))
            .ok_or(Invalid::Unsupported)
    }
}
