//! Simulated durable bytes and conditional authority, not a physical storage adapter.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
type PreparationIdentity = (JobId, Generation, ComponentId, PreparationId);
#[derive(Default, Debug)]
pub struct Persistent {
    pub owner: Option<Owner>,
    pub publications: BTreeMap<CheckpointId, Vec<u8>>,
    decisions: BTreeMap<PreparationIdentity, (CommitKey, bool)>,
    pub acknowledgements: BTreeSet<CommitKey>,
    pub frontier: Option<CheckpointId>,
    pub ambiguous: bool,
    restores: BTreeSet<(Owner, ComponentId, ActorRole)>,
}
#[derive(Debug)]
struct Authority(Arc<Mutex<Persistent>>);
fn validate_claim(p: &Persistent, claim: &RestoreClaim) -> Result<(), Invalid> {
    if p.owner != Some(claim.owner) || p.frontier != Some(claim.checkpoint) {
        return Err(Invalid::Identity);
    }
    let bytes = p
        .publications
        .get(&claim.checkpoint)
        .ok_or(Invalid::State)?;
    if Fingerprint::of(bytes) != claim.manifest {
        return Err(Invalid::Identity);
    }
    let publication = Publication::decode(bytes, MANIFEST)?;
    if !publication.participants().iter().any(|record| {
        let role = match record {
            ParticipantRecord::Source(_) => ActorRole::Source,
            ParticipantRecord::Writer(_) => ActorRole::Writer,
        };
        role == claim.role
            && record.identity().component == claim.component
            && record.identity().binding == claim.binding
            && record.digest() == claim.state
    }) {
        return Err(Invalid::Identity);
    }
    Ok(())
}
impl RestoreAuthority for Authority {
    fn claim(&self, claim: &RestoreClaim) -> Result<(), Invalid> {
        let mut p = self.0.lock().unwrap();
        validate_claim(&p, claim)?;
        if p.restores.len() >= MANIFEST.participants {
            return Err(Invalid::Bounds);
        }
        if !p
            .restores
            .insert((claim.owner, claim.component, claim.role))
        {
            return Err(Invalid::State);
        }
        Ok(())
    }
    fn validate(&self, claim: &RestoreClaim) -> Result<(), Invalid> {
        let p = self.0.lock().unwrap();
        validate_claim(&p, claim)?;
        if !p
            .restores
            .contains(&(claim.owner, claim.component, claim.role))
        {
            return Err(Invalid::State);
        }
        Ok(())
    }
}
#[derive(Clone, Default)]
pub struct Store {
    pub persistent: Arc<Mutex<Persistent>>,
    pending: Option<StoreRequest>,
    waited: bool,
}
impl Store {
    pub fn fence(&self, owner: Owner) {
        let mut p = self.persistent.lock().unwrap();
        assert!(p.owner.is_none_or(|o| o.fence < owner.fence));
        p.owner = Some(owner);
        p.restores.clear();
    }
    pub fn retained(&self, key: &CommitKey) -> bool {
        let p = self.persistent.lock().unwrap();
        p.decisions.get(&key.preparation_identity()) == Some(&(key.clone(), true))
            && !p.acknowledgements.contains(key)
    }
    pub fn crash_clone(&self) -> Self {
        Self::reopen(self.persistent.clone())
    }
    pub fn reopen(persistent: Arc<Mutex<Persistent>>) -> Self {
        Self {
            persistent,
            pending: None,
            waited: false,
        }
    }
}
impl CheckpointStore for Store {
    fn submit(&mut self, request: StoreRequest) -> Result<(), (StoreRequest, StoreFailure)> {
        if self.pending.is_some() {
            return Err((request, StoreFailure::Busy));
        }
        self.pending = Some(request);
        self.waited = false;
        Ok(())
    }
    fn poll_result(&mut self, cx: &mut Context<'_>) -> Poll<Result<StoreReceipt, StoreFailure>> {
        if !self.waited {
            self.waited = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let Some(request) = self.pending.take() else {
            return Poll::Ready(Err(StoreFailure::Conflict));
        };
        let mut p = self.persistent.lock().unwrap();
        let owner = match &request {
            StoreRequest::Publish(x) => x.owner(),
            StoreRequest::Resolve { owner, .. }
            | StoreRequest::Recover { owner, .. }
            | StoreRequest::Abandon { owner, .. }
            | StoreRequest::Acknowledge { owner, .. } => *owner,
        };
        if p.owner != Some(owner) {
            return Poll::Ready(Err(StoreFailure::StaleFence));
        }
        let result = (|| match request {
            StoreRequest::Publish(publication) => {
                validate_inventory(&p)?;
                let bytes = publication.encode();
                Publication::decode(&bytes, MANIFEST).map_err(|_| StoreFailure::Bounds)?;
                if p.publications.get(&publication.checkpoint()) == Some(&bytes) {
                    return Ok(StoreReceipt::Published { owner, publication });
                }
                if publication.predecessor() != p.frontier
                    || p.publications.contains_key(&publication.checkpoint())
                    || publication
                        .commits()
                        .iter()
                        .any(|k| p.decisions.contains_key(&k.preparation_identity()))
                {
                    return Err(StoreFailure::Conflict);
                }
                // Explicit fake-storage capacity, checked before any durable effect.
                if p.publications.len() >= 64
                    || p.decisions
                        .len()
                        .checked_add(publication.commits().len())
                        .is_none_or(|n| n > 4096)
                {
                    return Err(StoreFailure::Bounds);
                }
                for key in publication.commits() {
                    p.decisions
                        .insert(key.preparation_identity(), (key.clone(), true));
                }
                p.frontier = Some(publication.checkpoint());
                p.publications.insert(publication.checkpoint(), bytes);
                // Reclaim unreferenced acknowledged manifests; compact decision
                // tombstones still prevent contradictory reuse of a preparation.
                reclaim(&mut p).map_err(|_| StoreFailure::Ambiguous)?;
                if p.ambiguous {
                    p.ambiguous = false;
                    Err(StoreFailure::Ambiguous)
                } else {
                    Ok(StoreReceipt::Published { owner, publication })
                }
            }
            StoreRequest::Resolve { checkpoint, .. } => match p.publications.get(&checkpoint) {
                Some(bytes) => Ok(StoreReceipt::Published {
                    owner,
                    publication: Publication::decode(bytes, MANIFEST)
                        .map_err(|_| StoreFailure::Fatal)?,
                }),
                None => Ok(StoreReceipt::Missing),
            },
            StoreRequest::Recover { bounds, .. } => {
                let mut total = 0usize;
                if p.publications.len() > bounds.manifests {
                    return Err(StoreFailure::Bounds);
                }
                for bytes in p.publications.values() {
                    total = total.checked_add(bytes.len()).ok_or(StoreFailure::Bounds)?;
                    if total > bounds.bytes {
                        return Err(StoreFailure::Bounds);
                    }
                }
                let mut selected = None;
                let mut pending = vec![];
                let mut acknowledged = vec![];
                let mut material_count = 0usize;
                for (id, bytes) in &p.publications {
                    let remaining = bounds
                        .materials
                        .checked_sub(material_count)
                        .ok_or(StoreFailure::Bounds)?;
                    let publication = Publication::decode(
                        bytes,
                        ManifestLimits {
                            materials: MANIFEST.materials.min(remaining),
                            recovery: RecoveryLimits {
                                commits: MANIFEST.recovery.commits.min(remaining),
                                ..MANIFEST.recovery
                            },
                            ..MANIFEST
                        },
                    )
                    .map_err(|error| {
                        if error == Invalid::Bounds {
                            StoreFailure::Bounds
                        } else {
                            StoreFailure::Fatal
                        }
                    })?;
                    material_count = material_count
                        .checked_add(publication.materials().len())
                        .ok_or(StoreFailure::Bounds)?;
                    if material_count > bounds.materials {
                        return Err(StoreFailure::Bounds);
                    }
                    acknowledged.extend(
                        publication
                            .commits()
                            .iter()
                            .filter(|key| p.acknowledgements.contains(*key))
                            .cloned(),
                    );
                    if Some(*id) == p.frontier {
                        selected = Some(publication);
                    } else if publication
                        .commits()
                        .iter()
                        .any(|key| !p.acknowledgements.contains(key))
                    {
                        pending.push(publication);
                    }
                }
                Ok(StoreReceipt::Recovered {
                    owner,
                    selected,
                    pending,
                    acknowledged,
                    authority: Arc::new(Authority(self.persistent.clone())),
                })
            }
            StoreRequest::Abandon { key, .. } => {
                if p.decisions
                    .get(&key.preparation_identity())
                    .is_some_and(|(old, published)| *published || old != &key)
                {
                    return Err(StoreFailure::Conflict);
                }
                if !p.decisions.contains_key(&key.preparation_identity())
                    && p.decisions.len() >= 4096
                {
                    return Err(StoreFailure::Bounds);
                }
                p.decisions
                    .insert(key.preparation_identity(), (key.clone(), false));
                Ok(StoreReceipt::Abandoned { owner, key })
            }
            StoreRequest::Acknowledge { key, .. } => {
                validate_inventory(&p)?;
                if p.decisions.get(&key.preparation_identity()) != Some(&(key.clone(), true)) {
                    return Err(StoreFailure::Conflict);
                }
                p.acknowledgements.insert(key.clone());
                reclaim(&mut p).map_err(|_| StoreFailure::Ambiguous)?;
                Ok(StoreReceipt::Acknowledged { owner, key })
            }
        })();
        Poll::Ready(result)
    }
}
fn validate_inventory(p: &Persistent) -> Result<(), StoreFailure> {
    for bytes in p.publications.values() {
        Publication::decode(bytes, MANIFEST).map_err(|_| StoreFailure::Fatal)?;
    }
    Ok(())
}
fn reclaim(p: &mut Persistent) -> Result<(), StoreFailure> {
    let frontier = p.frontier;
    let acked = &p.acknowledgements;
    let mut remove = vec![];
    for (id, bytes) in &p.publications {
        let publication = Publication::decode(bytes, MANIFEST).map_err(|_| StoreFailure::Fatal)?;
        if Some(*id) != frontier && publication.commits().iter().all(|key| acked.contains(key)) {
            remove.push(*id);
        }
    }
    for id in remove {
        p.publications.remove(&id);
    }
    Ok(())
}
