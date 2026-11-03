//! Trusted serialized-store fixture: Decisions, not tests, creates private tokens.
use super::*;

struct Once {
    request: Option<StoreRequest>,
    receipt: Option<StoreReceipt>,
}
impl CheckpointStore for Once {
    fn submit(&mut self, request: StoreRequest) -> Result<(), (StoreRequest, StoreFailure)> {
        assert!(self.request.replace(request).is_none());
        Ok(())
    }
    fn poll_result(&mut self, _: &mut Context<'_>) -> Poll<Result<StoreReceipt, StoreFailure>> {
        Poll::Ready(Ok(self.receipt.take().unwrap()))
    }
}
#[derive(Debug)]
struct NoRestore;
impl RestoreAuthority for NoRestore {
    fn claim(&self, _: &RestoreClaim) -> Result<(), Invalid> {
        Err(Invalid::Unsupported)
    }
    fn validate(&self, _: &RestoreClaim) -> Result<(), Invalid> {
        Err(Invalid::Unsupported)
    }
}
fn decision(request: StoreRequest, receipt: StoreReceipt) -> Decision {
    let mut decisions = Decisions::new(Once {
        request: None,
        receipt: Some(receipt),
    });
    decisions.submit(request).unwrap();
    let waker = Waker::noop();
    match decisions.poll(&mut Context::from_waker(waker)) {
        Poll::Ready(Ok(decision)) => decision,
        r => panic!("invalid fixture decision: {r:?}"),
    }
}
#[derive(Default)]
pub struct Store {
    manifests: BTreeMap<CheckpointId, Vec<u8>>,
    acknowledged: BTreeSet<CommitKey>,
}
impl Store {
    pub fn publish(&mut self, publication: Publication) -> Decision {
        self.manifests
            .insert(publication.checkpoint(), publication.encode());
        let receipt = StoreReceipt::Published {
            owner: publication.owner(),
            publication: publication.clone(),
        };
        decision(StoreRequest::Publish(publication), receipt)
    }
    pub fn recover(&self, owner: Owner) -> Recovered {
        let mut publications: Vec<_> = self
            .manifests
            .values()
            .map(|b| Publication::decode(b, manifest_limits()).unwrap())
            .collect();
        let selected = publications.pop();
        let receipt = StoreReceipt::Recovered {
            owner,
            selected,
            pending: publications,
            acknowledged: self.acknowledged.iter().cloned().collect(),
            authority: Arc::new(NoRestore),
        };
        match decision(
            StoreRequest::Recover {
                owner,
                bounds: RecoveryBounds {
                    manifests: 64,
                    bytes: 1 << 20,
                    materials: 64,
                },
            },
            receipt,
        ) {
            Decision::Recovered(r) => r,
            _ => unreachable!(),
        }
    }
    pub fn acknowledge(&mut self, owner: Owner, key: CommitKey) -> CommitAcknowledgement {
        self.acknowledged.insert(key.clone());
        let receipt = StoreReceipt::Acknowledged {
            owner,
            key: key.clone(),
        };
        match decision(StoreRequest::Acknowledge { owner, key }, receipt) {
            Decision::Acknowledged(ack) => ack,
            _ => unreachable!(),
        }
    }
}
