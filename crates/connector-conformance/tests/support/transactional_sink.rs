//! Test-only in-memory transactional sink written against the Flink-shaped operator
//! contract. Rows become visible only when a committable is committed. The external
//! system maps committable bytes to rows, so re-committing a committable is idempotent.
//! Faults are injected by the committer only.
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use koral_connector_api::{
    CommitRequest, Committer, CommitterInit, Sink, SinkError, SinkWriter, WriterInit,
};
use koral_types::*;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::{Arc, Mutex},
};

/// Retries the runtime stand-in grants one request before failing the attempt.
pub const MAX_RETRIES: u32 = 3;

/// External system: rows keyed by the committable bytes that published them.
#[derive(Default)]
pub struct External {
    published: BTreeMap<Vec<u8>, Vec<i64>>,
    /// Number of commit calls, to prove a request was not retried.
    pub commit_calls: usize,
}

impl External {
    /// Rows visible to readers, in committable order.
    pub fn rows(&self) -> Vec<i64> {
        self.published.values().flatten().copied().collect()
    }
    pub fn committables(&self) -> Vec<Vec<u8>> {
        self.published.keys().cloned().collect()
    }
}

/// Failure injected by the committer.
#[derive(Clone, Debug)]
pub enum Fault {
    None,
    /// `retry_later` until the request has retried this many times.
    RetryTimes(i32),
    /// `signal_failed_with_known_reason` on every attempt.
    KnownFailure,
    /// `Err` from the whole commit call (unknown reason).
    UnknownError,
    /// `update_and_retry_later` with these bytes on the first attempt.
    RewriteTo(Vec<u8>),
}

pub struct TransactionalSink {
    external: Arc<Mutex<External>>,
    fault: Fault,
}

impl TransactionalSink {
    pub fn new(external: Arc<Mutex<External>>) -> Self {
        Self::with_fault(external, Fault::None)
    }
    pub fn with_fault(external: Arc<Mutex<External>>, fault: Fault) -> Self {
        Self { external, fault }
    }
}

impl Sink for TransactionalSink {
    fn create_writer(
        &self,
        init: WriterInit,
        _processing_time_service: std::rc::Rc<dyn koral_connector_api::ProcessingTimeService>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        let mut writer = Writer {
            subtask: init.subtask,
            next_batch: 0,
            rows: vec![],
        };
        for state in &init.restored {
            let (next_batch, rows) = decode_state(state)?;
            writer.next_batch = writer.next_batch.max(next_batch);
            writer.rows.extend(rows);
        }
        Ok(Box::new(writer))
    }
    fn create_committer(
        &self,
        _init: CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError> {
        Ok(Some(Box::new(TransactionalCommitter {
            external: self.external.clone(),
            fault: self.fault.clone(),
        })))
    }

    fn as_supports_committer(&self) -> Option<&dyn koral_connector_api::SupportsCommitter> {
        Some(self)
    }
}

impl koral_connector_api::SupportsCommitter for TransactionalSink {}

/// Rows of the open checkpoint interval. `next_batch` keeps committable identities
/// unique across restores, so a restored writer never reuses a published committable.
struct Writer {
    subtask: usize,
    next_batch: u64,
    rows: Vec<i64>,
}

impl SinkWriter for Writer {
    fn write(
        &mut self,
        change: &Change,
        _context: &dyn koral_connector_api::SinkWriterContext,
    ) -> Result<(), SinkError> {
        self.rows.extend(values(change));
        Ok(())
    }
    fn flush(&mut self, _end_of_input: bool) -> Result<(), SinkError> {
        Ok(())
    }
    fn snapshot_state(&mut self, _checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        Ok(vec![encode_state(self.next_batch, &self.rows)])
    }
    fn prepare_commit(&mut self) -> Result<Vec<Vec<u8>>, SinkError> {
        if self.rows.is_empty() {
            return Ok(vec![]);
        }
        let rows = std::mem::take(&mut self.rows);
        let committable = encode_committable(self.subtask, self.next_batch, &rows);
        self.next_batch += 1;
        Ok(vec![committable])
    }
}

struct TransactionalCommitter {
    external: Arc<Mutex<External>>,
    fault: Fault,
}

impl Committer for TransactionalCommitter {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        let mut external = self.external.lock().unwrap();
        external.commit_calls += 1;
        if let Fault::UnknownError = self.fault {
            return Err("external system rejected the commit call".into());
        }
        for request in requests.iter_mut() {
            match &self.fault {
                Fault::RetryTimes(times) if request.retries() < *times => request.retry_later(),
                Fault::KnownFailure => request.signal_failed_with_known_reason(),
                Fault::RewriteTo(bytes) if request.retries() == 0 => {
                    request.update_and_retry_later(bytes.clone())
                }
                _ => publish(&mut external, request)?,
            }
        }
        Ok(())
    }
}

/// Idempotent by committable bytes: a replay finds the rows already published.
fn publish(external: &mut External, request: &mut CommitRequest) -> Result<(), SinkError> {
    let committable = request.committable().to_vec();
    let (_, _, rows) = decode_committable(&committable)?;
    match external.published.entry(committable) {
        Entry::Vacant(entry) => {
            entry.insert(rows);
        }
        Entry::Occupied(_) => request.signal_already_committed(),
    }
    Ok(())
}

/// Committable: subtask (u32), batch sequence (u64), rows (i64 each), big-endian.
/// The checkpoint is not encoded: `prepare_commit` does not receive it, and the
/// runtime envelope carries it, as in Flink.
pub fn encode_committable(subtask: usize, batch: u64, rows: &[i64]) -> Vec<u8> {
    let mut bytes = u32::try_from(subtask).unwrap().to_be_bytes().to_vec();
    bytes.extend_from_slice(&batch.to_be_bytes());
    for row in rows {
        bytes.extend_from_slice(&row.to_be_bytes());
    }
    bytes
}

fn decode_committable(bytes: &[u8]) -> Result<(u32, u64, Vec<i64>), SinkError> {
    if bytes.len() < 12 || !(bytes.len() - 12).is_multiple_of(8) {
        return Err("malformed committable".into());
    }
    let subtask = u32::from_be_bytes(bytes[0..4].try_into().unwrap());
    let batch = u64::from_be_bytes(bytes[4..12].try_into().unwrap());
    Ok((subtask, batch, decode_rows(&bytes[12..])))
}

fn encode_state(next_batch: u64, rows: &[i64]) -> Vec<u8> {
    let mut bytes = next_batch.to_be_bytes().to_vec();
    for row in rows {
        bytes.extend_from_slice(&row.to_be_bytes());
    }
    bytes
}

fn decode_state(bytes: &[u8]) -> Result<(u64, Vec<i64>), SinkError> {
    if bytes.len() < 8 || !(bytes.len() - 8).is_multiple_of(8) {
        return Err("malformed writer state".into());
    }
    let next_batch = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
    Ok((next_batch, decode_rows(&bytes[8..])))
}

fn decode_rows(bytes: &[u8]) -> Vec<i64> {
    bytes
        .chunks_exact(8)
        .map(|chunk| i64::from_be_bytes(chunk.try_into().unwrap()))
        .collect()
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
        )
        .unwrap(),
    )
}

/// One insert change per value, each its own element; `ordinal` only seeds logical identities.
pub fn changes(values: &[i64], ordinal: u128) -> Vec<Change> {
    values
        .iter()
        .enumerate()
        .map(|(i, value)| change(*value, ordinal + i as u128))
        .collect()
}

/// One insert change; `ordinal` only seeds its logical identity.
pub fn change(value: i64, ordinal: u128) -> Change {
    let schema = schema();
    let values = RecordBatch::try_new(
        schema.arrow().clone(),
        vec![Arc::new(Int64Array::from(vec![value]))],
    )
    .unwrap();
    let clock = EventClock {
        timeline: TimelineId(1),
        timestamp_nanos: 3,
    };
    Change::new(
        schema,
        values,
        AcceptedChange {
            id: LogicalChangeId(ordinal),
            trigger: TriggerContext::Single {
                origin: ComponentId(1),
                clock,
            },
            order: LogicalOrder(ordinal),
            transitions: vec![RowTransition {
                row_id: LogicalRowId(ordinal),
                before: None,
                after: Some(RowImage {
                    value: RowRef { row: 0 },
                    original_clock: Some(clock),
                    order: LogicalOrder(ordinal),
                }),
            }],
        },
    )
    .unwrap()
}

pub fn values(change: &Change) -> Vec<i64> {
    change
        .values()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}
