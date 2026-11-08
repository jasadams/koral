// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the
// License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied. See the License for the specific language governing permissions
// and limitations under the License.
// Koral code: no Flink counterpart (Flink's table runtime exchanges `RowData`).

//! The ChangeBatch record bridge: how a Kafka record becomes a [`ChangeBatch`] and a
//! [`ChangeBatch`] becomes Kafka records.
//!
//! **Source.** One consumed record carries at most one row (the record formats return one row
//! per message). The row becomes one `ChangeBatch` of one change with one transition, by its
//! `RowKind`: `INSERT` and `UPDATE_AFTER` have an after image only (the row is the new state),
//! `DELETE` and `UPDATE_BEFORE` have a before image only (the row is retracted). A tombstone
//! of an upsert source is a `DELETE`. The identity of the change comes from where the record
//! is in the log, through a [`RecordIdentityMapper`]; see [`OffsetIdentity`].
//!
//! **Sink.** Each transition of each change becomes rows in change order: an after image
//! alone is `INSERT`, a before image alone is `DELETE`, and both are `UPDATE_BEFORE` followed
//! by `UPDATE_AFTER` (only `UPDATE_AFTER` when the sink writes an upsert changelog). The rows
//! then go through the record serialization schema exactly as Flink's sink does.

use super::row_arrow::{RowCodec, RowCodecError};
use koral_connector_api::RowKind;
use koral_table_factory::data::GenericRowData;
use koral_types::{
    AcceptedChange, ChangeBatch, LogicalChangeId, LogicalOrder, LogicalRowId, RowImage, RowRef,
    RowTransition, TriggerContext,
};
use std::fmt;

/// A failure of the bridge. The text never contains a row value.
#[derive(Debug)]
pub struct BridgeError(String);

impl BridgeError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for BridgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BridgeError {}

impl From<RowCodecError> for BridgeError {
    fn from(error: RowCodecError) -> Self {
        Self(error.to_string())
    }
}

/// The identity a consumed record gives its change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordIdentity {
    pub row_id: LogicalRowId,
    pub change_id: LogicalChangeId,
    pub order: LogicalOrder,
}

/// Maps the position of a record in its log to the identity of its change.
///
/// The mapping is a decision of the connector, not of the engine: it must be a pure function
/// of its arguments, so a replay after recovery gives a record the identity it had, and it
/// must give two different records two different ids. [`OffsetIdentity`] is the mapping in
/// use; a key-based identity (the primary key of an upsert table) would replace it here and
/// nowhere else.
pub trait RecordIdentityMapper: Send + Sync {
    fn identify(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<RecordIdentity, BridgeError>;
}

/// FNV-1a over the UTF-8 bytes of a topic name, 32 bits.
pub fn topic_hash(topic: &str) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in topic.as_bytes() {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

/// The identity of a record is its position, packed into 128 bits and used for the row id, the
/// change id and the order alike:
///
/// ```text
/// bits 127..96  FNV-1a 32 of the topic name (topic_hash)
/// bits  95..64  partition, as an unsigned 32-bit number (a partition is never negative)
/// bits  63..0   offset, as an unsigned 64-bit number (an offset is never negative)
/// ```
///
/// Within one topic the packing is injective, and a position never changes, so a replayed
/// record has the same identity. Two topics whose names have the same hash would share ids;
/// [`check_topic_hashes`] refuses such a set of topics when the table is created. Ordering by
/// the packed value orders one partition by offset, the only order a log defines; it orders
/// different partitions and topics by an arbitrary but stable rule and says nothing about
/// event time (no `EventClock` is set, the trigger context is `None`).
#[derive(Clone, Copy, Debug, Default)]
pub struct OffsetIdentity;

impl OffsetIdentity {
    /// The packed position.
    pub fn pack(topic: &str, partition: i32, offset: i64) -> Result<u128, BridgeError> {
        let partition = u32::try_from(partition)
            .map_err(|_| BridgeError::new("A record has a negative partition."))?;
        let offset = u64::try_from(offset)
            .map_err(|_| BridgeError::new("A record has a negative offset."))?;
        Ok((u128::from(topic_hash(topic)) << 96)
            | (u128::from(partition) << 64)
            | u128::from(offset))
    }
}

impl RecordIdentityMapper for OffsetIdentity {
    fn identify(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<RecordIdentity, BridgeError> {
        let packed = Self::pack(topic, partition, offset)?;
        Ok(RecordIdentity {
            row_id: LogicalRowId(packed),
            change_id: LogicalChangeId(packed),
            order: LogicalOrder(packed),
        })
    }
}

/// Refuses topics whose [`topic_hash`] collide, because [`OffsetIdentity`] would give two
/// records of different topics the same identity.
pub fn check_topic_hashes(topics: &[String]) -> Result<(), String> {
    for (i, a) in topics.iter().enumerate() {
        for b in &topics[i + 1..] {
            if a != b && topic_hash(a) == topic_hash(b) {
                return Err(format!(
                    "Topics '{a}' and '{b}' have the same identity hash; consume them in separate tables."
                ));
            }
        }
    }
    Ok(())
}

/// The change batch of one consumed row.
pub fn change_batch_of_row(
    codec: &RowCodec,
    row: &GenericRowData,
    identity: RecordIdentity,
) -> Result<ChangeBatch, BridgeError> {
    let batch = codec.rows_to_batch(std::slice::from_ref(row))?;
    let image = Some(RowImage {
        value: RowRef { batch: 0, row: 0 },
        original_clock: None,
        order: identity.order,
    });
    let (before, after) = match row.row_kind() {
        RowKind::Insert | RowKind::UpdateAfter => (None, image),
        RowKind::Delete | RowKind::UpdateBefore => (image, None),
    };
    ChangeBatch::new(
        std::sync::Arc::clone(codec.schema()),
        vec![batch],
        vec![AcceptedChange {
            id: identity.change_id,
            trigger: TriggerContext::None,
            order: identity.order,
            transitions: vec![RowTransition {
                row_id: identity.row_id,
                before,
                after,
            }],
        }],
    )
    .map_err(|e| BridgeError::new(format!("The row is not a valid change: {e}.")))
}

/// The rows of a change batch in change order, with their kinds. `upsert` is true when the
/// sink writes an upsert changelog, which has no `UPDATE_BEFORE`.
pub fn rows_of_change_batch(
    codec: &RowCodec,
    batch: &ChangeBatch,
    upsert: bool,
) -> Result<Vec<GenericRowData>, BridgeError> {
    let mut rows = Vec::new();
    for change in batch.changes() {
        for transition in &change.transitions {
            let read = |image: &RowImage, kind| -> Result<GenericRowData, BridgeError> {
                let record_batch = batch
                    .values()
                    .get(image.value.batch)
                    .ok_or_else(|| BridgeError::new("A change refers to a missing batch."))?;
                Ok(codec.row_at(record_batch, image.value.row, kind)?)
            };
            match (&transition.before, &transition.after) {
                (None, Some(after)) => rows.push(read(after, RowKind::Insert)?),
                (Some(before), None) => rows.push(read(before, RowKind::Delete)?),
                (Some(before), Some(after)) => {
                    if !upsert {
                        rows.push(read(before, RowKind::UpdateBefore)?);
                    }
                    rows.push(read(after, RowKind::UpdateAfter)?);
                }
                (None, None) => {
                    return Err(BridgeError::new("A transition has no image."));
                }
            }
        }
    }
    Ok(rows)
}
