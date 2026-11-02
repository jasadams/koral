//! Validated typed values, logical changes and bounded row ownership.
#![forbid(unsafe_code)]

use arrow_array::{
    Array, FixedSizeListArray, LargeListArray, ListArray, MapArray, RecordBatch, StructArray,
};
use arrow_schema::{DataType, Schema};
use sha2::{Digest as _, Sha256};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Waker},
};

macro_rules! ids {
    ($($name:ident),+ $(,)?) => {$ (
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(pub u128);
    )+};
}
ids!(
    JobId,
    Generation,
    CheckpointId,
    ComponentId,
    ComponentType,
    AttemptId,
    PreparationId,
    OperationId,
    LogicalRowId,
    LogicalChangeId,
    LogicalOrder,
    DeliverySeq,
    TimelineId,
    FieldId,
    CodecId
);

/// A digest of canonical, versioned bytes, never display-formatted SQL values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Fingerprint([u8; 32]);
impl Fingerprint {
    pub fn of(bytes: &[u8]) -> Self {
        Self(Sha256::digest(bytes).into())
    }
    pub fn from_digest(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
    pub fn bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Invalid {
    Bounds,
    Schema,
    Nullability,
    Reference,
    Change,
    Version,
    Identity,
    Integrity,
    State,
    Unsupported,
}
impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Invalid {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub bytes: usize,
    pub rows: usize,
    pub changes: usize,
    pub transitions: usize,
    pub elements: usize,
}

/// Schema fingerprints are computed here; callers cannot replace them.
#[derive(Clone, Debug)]
pub struct BoundSchema {
    schema: Arc<Schema>,
    fields: Vec<FieldId>,
    version: u32,
    fingerprint: Fingerprint,
}
impl BoundSchema {
    pub fn new(
        schema: Arc<Schema>,
        fields: Vec<FieldId>,
        version: u32,
        max_bytes: usize,
    ) -> Result<Self, Invalid> {
        if version == 0 {
            return Err(Invalid::Version);
        }
        let mut budget = max_bytes;
        charge(&mut budget, 32)?;
        measure_metadata(schema.metadata(), &mut budget)?;
        for field in schema.fields() {
            measure_field(field, &mut budget)?;
        }
        if fields.len() != schema.fields().len()
            || fields
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != fields.len()
        {
            return Err(Invalid::Schema);
        }
        for field in schema.fields() {
            validate_type(field.data_type())?;
        }
        // Arrow's structural schema encoding is isolated here and versioned. Metadata
        // maps are sorted explicitly, not hashed in HashMap iteration order.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"koral-arrow-schema-v1");
        bytes.extend_from_slice(&version.to_le_bytes());
        for (field, id) in schema.fields().iter().zip(&fields) {
            bytes.extend_from_slice(&id.0.to_le_bytes());
            canonical_field(field, &mut bytes);
        }
        canonical_metadata(schema.metadata(), &mut bytes);
        if bytes.len() > max_bytes {
            return Err(Invalid::Bounds);
        }
        let fingerprint = Fingerprint::of(&bytes);
        Ok(Self {
            schema,
            fields,
            version,
            fingerprint,
        })
    }
    pub fn arrow(&self) -> &Arc<Schema> {
        &self.schema
    }
    pub fn fields(&self) -> &[FieldId] {
        &self.fields
    }
    pub fn version(&self) -> u32 {
        self.version
    }
    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }
}
fn charge(budget: &mut usize, amount: usize) -> Result<(), Invalid> {
    *budget = budget.checked_sub(amount).ok_or(Invalid::Bounds)?;
    Ok(())
}
fn measure_metadata(
    map: &std::collections::HashMap<String, String>,
    budget: &mut usize,
) -> Result<(), Invalid> {
    charge(budget, 8)?;
    for (key, value) in map {
        charge(budget, 16)?;
        charge(budget, key.len())?;
        charge(budget, value.len())?;
    }
    Ok(())
}
fn measure_field(field: &arrow_schema::Field, budget: &mut usize) -> Result<(), Invalid> {
    // Conservative preallocation/work bound, including scalar datatype spelling.
    charge(budget, 256)?;
    charge(budget, field.name().len())?;
    measure_metadata(field.metadata(), budget)?;
    match field.data_type() {
        DataType::Struct(fields) => {
            for f in fields {
                measure_field(f, budget)?;
            }
        }
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => measure_field(f, budget)?,
        DataType::Timestamp(_, Some(zone)) => {
            charge(budget, zone.len().checked_mul(6).ok_or(Invalid::Bounds)?)?
        }
        _ => (),
    }
    Ok(())
}
fn canonical_metadata(map: &std::collections::HashMap<String, String>, out: &mut Vec<u8>) {
    let sorted: std::collections::BTreeMap<_, _> = map.iter().collect();
    out.extend_from_slice(&(sorted.len() as u64).to_le_bytes());
    for (key, value) in sorted {
        text(key, out);
        text(value, out);
    }
}
fn text(s: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(s.len() as u64).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}
fn canonical_field(field: &arrow_schema::Field, out: &mut Vec<u8>) {
    text(field.name(), out);
    out.push(u8::from(field.is_nullable()));
    // Remove nested metadata from the Debug datatype representation and encode it
    // recursively in sorted order; Arrow's datatype Debug is pinned by codec v1.
    match field.data_type() {
        DataType::Struct(fields) => {
            text("struct", out);
            out.extend_from_slice(&(fields.len() as u64).to_le_bytes());
            for f in fields {
                canonical_field(f, out);
            }
        }
        DataType::List(f) => {
            text("list", out);
            canonical_field(f, out);
        }
        DataType::LargeList(f) => {
            text("large-list", out);
            canonical_field(f, out);
        }
        DataType::FixedSizeList(f, n) => {
            text("fixed-list", out);
            out.extend_from_slice(&n.to_le_bytes());
            canonical_field(f, out);
        }
        DataType::Map(f, sorted) => {
            text("map", out);
            out.push(u8::from(*sorted));
            canonical_field(f, out);
        }
        other => text(&format!("{other:?}"), out),
    }
    canonical_metadata(field.metadata(), out);
}
// SQL boundary vocabulary includes exact primitive/decimal/temporal/string/binary,
// list/record/map types. Arrow execution-specific dictionary/union/run encoding is
// rejected rather than silently accepting an unvalidated nested representation.
fn validate_type(data_type: &DataType) -> Result<(), Invalid> {
    match data_type {
        DataType::Time32(unit)
            if !matches!(
                unit,
                arrow_schema::TimeUnit::Second | arrow_schema::TimeUnit::Millisecond
            ) =>
        {
            Err(Invalid::Schema)
        }
        DataType::Time64(unit)
            if !matches!(
                unit,
                arrow_schema::TimeUnit::Microsecond | arrow_schema::TimeUnit::Nanosecond
            ) =>
        {
            Err(Invalid::Schema)
        }
        DataType::Map(entry, _) => {
            let DataType::Struct(fields) = entry.data_type() else {
                return Err(Invalid::Schema);
            };
            if entry.is_nullable() || fields.len() != 2 || fields[0].is_nullable() {
                return Err(Invalid::Schema);
            }
            validate_type(entry.data_type())
        }
        DataType::Decimal128(p, s) if *p == 0 || *p > 38 || i16::from(*s) > i16::from(*p) => {
            Err(Invalid::Schema)
        }
        DataType::Decimal256(p, s) if *p == 0 || *p > 76 || i16::from(*s) > i16::from(*p) => {
            Err(Invalid::Schema)
        }
        DataType::FixedSizeList(_, n) | DataType::FixedSizeBinary(n) if *n < 0 => {
            Err(Invalid::Schema)
        }
        DataType::Union(..)
        | DataType::Dictionary(..)
        | DataType::RunEndEncoded(..)
        | DataType::ListView(..)
        | DataType::LargeListView(..) => Err(Invalid::Unsupported),
        DataType::Struct(fields) => {
            for field in fields {
                validate_type(field.data_type())?;
            }
            Ok(())
        }
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            validate_type(field.data_type())
        }
        _ => Ok(()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventClock {
    pub timeline: TimelineId,
    pub timestamp_nanos: i64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TriggerContext {
    None,
    Single {
        origin: ComponentId,
        clock: EventClock,
    },
    Ambiguous,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    pub timeline: TimelineId,
    pub complete_through_nanos: i64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowRef {
    pub batch: usize,
    pub row: usize,
}
/// A contribution's clock/order belong to its image, not to the correction that
/// triggered the replacement. Before/after may have different original clocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowImage {
    pub value: RowRef,
    pub original_clock: Option<EventClock>,
    pub order: LogicalOrder,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowTransition {
    pub row_id: LogicalRowId,
    pub before: Option<RowImage>,
    pub after: Option<RowImage>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedChange {
    pub id: LogicalChangeId,
    pub trigger: TriggerContext,
    pub order: LogicalOrder,
    pub transitions: Vec<RowTransition>,
}

/// Immutable complete accepted changes. The referenced old/new rows travel together.
#[derive(Clone, Debug)]
pub struct ChangeBatch {
    schema: Arc<BoundSchema>,
    values: Vec<RecordBatch>,
    changes: Vec<AcceptedChange>,
    rows: usize,
    bytes: usize,
    transition_count: usize,
    elements: usize,
}
impl ChangeBatch {
    pub fn new(
        schema: Arc<BoundSchema>,
        values: Vec<RecordBatch>,
        changes: Vec<AcceptedChange>,
        limits: Limits,
    ) -> Result<Self, Invalid> {
        if changes.is_empty() || changes.len() > limits.changes {
            return Err(Invalid::Bounds);
        }
        let mut rows = 0usize;
        let mut bytes = 0usize;
        let mut elements = 0usize;
        for batch in &values {
            if batch.schema().as_ref() != schema.arrow().as_ref() {
                return Err(Invalid::Schema);
            }
            rows = rows.checked_add(batch.num_rows()).ok_or(Invalid::Bounds)?;
            if rows > limits.rows {
                return Err(Invalid::Bounds);
            }
            for (array, field) in batch.columns().iter().zip(schema.arrow().fields()) {
                let _ = field;
                bytes = bytes
                    .checked_add(array.get_array_memory_size())
                    .ok_or(Invalid::Bounds)?;
                if bytes > limits.bytes {
                    return Err(Invalid::Bounds);
                }
                let data = array.to_data();
                let mut pending = vec![&data];
                while let Some(part) = pending.pop() {
                    elements = elements.checked_add(part.len()).ok_or(Invalid::Bounds)?;
                    if elements > limits.elements {
                        return Err(Invalid::Bounds);
                    }
                    pending.extend(part.child_data());
                }
            }
        }
        for batch in &values {
            for (array, field) in batch.columns().iter().zip(schema.arrow().fields()) {
                array
                    .to_data()
                    .validate_full()
                    .map_err(|_| Invalid::Schema)?;
                check_nulls(
                    array.as_ref(),
                    field.is_nullable(),
                    &(0..array.len()).collect::<Vec<_>>(),
                )?;
            }
        }
        if rows > limits.rows || bytes > limits.bytes {
            return Err(Invalid::Bounds);
        }
        let mut count = 0usize;
        let mut ids = std::collections::BTreeSet::new();
        let mut last = None;
        for change in &changes {
            if change.transitions.is_empty()
                || !ids.insert(change.id)
                || last.is_some_and(|v| v >= change.order)
            {
                return Err(Invalid::Change);
            }
            last = Some(change.order);
            count = count
                .checked_add(change.transitions.len())
                .ok_or(Invalid::Bounds)?;
            if count > limits.transitions {
                return Err(Invalid::Bounds);
            }
            let mut row_ids = std::collections::BTreeSet::new();
            for transition in &change.transitions {
                if !row_ids.insert(transition.row_id)
                    || (transition.before.is_none() && transition.after.is_none())
                {
                    return Err(Invalid::Change);
                }
                for r in [transition.before, transition.after].into_iter().flatten() {
                    let r = r.value;
                    if values.get(r.batch).is_none_or(|b| r.row >= b.num_rows()) {
                        return Err(Invalid::Reference);
                    }
                }
            }
        }
        if rows == 0 {
            return Err(Invalid::Change);
        }
        Ok(Self {
            schema,
            values,
            changes,
            rows,
            bytes,
            transition_count: count,
            elements,
        })
    }
    pub fn schema(&self) -> &Arc<BoundSchema> {
        &self.schema
    }
    pub fn values(&self) -> &[RecordBatch] {
        &self.values
    }
    pub fn changes(&self) -> &[AcceptedChange] {
        &self.changes
    }
    pub fn rows(&self) -> usize {
        self.rows
    }
    pub fn check_limits(&self, limits: Limits) -> Result<(), Invalid> {
        if self.rows > limits.rows
            || self.bytes > limits.bytes
            || self.changes.len() > limits.changes
            || self.transition_count > limits.transitions
            || self.elements > limits.elements
        {
            return Err(Invalid::Bounds);
        }
        Ok(())
    }
}
fn check_nulls(array: &dyn Array, nullable: bool, visible: &[usize]) -> Result<(), Invalid> {
    if !nullable && visible.iter().any(|i| array.is_null(*i)) {
        return Err(Invalid::Nullability);
    }
    let valid: Vec<_> = visible
        .iter()
        .copied()
        .filter(|i| !array.is_null(*i))
        .collect();
    if let Some(a) = array
        .as_any()
        .downcast_ref::<arrow_array::Decimal128Array>()
    {
        let DataType::Decimal128(precision, _) = a.data_type() else {
            unreachable!()
        };
        let max = 10i128
            .checked_pow(u32::from(*precision))
            .ok_or(Invalid::Schema)?
            - 1;
        if valid
            .iter()
            .any(|i| a.value(*i) < -max || a.value(*i) > max)
        {
            return Err(Invalid::Schema);
        }
    } else if let Some(a) = array
        .as_any()
        .downcast_ref::<arrow_array::Decimal256Array>()
    {
        // Arrow's precision validator checks physical values, independently of
        // ArrayData structural validation. Slice only visible nonnull elements;
        // masked child junk is not a SQL value and must not be rejected.
        for i in &valid {
            let one = arrow_array::Decimal256Array::from(vec![Some(a.value(*i))]);
            let DataType::Decimal256(precision, scale) = a.data_type() else {
                unreachable!()
            };
            one.with_precision_and_scale(*precision, *scale)
                .map_err(|_| Invalid::Schema)?
                .validate_decimal_precision(*precision)
                .map_err(|_| Invalid::Schema)?;
        }
    }
    if let Some(a) = array.as_any().downcast_ref::<StructArray>() {
        for (field, child) in a.fields().iter().zip(a.columns()) {
            check_nulls(child.as_ref(), field.is_nullable(), &valid)?;
        }
    } else if let Some(a) = array.as_any().downcast_ref::<ListArray>() {
        let indices: Vec<_> = valid
            .iter()
            .flat_map(|i| (a.value_offsets()[*i] as usize)..(a.value_offsets()[*i + 1] as usize))
            .collect();
        check_nulls(
            a.values().as_ref(),
            match a.data_type() {
                DataType::List(f) => f.is_nullable(),
                _ => unreachable!(),
            },
            &indices,
        )?;
    } else if let Some(a) = array.as_any().downcast_ref::<LargeListArray>() {
        let indices: Vec<_> = valid
            .iter()
            .flat_map(|i| (a.value_offsets()[*i] as usize)..(a.value_offsets()[*i + 1] as usize))
            .collect();
        check_nulls(
            a.values().as_ref(),
            match a.data_type() {
                DataType::LargeList(f) => f.is_nullable(),
                _ => unreachable!(),
            },
            &indices,
        )?;
    } else if let Some(a) = array.as_any().downcast_ref::<FixedSizeListArray>() {
        let width = usize::try_from(a.value_length()).map_err(|_| Invalid::Schema)?;
        let mut indices = Vec::new();
        for i in valid {
            let start = i.checked_mul(width).ok_or(Invalid::Bounds)?;
            let end = start.checked_add(width).ok_or(Invalid::Bounds)?;
            indices.extend(start..end);
        }
        check_nulls(
            a.values().as_ref(),
            match a.data_type() {
                DataType::FixedSizeList(f, _) => f.is_nullable(),
                _ => unreachable!(),
            },
            &indices,
        )?;
    } else if let Some(a) = array.as_any().downcast_ref::<MapArray>() {
        let indices: Vec<_> = valid
            .iter()
            .flat_map(|i| (a.value_offsets()[*i] as usize)..(a.value_offsets()[*i + 1] as usize))
            .collect();
        check_nulls(a.entries(), false, &indices)?;
    }
    Ok(())
}

/// Row capacity is borrowed by poll calls, never retained on Pending.
#[derive(Debug)]
pub struct RowCredit {
    capacity: usize,
    used: Arc<AtomicUsize>,
    wake: Arc<Mutex<Option<Waker>>>,
}
impl RowCredit {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            used: Arc::new(AtomicUsize::new(0)),
            wake: Arc::new(Mutex::new(None)),
        }
    }
    pub fn capacity(&self) -> usize {
        self.capacity
    }
    pub fn available(&self) -> usize {
        self.capacity - self.used.load(Ordering::Acquire)
    }
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
    /// Register before testing available capacity to avoid a release/wait race.
    pub fn register(&self, cx: &Context<'_>) {
        *self.wake.lock().expect("row wake lock") = Some(cx.waker().clone());
    }
    pub fn lease(&mut self, batch: ChangeBatch) -> Result<LeasedBatch, ChangeBatch> {
        let rows = batch.rows();
        if rows > self.available() {
            return Err(batch);
        }
        self.used.fetch_add(rows, Ordering::AcqRel);
        Ok(LeasedBatch {
            batch,
            lease: RowLease {
                rows,
                used: self.used.clone(),
                wake: self.wake.clone(),
            },
        })
    }
}
#[derive(Debug)]
struct RowLease {
    rows: usize,
    used: Arc<AtomicUsize>,
    wake: Arc<Mutex<Option<Waker>>>,
}
impl Drop for RowLease {
    fn drop(&mut self) {
        self.used.fetch_sub(self.rows, Ordering::AcqRel);
        let wake = self.wake.lock().expect("row wake lock").take();
        if let Some(w) = wake {
            w.wake();
        }
    }
}
/// Ownership of accepted rows and their queue lease moves together through ports.
#[derive(Debug)]
pub struct LeasedBatch {
    batch: ChangeBatch,
    lease: RowLease,
}
impl LeasedBatch {
    pub fn batch(&self) -> &ChangeBatch {
        &self.batch
    }
    pub fn charged_rows(&self) -> usize {
        self.lease.rows
    }
}
