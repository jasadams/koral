//! SQL-first value model: typed Arrow batches carrying exact logical changes.
//! Flink's sinks take rows with a `RowKind`; Koral's SQL semantics need old/new
//! images, original clocks and change order, so those stay here.
#![forbid(unsafe_code)]

use arrow_array::{
    Array, FixedSizeListArray, LargeListArray, ListArray, MapArray, RecordBatch, StructArray,
};
use arrow_schema::{DataType, Schema};
use std::sync::Arc;

macro_rules! ids {
    ($($name:ident),+ $(,)?) => {$ (
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(pub u128);
    )+};
}
ids!(
    ComponentId,
    LogicalRowId,
    LogicalChangeId,
    LogicalOrder,
    TimelineId,
    FieldId
);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Invalid {
    Schema,
    Nullability,
    Reference,
    Change,
    Unsupported,
}
impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Invalid {}

/// An Arrow schema with a stable id per top-level field.
#[derive(Clone, Debug)]
pub struct BoundSchema {
    schema: Arc<Schema>,
    fields: Vec<FieldId>,
}
impl BoundSchema {
    pub fn new(schema: Arc<Schema>, fields: Vec<FieldId>) -> Result<Self, Invalid> {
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
        Ok(Self { schema, fields })
    }
    pub fn arrow(&self) -> &Arc<Schema> {
        &self.schema
    }
    pub fn fields(&self) -> &[FieldId] {
        &self.fields
    }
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
}
impl ChangeBatch {
    pub fn new(
        schema: Arc<BoundSchema>,
        values: Vec<RecordBatch>,
        changes: Vec<AcceptedChange>,
    ) -> Result<Self, Invalid> {
        if changes.is_empty() {
            return Err(Invalid::Change);
        }
        let mut rows = 0usize;
        for batch in &values {
            if batch.schema().as_ref() != schema.arrow().as_ref() {
                return Err(Invalid::Schema);
            }
            rows += batch.num_rows();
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
        if rows == 0 {
            return Err(Invalid::Change);
        }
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
        Ok(Self {
            schema,
            values,
            changes,
            rows,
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
            let start = i.checked_mul(width).ok_or(Invalid::Schema)?;
            let end = start.checked_add(width).ok_or(Invalid::Schema)?;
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
