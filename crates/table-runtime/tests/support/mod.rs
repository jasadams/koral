//! Changes and a recording output for the operator tests.
#![allow(dead_code)]

pub mod flink;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use koral_connector_api::eventtime::Watermark;
use koral_runtime::operators::{OperatorError, Output};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::watermarkstatus::WatermarkStatus;
use koral_types::{
    AcceptedChange, BoundSchema, Change, ComponentId, EventClock, FieldId, LogicalChangeId,
    LogicalOrder, LogicalRowId, RowImage, RowRef, RowTransition, TimelineId, TriggerContext,
};
use std::sync::Arc;

pub fn schema(columns: &[(&str, DataType, bool)]) -> Arc<BoundSchema> {
    let arrow = Schema::new(
        columns
            .iter()
            .map(|(name, kind, nullable)| Field::new(*name, kind.clone(), *nullable))
            .collect::<Vec<_>>(),
    );
    let ids = (101..101 + columns.len() as u128).map(FieldId).collect();
    Arc::new(BoundSchema::new(Arc::new(arrow), ids).unwrap())
}

/// `id: BIGINT NOT NULL, name: STRING, amount: DOUBLE`.
pub fn people() -> Arc<BoundSchema> {
    schema(&[
        ("id", DataType::Int64, false),
        ("name", DataType::Utf8, true),
        ("amount", DataType::Float64, true),
    ])
}

pub struct Row {
    id: i64,
    name: Option<&'static str>,
    amount: Option<f64>,
}

impl Row {
    pub fn new(id: i64, name: Option<&'static str>, amount: Option<f64>) -> Self {
        Self { id, name, amount }
    }
}

/// A change of `people()` rows, with a transition for each `(before row, after row)` pair.
pub fn sample(rows: &[Row], transitions: &[(Option<usize>, Option<usize>)]) -> Change {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.id).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.name).collect::<Vec<_>>(),
        )),
        Arc::new(Float64Array::from(
            rows.iter().map(|r| r.amount).collect::<Vec<_>>(),
        )),
    ];
    let schema = people();
    let values = RecordBatch::try_new(schema.arrow().clone(), columns).unwrap();
    let image = |row: usize| RowImage {
        value: RowRef { row },
        original_clock: None,
        order: LogicalOrder(row as u128),
    };
    let transitions = transitions
        .iter()
        .enumerate()
        .map(|(index, (before, after))| RowTransition {
            row_id: LogicalRowId(1000 + index as u128),
            before: before.map(image),
            after: after.map(image),
        })
        .collect();
    Change::new(
        schema,
        values,
        AcceptedChange {
            id: LogicalChangeId(7),
            trigger: TriggerContext::None,
            order: LogicalOrder(9),
            transitions,
        },
    )
    .unwrap()
}

/// The same change with a trigger clock and a distinct original clock on every image.
pub fn with_clocks(change: Change) -> Change {
    let clock = |nanos| {
        Some(EventClock {
            timeline: TimelineId(7),
            timestamp_nanos: nanos,
        })
    };
    let mut accepted = change.change().clone();
    accepted.trigger = TriggerContext::Single {
        origin: ComponentId(3),
        clock: clock(5).unwrap(),
    };
    for (index, transition) in accepted.transitions.iter_mut().enumerate() {
        for (slot, image) in [&mut transition.before, &mut transition.after]
            .into_iter()
            .enumerate()
        {
            if let Some(image) = image {
                image.original_clock = clock(100 * (index as i64 + 1) + slot as i64);
            }
        }
    }
    Change::new(change.schema().clone(), change.values().clone(), accepted).unwrap()
}

/// An output that remembers what it was given.
#[derive(Default)]
pub struct Recorder {
    pub records: Vec<StreamRecord<Change>>,
    pub watermarks: Vec<i64>,
    pub statuses: Vec<WatermarkStatus>,
}

impl Output<Change> for Recorder {
    fn collect(&mut self, record: &StreamRecord<Change>) -> Result<(), OperatorError> {
        self.records.push(record.copy(record.value().clone()));
        Ok(())
    }

    fn emit_watermark(&mut self, mark: Watermark) -> Result<(), OperatorError> {
        self.watermarks.push(mark.timestamp());
        Ok(())
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) -> Result<(), OperatorError> {
        self.statuses.push(status);
        Ok(())
    }
}
