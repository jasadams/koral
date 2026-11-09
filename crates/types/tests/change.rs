use arrow_array::{Decimal128Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use koral_types::*;
use std::sync::Arc;

fn schema(field: Field) -> Arc<BoundSchema> {
    Arc::new(BoundSchema::new(Arc::new(Schema::new(vec![field])), vec![FieldId(1)]).unwrap())
}

fn insert(row: usize, order: u128) -> AcceptedChange {
    AcceptedChange {
        id: LogicalChangeId(order),
        trigger: TriggerContext::None,
        order: LogicalOrder(order),
        transitions: vec![RowTransition {
            row_id: LogicalRowId(order),
            before: None,
            after: Some(RowImage {
                value: RowRef { row },
                original_clock: None,
                order: LogicalOrder(order),
            }),
        }],
    }
}

fn ints(values: Vec<Option<i64>>, nullable: bool) -> (Arc<BoundSchema>, RecordBatch) {
    let schema = schema(Field::new("v", DataType::Int64, nullable));
    let batch = RecordBatch::try_new(
        schema.arrow().clone(),
        vec![Arc::new(Int64Array::from(values))],
    )
    .unwrap();
    (schema, batch)
}

#[test]
fn accepts_one_complete_change() {
    let (schema, batch) = ints(vec![Some(1)], false);
    let change = Change::new(schema, batch, insert(0, 1)).unwrap();
    assert_eq!(change.rows(), 1);
    assert_eq!(change.change().order, LogicalOrder(1));
}

#[test]
fn a_change_carries_its_before_and_after_images_together() {
    let (schema, batch) = ints(vec![Some(1), Some(2)], false);
    let update = AcceptedChange {
        id: LogicalChangeId(1),
        trigger: TriggerContext::None,
        order: LogicalOrder(1),
        transitions: vec![RowTransition {
            row_id: LogicalRowId(1),
            before: Some(RowImage {
                value: RowRef { row: 0 },
                original_clock: None,
                order: LogicalOrder(1),
            }),
            after: Some(RowImage {
                value: RowRef { row: 1 },
                original_clock: None,
                order: LogicalOrder(1),
            }),
        }],
    };
    assert_eq!(Change::new(schema, batch, update).unwrap().rows(), 2);
}

#[test]
fn reference_outside_the_values_is_refused() {
    let (schema, batch) = ints(vec![Some(1)], false);
    assert_eq!(
        Change::new(schema, batch, insert(5, 1)).unwrap_err(),
        Invalid::Reference
    );
}

#[test]
fn a_change_without_transitions_or_images_is_refused() {
    let (schema, batch) = ints(vec![Some(1)], false);
    let mut none = insert(0, 1);
    none.transitions.clear();
    assert_eq!(
        Change::new(schema.clone(), batch.clone(), none).unwrap_err(),
        Invalid::Change
    );
    let mut empty = insert(0, 1);
    empty.transitions[0].after = None;
    assert_eq!(
        Change::new(schema, batch, empty).unwrap_err(),
        Invalid::Change
    );
}

#[test]
fn a_change_refuses_duplicate_row_ids() {
    let (schema, batch) = ints(vec![Some(1), Some(2)], false);
    let mut change = insert(0, 1);
    let mut second = change.transitions[0].clone();
    second.after = Some(RowImage {
        value: RowRef { row: 1 },
        original_clock: None,
        order: LogicalOrder(1),
    });
    change.transitions.push(second);
    assert_eq!(
        Change::new(schema, batch, change).unwrap_err(),
        Invalid::Change
    );
}

#[test]
fn decimal_value_beyond_its_precision_is_refused() {
    let schema = schema(Field::new("d", DataType::Decimal128(3, 0), false));
    let values = Decimal128Array::from(vec![1000_i128]).with_data_type(DataType::Decimal128(3, 0));
    let batch = RecordBatch::try_new(schema.arrow().clone(), vec![Arc::new(values)]).unwrap();
    assert_eq!(
        Change::new(schema, batch, insert(0, 1)).unwrap_err(),
        Invalid::Schema
    );
}

#[test]
fn unsupported_arrow_encodings_are_refused_in_a_schema() {
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let result = BoundSchema::new(
        Arc::new(Schema::new(vec![Field::new("d", dictionary, false)])),
        vec![FieldId(1)],
    );
    assert_eq!(result.unwrap_err(), Invalid::Unsupported);
}
