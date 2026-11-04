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
                value: RowRef { batch: 0, row },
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
fn accepts_complete_changes() {
    let (schema, batch) = ints(vec![Some(1), Some(2)], false);
    let changes = ChangeBatch::new(schema, vec![batch], vec![insert(0, 1), insert(1, 2)]).unwrap();
    assert_eq!(changes.rows(), 2);
}

#[test]
fn reference_outside_the_values_is_refused() {
    let (schema, batch) = ints(vec![Some(1)], false);
    assert_eq!(
        ChangeBatch::new(schema, vec![batch], vec![insert(5, 1)]).unwrap_err(),
        Invalid::Reference
    );
}

#[test]
fn change_order_must_increase_and_ids_must_be_unique() {
    let (schema, batch) = ints(vec![Some(1), Some(2)], false);
    assert_eq!(
        ChangeBatch::new(
            schema.clone(),
            vec![batch.clone()],
            vec![insert(0, 2), insert(1, 1)]
        )
        .unwrap_err(),
        Invalid::Change
    );
    assert_eq!(
        ChangeBatch::new(schema, vec![batch], vec![]).unwrap_err(),
        Invalid::Change
    );
}

#[test]
fn decimal_value_beyond_its_precision_is_refused() {
    let schema = schema(Field::new("d", DataType::Decimal128(3, 0), false));
    let values = Decimal128Array::from(vec![1000_i128]).with_data_type(DataType::Decimal128(3, 0));
    let batch = RecordBatch::try_new(schema.arrow().clone(), vec![Arc::new(values)]).unwrap();
    assert_eq!(
        ChangeBatch::new(schema, vec![batch], vec![insert(0, 1)]).unwrap_err(),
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
