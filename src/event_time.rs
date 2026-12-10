//! `EVENT_TIMESTAMP()` and `EVENT_DATE()` (SQL.md "Event time and progress"): the
//! triggering event's raw event time, the value of the source's `WATERMARK FOR`
//! column (not the watermark), and its UTC date.
//!
//! The planner rewrites each call into a cast of [`COLUMN`], a hidden column holding
//! each row's event time in milliseconds, and the pipeline appends that column to the
//! rows an expression using it is evaluated on. The calls are refused where there is
//! no triggering event: on a source without `WATERMARK FOR`, on a window's output
//! (whose rows are aggregates, not events), and in a source's own columns.

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result, exec_err};
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

/// The hidden column of event times, in milliseconds.
pub const COLUMN: &str = "__koral_event_time";

/// Whether `expr` calls `EVENT_TIMESTAMP()` or `EVENT_DATE()`.
pub fn uses(expr: &Expr) -> bool {
    let mut found = false;
    expr.apply(|e| {
        if let Expr::ScalarFunction(f) = e
            && matches!(f.func.name(), "event_timestamp" | "event_date")
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("visiting an expression does not fail");
    found
}

/// Rewrite the calls in `expr` into casts of [`COLUMN`].
pub fn bind(expr: Expr) -> Result<Expr> {
    let timestamp = DataType::Timestamp(TimeUnit::Millisecond, None);
    Ok(expr
        .transform(|e| {
            let Expr::ScalarFunction(f) = &e else {
                return Ok(Transformed::no(e));
            };
            let column = Expr::Column(Column::from_name(COLUMN));
            let cast = |e: Expr, t: &DataType| Expr::Cast(Cast::new(Box::new(e), t.clone()));
            Ok(match f.func.name() {
                "event_timestamp" => Transformed::yes(cast(column, &timestamp)),
                "event_date" => Transformed::yes(cast(cast(column, &timestamp), &DataType::Date32)),
                _ => Transformed::no(e),
            })
        })?
        .data)
}

/// `schema` with [`COLUMN`] appended.
pub fn schema_with(schema: &DFSchema) -> Result<DFSchema> {
    schema.join(&DFSchema::try_from(Schema::new(vec![Field::new(
        COLUMN,
        DataType::Int64,
        false,
    )]))?)
}

/// `batch` with the event times appended as [`COLUMN`].
pub fn batch_with(batch: &RecordBatch, times: &Int64Array) -> Result<RecordBatch> {
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new(COLUMN, DataType::Int64, false)));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(times.clone()) as ArrayRef);
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        columns,
        &options,
    )?)
}

/// The functions as DataFusion sees them while planning; [`bind`] replaces every call.
#[derive(Debug, PartialEq, Eq, Hash)]
struct EventFunction {
    name: &'static str,
    result: DataType,
    signature: Signature,
}

impl ScalarUDFImpl for EventFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.result.clone())
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("{}() was not bound to the event's time", self.name.to_uppercase())
    }
}

pub fn register(context: &SessionContext) {
    for (name, result) in [
        ("event_timestamp", DataType::Timestamp(TimeUnit::Millisecond, None)),
        ("event_date", DataType::Date32),
    ] {
        context.register_udf(ScalarUDF::from(EventFunction {
            name,
            result,
            // Volatile, so the planner never folds it into a constant.
            signature: Signature::exact(vec![], Volatility::Volatile),
        }));
    }
}
