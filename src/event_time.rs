//! `EVENT_TIMESTAMP()` and `EVENT_DATE()` (SQL.md "Event time and progress"): the
//! triggering event's raw event time, the value of the source's `WATERMARK FOR`
//! column (not the watermark), and its UTC date.
//!
//! The pipeline runs each operator inside [`with_times`], which makes the event times
//! of the rows being evaluated available to these functions. The planner refuses them
//! where there is no triggering event: on a source without `WATERMARK FOR`, and on
//! the output of a window, whose rows are aggregates rather than events.

use datafusion::arrow::array::{ArrayRef, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, exec_err};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use std::cell::RefCell;

thread_local! {
    static TIMES: RefCell<Option<Int64Array>> = const { RefCell::new(None) };
}

/// Run `f` with `times` (milliseconds, one per row) as the rows' event times.
pub fn with_times<R>(times: Option<&Int64Array>, f: impl FnOnce() -> R) -> R {
    let previous = TIMES.with(|t| t.replace(times.cloned()));
    let result = f();
    TIMES.with(|t| *t.borrow_mut() = previous);
    result
}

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

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(times) = TIMES.with(|t| t.borrow().clone()) else {
            return exec_err!("{}() needs the triggering event's time", self.name.to_uppercase());
        };
        if times.len() != args.number_rows {
            return exec_err!(
                "{}(): {} event times for {} rows",
                self.name.to_uppercase(),
                times.len(),
                args.number_rows
            );
        }
        let timestamps = cast(&times, &DataType::Timestamp(TimeUnit::Millisecond, None))?;
        let out: ArrayRef = cast(&timestamps, &self.result)?;
        Ok(ColumnarValue::Array(out))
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
