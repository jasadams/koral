//! An application's own Koral binary: the `koral` command line plus one function of
//! its own, `initials(name)`, which jobs can call like any built-in function.
//!
//! ```sh
//! cargo run --example custom_function -- run job.sql --state-dir ./state/job
//! ```

use datafusion::arrow::array::{ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};
use std::sync::Arc;

/// `initials('Ada Lovelace')` is `'AL'`.
fn initials() -> ScalarUDF {
    create_udf(
        "initials",
        vec![DataType::Utf8],
        DataType::Utf8,
        // The same input always gives the same output, so replays after a crash agree.
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
            let names = ColumnarValue::values_to_arrays(args)?;
            let out: StringArray = names[0]
                .as_string::<i32>()
                .iter()
                .map(|name| {
                    name.map(|n| {
                        n.split_whitespace()
                            .filter_map(|w| w.chars().next())
                            .collect::<String>()
                    })
                })
                .collect();
            Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
        }),
    )
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    koral::cli::main(vec![initials()]).await
}
