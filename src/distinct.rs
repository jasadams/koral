//! Koral's accumulator for the `DISTINCT` aggregates whose result depends on the order
//! their distinct values are combined in: a float `SUM`, `AVG` or variance adds the
//! distinct values up, so the order changes the last digits; `ARRAY_AGG(DISTINCT ...)` and
//! `STRING_AGG(DISTINCT ...)` list or join them, so the order is the result's.
//!
//! DataFusion keeps the values in a hash set whose iteration order depends on how the set
//! grew and merged: a group rebuilt from its stored state, or after a cache eviction, can
//! give other last digits or another element order. This accumulator keeps the values in
//! their Arrow row format's order instead, a total order fixed by the values alone (each
//! distinct value's row is unique), and combines them in that order. The same input then
//! gives the same result for any batching, restart or eviction, and the state it stores is
//! that order, so a restore picks it up as it was.

use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, new_empty_array};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::Result as DfResult;
use datafusion::common::ScalarValue;
use datafusion::common::internal_datafusion_err;
use datafusion::common::utils::SingleRowListArrayBuilder;
use datafusion::logical_expr::Accumulator;
use std::collections::BTreeSet;
use std::sync::Arc;

/// The aggregate a fixed-order accumulator computes, and how it treats nulls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    /// `SUM(DISTINCT x)` over `DOUBLE`: the sum of the distinct values, in order.
    Sum,
    /// `AVG(DISTINCT x)` over `DOUBLE`: that sum divided by their number, as DataFusion's
    /// `AVG` computes it.
    Avg,
    /// `VAR_SAMP(DISTINCT x)` or `VAR_POP(DISTINCT x)` over `DOUBLE`: the variance of the
    /// distinct values, in order, as DataFusion computes it (the mean, then the squared
    /// distances from it, divided by n - 1 or n).
    Var { sample: bool },
    /// `ARRAY_AGG(DISTINCT x)`: the distinct values, in order. A null is one value unless
    /// the aggregate ignores nulls.
    Array { ignore_nulls: bool },
    /// `STRING_AGG(DISTINCT x, delimiter)`: the distinct values in order, joined.
    StringAgg { delimiter: String },
}

impl Kind {
    /// Which of these Koral keeps for aggregate `name`, if any: a `DISTINCT` float `SUM`,
    /// `AVG` or variance (whose additions depend on their order), or `ARRAY_AGG`/
    /// `STRING_AGG` with `DISTINCT` and no `ORDER BY` of their own (whose elements' order
    /// is their result). `ordered` is whether the aggregate has an `ORDER BY` of its own:
    /// DataFusion's distinct collection sorts by it, so Koral leaves that one alone.
    pub fn of(
        name: &str,
        distinct: bool,
        input: &DataType,
        ordered: bool,
        ignore_nulls: bool,
        delimiter: Option<&str>,
    ) -> Option<Kind> {
        if !distinct {
            return None;
        }
        let string = matches!(input, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        match name {
            "sum" if *input == DataType::Float64 => Some(Kind::Sum),
            "avg" if *input == DataType::Float64 => Some(Kind::Avg),
            "var" if *input == DataType::Float64 => Some(Kind::Var { sample: true }),
            "var_pop" if *input == DataType::Float64 => Some(Kind::Var { sample: false }),
            "array_agg" if !ordered => Some(Kind::Array { ignore_nulls }),
            "string_agg" if !ordered && string => Some(Kind::StringAgg {
                delimiter: delimiter.unwrap_or_default().to_string(),
            }),
            _ => None,
        }
    }
}

/// One aggregate's fixed-order accumulator, made once and shared by its groups and
/// windows: its kind, its values' type, and the row format that orders them.
#[derive(Debug)]
pub struct Spec {
    kind: Kind,
    input: DataType,
    converter: Arc<RowConverter>,
}

impl Spec {
    /// Koral's accumulator for aggregate `name` with `DISTINCT` over `input`, if it needs
    /// one; `delimiter` is `STRING_AGG`'s literal separator.
    pub fn of(
        name: &str,
        distinct: bool,
        input: &DataType,
        ordered: bool,
        ignore_nulls: bool,
        delimiter: Option<&str>,
    ) -> Result<Option<Spec>> {
        let Some(kind) = Kind::of(name, distinct, input, ordered, ignore_nulls, delimiter) else {
            return Ok(None);
        };
        Ok(Some(Spec {
            kind,
            input: input.clone(),
            converter: Arc::new(RowConverter::new(vec![SortField::new(input.clone())])?),
        }))
    }

    pub fn accumulator(&self) -> Ordered {
        Ordered {
            kind: self.kind.clone(),
            input: self.input.clone(),
            converter: self.converter.clone(),
            values: BTreeSet::new(),
        }
    }
}

/// One group's or window's distinct values, in their row format's order.
#[derive(Debug)]
pub struct Ordered {
    kind: Kind,
    input: DataType,
    converter: Arc<RowConverter>,
    values: BTreeSet<OwnedRow>,
}

impl Ordered {
    /// Add the values of `column` not held yet: no null for a `SUM`, `AVG` or variance,
    /// and none for a collection that ignores them.
    fn add(&mut self, column: &ArrayRef) -> DfResult<()> {
        if column.is_empty() {
            return Ok(());
        }
        let rows = self.converter.convert_columns(std::slice::from_ref(column))?;
        for row in 0..rows.num_rows() {
            let counts = match &self.kind {
                // A sum, an average or a variance never counts a NULL.
                Kind::Sum | Kind::Avg | Kind::Var { .. } => false,
                // A collection keeps it as one value unless told to ignore nulls;
                // `STRING_AGG` drops it when it joins the values, as DataFusion does.
                Kind::Array { ignore_nulls } => !*ignore_nulls,
                Kind::StringAgg { .. } => false,
            };
            if column.is_null(row) && !counts {
                continue;
            }
            self.values.insert(rows.row(row).owned());
        }
        Ok(())
    }

    /// The distinct values as a column, in order.
    fn column(&self) -> DfResult<ArrayRef> {
        if self.values.is_empty() {
            return Ok(new_empty_array(&self.input));
        }
        let parser = self.converter.parser();
        let mut columns = self
            .converter
            .convert_rows(self.values.iter().map(|row| parser.parse(row.row().data())))?;
        columns
            .pop()
            .ok_or_else(|| internal_datafusion_err!("a distinct set's row converter made no column"))
    }

    /// The distinct values as one row of a list, the accumulator's state.
    fn list(&self) -> DfResult<ScalarValue> {
        Ok(ScalarValue::List(
            SingleRowListArrayBuilder::new(self.column()?).build_list_array().into(),
        ))
    }
}

impl Accumulator for Ordered {
    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![self.list()?])
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        if let Some(column) = values.first() {
            self.add(column)?;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let Some(state) = states.first() else {
            return Ok(());
        };
        let list = state.as_list::<i32>();
        if !list.is_null(0) {
            self.add(&list.value(0))?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        match &self.kind {
            Kind::Sum | Kind::Avg => {
                let column = self.column()?;
                let Some(values) = column.as_any().downcast_ref::<Float64Array>() else {
                    return Err(internal_datafusion_err!(
                        "a DISTINCT sum or average's values are not floats"
                    ));
                };
                let mut sum = None;
                let mut count = 0u64;
                for value in values.iter().flatten() {
                    sum = Some(sum.unwrap_or(0.0) + value);
                    count += 1;
                }
                Ok(match (self.kind.clone(), sum) {
                    (_, None) => ScalarValue::Float64(None),
                    (Kind::Sum, Some(sum)) => ScalarValue::Float64(Some(sum)),
                    (Kind::Avg, Some(sum)) => ScalarValue::Float64(Some(sum / count as f64)),
                    _ => unreachable!("only a sum or an average adds values"),
                })
            }
            Kind::Var { sample } => {
                let column = self.column()?;
                let Some(values) = column.as_any().downcast_ref::<Float64Array>() else {
                    return Err(internal_datafusion_err!("a DISTINCT variance's values are not floats"));
                };
                let values: Vec<f64> = values.iter().flatten().collect();
                let count = values.len();
                if count == 0 || (count == 1 && *sample) {
                    return Ok(ScalarValue::Float64(None));
                }
                let mean = values.iter().sum::<f64>() / count as f64;
                let m2 = values.iter().map(|value| (value - mean) * (value - mean)).sum::<f64>();
                let count = if *sample { count - 1 } else { count };
                Ok(ScalarValue::Float64(Some(m2 / count as f64)))
            }
            Kind::Array { .. } => {
                if self.values.is_empty() {
                    // As DataFusion's `ARRAY_AGG(DISTINCT ...)` gives an empty group.
                    return Ok(ScalarValue::new_null_list(self.input.clone(), true, 1));
                }
                self.list()
            }
            Kind::StringAgg { delimiter } => {
                if self.values.is_empty() {
                    // As DataFusion's `STRING_AGG(DISTINCT ...)` gives no values; one empty
                    // string is a value, joined to "".
                    return Ok(ScalarValue::LargeUtf8(None));
                }
                let column = self.column()?;
                let strings = datafusion::arrow::compute::cast(&column, &DataType::Utf8)?;
                let strings = strings.as_string::<i32>();
                let joined = strings.iter().flatten().collect::<Vec<_>>().join(delimiter);
                Ok(ScalarValue::LargeUtf8(Some(joined)))
            }
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.values.iter().map(|row| row.row().data().len()).sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};

    fn ordered(kind: Kind, input: DataType) -> Ordered {
        Ordered {
            kind,
            converter: Arc::new(RowConverter::new(vec![SortField::new(input.clone())]).unwrap()),
            input,
            values: BTreeSet::new(),
        }
    }

    fn floats(values: &[f64]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    /// The same values, in any order, in any batches, merged in any order and restored
    /// from their state, give the same sum, average, elements and state.
    #[test]
    fn a_distinct_set_is_the_same_whatever_its_history() {
        let values = [1e16, -1e16, 0.1, 1.0, 3.25, 7.0, -0.5, 2.0, 0.3, 1e-9, -1e16, 0.1, 7.0];
        for kind in [
            Kind::Sum,
            Kind::Avg,
            Kind::Var { sample: true },
            Kind::Var { sample: false },
            Kind::Array { ignore_nulls: false },
        ] {
            let mut reference = ordered(kind.clone(), DataType::Float64);
            reference.add(&floats(&values)).unwrap();
            let state = reference.state().unwrap();
            let result = reference.evaluate().unwrap();
            for split in 1..values.len() {
                let mut first = ordered(kind.clone(), DataType::Float64);
                let mut second = ordered(kind.clone(), DataType::Float64);
                first.add(&floats(&values[..split])).unwrap();
                second.add(&floats(&values[split..])).unwrap();
                second
                    .merge_batch(&[first.state().unwrap()[0].to_array().unwrap()])
                    .unwrap();
                let mut restored = ordered(kind.clone(), DataType::Float64);
                restored
                    .merge_batch(&[second.state().unwrap()[0].to_array().unwrap()])
                    .unwrap();
                assert_eq!(restored.state().unwrap(), state, "{kind:?} split at {split}");
                assert_eq!(restored.evaluate().unwrap(), result, "{kind:?} split at {split}");
            }
        }
        // The values are combined in their row format's order, by value: a set of
        // numbers comes out ascending, whatever order it was built in.
        let mut sum = ordered(Kind::Sum, DataType::Float64);
        sum.add(&floats(&[3.0, 1.0, 2.0, 1.0])).unwrap();
        let ScalarValue::List(list) = sum.state().unwrap().pop().unwrap() else {
            panic!("a sum's state is a list");
        };
        let list = list.value(0);
        let list = list.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(
            (0..list.len()).map(|i| list.value(i)).collect::<Vec<_>>(),
            [1.0, 2.0, 3.0]
        );
    }

    /// `-0.0` and `0.0` are different values, as DataFusion's distinct set holds them.
    #[test]
    fn a_collection_keeps_the_values_distinct() {
        let mut collection = ordered(Kind::Array { ignore_nulls: false }, DataType::Float64);
        collection.add(&floats(&[0.0, -0.0, f64::NAN, f64::NAN, -0.0])).unwrap();
        let ScalarValue::List(list) = collection.evaluate().unwrap() else {
            panic!("a collection is a list");
        };
        assert_eq!(list.value(0).len(), 3, "0.0, -0.0 and NaN");
    }

    /// A collection keeps a null unless it ignores them; a sum, an average or a variance
    /// never counts one.
    #[test]
    fn nulls_are_kept_or_left_out() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), None, Some(1), None]));
        let mut kept = ordered(Kind::Array { ignore_nulls: false }, DataType::Int64);
        kept.add(&values).unwrap();
        assert_eq!(kept.values.len(), 3, "2, 1 and NULL");
        let mut ignored = ordered(Kind::Array { ignore_nulls: true }, DataType::Int64);
        ignored.add(&values).unwrap();
        assert_eq!(ignored.values.len(), 2);
    }

    /// An empty `ARRAY_AGG(DISTINCT ...)` is a NULL list, as DataFusion's is; an empty sum,
    /// average, variance or string aggregation is NULL.
    #[test]
    fn empty_aggregates_are_null() {
        let mut collection = ordered(Kind::Array { ignore_nulls: true }, DataType::Int64);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![None]));
        collection.add(&values).unwrap();
        assert!(collection.evaluate().unwrap().is_null());
        for kind in [
            Kind::Sum,
            Kind::Avg,
            Kind::Var { sample: true },
            Kind::Var { sample: false },
        ] {
            let mut aggregate = ordered(kind, DataType::Float64);
            assert_eq!(aggregate.evaluate().unwrap(), ScalarValue::Float64(None));
        }
        let mut joined = ordered(
            Kind::StringAgg {
                delimiter: ",".to_string(),
            },
            DataType::Utf8,
        );
        let values: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>]));
        joined.add(&values).unwrap();
        assert_eq!(joined.evaluate().unwrap(), ScalarValue::LargeUtf8(None));
        // One empty string is a value: DataFusion joins it to "" rather than NULL.
        let mut empty = ordered(
            Kind::StringAgg {
                delimiter: ",".to_string(),
            },
            DataType::Utf8,
        );
        empty.add(&values_array(&[""])).unwrap();
        assert_eq!(empty.evaluate().unwrap(), ScalarValue::LargeUtf8(Some(String::new())));
        // A null is dropped before the join, so nulls beside an empty string still join
        // to "".
        let mut mixed = ordered(
            Kind::StringAgg {
                delimiter: ",".to_string(),
            },
            DataType::Utf8,
        );
        let values: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>, Some("")]));
        mixed.add(&values).unwrap();
        assert_eq!(mixed.evaluate().unwrap(), ScalarValue::LargeUtf8(Some(String::new())));
    }

    /// A variance and a joined string are DataFusion's values: the mean, then the squared
    /// distances from it, divided by n - 1 or n; the strings joined in order.
    #[test]
    fn a_variance_and_a_joined_string_are_their_own_values() {
        let mut sample = ordered(Kind::Var { sample: true }, DataType::Float64);
        sample.add(&floats(&[3.0, 1.0, 2.0])).unwrap();
        assert_eq!(sample.evaluate().unwrap(), ScalarValue::Float64(Some(1.0)));
        let mut population = ordered(Kind::Var { sample: false }, DataType::Float64);
        population.add(&floats(&[3.0, 1.0, 2.0])).unwrap();
        assert_eq!(population.evaluate().unwrap(), ScalarValue::Float64(Some(2.0 / 3.0)));
        let mut one = ordered(Kind::Var { sample: true }, DataType::Float64);
        one.add(&floats(&[7.0])).unwrap();
        assert_eq!(one.evaluate().unwrap(), ScalarValue::Float64(None));

        let mut joined = ordered(
            Kind::StringAgg {
                delimiter: ",".to_string(),
            },
            DataType::Utf8,
        );
        joined.add(&values_array(&["b", "a", "c", "b"])).unwrap();
        assert_eq!(
            joined.evaluate().unwrap(),
            ScalarValue::LargeUtf8(Some("a,b,c".to_string()))
        );
    }

    /// The state is a list of the values in row format order, whatever their type, and
    /// `STRING_AGG` joins them in that order.
    #[test]
    fn the_state_is_a_list_of_the_values_in_order() {
        let mut strings = ordered(Kind::Array { ignore_nulls: false }, DataType::Utf8);
        let values: ArrayRef = Arc::new(StringArray::from(vec!["b", "a", "c", "b"]));
        strings.add(&values).unwrap();
        let ScalarValue::List(list) = strings.state().unwrap().pop().unwrap() else {
            panic!("a collection's state is a list");
        };
        let values = list.value(0);
        let values: Vec<&str> = (0..values.len())
            .map(|i| values.as_any().downcast_ref::<StringArray>().unwrap().value(i))
            .collect();
        assert_eq!(values, ["a", "b", "c"]);

        let mut joined = ordered(
            Kind::StringAgg {
                delimiter: ",".to_string(),
            },
            DataType::Utf8,
        );
        joined.add(&values_array(&["b", "a", "c", "b"])).unwrap();
        assert_eq!(
            joined.evaluate().unwrap(),
            ScalarValue::LargeUtf8(Some("a,b,c".to_string()))
        );
    }

    fn values_array(values: &[&str]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }
}
