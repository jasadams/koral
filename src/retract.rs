//! Aggregates that can take a row away again, for a GROUP BY over another GROUP BY's
//! changes ([`crate::group`]): a change subtracts the row a key had and adds the one it
//! has now, so no member of a group is stored or read.
//!
//! - `COUNT`, and `SUM` of integers, are two numbers ([`crate::native::State`]).
//! - `SUM` and `AVG` of floats, and `AVG` of integers (which DataFusion computes in
//!   `DOUBLE`), keep an exact sum ([`bitrep::SumF64`]): every finite value is added to a
//!   fixed-point number wide enough to hold any of them, and taken away by adding its
//!   negation, so no rounding error stays behind and the order of changes does not
//!   matter. NaN and the infinities are not numbers that can be taken away again, so they
//!   are counted beside it.
//! - `SUM` and `AVG` of decimals keep an integer sum, which wraps as DataFusion's does.
//! - `MIN` and `MAX` keep the current extreme here; which values a group holds, and how
//!   many of each, is in the state store (see [`crate::group`]).

use crate::native::{self, Native};
use crate::window::{Aggregates, Inputs};
use anyhow::{Result, anyhow};
use bitrep::SumF64;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, UInt32Array};
use datafusion::arrow::compute::{SortOptions, cast, take};
use datafusion::arrow::datatypes::{DataType, Decimal256Type, Float64Type, Int64Type, UInt64Type, i256};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::ScalarValue;
use std::sync::Arc;

/// How one aggregate takes rows away.
pub(crate) enum Retract {
    Count,
    SumI,
    SumU,
    SumF,
    AvgF,
    SumDecimal,
    AvgDecimal,
    /// `MIN` or `MAX`. Its values are held in Arrow's row format, ordered so the answer is
    /// the smallest: descending for `MAX`.
    Extreme(RowConverter),
}

/// One aggregate's values for a batch of rows.
pub(crate) struct Column {
    /// Whether each row counts: its FILTER holds and its value is not NULL.
    pub counted: Vec<bool>,
    values: Values,
}

enum Values {
    None,
    Array(ArrayRef),
    Rows(Rows),
}

impl Column {
    /// Row `r`'s value as a `MIN` or `MAX` holds it.
    pub fn row(&self, r: usize) -> &[u8] {
        match &self.values {
            Values::Rows(rows) => rows.row(r).data(),
            _ => unreachable!("only a MIN or MAX holds values as rows"),
        }
    }
}

/// One group's state for one aggregate.
pub(crate) enum Total {
    /// `COUNT` and integer `SUM`.
    Native(native::State),
    Float {
        /// The exact sum of the finite values.
        sum: Box<SumF64>,
        n: u64,
        nan: u64,
        positive_infinity: u64,
        negative_infinity: u64,
    },
    Decimal {
        sum: i256,
        n: u64,
    },
    /// The current `MIN` or `MAX`, as [`Retract::Extreme`] holds it.
    Extreme(Option<Box<[u8]>>),
}

/// The error for a row taken away from a group that does not hold it.
pub(crate) fn damaged() -> anyhow::Error {
    anyhow!("damaged group: a change takes away a value the group does not hold")
}

impl Retract {
    /// How aggregate `a` takes rows away, if it can.
    pub fn of(aggregates: &Aggregates, a: usize) -> Result<Option<Retract>> {
        let shape = aggregates.shape(a)?;
        // A volatile argument or FILTER would give the row taken away another value than
        // it was added with.
        if shape.volatile {
            return Ok(None);
        }
        let Some(input) = shape.inputs.first() else {
            return Ok(None);
        };
        Ok(match (shape.name, input) {
            // DISTINCT changes nothing for the smallest and largest value.
            ("min" | "max", t) if ordered(t) => {
                let options = SortOptions {
                    descending: shape.name == "max",
                    nulls_first: false,
                };
                Some(Retract::Extreme(RowConverter::new(vec![SortField::new_with_options(
                    t.clone(),
                    options,
                )])?))
            }
            _ if shape.distinct => None,
            ("count", _) if shape.inputs.len() == 1 => Some(Retract::Count),
            ("sum", DataType::Int64) => Some(Retract::SumI),
            ("sum", DataType::UInt64) => Some(Retract::SumU),
            ("sum", DataType::Float64) => Some(Retract::SumF),
            ("avg", DataType::Float64) => Some(Retract::AvgF),
            ("sum", t) if t.is_decimal() => Some(Retract::SumDecimal),
            ("avg", t) if t.is_decimal() => Some(Retract::AvgDecimal),
            _ => None,
        })
    }

    /// A new group's state.
    pub fn empty(&self) -> Total {
        match self {
            Retract::Count | Retract::SumI | Retract::SumU => Total::Native(native::State::default()),
            Retract::SumF | Retract::AvgF => Total::Float {
                sum: Box::default(),
                n: 0,
                nan: 0,
                positive_infinity: 0,
                negative_infinity: 0,
            },
            Retract::SumDecimal | Retract::AvgDecimal => Total::Decimal { sum: i256::ZERO, n: 0 },
            Retract::Extreme(_) => Total::Extreme(None),
        }
    }

    /// Aggregate `a`'s inputs for a batch ([`Aggregates::evaluate_inputs`]) as
    /// [`Self::apply`] reads them.
    pub fn column(&self, input: &Inputs) -> Result<Column> {
        let value = &input.values[0];
        let nulls = value.logical_nulls();
        let counted = (0..value.len())
            .map(|r| {
                nulls.as_ref().is_none_or(|n| n.is_valid(r))
                    && input.filter.as_ref().is_none_or(|f| f.is_valid(r) && f.value(r))
            })
            .collect();
        let values = match self {
            Retract::Count => Values::None,
            Retract::SumI | Retract::SumU | Retract::SumF | Retract::AvgF => Values::Array(value.clone()),
            Retract::SumDecimal | Retract::AvgDecimal => {
                let (DataType::Decimal32(_, scale)
                | DataType::Decimal64(_, scale)
                | DataType::Decimal128(_, scale)
                | DataType::Decimal256(_, scale)) = value.data_type()
                else {
                    return Err(anyhow!("a decimal aggregate over {}", value.data_type()));
                };
                Values::Array(cast(value, &DataType::Decimal256(76, *scale))?)
            }
            Retract::Extreme(converter) => Values::Rows(converter.convert_columns(std::slice::from_ref(value))?),
        };
        Ok(Column { counted, values })
    }

    /// Add row `r` of `column` to `total` (`add`), or take it away. A `MIN` or `MAX` is
    /// kept by the caller, which has the group's values.
    pub fn apply(&self, total: &mut Total, column: &Column, r: usize, add: bool) -> Result<()> {
        if !column.counted[r] {
            return Ok(());
        }
        let count = |n: u64| {
            if add {
                Ok(n + 1)
            } else {
                n.checked_sub(1).ok_or_else(damaged)
            }
        };
        let array = || match &column.values {
            Values::Array(array) => array,
            _ => unreachable!("a sum reads its values as an array"),
        };
        match (self, total) {
            (Retract::Count, Total::Native(s)) => s.n = count(s.n)?,
            (Retract::SumI, Total::Native(s)) => {
                let x = array().as_primitive::<Int64Type>().value(r) as u64;
                s.v = if add { s.v.wrapping_add(x) } else { s.v.wrapping_sub(x) };
                s.n = count(s.n)?;
            }
            (Retract::SumU, Total::Native(s)) => {
                let x = array().as_primitive::<UInt64Type>().value(r);
                s.v = if add { s.v.wrapping_add(x) } else { s.v.wrapping_sub(x) };
                s.n = count(s.n)?;
            }
            (
                Retract::SumF | Retract::AvgF,
                Total::Float {
                    sum,
                    n,
                    nan,
                    positive_infinity,
                    negative_infinity,
                },
            ) => {
                let x = array().as_primitive::<Float64Type>().value(r);
                *n = count(*n)?;
                if x.is_finite() {
                    sum.add(if add { x } else { -x });
                } else {
                    let special = if x.is_nan() {
                        nan
                    } else if x > 0.0 {
                        positive_infinity
                    } else {
                        negative_infinity
                    };
                    *special = count(*special)?;
                }
            }
            (Retract::SumDecimal | Retract::AvgDecimal, Total::Decimal { sum, n }) => {
                let x = array().as_primitive::<Decimal256Type>().value(r);
                *sum = if add { sum.wrapping_add(x) } else { sum.wrapping_sub(x) };
                *n = count(*n)?;
            }
            _ => unreachable!("an aggregate's state is always of its kind"),
        }
        Ok(())
    }

    /// The results of aggregate `a` for groups with these states, as a column.
    pub fn results<'a>(
        &self,
        aggregates: &Aggregates,
        a: usize,
        totals: impl ExactSizeIterator<Item = &'a Total>,
    ) -> Result<ArrayRef> {
        let groups = totals.len();
        let float = |total: &Total| match total {
            Total::Float {
                sum,
                n,
                nan,
                positive_infinity,
                negative_infinity,
            } => (*n > 0).then(|| {
                let value = match (*nan, *positive_infinity, *negative_infinity) {
                    (0, 0, 0) => sum.value(),
                    (0, _, 0) => f64::INFINITY,
                    (0, 0, _) => f64::NEG_INFINITY,
                    _ => f64::NAN,
                };
                (value, *n)
            }),
            _ => unreachable!("an aggregate's state is always of its kind"),
        };
        let native = |native: Native, totals: &mut dyn Iterator<Item = &'a Total>| {
            let mut column = native.column(groups);
            for total in totals {
                let Total::Native(s) = total else {
                    unreachable!("an aggregate's state is always of its kind")
                };
                native.append(s, column.as_mut());
            }
            column.finish()
        };
        let mut totals = totals;
        Ok(match self {
            Retract::Count => native(Native::Count, &mut totals),
            Retract::SumI => native(Native::SumI, &mut totals),
            Retract::SumU => native(Native::SumU, &mut totals),
            Retract::SumF => Arc::new(Float64Array::from_iter(totals.map(|t| float(t).map(|(v, _)| v)))),
            Retract::AvgF => Arc::new(Float64Array::from_iter(
                totals.map(|t| float(t).map(|(v, n)| v / n as f64)),
            )),
            Retract::SumDecimal | Retract::AvgDecimal => {
                let output = aggregates.output_type(a);
                let state = aggregates.state_types_of(a)?;
                let values = totals
                    .map(|total| {
                        let Total::Decimal { sum, n } = total else {
                            unreachable!("an aggregate's state is always of its kind")
                        };
                        if *n == 0 {
                            return Ok(ScalarValue::try_from(&output)?);
                        }
                        if matches!(self, Retract::SumDecimal) {
                            return decimal(*sum, &output);
                        }
                        // DataFusion's own division, from the state it would have: the
                        // count, then the sum.
                        let count = ScalarValue::UInt64(Some(*n));
                        let mut average = aggregates.restore_one(a, &[count, decimal(*sum, &state[1])?])?;
                        Ok(average.evaluate()?)
                    })
                    .collect::<Result<Vec<_>>>()?;
                if values.is_empty() {
                    datafusion::arrow::array::new_empty_array(&output)
                } else {
                    ScalarValue::iter_to_array(values)?
                }
            }
            Retract::Extreme(converter) => {
                let extremes: Vec<Option<&[u8]>> = totals
                    .map(|total| match total {
                        Total::Extreme(value) => value.as_deref(),
                        _ => unreachable!("an aggregate's state is always of its kind"),
                    })
                    .collect();
                let parser = converter.parser();
                let values = converter.convert_rows(extremes.iter().flatten().map(|row| parser.parse(row)))?;
                // One row per group: the values decoded, and NULLs where there is none.
                let mut next = 0;
                let at = UInt32Array::from_iter(extremes.iter().map(|value| {
                    value.map(|_| {
                        next += 1;
                        next - 1
                    })
                }));
                take(&values[0], &at, None)?
            }
        })
    }

    /// Append `total` to `out`, as [`Self::read`] reads it back. Numbers are big-endian;
    /// an exact sum is stored as the words of its fixed-point number that carry
    /// information (see [`write_sum`]).
    pub fn write(&self, total: &Total, out: &mut Vec<u8>) {
        match total {
            Total::Native(s) => s.write(out),
            Total::Float {
                sum,
                n,
                nan,
                positive_infinity,
                negative_infinity,
            } => {
                for v in [n, nan, positive_infinity, negative_infinity] {
                    out.extend_from_slice(&v.to_be_bytes());
                }
                write_sum(sum, out);
            }
            Total::Decimal { sum, n } => {
                out.extend_from_slice(&sum.to_be_bytes());
                out.extend_from_slice(&n.to_be_bytes());
            }
            Total::Extreme(None) => out.push(0),
            Total::Extreme(Some(value)) => {
                out.push(1);
                out.extend_from_slice(&(value.len() as u32).to_be_bytes());
                out.extend_from_slice(value);
            }
        }
    }

    /// Read a state from the front of `bytes`, which are left after it.
    pub fn read(&self, bytes: &mut &[u8]) -> Result<Total> {
        Ok(match self {
            Retract::Count | Retract::SumI | Retract::SumU => {
                Total::Native(native::State::read(bytes).ok_or_else(cut)?)
            }
            Retract::SumF | Retract::AvgF => Total::Float {
                n: u64::from_be_bytes(read(bytes)?),
                nan: u64::from_be_bytes(read(bytes)?),
                positive_infinity: u64::from_be_bytes(read(bytes)?),
                negative_infinity: u64::from_be_bytes(read(bytes)?),
                sum: read_sum(bytes)?,
            },
            Retract::SumDecimal | Retract::AvgDecimal => Total::Decimal {
                sum: i256::from_be_bytes(read(bytes)?),
                n: u64::from_be_bytes(read(bytes)?),
            },
            Retract::Extreme(_) => match read::<1>(bytes)?[0] {
                0 => Total::Extreme(None),
                1 => {
                    let len = u32::from_be_bytes(read(bytes)?) as usize;
                    let (value, rest) = bytes.split_at_checked(len).ok_or_else(cut)?;
                    *bytes = rest;
                    Total::Extreme(Some(value.into()))
                }
                _ => return Err(cut()),
            },
        })
    }
}

/// Whether a `MIN` or `MAX` of this type orders its values as Arrow's row format does.
/// Nested values and intervals are compared another way, so their groups are read again
/// instead.
fn ordered(data_type: &DataType) -> bool {
    !data_type.is_nested() && !matches!(data_type, DataType::Interval(_) | DataType::Dictionary(_, _))
}

fn decimal(value: i256, data_type: &DataType) -> Result<ScalarValue> {
    // Narrower sums wrap at their own width, as adding in that width would.
    Ok(match *data_type {
        DataType::Decimal32(p, s) => ScalarValue::Decimal32(Some(value.as_i128() as i32), p, s),
        DataType::Decimal64(p, s) => ScalarValue::Decimal64(Some(value.as_i128() as i64), p, s),
        DataType::Decimal128(p, s) => ScalarValue::Decimal128(Some(value.as_i128()), p, s),
        DataType::Decimal256(p, s) => ScalarValue::Decimal256(Some(value), p, s),
        ref other => return Err(anyhow!("a decimal aggregate giving {other}")),
    })
}

/// The words of [`SumF64`]'s serialized fixed-point number.
const WORDS: usize = (SumF64::BYTES - 9) / 8;

/// An exact sum as stored: most of its words are zero below the values' bits and repeat
/// the sign above them, so only those between are written, after the first one's place,
/// their number and the sign.
fn write_sum(sum: &SumF64, out: &mut Vec<u8>) {
    let bytes = sum.to_bytes();
    let word = |i: usize| -> [u8; 8] { bytes[i * 8..i * 8 + 8].try_into().expect("eight bytes") };
    let negative = bytes[WORDS * 8 - 1] >= 0x80;
    let fill = [if negative { 0xff } else { 0 }; 8];
    let first = (0..WORDS).find(|&i| word(i) != [0; 8]).unwrap_or(0);
    let last = (first..WORDS).rev().find(|&i| word(i) != fill).map_or(first, |i| i + 1);
    out.extend_from_slice(&[first as u8, (last - first) as u8, u8::from(negative)]);
    out.extend_from_slice(&bytes[first * 8..last * 8]);
}

fn read_sum(bytes: &mut &[u8]) -> Result<Box<SumF64>> {
    let [first, words, negative] = read::<3>(bytes)?;
    let (first, last) = (first as usize, first as usize + words as usize);
    if last > WORDS || negative > 1 {
        return Err(cut());
    }
    let (held, rest) = bytes.split_at_checked((last - first) * 8).ok_or_else(cut)?;
    *bytes = rest;
    // The last nine bytes, its own flags for NaN and infinities and its count of values
    // added, are never set here.
    let mut full = [0u8; SumF64::BYTES];
    full[first * 8..last * 8].copy_from_slice(held);
    if negative == 1 {
        full[last * 8..WORDS * 8].fill(0xff);
    }
    Ok(Box::new(SumF64::from_bytes(&full).ok_or_else(cut)?))
}

fn cut() -> anyhow::Error {
    anyhow!("damaged group")
}

fn read<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (head, rest) = bytes.split_at_checked(N).ok_or_else(cut)?;
    *bytes = rest;
    Ok(head.try_into().expect("N bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The exact sum of values of very different sizes, kept as they are added and taken
    /// away and stored and read back in between, is what adding the values left gives.
    #[test]
    fn an_exact_sum_is_stored_and_takes_values_away() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut random = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let values = [
            1e300,
            -1e300,
            1.0,
            -1.0,
            1e-300,
            5e-324,
            -5e-324,
            0.1,
            -0.1,
            3.5e15,
            f64::MAX,
            -f64::MAX,
            0.0,
            -0.0,
        ];
        let mut sum = Box::<SumF64>::default();
        let mut held: Vec<f64> = Vec::new();
        for _ in 0..20_000 {
            if !held.is_empty() && random(2) == 0 {
                let x = held.swap_remove(random(held.len() as u64) as usize);
                sum.add(-x);
            } else {
                let x = values[random(values.len() as u64) as usize] * (1 + random(3)) as f64 / 2.0;
                if x.is_finite() {
                    held.push(x);
                    sum.add(x);
                }
            }
            if random(8) == 0 {
                let mut stored = Vec::new();
                write_sum(&sum, &mut stored);
                let mut rest = stored.as_slice();
                sum = read_sum(&mut rest).unwrap();
                assert!(rest.is_empty());
            }
            let mut fresh = SumF64::new();
            held.iter().for_each(|&x| fresh.add(x));
            assert_eq!(sum.value().to_bits(), fresh.value().to_bits());
        }
        held.drain(..).for_each(|x| sum.add(-x));
        let mut stored = Vec::new();
        write_sum(&sum, &mut stored);
        assert_eq!(stored, [0, 0, 0], "nothing is left of an emptied sum");
        assert_eq!(sum.value().to_bits(), 0.0f64.to_bits());
    }
}
