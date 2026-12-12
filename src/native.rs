//! Koral's own state for `COUNT`, `SUM`, `MIN`, `MAX` and `AVG`, the aggregates most
//! continuously updated GROUP BYs use: two numbers per group (or per day bucket of a
//! rolling range), updated in place with no allocation per event.
//!
//! DataFusion's columnar accumulators reset when read, so they cannot hold state that is
//! read after every batch; its row accumulators are boxed objects, one per group and
//! bucket. Every other aggregate keeps using DataFusion's, except a `DISTINCT` float
//! `SUM`, `AVG` or variance and `ARRAY_AGG`/`STRING_AGG(DISTINCT ...)` without an
//! `ORDER BY`, whose fixed-order accumulator is [`crate::distinct`]'s. The results of
//! these native aggregates are
//! DataFusion's exactly: the same input types (DataFusion casts `SUM` and `AVG` inputs to
//! `BIGINT`, `BIGINT UNSIGNED` or `DOUBLE`), integer sums that wrap, floating-point sums
//! taken with Arrow's kernel over the rows of one update call, and `MIN`/`MAX` of `DOUBLE`
//! in IEEE
//! total order. A continuously updated GROUP BY gives a float sum or average one row at a
//! time, as windows do, so its result does not depend on where a batch was cut. The tests
//! compare them with DataFusion's own engine.

use anyhow::Result;
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, BooleanArray, Float64Builder, Int64Builder, UInt64Builder,
};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::{cast, filter, prep_null_mask_filter, sum};
use datafusion::arrow::datatypes::{DataType, Float64Type, Int64Type, UInt64Type};
use std::sync::Arc;

/// A native aggregate, by the type it computes in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Native {
    Count,
    SumI,
    SumU,
    SumF,
    Avg,
    MinI,
    MaxI,
    MinU,
    MaxU,
    MinF,
    MaxF,
}

/// One group's (or bucket's) state. `n` counts the values seen (for `COUNT`, the count);
/// `v` holds the sum, minimum or maximum, as the bits of an `i64`, `u64` or `f64`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct State {
    pub v: u64,
    pub n: u64,
}

impl Native {
    /// The native form of DataFusion aggregate `name` over `input`, giving `output`, if
    /// it has one.
    pub fn of(name: &str, distinct: bool, input: &DataType, output: &DataType) -> Option<Native> {
        use DataType::*;
        if distinct {
            return None;
        }
        if name == "count" && matches!(output, Int64) {
            return Some(Native::Count);
        }
        let integer = matches!(input, Int8 | Int16 | Int32 | Int64);
        let unsigned = matches!(input, UInt8 | UInt16 | UInt32 | UInt64);
        let temporal = matches!(input, Date32 | Timestamp(_, _));
        Some(match (name, input, output) {
            ("sum", Int64, Int64) => Native::SumI,
            ("sum", UInt64, UInt64) => Native::SumU,
            ("sum", Float64, Float64) => Native::SumF,
            ("avg", Float64, Float64) => Native::Avg,
            ("min", t, o) if t == o && (integer || temporal) => Native::MinI,
            ("max", t, o) if t == o && (integer || temporal) => Native::MaxI,
            ("min", t, o) if t == o && unsigned => Native::MinU,
            ("max", t, o) if t == o && unsigned => Native::MaxU,
            ("min", Float64, Float64) => Native::MinF,
            ("max", Float64, Float64) => Native::MaxF,
            _ => return None,
        })
    }

    /// The type it computes in; inputs are cast to it once per batch.
    pub fn canonical(self) -> DataType {
        match self {
            Native::Count | Native::SumI | Native::MinI | Native::MaxI => DataType::Int64,
            Native::SumU | Native::MinU | Native::MaxU => DataType::UInt64,
            Native::SumF | Native::Avg | Native::MinF | Native::MaxF => DataType::Float64,
        }
    }

    /// Prepare a batch's input column: cast to the canonical type. `COUNT` only needs to
    /// know which rows hold a value (as DataFusion, the logical NULLs), so its column
    /// becomes that, TRUE where a row counts.
    pub fn prepare(self, values: &ArrayRef) -> Result<ArrayRef> {
        if self == Native::Count {
            let valid = match values.logical_nulls() {
                Some(nulls) => nulls.into_inner(),
                None => BooleanBuffer::new_set(values.len()),
            };
            return Ok(Arc::new(BooleanArray::new(valid, None)));
        }
        if values.data_type() == &self.canonical() {
            return Ok(values.clone());
        }
        Ok(cast(values, &self.canonical())?)
    }

    /// Add rows `offset..offset + len` of a prepared column, where `mask` (a FILTER) is
    /// TRUE.
    pub fn update(
        self,
        s: &mut State,
        values: &ArrayRef,
        mask: Option<&BooleanArray>,
        offset: usize,
        len: usize,
    ) -> Result<()> {
        let counted = |r: usize| values.is_valid(r) && mask.is_none_or(|m| m.is_valid(r) && m.value(r));
        match self {
            Native::Count => {
                let valid = values.as_boolean();
                s.n += match mask {
                    // A group's few rows are counted one by one; slicing costs more.
                    None if len <= 64 => (offset..offset + len).filter(|&r| valid.value(r)).count() as u64,
                    None => valid.slice(offset, len).true_count() as u64,
                    Some(m) => (offset..offset + len)
                        .filter(|&r| valid.value(r) && m.is_valid(r) && m.value(r))
                        .count() as u64,
                };
            }
            Native::SumI | Native::MinI | Native::MaxI => {
                let a = values.as_primitive::<Int64Type>();
                for r in (offset..offset + len).filter(|&r| counted(r)) {
                    self.add_i64(s, a.value(r));
                }
            }
            Native::SumU | Native::MinU | Native::MaxU => {
                let a = values.as_primitive::<UInt64Type>();
                for r in (offset..offset + len).filter(|&r| counted(r)) {
                    self.add_u64(s, a.value(r));
                }
            }
            Native::MinF | Native::MaxF => {
                let a = values.as_primitive::<Float64Type>();
                for r in (offset..offset + len).filter(|&r| counted(r)) {
                    self.add_f64(s, a.value(r));
                }
            }
            Native::SumF | Native::Avg => {
                // As DataFusion: the rows' sum by Arrow's kernel (which fixes the order of
                // the additions), then added to the running sum.
                let slice = values.as_primitive::<Float64Type>().slice(offset, len);
                let slice = match mask {
                    None => slice,
                    Some(m) => {
                        let m = m.slice(offset, len);
                        let m = match m.nulls() {
                            Some(_) => prep_null_mask_filter(&m),
                            None => m,
                        };
                        filter(&slice, &m)?.as_primitive::<Float64Type>().clone()
                    }
                };
                if let Some(x) = sum(&slice) {
                    s.v = (f64::from_bits(s.v) + x).to_bits();
                }
                s.n += (slice.len() - slice.null_count()) as u64;
            }
        }
        Ok(())
    }

    fn add_i64(self, s: &mut State, x: i64) {
        let cur = s.v as i64;
        s.v = match self {
            Native::SumI => cur.wrapping_add(x),
            Native::MinI if s.n == 0 || x < cur => x,
            Native::MaxI if s.n == 0 || x > cur => x,
            _ => cur,
        } as u64;
        s.n += 1;
    }

    fn add_u64(self, s: &mut State, x: u64) {
        s.v = match self {
            Native::SumU => s.v.wrapping_add(x),
            Native::MinU if s.n == 0 || x < s.v => x,
            Native::MaxU if s.n == 0 || x > s.v => x,
            _ => s.v,
        };
        s.n += 1;
    }

    fn add_f64(self, s: &mut State, x: f64) {
        let cur = f64::from_bits(s.v);
        let pick = s.n == 0
            || match self {
                Native::MinF => x.total_cmp(&cur).is_lt(),
                _ => x.total_cmp(&cur).is_gt(),
            };
        if pick {
            s.v = x.to_bits();
        }
        s.n += 1;
    }

    /// Fold `from` into `into`, as DataFusion merges two accumulators' states.
    pub fn merge(self, into: &mut State, from: &State) {
        if from.n == 0 {
            return;
        }
        match self {
            Native::Count => into.n += from.n,
            Native::SumI | Native::MinI | Native::MaxI => {
                let n = into.n;
                self.add_i64(into, from.v as i64);
                into.n = n + from.n;
            }
            Native::SumU | Native::MinU | Native::MaxU => {
                let n = into.n;
                self.add_u64(into, from.v);
                into.n = n + from.n;
            }
            Native::MinF | Native::MaxF => {
                let n = into.n;
                self.add_f64(into, f64::from_bits(from.v));
                into.n = n + from.n;
            }
            Native::SumF | Native::Avg => {
                into.v = (f64::from_bits(into.v) + f64::from_bits(from.v)).to_bits();
                into.n += from.n;
            }
        }
    }

    /// A column of results, in the canonical type (cast to the output type after).
    pub fn column(self, capacity: usize) -> Box<dyn ArrayBuilder> {
        match self.canonical() {
            DataType::Int64 => Box::new(Int64Builder::with_capacity(capacity)),
            DataType::UInt64 => Box::new(UInt64Builder::with_capacity(capacity)),
            _ => Box::new(Float64Builder::with_capacity(capacity)),
        }
    }

    /// Append the result to a column from [`Self::column`].
    pub fn append(self, s: &State, column: &mut dyn ArrayBuilder) {
        let some = s.n > 0;
        let column = column.as_any_mut();
        match self {
            Native::Count => downcast::<Int64Builder>(column).append_value(s.n as i64),
            Native::SumI | Native::MinI | Native::MaxI => {
                downcast::<Int64Builder>(column).append_option(some.then_some(s.v as i64))
            }
            Native::SumU | Native::MinU | Native::MaxU => {
                downcast::<UInt64Builder>(column).append_option(some.then_some(s.v))
            }
            Native::SumF | Native::MinF | Native::MaxF => {
                downcast::<Float64Builder>(column).append_option(some.then(|| f64::from_bits(s.v)))
            }
            Native::Avg => {
                downcast::<Float64Builder>(column).append_option(some.then(|| f64::from_bits(s.v) / s.n as f64))
            }
        }
    }
}

fn downcast<T: 'static>(column: &mut dyn std::any::Any) -> &mut T {
    column.downcast_mut::<T>().expect("a column from Native::column")
}

/// How the state is stored: `v` then `n`, each as eight bytes, big-endian.
impl State {
    pub const STORED: usize = 16;

    pub fn write(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.v.to_be_bytes());
        out.extend_from_slice(&self.n.to_be_bytes());
    }

    /// Read a state from the front of `bytes`, which are left after it.
    pub fn read(bytes: &mut &[u8]) -> Option<State> {
        let (head, rest) = bytes.split_at_checked(Self::STORED)?;
        *bytes = rest;
        Some(State {
            v: u64::from_be_bytes(head[..8].try_into().ok()?),
            n: u64::from_be_bytes(head[8..].try_into().ok()?),
        })
    }
}
