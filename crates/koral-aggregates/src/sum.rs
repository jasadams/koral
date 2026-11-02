use super::{add, integer};
use koral_aggregate_api::{Bound, Definition, Kernel};
use koral_plan::{Aggregate, Argument};
use koral_types::{Column, Kind, Result, Value};
use std::sync::Arc;
pub struct Sum;
struct SumKernel;
fn decode(state: &[u8]) -> Result<Option<i64>> {
    match state {
        [0] => Ok(None),
        [1, rest @ ..] if rest.len() == 8 => Ok(Some(integer(rest)?)),
        _ => Err("corrupt SUM state".into()),
    }
}
impl Definition for Sum {
    fn name(&self) -> &str {
        "sum"
    }
    fn bind(&self, argument: Argument, column: Option<&Column>) -> Result<Bound> {
        if !matches!(argument, Argument::Column(_))
            || !column.is_some_and(|c| c.kind == Kind::BigInt)
        {
            return Err("SUM requires BIGINT column".into());
        }
        Ok(Bound {
            plan: Aggregate {
                component: "aggregate:sum".into(),
                layout: 1,
                argument,
                output: Column {
                    name: String::new(),
                    kind: Kind::BigInt,
                    nullable: true,
                },
            },
            kernel: Arc::new(SumKernel),
        })
    }
}
impl Kernel for SumKernel {
    fn initial(&self) -> Vec<u8> {
        vec![0]
    }
    fn apply(&self, state: &[u8], argument: &Value) -> Result<Vec<u8>> {
        let previous = decode(state)?;
        match argument {
            Value::Null => Ok(state.to_vec()),
            Value::BigInt(n) => {
                let n = add(previous.unwrap_or(0), *n)?;
                let mut state = vec![1];
                state.extend_from_slice(&n.to_be_bytes());
                Ok(state)
            }
            _ => Err("SUM physical type mismatch".into()),
        }
    }
    fn value(&self, state: &[u8]) -> Result<Value> {
        Ok(decode(state)?.map(Value::BigInt).unwrap_or(Value::Null))
    }
    fn state_bound(&self) -> usize {
        9
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn null_negative_zero_and_checked_per_record() {
        let k = SumKernel;
        let s = k.apply(&k.initial(), &Value::Null).unwrap();
        assert_eq!(k.value(&s).unwrap(), Value::Null);
        let s = k.apply(&s, &Value::BigInt(-2)).unwrap();
        let s = k.apply(&s, &Value::BigInt(2)).unwrap();
        assert_eq!(k.value(&s).unwrap(), Value::BigInt(0));
        let s = k.apply(&k.initial(), &Value::BigInt(i64::MAX)).unwrap();
        assert!(k.apply(&s, &Value::BigInt(1)).is_err());
        assert_eq!(k.value(&s).unwrap(), Value::BigInt(i64::MAX));
    }
}
