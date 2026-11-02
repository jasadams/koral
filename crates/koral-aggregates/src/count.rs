use super::{add, integer};
use koral_aggregate_api::{Bound, Definition, Kernel};
use koral_plan::{Aggregate, Argument};
use koral_types::{Column, Kind, Result, Value};
use std::sync::Arc;
pub struct Count;
struct CountKernel {
    star: bool,
}
impl Definition for Count {
    fn name(&self) -> &str {
        "count"
    }
    fn bind(&self, argument: Argument, _column: Option<&Column>) -> Result<Bound> {
        let star = matches!(argument, Argument::Star);
        Ok(Bound {
            plan: Aggregate {
                component: "aggregate:count".into(),
                layout: 1,
                argument,
                output: Column {
                    name: String::new(),
                    kind: Kind::BigInt,
                    nullable: false,
                },
            },
            kernel: Arc::new(CountKernel { star }),
        })
    }
}
impl Kernel for CountKernel {
    fn initial(&self) -> Vec<u8> {
        0i64.to_be_bytes().to_vec()
    }
    fn apply(&self, state: &[u8], argument: &Value) -> Result<Vec<u8>> {
        let n = integer(state)?;
        if n < 0 {
            return Err("corrupt COUNT state".into());
        }
        Ok(add(n, i64::from(self.star || *argument != Value::Null))?
            .to_be_bytes()
            .to_vec())
    }
    fn value(&self, state: &[u8]) -> Result<Value> {
        let n = integer(state)?;
        if n < 0 {
            return Err("corrupt COUNT state".into());
        }
        Ok(Value::BigInt(n))
    }
    fn state_bound(&self) -> usize {
        8
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn count_null_and_overflow() {
        for star in [false, true] {
            let k = CountKernel { star };
            let s = k.apply(&k.initial(), &Value::Null).unwrap();
            assert_eq!(k.value(&s).unwrap(), Value::BigInt(i64::from(star)));
            assert!(k.apply(&i64::MAX.to_be_bytes(), &Value::BigInt(1)).is_err());
        }
    }
}
