use koral_aggregate_api::{Bound, Kernel};
use koral_aggregate_execution::Execution;
use koral_plan::{Aggregate, Argument, Plan};
use koral_types::{Column, Kind, Result, Value};
use std::sync::Arc;
struct Oversized;
impl Kernel for Oversized {
    fn initial(&self) -> Vec<u8> {
        vec![]
    }
    fn apply(&self, _: &[u8], _: &Value) -> Result<Vec<u8>> {
        unreachable!()
    }
    fn value(&self, _: &[u8]) -> Result<Value> {
        unreachable!()
    }
    fn state_bound(&self) -> usize {
        usize::MAX / 4
    }
}
#[test]
fn review_extension_bound_overhead_is_checked_without_panic() {
    let aggregate = Aggregate {
        component: "test:oversized".into(),
        layout: 1,
        argument: Argument::Star,
        output: Column {
            name: "n".into(),
            kind: Kind::BigInt,
            nullable: false,
        },
    };
    let plan = Plan {
        input: "input".into(),
        schema: vec![],
        groups: vec![],
        aggregates: vec![aggregate.clone()],
        projection: vec![],
        output: vec![],
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Execution::new(
            plan,
            vec![Bound {
                plan: aggregate,
                kernel: Arc::new(Oversized),
            }],
            usize::MAX,
        )
    }));
    assert!(
        result.is_ok_and(|r| r.is_err()),
        "public kernel bound must return refusal, never panic or wrap"
    );
}
