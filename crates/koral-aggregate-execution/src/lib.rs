#![forbid(unsafe_code)]
use koral_aggregate_api::Bound;
use koral_plan::{Argument, Plan, Projection};
use koral_types::{Result, Row, Value};
use serde::{Deserialize, Serialize};
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    version: u32,
    states: Vec<Vec<u8>>,
}

pub struct Execution {
    plan: Plan,
    bindings: Vec<Bound>,
    state_limit: usize,
}
pub struct Applied {
    pub old: Option<Row>,
    pub new: Row,
    pub state: Vec<u8>,
}
impl Execution {
    pub fn new(plan: Plan, bindings: Vec<Bound>, state_limit: usize) -> Result<Self> {
        if plan.aggregates.len() != bindings.len()
            || bindings
                .iter()
                .zip(&plan.aggregates)
                .any(|(b, p)| b.plan.component != p.component || b.plan.layout != p.layout)
        {
            return Err("aggregate binding mismatch".into());
        }
        let bound = bindings.iter().try_fold(64usize, |n, b| {
            n.checked_add(
                b.kernel
                    .state_bound()
                    .checked_mul(4)
                    .and_then(|bound| bound.checked_add(4))
                    .ok_or("kernel bound overflow")?,
            )
            .ok_or("kernel bound overflow")
        })?;
        if bound > state_limit {
            return Err("aggregate state bound exceeded".into());
        }
        Ok(Self {
            plan,
            bindings,
            state_limit,
        })
    }
    fn project(&self, groups: &Row, states: &[Vec<u8>]) -> Result<Row> {
        self.plan
            .projection
            .iter()
            .map(|p| match p {
                Projection::Group(i) => groups
                    .get(*i)
                    .cloned()
                    .ok_or_else(|| "group projection mismatch".into()),
                Projection::Aggregate(i) => self.bindings[*i].kernel.value(&states[*i]),
            })
            .collect()
    }
    pub fn apply(&self, previous: Option<&[u8]>, groups: &Row, row: &Row) -> Result<Applied> {
        let mut group = if let Some(bytes) = previous {
            if bytes.len() > self.state_limit {
                return Err("stored state bound exceeded".into());
            }
            let g: Group = serde_json::from_slice(bytes)?;
            if g.version != 1 || g.states.len() != self.bindings.len() {
                return Err("group state layout mismatch".into());
            }
            g
        } else {
            Group {
                version: 1,
                states: self.bindings.iter().map(|b| b.kernel.initial()).collect(),
            }
        };
        let old = if previous.is_some() {
            Some(self.project(groups, &group.states)?)
        } else {
            None
        };
        for (b, state) in self.bindings.iter().zip(&mut group.states) {
            if state.len() > b.kernel.state_bound() {
                return Err("kernel state bound exceeded".into());
            }
            let argument = match b.plan.argument {
                Argument::Star => &Value::Null,
                Argument::Column(i) => row.get(i).ok_or("argument binding mismatch")?,
            };
            let next = b.kernel.apply(state, argument)?;
            if next.len() > b.kernel.state_bound() {
                return Err("kernel returned oversized state".into());
            }
            *state = next;
        }
        let new = self.project(groups, &group.states)?;
        let state = serde_json::to_vec(&group)?;
        if state.len() > self.state_limit {
            return Err("group state bound exceeded".into());
        }
        Ok(Applied { old, new, state })
    }
}
