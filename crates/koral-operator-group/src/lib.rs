#![forbid(unsafe_code)]
use koral_aggregate_execution::Execution;
use koral_operator_api::{Operator, Sink};
use koral_plan::{Plan, encode_key_refs};
use koral_state_api::State;
use koral_types::{Change, Record, Result};
pub struct Group {
    pub plan: Plan,
    pub execution: Execution,
    pub key_limit: usize,
}
impl Operator for Group {
    fn accept(
        &self,
        state: &mut dyn State,
        sink: &mut dyn Sink,
        record: &Record,
        job: &str,
        sequence: u64,
    ) -> Result<()> {
        let group_refs = self
            .plan
            .groups
            .iter()
            .map(|i| record.values.get(*i).ok_or("group binding mismatch"))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let key = encode_key_refs(&group_refs, self.key_limit)?;
        let groups = group_refs.into_iter().cloned().collect::<Vec<_>>();
        let previous = state.get(&key)?;
        let applied = self
            .execution
            .apply(previous.as_deref(), &groups, &record.values)?;
        let change = Change {
            version: 1,
            id: format!("{job}:operator-group-v1:{}", record.start),
            sequence,
            key: key.clone(),
            columns: self.plan.output.clone(),
            old: applied.old,
            new: Some(applied.new),
        };
        let bytes = sink.stage(&change)?; // No mutations before every output bound is known.
        state.replace(&key, &applied.state)?;
        sink.write(&bytes)?;
        Ok(())
    }
}
