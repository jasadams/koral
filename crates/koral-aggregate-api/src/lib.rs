#![forbid(unsafe_code)]
use koral_plan::{Aggregate, Argument};
use koral_types::{Column, Result, Value};
use std::{collections::BTreeMap, sync::Arc};
pub trait Kernel: Send + Sync {
    fn initial(&self) -> Vec<u8>;
    fn apply(&self, state: &[u8], argument: &Value) -> Result<Vec<u8>>;
    fn value(&self, state: &[u8]) -> Result<Value>;
    fn state_bound(&self) -> usize;
}
pub struct Bound {
    pub plan: Aggregate,
    pub kernel: Arc<dyn Kernel>,
}
pub trait Definition: Send + Sync {
    fn name(&self) -> &str;
    fn bind(&self, argument: Argument, column: Option<&Column>) -> Result<Bound>;
}
#[derive(Default)]
pub struct Registry {
    definitions: BTreeMap<String, Arc<dyn Definition>>,
}
impl Registry {
    pub fn register(&mut self, definition: Arc<dyn Definition>) -> Result<()> {
        let name = definition.name().to_string();
        if name.is_empty() || self.definitions.contains_key(&name) {
            return Err("duplicate or empty aggregate registration".into());
        }
        self.definitions.insert(name, definition);
        Ok(())
    }
    pub fn bind(&self, name: &str, argument: Argument, column: Option<&Column>) -> Result<Bound> {
        self.definitions
            .get(name)
            .ok_or("unregistered aggregate")?
            .bind(argument, column)
    }
}
