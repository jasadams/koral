#![forbid(unsafe_code)]
pub use koral_operator_api::{Sink, Source};
use koral_types::{Column, Limits, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileBinding {
    pub input: PathBuf,
    pub output: PathBuf,
    pub relation: String,
    pub schema: Vec<Column>,
}
impl FileBinding {
    pub fn validate(&self, limits: &Limits) -> Result<()> {
        limits.validate()?;
        if self.relation.is_empty() || self.schema.is_empty() || self.schema.len() > 128 {
            return Err("invalid relation/schema bound".into());
        }
        let mut seen = std::collections::BTreeSet::new();
        for c in &self.schema {
            if c.name.is_empty() || c.name.len() > 128 || !seen.insert(&c.name) {
                return Err("invalid/duplicate column name".into());
            }
            let _physical = c.kind.arrow();
        }
        Ok(())
    }
}
