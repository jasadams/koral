#![forbid(unsafe_code)]
mod count;
mod sum;
use koral_aggregate_api::Registry;
use koral_types::Result;
use std::sync::Arc;
pub fn register(registry: &mut Registry) -> Result<()> {
    registry.register(Arc::new(count::Count))?;
    registry.register(Arc::new(sum::Sum))
}
fn integer(state: &[u8]) -> Result<i64> {
    Ok(i64::from_be_bytes(state.try_into()?))
}
fn add(a: i64, b: i64) -> Result<i64> {
    a.checked_add(b)
        .ok_or_else(|| "BIGINT aggregate overflow".into())
}
