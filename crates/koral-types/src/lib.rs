#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Varchar,
    BigInt,
}
impl Kind {
    pub fn arrow(&self) -> arrow_schema::DataType {
        match self {
            Self::Varchar => arrow_schema::DataType::Utf8,
            Self::BigInt => arrow_schema::DataType::Int64,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
    pub nullable: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Value {
    Null,
    Varchar(String),
    BigInt(i64),
}
pub type Row = Vec<Value>;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub start: u64,
    pub end: u64,
    pub values: Row,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub version: u32,
    pub id: String,
    pub sequence: u64,
    pub key: Vec<u8>,
    pub columns: Vec<Column>,
    pub old: Option<Row>,
    pub new: Option<Row>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub record_bytes: usize,
    pub key_bytes: usize,
    pub state_bytes: usize,
    pub output_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            record_bytes: 65536,
            key_bytes: 16384,
            state_bytes: 65536,
            output_bytes: 262144,
        }
    }
}
impl Limits {
    pub fn validate(&self) -> Result<()> {
        if [
            self.record_bytes,
            self.key_bytes,
            self.state_bytes,
            self.output_bytes,
        ]
        .into_iter()
        .any(|n| n == 0 || n > 16 * 1024 * 1024)
        {
            return Err("limits must be 1..=16777216 bytes".into());
        }
        Ok(())
    }
}
