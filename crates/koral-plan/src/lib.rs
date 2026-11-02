#![forbid(unsafe_code)]
use koral_types::{Column, Result, Value};
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Argument {
    Star,
    Column(usize),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Aggregate {
    pub component: String,
    pub layout: u32,
    pub argument: Argument,
    pub output: Column,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Projection {
    Group(usize),
    Aggregate(usize),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Plan {
    pub input: String,
    pub schema: Vec<Column>,
    pub groups: Vec<usize>,
    pub aggregates: Vec<Aggregate>,
    pub projection: Vec<Projection>,
    pub output: Vec<Column>,
}

/// Version 1: arity, tagged NULL/integer/string values, length-delimited UTF-8.
pub fn encode_key(values: &[Value], limit: usize) -> Result<Vec<u8>> {
    encode_key_refs(&values.iter().collect::<Vec<_>>(), limit)
}
pub fn encode_key_refs(values: &[&Value], limit: usize) -> Result<Vec<u8>> {
    let size = values.iter().try_fold(5usize, |n, v| {
        n.checked_add(match v {
            Value::Null => 1,
            Value::BigInt(_) => 9,
            Value::Varchar(s) => 5 + s.len(),
        })
        .ok_or("key size overflow")
    })?;
    if size > limit || values.len() > u32::MAX as usize {
        return Err("group key bound exceeded".into());
    }
    let mut out = Vec::with_capacity(size);
    out.push(1);
    out.extend_from_slice(&(values.len() as u32).to_be_bytes());
    for v in values {
        match v {
            Value::Null => out.push(0),
            Value::BigInt(n) => {
                out.push(1);
                out.extend_from_slice(&n.to_be_bytes());
            }
            Value::Varchar(s) => {
                out.push(2);
                out.extend_from_slice(&(s.len() as u32).to_be_bytes());
                out.extend_from_slice(s.as_bytes());
            }
        }
    }
    Ok(out)
}
pub fn decode_key(bytes: &[u8], limit: usize) -> Result<Vec<Value>> {
    if bytes.len() > limit || bytes.first() != Some(&1) || bytes.len() < 5 {
        return Err("invalid key header".into());
    }
    let count = u32::from_be_bytes(bytes[1..5].try_into()?) as usize;
    if count > bytes.len() - 5 {
        return Err("invalid key arity".into());
    }
    let mut pos = 5;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let tag = *bytes.get(pos).ok_or("short key")?;
        pos += 1;
        match tag {
            0 => values.push(Value::Null),
            1 => {
                let end = pos + 8;
                let n = i64::from_be_bytes(bytes.get(pos..end).ok_or("short integer")?.try_into()?);
                pos = end;
                values.push(Value::BigInt(n));
            }
            2 => {
                let end = pos + 4;
                let n = u32::from_be_bytes(bytes.get(pos..end).ok_or("short length")?.try_into()?)
                    as usize;
                pos = end;
                let end = pos.checked_add(n).ok_or("key overflow")?;
                values.push(Value::Varchar(
                    std::str::from_utf8(bytes.get(pos..end).ok_or("short string")?)?.into(),
                ));
                pos = end;
            }
            _ => return Err("invalid key tag".into()),
        }
    }
    if pos != bytes.len() {
        return Err("key trailing bytes".into());
    }
    Ok(values)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn typed_keys_roundtrip_without_collisions() {
        let sets = vec![
            vec![Value::Null],
            vec![Value::Varchar("".into())],
            vec![Value::Varchar("a|b".into()), Value::Varchar("c".into())],
            vec![Value::Varchar("a".into()), Value::Varchar("b|c".into())],
            vec![Value::BigInt(0)],
            vec![Value::Varchar("0λ".into())],
        ];
        let mut keys = std::collections::BTreeSet::new();
        for v in sets {
            let k = encode_key(&v, 1024).unwrap();
            assert_eq!(decode_key(&k, 1024).unwrap(), v);
            assert!(keys.insert(k));
        }
        assert!(encode_key(&[Value::Varchar("x".repeat(50))], 10).is_err());
    }
}
