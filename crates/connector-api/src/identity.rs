//! Preproduction identity codec v2. No Debug/Display participates in identity.
//! Integers are little-endian; counts/text byte lengths are u64, IDs u128.
use super::*;

pub(super) fn text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u64).to_le_bytes());
    out.extend_from_slice(value.as_bytes());
}
pub(super) fn config_policy_identity(
    owner: Option<ComponentType>,
    fields: &[ConfigField],
    max_bytes: usize,
    operational: &[String],
) -> Fingerprint {
    let mut bytes = b"koral-config-policy-v2".to_vec();
    match owner {
        None => bytes.push(0),
        Some(owner) => {
            bytes.push(1);
            bytes.extend_from_slice(&owner.0.to_le_bytes());
        }
    }
    bytes.extend_from_slice(&(max_bytes as u64).to_le_bytes());
    bytes.extend_from_slice(&(fields.len() as u64).to_le_bytes());
    for field in fields {
        text(&field.name, &mut bytes);
        bytes.push(match field.kind {
            ConfigType::Text => 0,
            ConfigType::Integer => 1,
            ConfigType::Boolean => 2,
        });
        bytes.push(u8::from(field.required));
    }
    bytes.extend_from_slice(&(operational.len() as u64).to_le_bytes());
    for name in operational {
        text(name, &mut bytes);
    }
    Fingerprint::of(&bytes)
}
pub(super) fn config_values_identity(
    domain: &[u8],
    policy: Fingerprint,
    values: &BTreeMap<String, ConfigValue>,
    omitted: &[String],
) -> Fingerprint {
    let count = values.keys().filter(|key| !omitted.contains(key)).count();
    let mut bytes = domain.to_vec();
    bytes.extend_from_slice(policy.bytes());
    bytes.extend_from_slice(&(count as u64).to_le_bytes());
    for (key, value) in values.iter().filter(|(key, _)| !omitted.contains(key)) {
        text(key, &mut bytes);
        match value {
            ConfigValue::Text(value) => {
                bytes.push(0);
                text(value, &mut bytes);
            }
            ConfigValue::Integer(value) => {
                bytes.push(1);
                bytes.extend_from_slice(&value.to_le_bytes());
            }
            ConfigValue::Boolean(value) => {
                bytes.push(2);
                bytes.push(u8::from(*value));
            }
        }
    }
    Fingerprint::of(&bytes)
}
pub(super) fn changes(mode: &ChangeMode, out: &mut Vec<u8>) {
    let (tag, keys) = match mode {
        ChangeMode::Append => {
            out.push(0);
            return;
        }
        ChangeMode::KeyedUpsert(keys) => (1, keys),
        ChangeMode::CompleteReplace(keys) => (2, keys),
    };
    out.push(tag);
    out.extend_from_slice(&(keys.len() as u64).to_le_bytes());
    for key in keys {
        out.extend_from_slice(&key.0.to_le_bytes());
    }
}
pub(super) fn prerequisites(requirements: &[Requirement], out: &mut Vec<u8>) {
    let mut sorted: Vec<_> = requirements.iter().collect();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    out.extend_from_slice(&(sorted.len() as u64).to_le_bytes());
    for requirement in sorted {
        text(&requirement.name, out);
        text(&requirement.value, out);
    }
}
pub(super) fn representation(recovery: RecoveryRepresentation) -> u8 {
    match recovery {
        RecoveryRepresentation::InlineOnly => 0,
        RecoveryRepresentation::InlineOrArtifacts => 1,
    }
}
