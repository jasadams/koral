//! One reusable test format, used over both model transports. No offsets/acks here.
use super::*;
use koral_connector_api::format::*;
use std::fmt::Write;
struct ScalarText {
    bytes: [u8; 21],
    len: usize,
}
impl std::fmt::Write for ScalarText {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        let end = self.len.checked_add(value.len()).ok_or(std::fmt::Error)?;
        if end > self.bytes.len() {
            return Err(std::fmt::Error);
        }
        self.bytes[self.len..end].copy_from_slice(value.as_bytes());
        self.len = end;
        Ok(())
    }
}
fn scalar(value: i64) -> ScalarText {
    let mut text = ScalarText {
        bytes: [0; 21],
        len: 0,
    };
    writeln!(&mut text, "{value}").expect("i64 plus newline fits stack buffer");
    text
}

pub struct Lines {
    pub partial: Vec<u8>,
    pub schema: Arc<BoundSchema>,
}
impl Lines {
    pub fn new() -> Self {
        Self {
            partial: vec![],
            schema: schema(),
        }
    }
    pub fn restore(bytes: &[u8]) -> Result<Self, Invalid> {
        if bytes.len() > 20 {
            return Err(Invalid::Bounds);
        }
        if !bytes
            .iter()
            .enumerate()
            .all(|(i, b)| b.is_ascii_digit() || (i == 0 && *b == b'-'))
        {
            return Err(Invalid::Schema);
        }
        Ok(Self {
            partial: bytes.to_vec(),
            schema: schema(),
        })
    }
}
impl Decoder for Lines {
    fn decode(
        &mut self,
        input: &[u8],
        boundary: InputBoundary,
        budget: FormatBudget,
    ) -> Result<DecodeStep, Invalid> {
        if input.len() > budget.input_bytes || self.partial.len() > budget.retained_bytes {
            return Err(Invalid::Bounds);
        }
        let mut partial = self.partial.clone();
        let mut values = vec![];
        let mut consumed = 0;
        for byte in input {
            if values.len() == budget.output_rows {
                break;
            }
            if *byte == b'\n' {
                let value = std::str::from_utf8(&partial)
                    .map_err(|_| Invalid::Schema)?
                    .parse::<i64>()
                    .map_err(|_| Invalid::Schema)?;
                if values
                    .len()
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(8))
                    .is_none_or(|n| n > budget.output_bytes)
                {
                    break;
                }
                values.push(value);
                partial.clear();
            } else {
                if !(byte.is_ascii_digit() || (*byte == b'-' && partial.is_empty()))
                    || partial
                        .len()
                        .checked_add(1)
                        .is_none_or(|n| n > budget.retained_bytes.min(20))
                {
                    return Err(Invalid::Bounds);
                }
                partial.push(*byte);
            }
            consumed += 1;
        }
        if consumed == input.len()
            && matches!(boundary, InputBoundary::StreamEnd)
            && !partial.is_empty()
        {
            if values.len() >= budget.output_rows
                || values
                    .len()
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(8))
                    .is_none_or(|n| n > budget.output_bytes)
            {
                return Err(Invalid::Bounds);
            }
            values.push(
                std::str::from_utf8(&partial)
                    .map_err(|_| Invalid::Schema)?
                    .parse()
                    .map_err(|_| Invalid::Schema)?,
            );
            partial.clear();
        }
        self.partial = partial;
        let records = if values.is_empty() {
            vec![]
        } else {
            vec![
                RecordBatch::try_new(
                    self.schema.arrow().clone(),
                    vec![Arc::new(Int64Array::from(values))],
                )
                .map_err(|_| Invalid::Schema)?,
            ]
        };
        let status = if consumed < input.len() {
            StepStatus::NeedOutput
        } else if matches!(boundary, InputBoundary::StreamEnd) {
            StepStatus::Complete
        } else {
            StepStatus::NeedInput
        };
        Ok(DecodeStep {
            consumed,
            records,
            status,
        })
    }
    fn capture(&self) -> Result<FormatState, Invalid> {
        FormatState::new(
            CodecId(7),
            1,
            self.schema.fingerprint(),
            self.partial.clone(),
            20,
        )
    }
}
impl Encoder for Lines {
    fn encode(
        &mut self,
        input: &ChangeBatch,
        next_change: usize,
        budget: FormatBudget,
    ) -> Result<EncodeStep, Invalid> {
        if input.schema().fingerprint() != self.schema.fingerprint()
            || next_change > input.changes().len()
        {
            return Err(Invalid::Schema);
        }
        let mut bytes = Vec::new();
        let mut next = next_change;
        let mut rows = 0usize;
        for change in &input.changes()[next_change..] {
            let next_rows = rows
                .checked_add(change.transitions.len())
                .ok_or(Invalid::Bounds)?;
            if next_rows > budget.output_rows {
                break;
            }
            // Preflight each complete change with fixed-size scalar formatting.
            // No full-change temporary is allocated, even on deterministic refusal.
            let mut required = 0usize;
            for t in &change.transitions {
                if t.before.is_some() {
                    return Err(Invalid::Unsupported);
                }
                let r = t.after.ok_or(Invalid::Change)?;
                let r = r.value;
                let array = input.values()[r.batch]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or(Invalid::Schema)?;
                required = required
                    .checked_add(scalar(array.value(r.row)).len)
                    .ok_or(Invalid::Bounds)?;
            }
            if bytes
                .len()
                .checked_add(required)
                .is_none_or(|n| n > budget.output_bytes)
            {
                if bytes.is_empty() {
                    return Err(Invalid::Bounds);
                }
                break;
            }
            bytes
                .try_reserve_exact(required)
                .map_err(|_| Invalid::Bounds)?;
            for t in &change.transitions {
                let r = t.after.ok_or(Invalid::Change)?.value;
                let array = input.values()[r.batch]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or(Invalid::Schema)?;
                let text = scalar(array.value(r.row));
                bytes.extend_from_slice(&text.bytes[..text.len]);
            }
            rows = next_rows;
            next += 1;
        }
        Ok(EncodeStep {
            next_change: next,
            bytes,
            status: if next == input.changes().len() {
                StepStatus::Complete
            } else {
                StepStatus::NeedOutput
            },
        })
    }
    fn capture(&self) -> Result<FormatState, Invalid> {
        Decoder::capture(self)
    }
}
pub fn budget() -> FormatBudget {
    FormatBudget {
        input_bytes: 64,
        retained_bytes: 20,
        output_rows: 32,
        output_bytes: 256,
    }
}
/// Deterministic no-effect admission check using the same bounded physical codec.
/// Whole logical changes must fit a configured chunk; independent changes may
/// continue across chunks. No complete encoded input is buffered here.
pub fn validate_encoding(input: &ChangeBatch) -> Result<(), Invalid> {
    let mut encoder = Lines::new();
    let mut next = 0;
    while next < input.changes().len() {
        let step = encoder.encode(input, next, budget())?;
        if step.next_change <= next {
            return Err(Invalid::Bounds);
        }
        next = step.next_change;
    }
    Ok(())
}
pub fn decoded(decoder: &mut Lines, input: &[u8]) -> Result<Vec<i64>, Invalid> {
    let result = decoder.decode(input, InputBoundary::Fragment, budget())?;
    if result.consumed != input.len() {
        return Err(Invalid::Bounds);
    }
    Ok(result
        .records
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect())
}
/// Validate captured framing against the actual consumed transport suffix. Work
/// and retained bytes are bounded even when a partial record spans many messages.
pub fn captured_tail<'a>(
    frames: impl DoubleEndedIterator<Item = &'a [u8]>,
    work: usize,
) -> Result<Vec<u8>, Invalid> {
    let mut reversed = Vec::new();
    for (n, frame) in frames.rev().enumerate() {
        if n >= work {
            return Err(Invalid::Bounds);
        }
        for byte in frame.iter().rev() {
            if *byte == b'\n' {
                reversed.reverse();
                return Ok(reversed);
            }
            if reversed.len() == 20 {
                return Err(Invalid::Bounds);
            }
            reversed.push(*byte);
        }
    }
    reversed.reverse();
    Ok(reversed)
}
pub struct LineFormat;
impl FormatFactory for LineFormat {
    fn decoder(
        &self,
        schema: Arc<BoundSchema>,
        restored: Option<FormatState>,
        budget: FormatBudget,
    ) -> Result<Box<dyn Decoder>, Invalid> {
        if schema.fingerprint() != super::schema().fingerprint() {
            return Err(Invalid::Unsupported);
        }
        let decoder = if let Some(state) = restored {
            Lines::restore(state.validate(
                CodecId(7),
                1,
                schema.fingerprint(),
                budget.retained_bytes,
            )?)?
        } else {
            Lines::new()
        };
        Ok(Box::new(decoder))
    }
    fn encoder(
        &self,
        schema: Arc<BoundSchema>,
        restored: Option<FormatState>,
        budget: FormatBudget,
    ) -> Result<Box<dyn Encoder>, Invalid> {
        if schema.fingerprint() != super::schema().fingerprint() {
            return Err(Invalid::Unsupported);
        }
        let encoder = if let Some(state) = restored {
            Lines::restore(state.validate(
                CodecId(7),
                1,
                schema.fingerprint(),
                budget.retained_bytes,
            )?)?
        } else {
            Lines::new()
        };
        Ok(Box::new(encoder))
    }
}
