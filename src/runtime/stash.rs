//! The input a parked instance read ahead, as stored by a checkpoint.
//!
//! A step can take minutes, and while it runs the instance reads no input, so a barrier
//! cannot reach it. When a checkpoint is pending, the instance parks the step between
//! chunks and reads every channel up to its barrier without running anything: those
//! messages are the *stash*, kept in read order. Each is stored with the watermark its
//! rows are judged against (the valve's, as it stood when the message was read) and
//! watermark advances are entries of their own, so replaying the stash after the step
//! resumes gives what the uninterrupted run would have done.

use crate::codec::{get_batch, get_i64, get_i64s, put_batch, put_i64, put_i64s, take};
use crate::group::Updates;
use crate::pipeline::{Msg, Rows};
use anyhow::{Result, bail};

const ROWS: u8 = 1;
const MARK: u8 = 2;
const REWIND: u8 = 3;
const REACH: u8 = 4;
const ADVANCE: u8 = 5;
const STEP: u8 = 6;
const UPDATES: u8 = 7;
const SIDES: u8 = 8;
const RESUME: u8 = 9;

pub(crate) fn encode(message: &Msg) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match message {
        Msg::Rows(rows) => {
            out.push(ROWS);
            put_batch(&mut out, &rows.batch)?;
            put_i64s(&mut out, rows.times.as_ref())?;
            put_i64s(&mut out, rows.watermarks.as_ref())?;
            put_i64s(&mut out, rows.judged.as_ref())?;
        }
        Msg::Mark(watermark) => {
            out.push(MARK);
            put_i64(&mut out, *watermark);
        }
        Msg::Rewind(watermark) => {
            out.push(REWIND);
            put_i64(&mut out, *watermark);
        }
        Msg::Reach { watermark } => {
            out.push(REACH);
            put_i64(&mut out, *watermark);
        }
        Msg::Advance { watermark, before } => {
            out.push(ADVANCE);
            put_i64(&mut out, *watermark);
            put_i64(&mut out, *before);
        }
        Msg::Step { watermark, before } => {
            out.push(STEP);
            put_i64(&mut out, *watermark);
            match before {
                Some(before) => {
                    out.push(1);
                    put_i64(&mut out, *before);
                }
                None => out.push(0),
            }
        }
        Msg::Resume { at, rows } => {
            out.push(RESUME);
            out.extend_from_slice(&(*at as u32).to_le_bytes());
            put_batch(&mut out, &rows.batch)?;
            put_i64s(&mut out, rows.times.as_ref())?;
            put_i64s(&mut out, rows.watermarks.as_ref())?;
            put_i64s(&mut out, rows.judged.as_ref())?;
        }
        Msg::Updates(updates) => {
            out.push(UPDATES);
            out.extend_from_slice(&updates.encode()?);
        }
        Msg::Sides(entries) => {
            out.push(SIDES);
            out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for (side, message) in entries {
                out.extend_from_slice(&(*side as u32).to_le_bytes());
                let bytes = encode(message)?;
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(&bytes);
            }
        }
    }
    Ok(out)
}

pub(crate) fn decode(mut bytes: &[u8]) -> Result<Msg> {
    let input = &mut bytes;
    Ok(match take(input, 1)?[0] {
        ROWS => Msg::Rows(Rows {
            batch: get_batch(input)?,
            times: get_i64s(input)?,
            watermarks: get_i64s(input)?,
            judged: get_i64s(input)?,
        }),
        MARK => Msg::Mark(get_i64(input)?),
        REWIND => Msg::Rewind(get_i64(input)?),
        REACH => Msg::Reach {
            watermark: get_i64(input)?,
        },
        ADVANCE => Msg::Advance {
            watermark: get_i64(input)?,
            before: get_i64(input)?,
        },
        STEP => {
            let watermark = get_i64(input)?;
            let before = match take(input, 1)?[0] {
                0 => None,
                _ => Some(get_i64(input)?),
            };
            Msg::Step { watermark, before }
        }
        RESUME => Msg::Resume {
            at: u32::from_le_bytes(take(input, 4)?.try_into()?) as usize,
            rows: Rows {
                batch: get_batch(input)?,
                times: get_i64s(input)?,
                watermarks: get_i64s(input)?,
                judged: get_i64s(input)?,
            },
        },
        UPDATES => Msg::Updates(Updates::decode(input)?),
        SIDES => {
            let count = u32::from_le_bytes(take(input, 4)?.try_into()?) as usize;
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let side = u32::from_le_bytes(take(input, 4)?.try_into()?) as usize;
                let len = u32::from_le_bytes(take(input, 4)?.try_into()?) as usize;
                let bytes = take(input, len)?;
                entries.push((side, decode(bytes)?));
            }
            Msg::Sides(entries)
        }
        other => bail!("stored input has an unknown message kind {other}"),
    })
}

/// The sequence numbers of the stash a checkpoint stored for the instance whose entries are
/// under `prefix` (the number follows it), in order. The messages stay in the store until they
/// run.
pub(crate) fn stored(store: &crate::state::StateStore, prefix: &str) -> Result<Vec<u64>> {
    let mut keys = store.meta_keys(prefix)?;
    keys.sort();
    keys.iter()
        .map(|key| {
            key[prefix.len()..]
                .parse()
                .map_err(|_| anyhow::anyhow!("stored input {key} has no sequence number"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn every_message_round_trips() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Int64Array::from(vec![Some(1), None])),
            ],
        )
        .unwrap();
        let rows = Rows {
            batch: batch.clone(),
            times: Some(Int64Array::from(vec![5, 6])),
            watermarks: Some(Int64Array::from(vec![1, 2])),
            judged: None,
        };
        let Msg::Rows(back) = decode(&encode(&Msg::Rows(rows)).unwrap()).unwrap() else {
            panic!("rows come back as rows");
        };
        assert_eq!(back.batch, batch);
        assert_eq!(back.times, Some(Int64Array::from(vec![5, 6])));
        assert_eq!(back.watermarks, Some(Int64Array::from(vec![1, 2])));
        assert_eq!(back.judged, None);
        for message in [
            Msg::Mark(-3),
            Msg::Rewind(7),
            Msg::Reach { watermark: i64::MAX },
            Msg::Advance {
                watermark: 9,
                before: i64::MIN,
            },
            Msg::Step {
                watermark: 4,
                before: None,
            },
            Msg::Step {
                watermark: 4,
                before: Some(2),
            },
        ] {
            let again = decode(&encode(&message).unwrap()).unwrap();
            assert_eq!(
                format!("{:?}", description(&again)),
                format!("{:?}", description(&message))
            );
        }
        assert!(decode(&[99]).is_err());
        assert!(decode(&[]).is_err());
    }

    fn description(message: &Msg) -> (u8, i64, i64) {
        match message {
            Msg::Mark(w) => (MARK, *w, 0),
            Msg::Rewind(w) => (REWIND, *w, 0),
            Msg::Reach { watermark } => (REACH, *watermark, 0),
            Msg::Advance { watermark, before } => (ADVANCE, *watermark, *before),
            Msg::Step { watermark, before } => (STEP, *watermark, before.unwrap_or(i64::MIN + 1)),
            _ => unreachable!("the test uses watermark messages"),
        }
    }
}
