//! The input a parked instance read ahead, as stored by a checkpoint.
//!
//! A step can take minutes, and while it runs the instance reads no input, so a barrier
//! cannot reach it. When a checkpoint is pending, the instance parks the step between
//! chunks and reads every channel up to its barrier without running anything: those
//! messages are the *stash*, kept in read order. Each is stored with the watermark its
//! rows are judged against (the valve's, as it stood when the message was read) and
//! watermark advances are entries of their own, so replaying the stash after the step
//! resumes gives what the uninterrupted run would have done.
//!
//! A step parked between two pieces of an `UNNEST` stores what is left of them in the same
//! form, apart from the queue: the resumed step runs it before anything else.

use crate::codec::{get_batch, get_i64, get_i64s, put_batch, put_i64, put_i64s, take};
use crate::group::Updates;
use crate::pipeline::{Msg, Part, Rows};
use anyhow::{Result, bail};

const ROWS: u8 = 1;
const MARK: u8 = 2;
const REWIND: u8 = 3;
/// Written by earlier builds for a step that ran as one batch: read back as the step.
const REACH: u8 = 4;
const ADVANCE: u8 = 5;
const STEP: u8 = 6;
const UPDATES: u8 = 7;
const SIDES: u8 = 8;
const RESUME: u8 = 9;
/// A stopped batch with more than one part left to run; with one, it is stored as `RESUME`.
const RESUME_PARTS: u8 = 10;
/// Rows with the key values they were routed by ([`Rows::keys`]), after the rows.
const ROWS_KEYED: u8 = 11;
/// A stopped batch in which a part's rows have key values with them: each part says
/// whether it does.
const RESUME_KEYED: u8 = 12;

fn put_rows(out: &mut Vec<u8>, rows: &Rows) -> Result<()> {
    put_batch(out, &rows.batch)?;
    put_i64s(out, rows.times.as_ref())?;
    put_i64s(out, rows.watermarks.as_ref())?;
    put_i64s(out, rows.judged.as_ref())?;
    Ok(())
}

fn get_rows(input: &mut &[u8]) -> Result<Rows> {
    Ok(Rows {
        batch: get_batch(input)?,
        times: get_i64s(input)?,
        watermarks: get_i64s(input)?,
        judged: get_i64s(input)?,
        keys: None,
    })
}

fn get_part(input: &mut &[u8]) -> Result<Part> {
    Ok(Part {
        at: u32::from_le_bytes(take(input, 4)?.try_into()?) as usize,
        rows: get_rows(input)?,
    })
}

pub(crate) fn encode(message: &Msg) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match message {
        Msg::Rows(rows) => match &rows.keys {
            None => {
                out.push(ROWS);
                put_rows(&mut out, rows)?;
            }
            Some(keys) => {
                out.push(ROWS_KEYED);
                put_rows(&mut out, rows)?;
                put_batch(&mut out, keys)?;
            }
        },
        Msg::Mark(watermark) => {
            out.push(MARK);
            put_i64(&mut out, *watermark);
        }
        Msg::Rewind(watermark) => {
            out.push(REWIND);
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
        // A window that stops a batch part way sets the rest of it aside with the key
        // values it was routed by, which the resumed step must add it under.
        Msg::Resume(parts) if parts.iter().any(|part| part.rows.keys.is_some()) => {
            out.push(RESUME_KEYED);
            out.extend_from_slice(&(parts.len() as u32).to_le_bytes());
            for part in parts {
                out.extend_from_slice(&(part.at as u32).to_le_bytes());
                put_rows(&mut out, &part.rows)?;
                match &part.rows.keys {
                    Some(keys) => {
                        out.push(1);
                        put_batch(&mut out, keys)?;
                    }
                    None => out.push(0),
                }
            }
        }
        Msg::Resume(parts) => {
            if parts.len() == 1 {
                out.push(RESUME);
            } else {
                out.push(RESUME_PARTS);
                out.extend_from_slice(&(parts.len() as u32).to_le_bytes());
            }
            for part in parts {
                out.extend_from_slice(&(part.at as u32).to_le_bytes());
                put_rows(&mut out, &part.rows)?;
            }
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
        ROWS => Msg::Rows(get_rows(input)?),
        ROWS_KEYED => {
            let mut rows = get_rows(input)?;
            rows.keys = Some(get_batch(input)?);
            Msg::Rows(rows)
        }
        MARK => Msg::Mark(get_i64(input)?),
        REWIND => Msg::Rewind(get_i64(input)?),
        REACH => Msg::Step {
            watermark: get_i64(input)?,
            before: None,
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
        RESUME => Msg::Resume(vec![get_part(input)?]),
        RESUME_PARTS => {
            let count = u32::from_le_bytes(take(input, 4)?.try_into()?) as usize;
            Msg::Resume((0..count).map(|_| get_part(input)).collect::<Result<_>>()?)
        }
        RESUME_KEYED => {
            let count = u32::from_le_bytes(take(input, 4)?.try_into()?) as usize;
            let part = |_| -> Result<Part> {
                let mut part = get_part(input)?;
                if take(input, 1)?[0] != 0 {
                    part.rows.keys = Some(get_batch(input)?);
                }
                Ok(part)
            };
            Msg::Resume((0..count).map(part).collect::<Result<_>>()?)
        }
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
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray, StringViewArray};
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
            keys: None,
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
        // Rows with the key values they were routed by keep them, split, sliced and stored.
        let keyed = Rows {
            keys: Some(
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, true)])),
                    vec![Arc::new(Int64Array::from(vec![7, 8]))],
                )
                .unwrap(),
            ),
            ..Rows {
                batch: batch.clone(),
                times: None,
                watermarks: None,
                judged: None,
                keys: None,
            }
        };
        let part = keyed.split(&[0, 0], 1).unwrap().remove(0).unwrap().slice(1, 1);
        let Msg::Rows(back) = decode(&encode(&Msg::Rows(part)).unwrap()).unwrap() else {
            panic!("rows come back as rows");
        };
        assert_eq!(back.batch, batch.slice(1, 1));
        let keys = back.keys.expect("the keys are stored with the rows");
        assert_eq!(keys.column_by_name("0").unwrap().as_ref(), &Int64Array::from(vec![8]));
        // What is left of a stopped batch, one part or several.
        for count in [1, 3] {
            let parts: Vec<Part> = (0..count)
                .map(|at| Part {
                    at,
                    rows: Rows {
                        batch: batch.clone(),
                        times: Some(Int64Array::from(vec![5, 6])),
                        watermarks: None,
                        judged: Some(Int64Array::from(vec![at as i64, 2])),
                        keys: None,
                    },
                })
                .collect();
            let Msg::Resume(back) = decode(&encode(&Msg::Resume(parts)).unwrap()).unwrap() else {
                panic!("a stopped batch comes back as one");
            };
            assert_eq!(back.len(), count);
            for (at, part) in back.iter().enumerate() {
                assert_eq!(part.at, at);
                assert_eq!(part.rows.batch, batch);
                assert_eq!(part.rows.judged, Some(Int64Array::from(vec![at as i64, 2])));
            }
        }
        // A stopped batch's parts keep their key values, and a part without any has none.
        let parts = vec![
            Part {
                at: 1,
                rows: keyed.slice(1, 1),
            },
            Part {
                at: 2,
                rows: Rows {
                    batch: batch.clone(),
                    times: None,
                    watermarks: None,
                    judged: None,
                    keys: None,
                },
            },
        ];
        let Msg::Resume(back) = decode(&encode(&Msg::Resume(parts)).unwrap()).unwrap() else {
            panic!("a stopped batch comes back as one");
        };
        let keys = back[0].rows.keys.as_ref().expect("the keys are stored with the part");
        assert_eq!(keys.column_by_name("0").unwrap().as_ref(), &Int64Array::from(vec![8]));
        assert!(back[1].rows.keys.is_none());
        assert_eq!((back[0].at, back[1].at), (1, 2));
        // A checkpoint of an earlier build may hold the message it sent a step that ran
        // as one batch.
        // The bytes that build stored for the end of time.
        let reach = [4, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f];
        assert_eq!(description(&decode(&reach).unwrap()), (STEP, i64::MAX, i64::MIN + 1));
        assert!(decode(&[99]).is_err());
        assert!(decode(&[]).is_err());
    }

    fn description(message: &Msg) -> (u8, i64, i64) {
        match message {
            Msg::Mark(w) => (MARK, *w, 0),
            Msg::Rewind(w) => (REWIND, *w, 0),
            Msg::Advance { watermark, before } => (ADVANCE, *watermark, *before),
            Msg::Step { watermark, before } => (STEP, *watermark, before.unwrap_or(i64::MIN + 1)),
            _ => unreachable!("the test uses watermark messages"),
        }
    }

    /// A checkpoint with queued input stores each instance's part, in the slices the edge
    /// cut it into: together about what the rows take once.
    #[test]
    fn rows_split_between_instances_are_stored_once() {
        let rows = 4_000;
        let schema = Arc::new(Schema::new(vec![Field::new("page", DataType::Utf8View, false)]));
        let page = StringViewArray::from_iter_values(
            (0..rows).map(|i| format!("a-page-path-longer-than-twelve-bytes/{i:060}")),
        );
        let whole = Rows {
            batch: RecordBatch::try_new(schema, vec![Arc::new(page)]).unwrap(),
            times: None,
            watermarks: None,
            judged: None,
            keys: None,
        };
        let stored = |rows: Rows| encode(&Msg::Rows(rows)).unwrap().len();
        let groups: Vec<usize> = (0..rows)
            .map(|row| row * crate::keygroup::MAX_KEY_GROUPS / rows)
            .collect();
        let mut parts = 0;
        for part in whole.split(&groups, 8).unwrap().into_iter().flatten() {
            let len = part.batch.num_rows();
            let slice = len.div_ceil(4);
            for offset in (0..len).step_by(slice) {
                parts += stored(part.slice(offset, slice.min(len - offset)));
            }
        }
        let whole = stored(whole);
        assert!(
            parts < whole * 12 / 10,
            "the parts take {parts} bytes, the whole {whole}"
        );
    }
}
