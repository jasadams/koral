//! Writing a Kafka record batch (format v2) one record at a time, so that a producer knows
//! the batch's size in bytes as it grows. The `kafka-protocol` crate's encoder takes all of
//! a batch's records at once.

use bytes::Bytes;
use std::io::Write;

/// The bytes of a batch before its first record.
pub(crate) const HEADER_BYTES: usize = 61;
/// Where the checksummed part of a batch starts: at its attributes.
const CHECKSUMMED_FROM: usize = 21;

/// A finished batch.
pub(crate) struct Batch {
    pub bytes: Bytes,
    /// The size the batch would have without compression, which Koral does not do yet.
    pub uncompressed: usize,
}

/// A batch being filled.
pub(crate) struct BatchBuilder {
    out: Vec<u8>,
    records: i32,
    base_timestamp: i64,
    max_timestamp: i64,
    uncompressed: usize,
    /// The size the batch is filled to: its buffer grows no further than this, unless one
    /// record needs more.
    limit: usize,
}

impl BatchBuilder {
    pub fn new(limit: usize) -> Self {
        BatchBuilder {
            out: vec![0; HEADER_BYTES],
            records: 0,
            base_timestamp: 0,
            max_timestamp: 0,
            uncompressed: HEADER_BYTES,
            limit,
        }
    }

    /// The batch's size in bytes, header included.
    pub fn size(&self) -> usize {
        self.out.len()
    }

    /// The bytes [`Self::append`] would add for this record.
    pub fn record_bytes(&self, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) -> usize {
        let base = if self.records == 0 {
            timestamp
        } else {
            self.base_timestamp
        };
        record_bytes(timestamp - base, self.records, key, value)
    }

    pub fn append(&mut self, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) {
        let added = self.record_bytes(timestamp, key, value);
        if self.records == 0 {
            self.base_timestamp = timestamp;
            self.max_timestamp = timestamp;
        }
        self.max_timestamp = self.max_timestamp.max(timestamp);
        let needed = self.out.len() + added;
        if needed > self.out.capacity() {
            // Doubling, but not past the size the batch is filled to, so a full batch
            // holds no more memory than it counts.
            let target = (self.out.capacity() * 2).min(self.limit).max(needed);
            self.out.reserve_exact(target - self.out.len());
        }
        write_record(&mut self.out, timestamp - self.base_timestamp, self.records, key, value)
            .expect("writing to memory cannot fail");
        self.records += 1;
        self.uncompressed += added;
    }

    /// Fill in the header and the checksum.
    pub fn close(self) -> Batch {
        let mut out = self.out;
        let length = (out.len() - 12) as i32;
        let mut header = [0u8; HEADER_BYTES];
        // The base offset (0..8) stays zero: the broker assigns offsets.
        header[8..12].copy_from_slice(&length.to_be_bytes());
        header[12..16].copy_from_slice(&(-1i32).to_be_bytes()); // partition leader epoch
        header[16] = 2; // magic
        // Attributes (21..23) stay zero: no compression, create time, not transactional.
        header[23..27].copy_from_slice(&(self.records - 1).to_be_bytes()); // last offset delta
        header[27..35].copy_from_slice(&self.base_timestamp.to_be_bytes());
        header[35..43].copy_from_slice(&self.max_timestamp.to_be_bytes());
        header[43..51].copy_from_slice(&(-1i64).to_be_bytes()); // producer id
        header[51..53].copy_from_slice(&(-1i16).to_be_bytes()); // producer epoch
        header[53..57].copy_from_slice(&(-1i32).to_be_bytes()); // base sequence
        header[57..61].copy_from_slice(&self.records.to_be_bytes());
        out[..HEADER_BYTES].copy_from_slice(&header);
        let checksum = crc32c::crc32c(&out[CHECKSUMMED_FROM..]);
        out[17..CHECKSUMMED_FROM].copy_from_slice(&checksum.to_be_bytes());
        Batch {
            bytes: Bytes::from(out),
            uncompressed: self.uncompressed,
        }
    }
}

/// The bytes a record takes in a batch.
pub(crate) fn record_bytes(timestamp_delta: i64, offset_delta: i32, key: Option<&[u8]>, value: Option<&[u8]>) -> usize {
    let body = body_bytes(timestamp_delta, offset_delta, key, value);
    varint_bytes(body as i64) + body
}

/// A record's bytes after its length.
fn body_bytes(timestamp_delta: i64, offset_delta: i32, key: Option<&[u8]>, value: Option<&[u8]>) -> usize {
    let field = |f: Option<&[u8]>| match f {
        Some(f) => varint_bytes(f.len() as i64) + f.len(),
        None => varint_bytes(-1),
    };
    // Attributes, the two deltas, key, value and the header count.
    1 + varint_bytes(timestamp_delta) + varint_bytes(offset_delta as i64) + field(key) + field(value) + 1
}

fn write_record(
    out: &mut impl Write,
    timestamp_delta: i64,
    offset_delta: i32,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
) -> std::io::Result<()> {
    write_varint(out, body_bytes(timestamp_delta, offset_delta, key, value) as i64)?;
    out.write_all(&[0])?;
    write_varint(out, timestamp_delta)?;
    write_varint(out, offset_delta as i64)?;
    for field in [key, value] {
        match field {
            Some(field) => {
                write_varint(out, field.len() as i64)?;
                out.write_all(field)?;
            }
            None => write_varint(out, -1)?,
        }
    }
    write_varint(out, 0)
}

/// Kafka's signed variable-length integer: zig-zag, then seven bits a byte.
fn zigzag(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

fn varint_bytes(value: i64) -> usize {
    (64 - (zigzag(value) | 1).leading_zeros() as usize).div_ceil(7)
}

fn write_varint(out: &mut impl Write, value: i64) -> std::io::Result<()> {
    let mut rest = zigzag(value);
    let mut bytes = [0u8; 10];
    let mut n = 0;
    while rest >= 0x80 {
        bytes[n] = rest as u8 | 0x80;
        rest >>= 7;
        n += 1;
    }
    bytes[n] = rest as u8;
    out.write_all(&bytes[..=n])
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::records::RecordBatchDecoder;

    type Row = (i64, Option<Vec<u8>>, Option<Vec<u8>>);

    fn decoded(batch: &Batch) -> Vec<Row> {
        let mut bytes = batch.bytes.clone();
        let set = RecordBatchDecoder::decode(&mut bytes).unwrap();
        assert!(bytes.is_empty());
        set.records
            .into_iter()
            .enumerate()
            .map(|(i, r)| {
                assert_eq!(r.offset, i as i64);
                assert_eq!(
                    (r.producer_id, r.producer_epoch, r.partition_leader_epoch),
                    (-1, -1, -1)
                );
                (r.timestamp, r.key.map(|k| k.to_vec()), r.value.map(|v| v.to_vec()))
            })
            .collect()
    }

    /// Every shape of record a sink writes decodes to what was appended, and the size
    /// counted as it grows is the size of the bytes.
    #[test]
    fn a_batch_decodes_to_the_records_appended() {
        let rows: Vec<Row> = [
            (1_000, None, Some(b"value".to_vec())),
            (1_000, Some(b"key".to_vec()), None),
            (999, Some(vec![]), Some(vec![])),
            // Lengths and deltas on both sides of the variable integers' boundaries.
            (1_000 + 63, Some(vec![1; 63]), Some(vec![2; 64])),
            (1_000 + 64, Some(vec![3; 8_191]), Some(vec![4; 8_192])),
            (1_000 - 65, None, Some(vec![5; 2_000_000])),
            (i64::from(u32::MAX) * 1_000, None, None),
        ]
        .into_iter()
        .chain((0..200).map(|i| (2_000 + i, None, Some(i.to_string().into_bytes()))))
        .collect();
        let mut builder = BatchBuilder::new(1 << 20);
        for (timestamp, key, value) in &rows {
            let before = builder.size();
            let added = builder.record_bytes(*timestamp, key.as_deref(), value.as_deref());
            builder.append(*timestamp, key.as_deref(), value.as_deref());
            assert_eq!(builder.size(), before + added);
        }
        let size = builder.size();
        let batch = builder.close();
        assert_eq!((batch.bytes.len(), batch.uncompressed), (size, size));
        assert_eq!(decoded(&batch), rows);
    }

    #[test]
    fn a_batch_filled_to_its_limit_holds_no_more_memory() {
        let mut builder = BatchBuilder::new(10_000);
        while builder.size() + builder.record_bytes(0, None, Some(&[7; 100])) <= 10_000 {
            builder.append(0, None, Some(&[7; 100]));
        }
        assert!(builder.out.capacity() <= 10_000, "{}", builder.out.capacity());
    }
}
