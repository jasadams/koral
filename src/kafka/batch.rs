//! Writing a Kafka record batch (format v2) one record at a time, so that a producer knows
//! the batch's size in bytes as it grows. The `kafka-protocol` crate's encoder takes all of
//! a batch's records at once.

use anyhow::{Context, Result, anyhow};
use bytes::Bytes;
use kafka_protocol::compression::{Compressor, Gzip, Snappy};
pub(crate) use kafka_protocol::records::Compression;
use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};
use std::io::Write;

/// The bytes of a batch before its first record.
pub(crate) const HEADER_BYTES: usize = 61;
/// Where the checksummed part of a batch starts: at its attributes.
const CHECKSUMMED_FROM: usize = 21;

/// A finished batch.
pub(crate) struct Batch {
    pub bytes: Bytes,
    /// The size the batch would have without compression.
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

    /// Fill in the header and the checksum of an uncompressed batch.
    pub fn close(self) -> Batch {
        let mut out = self.out;
        let length = (out.len() - 12) as i32;
        let mut header = [0u8; HEADER_BYTES];
        write_header(
            &mut header,
            length,
            self.records,
            self.base_timestamp,
            self.max_timestamp,
            Compression::None,
        );
        out[..HEADER_BYTES].copy_from_slice(&header);
        let checksum = crc32c::crc32c(&out[CHECKSUMMED_FROM..]);
        out[17..CHECKSUMMED_FROM].copy_from_slice(&checksum.to_be_bytes());
        Batch {
            bytes: Bytes::from(out),
            uncompressed: self.uncompressed,
        }
    }

    /// Fill in the header and the checksum, compressing the records with `compressor`. Only
    /// the records after the header are compressed; the length and checksum cover the
    /// compressed bytes.
    pub fn close_with(self, compressor: &mut BatchCompressor) -> Result<Batch> {
        let out = self.out;
        let records = self.records;
        let base_timestamp = self.base_timestamp;
        let max_timestamp = self.max_timestamp;
        let uncompressed = self.uncompressed;
        let mut bytes = vec![0u8; HEADER_BYTES];
        compressor.compress_into(&out[HEADER_BYTES..], &mut bytes)?;
        let length = (bytes.len() - 12) as i32;
        let mut header = [0u8; HEADER_BYTES];
        write_header(
            &mut header,
            length,
            records,
            base_timestamp,
            max_timestamp,
            compressor.codec.compression(),
        );
        bytes[..HEADER_BYTES].copy_from_slice(&header);
        let checksum = crc32c::crc32c(&bytes[CHECKSUMMED_FROM..]);
        bytes[17..CHECKSUMMED_FROM].copy_from_slice(&checksum.to_be_bytes());
        // Hand over exactly the batch's bytes: Bytes would otherwise retain the Vec's spare
        // capacity while buffer.memory counts the batch once.
        let bytes = bytes.into_boxed_slice();
        Ok(Batch {
            bytes: Bytes::from(bytes),
            uncompressed,
        })
    }
}

/// A codec a sink writes, without `none`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Codec {
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl Codec {
    fn of(compression: Compression) -> Option<Self> {
        match compression {
            Compression::None => None,
            Compression::Gzip => Some(Codec::Gzip),
            Compression::Snappy => Some(Codec::Snappy),
            Compression::Lz4 => Some(Codec::Lz4),
            Compression::Zstd => Some(Codec::Zstd),
        }
    }

    fn compression(self) -> Compression {
        match self {
            Codec::Gzip => Compression::Gzip,
            Codec::Snappy => Compression::Snappy,
            Codec::Lz4 => Compression::Lz4,
            Codec::Zstd => Compression::Zstd,
        }
    }
}

/// Compresses a writer's record batches, keeping the codec and zstd's reusable encoder
/// state (hash tables and workspace) for the next batch. Only the writer uses it.
pub(crate) struct BatchCompressor {
    codec: Codec,
    /// zrip's encoder for level 3 (Kafka's default), created on the first zstd batch.
    zstd: Option<zrip::CompressContext>,
}

impl BatchCompressor {
    /// A compressor for `compression`, or `None` when it is `none`.
    pub fn new(compression: Compression) -> Option<Self> {
        Some(BatchCompressor {
            codec: Codec::of(compression)?,
            zstd: None,
        })
    }

    /// Append a compressed frame of `records` to `out`, framed as Kafka's producer does.
    fn compress_into(&mut self, records: &[u8], out: &mut Vec<u8>) -> Result<()> {
        match self.codec {
            Codec::Gzip => {
                Gzip::compress(out, |buf| {
                    buf.extend_from_slice(records);
                    Ok(())
                })
                .context("compress gzip batch")?;
            }
            Codec::Snappy => {
                // The xerial block framing Kafka's SnappyOutputStream writes: the magic
                // header, then blocks of at most 32 KiB, each with its compressed length
                // before it.
                Snappy::compress(out, |buf| {
                    buf.extend_from_slice(records);
                    Ok(())
                })
                .context("compress snappy batch")?;
            }
            Codec::Lz4 => {
                // As Kafka's Lz4BlockOutputStream: the LZ4 frame format, independent 64 KiB
                // blocks, no block or content checksums and the mandatory header checksum.
                let info = FrameInfo::new()
                    .block_size(BlockSize::Max64KB)
                    .block_mode(BlockMode::Independent);
                let mut encoder = FrameEncoder::with_frame_info(info, out);
                encoder.write_all(records)?;
                encoder.finish().map_err(|e| anyhow!("compress lz4 batch: {e}"))?;
            }
            Codec::Zstd => {
                let context = match &mut self.zstd {
                    Some(context) => context,
                    None => self.zstd.insert(
                        zrip::CompressContext::new(ZSTD_LEVEL).map_err(|e| anyhow!("create zstd encoder: {e}"))?,
                    ),
                };
                let compressed = context
                    .compress(records)
                    .map_err(|e| anyhow!("compress zstd batch: {e}"))?;
                out.extend_from_slice(&compressed);
            }
        }
        Ok(())
    }
}

/// Kafka's default zstd level.
const ZSTD_LEVEL: i32 = 3;

fn write_header(
    header: &mut [u8; HEADER_BYTES],
    length: i32,
    records: i32,
    base_timestamp: i64,
    max_timestamp: i64,
    compression: Compression,
) {
    // The base offset (0..8) stays zero: the broker assigns offsets.
    header[8..12].copy_from_slice(&length.to_be_bytes());
    header[12..16].copy_from_slice(&(-1i32).to_be_bytes()); // partition leader epoch
    header[16] = 2; // magic
    // The codec is the low three bits of the attributes i16, which in big endian is the
    // second attributes byte.
    let attributes = codec_id(compression) as i16;
    header[21..23].copy_from_slice(&attributes.to_be_bytes());
    header[23..27].copy_from_slice(&(records - 1).to_be_bytes()); // last offset delta
    header[27..35].copy_from_slice(&base_timestamp.to_be_bytes());
    header[35..43].copy_from_slice(&max_timestamp.to_be_bytes());
    header[43..51].copy_from_slice(&(-1i64).to_be_bytes()); // producer id
    header[51..53].copy_from_slice(&(-1i16).to_be_bytes()); // producer epoch
    header[53..57].copy_from_slice(&(-1i32).to_be_bytes()); // base sequence
    header[57..61].copy_from_slice(&records.to_be_bytes());
}

/// Kafka's codec number, as stored in the batch attributes.
fn codec_id(compression: Compression) -> u8 {
    match compression {
        Compression::None => 0,
        Compression::Gzip => 1,
        Compression::Snappy => 2,
        Compression::Lz4 => 3,
        Compression::Zstd => 4,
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
        let set =
            RecordBatchDecoder::decode_with_custom_compression(&mut bytes, Some(crate::kafka::decompress)).unwrap();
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

    /// Every codec Kafka accepts round-trips through Kafka's own decoder, sets the codec
    /// in the batch attributes and writes Kafka's framing after the 61-byte header.
    #[test]
    fn every_codec_writes_kafkas_framing_and_decodes_to_the_records() {
        let rows: Vec<Row> = (0..50)
            .map(|i| {
                let value = format!(
                    r#"{{"event_id":"e{i}","tenant_id":"t{}","value":"a repeated value"}}"#,
                    i % 3
                );
                (
                    1_000 + i as i64,
                    Some(format!(r#"{{"k":"k{i}"}}"#).into_bytes()),
                    Some(value.into_bytes()),
                )
            })
            .collect();
        for compression in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let mut compressor = BatchCompressor::new(compression);
            let mut builder = BatchBuilder::new(1 << 20);
            for (timestamp, key, value) in &rows {
                builder.append(*timestamp, key.as_deref(), value.as_deref());
            }
            let size = builder.size();
            let batch = match &mut compressor {
                Some(compressor) => builder.close_with(compressor),
                None => Ok(builder.close()),
            }
            .unwrap();
            let attributes = i16::from_be_bytes([batch.bytes[21], batch.bytes[22]]);
            assert_eq!(attributes & 7, codec_id(compression) as i16);
            let length = i32::from_be_bytes(batch.bytes[8..12].try_into().unwrap()) as usize;
            assert_eq!(length, batch.bytes.len() - 12);
            assert_eq!(batch.uncompressed, size);
            assert_eq!(decoded(&batch), rows, "{compression:?}");
            if compression == Compression::None {
                assert_eq!(batch.bytes.len(), size);
            } else {
                assert!(
                    batch.bytes.len() < size,
                    "{compression:?}: {} >= {size}",
                    batch.bytes.len()
                );
            }
            let payload = &batch.bytes[HEADER_BYTES..];
            match compression {
                Compression::None => {}
                Compression::Gzip => assert_eq!(&payload[..3], &[0x1f, 0x8b, 0x08]),
                Compression::Snappy => assert_eq!(&payload[..16], b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01"),
                Compression::Lz4 => {
                    // Kafka's Lz4BlockOutputStream: magic, FLG (version 1, independent
                    // 64 KiB blocks, no block or content checksums), BD, then the mandatory
                    // frame header checksum (xxHash32 of FLG and BD, high byte).
                    assert_eq!(&payload[..7], &[0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82]);
                }
                Compression::Zstd => assert_eq!(&payload[..4], &[0x28, 0xb5, 0x2f, 0xfd]),
            }
        }
    }

    /// The batch is filled to its size before compression: the limit and size count
    /// uncompressed bytes, and the closed batch holds only compressed bytes.
    #[test]
    fn a_compressed_batch_is_filled_to_its_uncompressed_limit() {
        let mut compressor = BatchCompressor::new(Compression::Lz4).unwrap();
        let mut builder = BatchBuilder::new(400);
        let value = vec![b'a'; 100];
        while builder.size() + builder.record_bytes(0, None, Some(&value)) <= 400 {
            builder.append(0, None, Some(&value));
        }
        let size = builder.size();
        assert!(size <= 400 && size + builder.record_bytes(0, None, Some(&value)) > 400);
        assert!(size > 350);
        let batch = builder.close_with(&mut compressor).unwrap();
        assert_eq!(batch.uncompressed, size);
        assert!(batch.bytes.len() < size);
    }

    /// Random bytes do not shrink: each codec still marks the batch with its codec, the
    /// payload may be larger than the records, and what was appended decodes back exactly
    /// (as Kafka keeps a compressed batch even when compression expands it).
    #[test]
    fn an_incompressible_batch_keeps_its_codec_when_it_grows() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut random = Vec::with_capacity(64 * 1024);
        for _ in 0..64 * 1024 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            random.push((state >> 24) as u8);
        }
        let rows = vec![
            (1_000, Some(b"key".to_vec()), Some(random[..32 * 1024].to_vec())),
            (1_000, None, Some(random[32 * 1024..].to_vec())),
        ];
        for compression in [
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let mut compressor = BatchCompressor::new(compression).unwrap();
            let mut builder = BatchBuilder::new(1 << 20);
            for (timestamp, key, value) in &rows {
                builder.append(*timestamp, key.as_deref(), value.as_deref());
            }
            let size = builder.size();
            let batch = builder.close_with(&mut compressor).unwrap();
            assert!(
                batch.bytes.len() > size,
                "{compression:?}: {} bytes did not grow past {size}",
                batch.bytes.len()
            );
            assert_eq!(
                i16::from_be_bytes([batch.bytes[21], batch.bytes[22]]) & 7,
                codec_id(compression) as i16
            );
            assert_eq!(batch.uncompressed, size);
            assert_eq!(decoded(&batch), rows, "{compression:?}");
        }
    }

    /// A single-record batch and a multi-megabyte batch round-trip through every codec.
    #[test]
    fn one_record_and_multi_megabyte_batches_round_trip_every_codec() {
        let large_value = format!(r#"{{"k":"big","v":"{}"}}"#, "abcdefgh".repeat(400_000));
        assert!(large_value.len() > 3_000_000);
        let single: Vec<Row> = vec![(5_000, Some(b"only".to_vec()), Some(br#"{"v":1}"#.to_vec()))];
        let large: Vec<Row> = vec![(6_000, Some(b"big".to_vec()), Some(large_value.into_bytes()))];
        for compression in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let mut compressor = BatchCompressor::new(compression);
            for (rows, minimum) in [(&single, 0), (&large, 3_000_000)] {
                let mut builder = BatchBuilder::new(usize::MAX);
                for (timestamp, key, value) in rows {
                    builder.append(*timestamp, key.as_deref(), value.as_deref());
                }
                let size = builder.size();
                assert!(size >= minimum);
                let batch = match &mut compressor {
                    Some(compressor) => builder.close_with(compressor),
                    None => Ok(builder.close()),
                }
                .unwrap();
                assert_eq!(batch.uncompressed, size);
                assert_eq!(decoded(&batch), *rows, "{compression:?} size {minimum}");
            }
        }
    }

    /// A closed compressed batch hands over exactly its bytes, with no spare capacity that
    /// buffer.memory does not count, even for incompressible data.
    #[test]
    fn a_compressed_batch_holds_no_spare_capacity() {
        let mut state = 0x6a09_e667_f3bc_c909u64;
        let values: Vec<Vec<u8>> = (0..40)
            .map(|_| {
                (0..200)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        (state >> 24) as u8
                    })
                    .collect()
            })
            .collect();
        for compression in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let mut compressor = BatchCompressor::new(compression);
            let mut builder = BatchBuilder::new(10_000);
            for value in &values {
                if builder.size() + builder.record_bytes(0, None, Some(value)) > 10_000 {
                    break;
                }
                builder.append(0, None, Some(value));
            }
            assert!(
                builder.out.capacity() <= 10_000,
                "{compression:?}: {}",
                builder.out.capacity()
            );
            let batch = match &mut compressor {
                Some(compressor) => builder.close_with(compressor),
                None => Ok(builder.close()),
            }
            .unwrap();
            if compression != Compression::None {
                let bytes = bytes::BytesMut::from(batch.bytes);
                assert_eq!(bytes.capacity(), bytes.len(), "{compression:?}");
            }
        }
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
