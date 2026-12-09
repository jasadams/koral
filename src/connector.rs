//! Kafka sources and sinks with the JSON format, configured with Flink's option names.

use crate::kafka::{Client, Record, StartOffset};
use crate::sql::TableDef;
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

const FETCH_MAX_BYTES: i32 = 8 * 1024 * 1024;
const PRODUCE_BATCH_BYTES: usize = 512 * 1024;

/// Options every Kafka table accepts. Others are refused, not ignored.
const KAFKA_OPTIONS: &[&str] = &[
    "connector",
    "topic",
    "properties.bootstrap.servers",
    "format",
    "scan.startup.mode",
    "scan.bounded.mode",
    "sink.partitioner",
];

fn validate(table: &TableDef) -> Result<()> {
    if table.option("connector")? != "kafka" {
        bail!("table {}: only the 'kafka' connector is supported", table.name);
    }
    if table.option("format")? != "json" {
        bail!("table {}: only the 'json' format is supported", table.name);
    }
    for key in table.options.keys() {
        if !KAFKA_OPTIONS.contains(&key.as_str()) {
            bail!("table {}: option '{key}' is not supported", table.name);
        }
    }
    Ok(())
}

/// Shared Kafka clients, one per bootstrap address.
#[derive(Default)]
pub struct Clients(HashMap<String, Arc<Client>>);

impl Clients {
    fn get(&mut self, table: &TableDef) -> Result<Arc<Client>> {
        let servers = table.option("properties.bootstrap.servers")?.to_string();
        Ok(self
            .0
            .entry(servers.clone())
            .or_insert_with(|| Arc::new(Client::new(&servers)))
            .clone())
    }
}

/// Reads one Kafka topic, all partitions, from a position Koral keeps itself.
pub struct KafkaSource {
    pub table: String,
    client: Arc<Client>,
    topic: String,
    schema: SchemaRef,
    /// Next offset to read, per partition.
    pub offsets: BTreeMap<i32, i64>,
    /// With `scan.bounded.mode = latest-offset`: where each partition ends.
    end: Option<BTreeMap<i32, i64>>,
    next_partition: usize,
}

impl KafkaSource {
    /// Open the source, resuming from `restored` offsets when a checkpoint has them.
    pub async fn open(table: &TableDef, clients: &mut Clients, restored: Option<&BTreeMap<i32, i64>>) -> Result<Self> {
        validate(table)?;
        let client = clients.get(table)?;
        let topic = table.option("topic")?.to_string();
        let start = match table.options.get("scan.startup.mode").map(String::as_str) {
            None | Some("earliest-offset") => StartOffset::Earliest,
            Some("latest-offset") => StartOffset::Latest,
            Some(other) => bail!("table {}: scan.startup.mode '{other}' is not supported", table.name),
        };
        // Known shortcoming: partitions are discovered when the job starts. Partitions added
        // while it runs are read only after a restart.
        let partitions = client.partitions(&topic, false).await?;
        let mut offsets = BTreeMap::new();
        for p in 0..partitions {
            let offset = match restored {
                // A partition missing from the checkpoint was added while the job was down:
                // read it from the start so its rows are not skipped, as Flink does.
                Some(restored) => match restored.get(&p) {
                    Some(o) => *o,
                    None => client.resolve_offset(&topic, p, StartOffset::Earliest).await?,
                },
                None => client.resolve_offset(&topic, p, start).await?,
            };
            offsets.insert(p, offset);
        }
        let end = match table.options.get("scan.bounded.mode").map(String::as_str) {
            None | Some("unbounded") => None,
            Some("latest-offset") => {
                let mut end = BTreeMap::new();
                for p in 0..partitions {
                    end.insert(p, client.resolve_offset(&topic, p, StartOffset::Latest).await?);
                }
                Some(end)
            }
            Some(other) => bail!("table {}: scan.bounded.mode '{other}' is not supported", table.name),
        };
        Ok(KafkaSource {
            table: table.name.clone(),
            client,
            topic,
            schema: table.schema.clone(),
            offsets,
            end,
            next_partition: 0,
        })
    }

    /// True when a bounded source has read everything it will read.
    pub fn finished(&self) -> bool {
        self.end
            .as_ref()
            .is_some_and(|end| end.iter().all(|(p, e)| self.offsets[p] >= *e))
    }

    /// Fetch the next batch from one partition, round-robin. Returns the decoded
    /// rows and the partition's next offset; the caller commits that offset once
    /// the rows have been fully processed.
    pub async fn poll(&mut self, max_wait: Duration) -> Result<Option<(RecordBatch, i32, i64)>> {
        let partitions: Vec<i32> = self
            .offsets
            .keys()
            .copied()
            .filter(|p| self.end.as_ref().is_none_or(|end| self.offsets[p] < end[p]))
            .collect();
        if partitions.is_empty() {
            return Ok(None);
        }
        let partition = partitions[self.next_partition % partitions.len()];
        self.next_partition += 1;
        let offset = self.offsets[&partition];
        let fetched = self
            .client
            .fetch(&self.topic, partition, offset, FETCH_MAX_BYTES, max_wait)
            .await?;
        let Some(mut next) = fetched.next_offset else {
            return Ok(None);
        };
        let mut records = fetched.records;
        if let Some(end) = &self.end {
            records.retain(|r| r.offset < end[&partition]);
            next = next.min(end[&partition]);
        }
        let batch = decode_json(&self.schema, &records)
            .with_context(|| format!("decode {}-{partition} at offset {offset}", self.topic))?;
        Ok(Some((batch, partition, next)))
    }
}

/// Decode JSON record values into rows, one row per record. A value that is not
/// exactly one JSON object for the table fails the job, as Flink's JSON format
/// does by default.
fn decode_json(schema: &SchemaRef, records: &[Record]) -> Result<RecordBatch> {
    // One batch holds every record of the fetch, so the decoder never stops early.
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone())
        .with_batch_size(records.len().max(1))
        .build_decoder()?;
    for r in records {
        let Some(value) = &r.value else {
            bail!("record at offset {} has no value", r.offset);
        };
        let before = decoder.len();
        let mut consumed = decoder.decode(value)?;
        consumed += decoder.decode(b"\n")?;
        if consumed != value.len() + 1 || decoder.has_partial_record() || decoder.len() != before + 1 {
            bail!("record at offset {} is not exactly one JSON object", r.offset);
        }
    }
    Ok(decoder
        .flush()?
        .unwrap_or_else(|| RecordBatch::new_empty(schema.clone())))
}

/// Writes rows to one Kafka topic as JSON values.
pub struct KafkaSink {
    pub table: String,
    client: Arc<Client>,
    topic: String,
    partitions: i32,
    round_robin: bool,
    next_partition: i32,
}

impl KafkaSink {
    pub async fn open(table: &TableDef, clients: &mut Clients) -> Result<Self> {
        validate(table)?;
        for key in ["scan.startup.mode", "scan.bounded.mode"] {
            if table.options.contains_key(key) {
                bail!(
                    "table {}: '{key}' applies to sources, but this table is written to",
                    table.name
                );
            }
        }
        let client = clients.get(table)?;
        let topic = table.option("topic")?.to_string();
        let partitions = client.partitions(&topic, true).await?;
        // Flink's default partitioner sends each sink subtask to one fixed partition;
        // with one subtask that is partition 0. Round-robin spreads rows one at a time.
        let round_robin = match table.options.get("sink.partitioner").map(String::as_str) {
            None | Some("fixed") => false,
            Some("round-robin") => true,
            Some(other) => bail!("table {}: sink.partitioner '{other}' is not supported", table.name),
        };
        Ok(KafkaSink {
            table: table.name.clone(),
            client,
            topic,
            partitions,
            round_robin,
            next_partition: 0,
        })
    }

    /// Write a batch and wait until Kafka has acknowledged it.
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut buf = Vec::new();
        {
            let mut writer = arrow_json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow_json::writer::LineDelimited>(&mut buf);
            writer.write(batch)?;
            writer.finish()?;
        }
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64;
        let records: Vec<Record> = buf
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| Record {
                offset: 0,
                timestamp,
                key: None,
                value: Some(Bytes::copy_from_slice(line)),
            })
            .collect();
        let mut by_partition: BTreeMap<i32, Vec<Record>> = BTreeMap::new();
        for record in records {
            let partition = self.next_partition;
            if self.round_robin {
                self.next_partition = (self.next_partition + 1) % self.partitions;
            }
            by_partition.entry(partition).or_default().push(record);
        }
        for (partition, records) in by_partition {
            // Stay well under the broker's default 1 MB message size limit.
            let mut start = 0;
            let mut size = 0;
            for (i, r) in records.iter().enumerate() {
                let len = r.value.as_ref().map_or(0, |v| v.len()) + 32;
                if size + len > PRODUCE_BATCH_BYTES && i > start {
                    self.client.produce(&self.topic, partition, &records[start..i]).await?;
                    start = i;
                    size = 0;
                }
                size += len;
            }
            self.client.produce(&self.topic, partition, &records[start..]).await?;
        }
        Ok(())
    }
}
