//! Kafka sources and sinks with the JSON and raw formats, configured with Flink's option names.

use crate::kafka::{Client, Record, StartOffset};
use crate::sql::ColumnSource;
use crate::sql::TableDef;
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions,
    StringArray, TimestampMillisecondArray, new_null_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::datatypes::{DataType, Int64Type, Schema, TimeUnit};
use datafusion::common::{DFSchema, TableReference};
use datafusion::execution::SessionState;
use datafusion::physical_expr::PhysicalExpr;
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

/// How a record value holds a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    /// One JSON object, its fields named as the columns.
    Json,
    /// The whole value is the row's one column, as in Flink's `raw` format: a STRING
    /// (UTF-8) or BYTES column, NULL for a record without a value.
    Raw,
}

/// Check a table's options, and that its `value_columns` (the columns its record
/// values hold) suit its format.
fn validate(table: &TableDef, value_columns: &[usize]) -> Result<Format> {
    if table.option("connector")? != "kafka" {
        bail!("table {}: only the 'kafka' connector is supported", table.name);
    }
    for key in table.options.keys() {
        if !KAFKA_OPTIONS.contains(&key.as_str()) {
            bail!("table {}: option '{key}' is not supported", table.name);
        }
    }
    match table.option("format")? {
        "json" => Ok(Format::Json),
        "raw" => {
            let [column] = value_columns else {
                bail!(
                    "table {}: the 'raw' format holds exactly one column, not {}",
                    table.name,
                    value_columns.len()
                );
            };
            let field = table.schema.field(*column);
            if !matches!(
                field.data_type(),
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Binary | DataType::BinaryView
            ) {
                bail!(
                    "table {}: the 'raw' format's column {} must be STRING or BYTES, not {}",
                    table.name,
                    field.name(),
                    field.data_type()
                );
            }
            Ok(Format::Raw)
        }
        other => bail!(
            "table {}: format '{other}' is not supported; use 'json' or 'raw'",
            table.name
        ),
    }
}

/// Shared Kafka clients, one per bootstrap address.
#[derive(Default)]
pub struct Clients(HashMap<String, Arc<Client>>);

/// Wait until an unbounded source's topic exists, as Kafka consumers do: a job may start
/// before the job or producer that writes its input has created it. Returns false if
/// `stop` is set first. A bounded source reads what exists when it starts, so its topic
/// must exist already.
pub async fn wait_for_topic(
    table: &TableDef,
    clients: &mut Clients,
    stop: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<bool> {
    let bounded = table
        .options
        .get("scan.bounded.mode")
        .is_some_and(|mode| mode != "unbounded");
    if bounded {
        return Ok(true);
    }
    let client = clients.get(table)?;
    let topic = table.option("topic")?;
    let mut announced = false;
    while !client.topic_exists(topic).await? {
        if !announced {
            tracing::info!(table = table.name, topic, "waiting for the source topic to be created");
            announced = true;
        }
        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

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

/// One batch read from a source.
pub struct SourceBatch {
    /// Rows with every column of the table.
    pub batch: RecordBatch,
    /// Each row's event time in milliseconds, when the table declares a WATERMARK.
    pub times: Option<Int64Array>,
    /// The source's watermark before each row: what the rows before it established.
    pub watermarks: Option<Int64Array>,
    pub partition: i32,
    /// The partition's next offset; the caller commits it once the rows are processed.
    pub next: i64,
}

/// Reads one Kafka topic, all partitions, from a position Koral keeps itself.
pub struct KafkaSource {
    pub table: String,
    client: Arc<Client>,
    topic: String,
    schema: SchemaRef,
    format: Format,
    /// The columns read from the record value.
    value_schema: SchemaRef,
    value_columns: Vec<usize>,
    metadata: Vec<(usize, String)>,
    generated: Vec<(usize, Arc<dyn PhysicalExpr>)>,
    /// (event-time column, watermark expression)
    event_time: Option<(usize, Arc<dyn PhysicalExpr>)>,
    /// Next offset to read, per partition.
    pub offsets: BTreeMap<i32, i64>,
    /// The highest watermark seen per partition, in milliseconds.
    pub watermarks: BTreeMap<i32, i64>,
    /// With `scan.bounded.mode = latest-offset`: where each partition ends.
    end: Option<BTreeMap<i32, i64>>,
    next_partition: usize,
}

impl KafkaSource {
    /// Open the source, resuming from `restored` offsets and watermarks when a checkpoint has them.
    pub async fn open(
        table: &TableDef,
        clients: &mut Clients,
        restored: Option<&BTreeMap<i32, i64>>,
        restored_watermarks: Option<&BTreeMap<i32, i64>>,
        state: &SessionState,
    ) -> Result<Self> {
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
        let df_schema = DFSchema::try_from_qualified_schema(TableReference::bare(table.name.clone()), &table.schema)?;
        let mut value_columns = Vec::new();
        let mut metadata = Vec::new();
        let mut generated = Vec::new();
        for (i, column) in table.columns.iter().enumerate() {
            match column {
                ColumnSource::Value => value_columns.push(i),
                ColumnSource::Metadata(key) => metadata.push((i, key.clone())),
                ColumnSource::Generated(expr) => {
                    generated.push((i, state.create_physical_expr(expr.clone(), &df_schema)?))
                }
            }
        }
        let format = validate(table, &value_columns)?;
        let value_schema = Arc::new(table.schema.project(&value_columns)?);
        let event_time = match &table.event_time {
            Some(e) => Some((e.column, state.create_physical_expr(e.watermark.clone(), &df_schema)?)),
            None => None,
        };
        Ok(KafkaSource {
            table: table.name.clone(),
            client,
            topic,
            schema: table.schema.clone(),
            format,
            value_schema,
            value_columns,
            metadata,
            generated,
            event_time,
            offsets,
            watermarks: restored_watermarks.cloned().unwrap_or_default(),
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

    /// The source's watermark: the lowest of its partitions' watermarks, so a partition
    /// that is behind, or has had no data yet, holds it back, as in Flink. (Flink can
    /// mark a silent partition idle; Koral cannot yet.) A partition read to its bounded
    /// end has a watermark at the end of time.
    pub fn watermark(&self) -> Option<i64> {
        self.event_time.as_ref()?;
        Some(
            self.offsets
                .keys()
                .map(|&p| self.partition_watermark(p))
                .min()
                .unwrap_or(i64::MIN),
        )
    }

    fn partition_watermark(&self, partition: i32) -> i64 {
        if self
            .end
            .as_ref()
            .is_some_and(|end| self.offsets[&partition] >= end[&partition])
        {
            return i64::MAX;
        }
        self.watermarks.get(&partition).copied().unwrap_or(i64::MIN)
    }

    /// Fetch the next batch from one partition, round-robin.
    pub async fn poll(&mut self, max_wait: Duration) -> Result<Option<SourceBatch>> {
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
        let context = || format!("decode {}-{partition} at offset {offset}", self.topic);
        let values = match self.format {
            Format::Json => decode_json(&self.value_schema, &records),
            Format::Raw => decode_raw(&self.value_schema, &records),
        }
        .with_context(context)?;
        let batch = self.complete(values, &records, partition).with_context(context)?;
        let (times, watermarks) = match &self.event_time {
            None => (None, None),
            Some((column, watermark)) => {
                let times = as_millis(batch.column(*column))?;
                if times.null_count() > 0 {
                    bail!(
                        "{}: a row has a NULL event time ({})",
                        context(),
                        self.schema.field(*column).name()
                    );
                }
                let marks = as_millis(&watermark.evaluate(&batch)?.into_array(batch.num_rows())?)?;
                // As with a watermark after every row: each row is judged against the
                // watermark the rows before it established, whatever the fetch size.
                let others = self
                    .offsets
                    .keys()
                    .filter(|&&p| p != partition)
                    .map(|&p| self.partition_watermark(p))
                    .min()
                    .unwrap_or(i64::MAX);
                let mut mine = self.watermarks.get(&partition).copied();
                let mut before = Vec::with_capacity(marks.len());
                for mark in marks.iter() {
                    before.push(others.min(mine.unwrap_or(i64::MIN)));
                    if let Some(mark) = mark {
                        mine = Some(mine.map_or(mark, |m| m.max(mark)));
                    }
                }
                if let Some(mine) = mine {
                    self.watermarks.insert(partition, mine);
                }
                (Some(times), Some(Int64Array::from(before)))
            }
        };
        Ok(Some(SourceBatch {
            batch,
            times,
            watermarks,
            partition,
            next,
        }))
    }

    /// Add metadata and generated columns to the decoded JSON values.
    fn complete(&self, values: RecordBatch, records: &[Record], partition: i32) -> Result<RecordBatch> {
        let rows = values.num_rows();
        let mut columns: Vec<ArrayRef> = self
            .schema
            .fields()
            .iter()
            .map(|f| new_null_array(f.data_type(), rows))
            .collect();
        for (from, &to) in self.value_columns.iter().enumerate() {
            columns[to] = values.column(from).clone();
        }
        for (i, key) in &self.metadata {
            let value: ArrayRef = match key.as_str() {
                "offset" => Arc::new(Int64Array::from_iter_values(records.iter().map(|r| r.offset))),
                "partition" => Arc::new(Int32Array::from(vec![partition; rows])),
                _ => Arc::new(TimestampMillisecondArray::from_iter_values(
                    records.iter().map(|r| r.timestamp),
                )),
            };
            columns[*i] = cast(&value, self.schema.field(*i).data_type())?;
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        // Generated columns in declaration order; each may use the columns before it.
        let nullable = Arc::new(Schema::new(
            self.schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        for (i, expr) in &self.generated {
            let partial = RecordBatch::try_new_with_options(nullable.clone(), columns.clone(), &options)?;
            let value = expr.evaluate(&partial)?.into_array(rows)?;
            columns[*i] = cast(&value, self.schema.field(*i).data_type())?;
        }
        Ok(RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &options,
        )?)
    }
}

/// Timestamps as milliseconds since the epoch.
fn as_millis(array: &ArrayRef) -> Result<Int64Array> {
    let millis = cast(array, &DataType::Timestamp(TimeUnit::Millisecond, None))?;
    Ok(cast(&millis, &DataType::Int64)?.as_primitive::<Int64Type>().clone())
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
    let rows = records.len();
    Ok(match decoder.flush()? {
        Some(batch) => batch,
        None => RecordBatch::try_new_with_options(
            schema.clone(),
            schema
                .fields()
                .iter()
                .map(|f| new_null_array(f.data_type(), 0))
                .collect(),
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?,
    })
}

/// Decode record values as one raw column each. A STRING column needs valid UTF-8.
fn decode_raw(schema: &SchemaRef, records: &[Record]) -> Result<RecordBatch> {
    let field = schema.field(0);
    let values: ArrayRef = match field.data_type() {
        DataType::Binary | DataType::BinaryView => {
            let binary: BinaryArray = records.iter().map(|r| r.value.as_deref()).collect();
            cast(&binary, field.data_type())?
        }
        _ => {
            let text = records
                .iter()
                .map(|r| {
                    r.value
                        .as_deref()
                        .map(|v| {
                            std::str::from_utf8(v)
                                .map_err(|_| anyhow!("record at offset {} is not valid UTF-8", r.offset))
                        })
                        .transpose()
                })
                .collect::<Result<StringArray>>()?;
            cast(&text, field.data_type())?
        }
    };
    if !field.is_nullable() && values.null_count() > 0 {
        bail!("a record without a value, but column {} is NOT NULL", field.name());
    }
    Ok(RecordBatch::try_new(schema.clone(), vec![values])?)
}

/// Writes rows to one Kafka topic as JSON or raw values.
pub struct KafkaSink {
    pub table: String,
    format: Format,
    client: Arc<Client>,
    topic: String,
    partitions: i32,
    round_robin: bool,
    next_partition: i32,
    /// `PRIMARY KEY (...) NOT ENFORCED`: these columns are each record's key, as JSON,
    /// and choose its partition as Kafka's default partitioner does.
    key: Option<Vec<usize>>,
    /// The last batch's records, being sent.
    in_flight: Option<tokio::task::JoinHandle<Result<()>>>,
}

impl KafkaSink {
    pub async fn open(table: &TableDef, clients: &mut Clients) -> Result<Self> {
        let format = validate(table, &(0..table.schema.fields().len()).collect::<Vec<_>>())?;
        for key in ["scan.startup.mode", "scan.bounded.mode"] {
            if table.options.contains_key(key) {
                bail!(
                    "table {}: '{key}' applies to sources, but this table is written to",
                    table.name
                );
            }
        }
        // These describe how rows are read; writing them is not supported yet.
        if table.event_time.is_some() || table.columns.iter().any(|c| !matches!(c, ColumnSource::Value)) {
            bail!(
                "table {}: WATERMARK, METADATA and GENERATED columns apply to sources, but this table is written to",
                table.name
            );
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
        if table.upsert_key.is_some() && table.options.contains_key("sink.partitioner") {
            bail!(
                "table {}: a table with a PRIMARY KEY is partitioned by its key; remove 'sink.partitioner'",
                table.name
            );
        }
        Ok(KafkaSink {
            table: table.name.clone(),
            format,
            client,
            topic,
            partitions,
            round_robin,
            next_partition: 0,
            key: table.upsert_key.clone(),
            in_flight: None,
        })
    }

    /// Write a batch. Its records are encoded now and sent in the background, so the job
    /// can process the next batch meanwhile; the previous batch's send finishes first, so
    /// each partition's records stay in order. [`Self::flush`] waits until everything
    /// written is acknowledged. `deleted` marks rows whose key is deleted: written as the
    /// key with no value, as Kafka marks a deleted key.
    pub async fn write(&mut self, batch: &RecordBatch, deleted: Option<&BooleanArray>) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if deleted.is_some_and(|d| d.true_count() > 0) && self.key.is_none() {
            bail!("table {}: deletes need a PRIMARY KEY", self.table);
        }
        let values = match self.format {
            Format::Json => encode_json(batch)?,
            Format::Raw => encode_raw(batch)?,
        };
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64;
        let keys: Vec<Option<Bytes>> = match &self.key {
            Some(columns) => encode_json(&batch.project(columns)?)?,
            None => vec![None; batch.num_rows()],
        };
        let mut by_partition: BTreeMap<i32, Vec<Record>> = BTreeMap::new();
        for (i, (value, key)) in values.into_iter().zip(keys).enumerate() {
            let value = if deleted.is_some_and(|d| d.value(i)) {
                None
            } else {
                value
            };
            let partition = match &key {
                Some(key) => (murmur2(key) & 0x7fff_ffff) as i32 % self.partitions,
                None => {
                    let p = self.next_partition;
                    if self.round_robin {
                        self.next_partition = (self.next_partition + 1) % self.partitions;
                    }
                    p
                }
            };
            by_partition.entry(partition).or_default().push(Record {
                offset: 0,
                timestamp,
                key,
                value,
            });
        }
        self.flush().await?;
        // Partitions are written concurrently; each partition's records stay in order.
        let writes: Vec<_> = by_partition
            .into_iter()
            .map(|(partition, records)| {
                let (client, topic) = (self.client.clone(), self.topic.clone());
                async move {
                    // Stay well under the broker's default 1 MB message size limit.
                    let mut start = 0;
                    let mut size = 0;
                    for (i, r) in records.iter().enumerate() {
                        let len = r.value.as_ref().map_or(0, |v| v.len()) + r.key.as_ref().map_or(0, |k| k.len()) + 32;
                        if size + len > PRODUCE_BATCH_BYTES && i > start {
                            client.produce(&topic, partition, &records[start..i]).await?;
                            start = i;
                            size = 0;
                        }
                        size += len;
                    }
                    client.produce(&topic, partition, &records[start..]).await?;
                    Ok::<_, anyhow::Error>(())
                }
            })
            .collect();
        self.in_flight = Some(tokio::spawn(async move {
            futures::future::try_join_all(writes).await?;
            Ok(())
        }));
        Ok(())
    }

    /// Wait until every record written has been acknowledged by Kafka.
    pub async fn flush(&mut self) -> Result<()> {
        if let Some(sending) = self.in_flight.take() {
            sending.await.map_err(|e| anyhow!("writing to {}: {e}", self.table))??;
        }
        Ok(())
    }
}

impl Drop for KafkaSink {
    /// A send still running when the job stops (by an error, or stopped in-process) is
    /// abandoned: it was not acknowledged, so its input is read again on restart.
    fn drop(&mut self) {
        if let Some(sending) = self.in_flight.take() {
            sending.abort();
        }
    }
}

/// One JSON object per row.
fn encode_json(batch: &RecordBatch) -> Result<Vec<Option<Bytes>>> {
    let mut buf = Vec::new();
    {
        let mut writer = arrow_json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, arrow_json::writer::LineDelimited>(&mut buf);
        writer.write(batch)?;
        writer.finish()?;
    }
    // One line per row, each a view of the one buffer (JSON escapes newlines in text).
    let buf = Bytes::from(buf);
    let mut rows = Vec::with_capacity(batch.num_rows());
    let mut start = 0;
    for (i, &b) in buf.iter().enumerate() {
        if b == b'\n' {
            rows.push(Some(buf.slice(start..i)));
            start = i + 1;
        }
    }
    Ok(rows)
}

/// The row's one column as the value; NULL is a record without a value.
fn encode_raw(batch: &RecordBatch) -> Result<Vec<Option<Bytes>>> {
    let column = batch.column(0);
    Ok(match column.data_type() {
        DataType::Binary | DataType::BinaryView => {
            let binary = cast(column, &DataType::Binary)?;
            binary
                .as_binary::<i32>()
                .iter()
                .map(|v| v.map(Bytes::copy_from_slice))
                .collect()
        }
        _ => {
            let text = cast(column, &DataType::Utf8)?;
            text.as_string::<i32>()
                .iter()
                .map(|v| v.map(|v| Bytes::copy_from_slice(v.as_bytes())))
                .collect()
        }
    })
}

/// Kafka's murmur2 hash, which its default partitioner applies to record keys.
fn murmur2(data: &[u8]) -> u32 {
    const M: u32 = 0x5bd1_e995;
    let mut h: u32 = 0x9747_b28c ^ data.len() as u32;
    let (chunks, tail) = data.as_chunks::<4>();
    for c in chunks {
        let mut k = u32::from_le_bytes([c[0], c[1], c[2], c[3]]);
        k = k.wrapping_mul(M);
        k ^= k >> 24;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    if tail.len() == 3 {
        h ^= (tail[2] as u32) << 16;
    }
    if tail.len() >= 2 {
        h ^= (tail[1] as u32) << 8;
    }
    if !tail.is_empty() {
        h ^= tail[0] as u32;
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h
}

#[cfg(test)]
mod tests {
    #[test]
    fn murmur2_matches_kafka() {
        // Kafka's own test vectors (org.apache.kafka.common.utils.UtilsTest#testMurmur2).
        for (data, expected) in [
            (&b"21"[..], -973932308),
            (b"foobar", -790332482),
            (b"a-little-bit-long-string", -985981536),
            (b"a-little-bit-longer-string", -1486304829),
            (b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971),
            (b"abc", 479470107),
        ] {
            assert_eq!(
                super::murmur2(data) as i32,
                expected,
                "{}",
                String::from_utf8_lossy(data)
            );
        }
    }
}
