//! Kafka sources and sinks with the JSON and raw formats, configured with Flink's option names.

use crate::kafka::{Client, Record, StartOffset};
use crate::pipeline::Rows;
use crate::sql::ColumnSource;
use crate::sql::TableDef;
use anyhow::{Context, Result, anyhow, bail};
use arrow_json::writer::{EncoderOptions, NullableEncoder};
use bytes::Bytes;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int32Array, Int64Array, LargeStringArray, RecordBatch,
    RecordBatchOptions, StringArray, StringViewArray, TimestampMillisecondArray, new_null_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, max, min};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::datatypes::{
    DataType, FieldRef, Int8Type, Int16Type, Int32Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
use datafusion::common::{DFSchema, TableReference};
use datafusion::execution::SessionState;
use datafusion::physical_expr::PhysicalExpr;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

const FETCH_MAX_BYTES: i32 = 8 * 1024 * 1024;
const PRODUCE_BATCH_BYTES: usize = 512 * 1024;
/// How long a reader lets one fetch wait for data before fetching again.
const READER_FETCH_WAIT: Duration = Duration::from_millis(500);
/// Decoded batches a source partition's reader may hold ahead of its instance.
const READER_AHEAD: usize = 2;
/// The most rows of a fetch its instance takes at once, and the most a keyed instance is
/// sent in one message: its caches are bounded between messages, so this bounds what one
/// adds to them, however many rows `UNNEST` makes of one.
pub(crate) const SLICE_ROWS: usize = 10_000;
/// Batches an instance may hand a sink before its writer catches up.
const SINK_CHANNEL: usize = 4;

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

/// One decoded batch, sent by a source partition's reader to its source instance.
pub(crate) struct ReadBatch {
    /// Rows with every column of the table.
    batch: RecordBatch,
    /// Each row's event time in milliseconds, when the table declares a WATERMARK.
    times: Option<Int64Array>,
    /// The watermark expression's value for each row.
    marks: Option<Int64Array>,
    /// The partition's next offset.
    next: i64,
}

impl ReadBatch {
    /// The batch as slices of at most `rows` rows, in order; `starts` holds the offset of
    /// the record each slice after the first begins at, which is where reading goes on
    /// once the slices before it are taken.
    fn slices(self, rows: usize, starts: &[i64]) -> Vec<ReadBatch> {
        if starts.is_empty() {
            return vec![self];
        }
        let total = self.batch.num_rows();
        (0..=starts.len())
            .map(|i| {
                let at = i * rows;
                let len = rows.min(total - at);
                ReadBatch {
                    batch: self.batch.slice(at, len),
                    times: self.times.as_ref().map(|times| times.slice(at, len)),
                    marks: self.marks.as_ref().map(|marks| marks.slice(at, len)),
                    next: starts.get(i).copied().unwrap_or(self.next),
                }
            })
            .collect()
    }
}

/// What a source's readers share: its declaration and the expressions a fetch's rows
/// need. A reader decodes with nothing from its instance.
struct SourceReader {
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
    /// A fetch is decoded in chunks of about `FETCH_MAX_BYTES / cores` bytes of record
    /// values, at most `cores` chunks at once in the job (see [`decode_in_chunks`]).
    cores: usize,
}

/// How a job decodes and divides a source's input.
pub struct Decoding {
    /// A fetch is decoded in chunks of about `FETCH_MAX_BYTES / cores` bytes.
    pub cores: usize,
    /// One budget of decoding chunks for the whole job: however many partitions fetch
    /// together, at most `cores` chunks decode at once.
    pub budget: Arc<tokio::sync::Semaphore>,
    /// How many source instances read the table.
    pub instances: usize,
}

/// What a partition's reader hands an instance: a decoded batch or its failure, or `None`
/// when the reader has delivered the partition's last batch and ended.
pub(crate) struct Incoming {
    pub partition: i32,
    pub batch: Option<Result<ReadBatch>>,
    /// The last slice of its fetch (see [`SLICE_ROWS`]): taking it lets the reader go on.
    pub last: bool,
}

/// Reads the partitions of one Kafka topic that one source instance owns (partition `p`
/// belongs to instance `p % instances`), from a position Koral keeps itself.
///
/// One task per partition fetches and decodes and puts its batches into the instance's
/// inbox (a crossbeam channel, so the instance's thread, which never awaits anything of the
/// runtime, waits on it together with its control channel); [`Self::take`] is the instance
/// taking what a reader has produced and [`Self::taken`] lets that reader go on. `offsets`
/// and `watermarks` describe what the instance has taken, not what its readers have
/// fetched ahead.
pub struct KafkaSource {
    pub table: String,
    /// Which of the table's source instances this is.
    pub instance: usize,
    /// Next offset to take, per owned partition, as the instance has taken its input.
    pub offsets: BTreeMap<i32, i64>,
    /// The highest watermark the instance has taken per owned partition, in milliseconds.
    pub watermarks: BTreeMap<i32, i64>,
    /// The table declares event time (`WATERMARK FOR`), so its rows have watermarks.
    event_time: bool,
    /// With `scan.bounded.mode = latest-offset`: where each owned partition ends.
    end: Option<BTreeMap<i32, i64>>,
    inbox: crossbeam_channel::Receiver<Incoming>,
    /// Per owned partition: how many more batches its reader may put in the inbox.
    permits: BTreeMap<i32, Arc<tokio::sync::Semaphore>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    /// Partitions whose reader has delivered its last batch.
    closed: BTreeSet<i32>,
}

impl KafkaSource {
    /// Open a table's `instances` source instances, resuming from `restored` offsets and
    /// watermarks when a checkpoint has them. Each owns the partitions `p % instances ==
    /// its index`; an instance may own none.
    pub async fn open(
        table: &TableDef,
        clients: &mut Clients,
        restored: Option<&BTreeMap<i32, i64>>,
        restored_watermarks: Option<&BTreeMap<i32, i64>>,
        state: &SessionState,
        decoding: Decoding,
    ) -> Result<Vec<Self>> {
        let Decoding {
            cores,
            budget: decoding,
            instances,
        } = decoding;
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
        let servers = table.option("properties.bootstrap.servers")?.to_string();
        let reader = Arc::new(SourceReader {
            topic,
            schema: table.schema.clone(),
            format,
            value_schema,
            value_columns,
            metadata,
            generated,
            event_time,
            cores,
        });
        // Decoding a fetch's chunks runs on the blocking pool, at most `cores` at once
        // in the whole job (the semaphore is the job's) however many partitions fetch.
        let mut sources = Vec::with_capacity(instances);
        for instance in 0..instances {
            let (inbox_tx, inbox) = crossbeam_channel::unbounded();
            let mut permits = BTreeMap::new();
            let mut tasks = Vec::new();
            let owned: Vec<i32> = (0..partitions)
                .filter(|p| *p as usize % instances == instance)
                .collect();
            for &p in &owned {
                let permit = Arc::new(tokio::sync::Semaphore::new(READER_AHEAD));
                // Each reader has its own client and so its own connection: an idle
                // partition's long poll then cannot hold up a fetch of another partition,
                // nor a producer's send of the sink (they share no connection with this).
                let client = Arc::new(Client::new(&servers));
                tasks.push(tokio::spawn(read_partition(
                    reader.clone(),
                    client,
                    decoding.clone(),
                    p,
                    offsets[&p],
                    end.as_ref().map(|end| end[&p]),
                    Feed {
                        inbox: inbox_tx.clone(),
                        ahead: permit.clone(),
                    },
                )));
                permits.insert(p, permit);
            }
            sources.push(KafkaSource {
                table: table.name.clone(),
                instance,
                offsets: owned.iter().map(|p| (*p, offsets[p])).collect(),
                watermarks: restored_watermarks
                    .map(|w| {
                        w.iter()
                            .filter(|(p, _)| owned.contains(p))
                            .map(|(p, w)| (*p, *w))
                            .collect()
                    })
                    .unwrap_or_default(),
                event_time: table.event_time.is_some(),
                end: end.as_ref().map(|end| owned.iter().map(|p| (*p, end[p])).collect()),
                inbox,
                permits,
                tasks,
                closed: BTreeSet::new(),
            });
        }
        Ok(sources)
    }

    /// An instance whose readers deliver nothing, for a test that drives the runtime's
    /// source instance by hand: its partition 0 stands at `offset` with `watermark`, and
    /// ends at `end` when bounded. The inbox stays open while the returned sender is held.
    #[cfg(test)]
    pub(crate) fn without_readers(
        offset: i64,
        watermark: i64,
        end: Option<i64>,
    ) -> (Self, crossbeam_channel::Sender<Incoming>) {
        let (sender, inbox) = crossbeam_channel::unbounded();
        let source = KafkaSource {
            table: "events".to_string(),
            instance: 0,
            offsets: BTreeMap::from([(0, offset)]),
            watermarks: BTreeMap::from([(0, watermark)]),
            event_time: true,
            end: end.map(|end| BTreeMap::from([(0, end)])),
            inbox,
            permits: BTreeMap::new(),
            tasks: Vec::new(),
            closed: BTreeSet::new(),
        };
        (source, sender)
    }

    /// The inbox the readers of the owned partitions put batches in.
    pub(crate) fn inbox(&self) -> &crossbeam_channel::Receiver<Incoming> {
        &self.inbox
    }

    /// The instance owns no partition: it takes no input and holds no watermark.
    pub fn idle(&self) -> bool {
        self.offsets.is_empty()
    }

    /// True when a bounded source has read everything it will read.
    pub fn finished(&self) -> bool {
        self.end
            .as_ref()
            .is_some_and(|end| end.iter().all(|(p, e)| self.offsets[p] >= *e))
    }

    /// Whether the instance has taken everything this partition's reader will produce.
    pub(crate) fn partition_finished(&self, partition: i32) -> bool {
        self.end
            .as_ref()
            .is_some_and(|end| self.offsets[&partition] >= end[&partition])
    }

    /// The partition's reader has delivered its last batch and ended.
    pub(crate) fn close(&mut self, partition: i32) {
        self.closed.insert(partition);
    }

    /// The inbox has disconnected: every reader task has ended. That is right only when each
    /// owned partition's reader delivered its last batch first; a reader that stopped
    /// without (a panic, say) would leave the instance waiting for input that never comes.
    pub(crate) fn readers_ended_cleanly(&self) -> Result<()> {
        if self.closed.len() == self.offsets.len() {
            return Ok(());
        }
        bail!("the readers of {} stopped before their end", self.table)
    }

    /// Let the partition's reader fetch one more batch: the instance has taken one.
    pub(crate) fn taken(&self, partition: i32) {
        self.permits[&partition].add_permits(1);
    }

    /// The instance's watermark: the lowest of its partitions' watermarks, so a partition
    /// that is behind, or has had no data yet, holds it back, as in Flink. (Flink can
    /// mark a silent partition idle; Koral cannot yet.) A partition read to its bounded
    /// end has a watermark at the end of time. `None` when the table declares no event
    /// time; an instance with no partition has none either and is idle.
    pub fn watermark(&self) -> Option<i64> {
        if !self.event_time || self.idle() {
            return None;
        }
        Some(
            self.offsets
                .keys()
                .map(|&p| self.partition_watermark(p))
                .min()
                .unwrap_or(i64::MIN),
        )
    }

    fn partition_watermark(&self, partition: i32) -> i64 {
        if self.partition_finished(partition) {
            return i64::MAX;
        }
        self.watermarks.get(&partition).copied().unwrap_or(i64::MIN)
    }

    /// Take one decoded batch: stamp every row with the watermark the rows before it set
    /// (from the instance's partitions' watermarks as it holds them now), and count the
    /// batch's input as taken.
    pub(crate) fn take(&mut self, partition: i32, batch: ReadBatch) -> Rows {
        let watermarks = match (&batch.times, &batch.marks) {
            (Some(_), Some(marks)) => {
                // As with a watermark after every row: each row is judged against the
                // watermark the rows before it established, whatever the fetch size. The
                // other instances' partitions are the downstream valve's concern.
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
                Some(Int64Array::from(before))
            }
            _ => None,
        };
        self.offsets.insert(partition, batch.next);
        Rows {
            batch: batch.batch,
            times: batch.times,
            watermarks,
            judged: None,
        }
    }
}

impl Drop for KafkaSource {
    /// The job is stopping: its readers have no one to hand batches to any more.
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl SourceReader {
    /// Decode a fetch's records in chunks, add record metadata and generated columns, and
    /// evaluate every row's event time and the watermark expression.
    async fn read(
        &self,
        records: Vec<Record>,
        partition: i32,
        offset: i64,
        next: i64,
        decoding: &Arc<tokio::sync::Semaphore>,
    ) -> Result<ReadBatch> {
        let context = || format!("decode {}-{partition} at offset {offset}", self.topic);
        // One chunk holds about FETCH_MAX_BYTES / cores bytes of record values, so one
        // full fetch is about `cores` chunks and a smaller fetch is one chunk.
        let chunk_bytes = (FETCH_MAX_BYTES as usize / self.cores).max(1);
        let values = decode_in_chunks(self.value_schema.clone(), self.format, &records, chunk_bytes, decoding)
            .await
            .with_context(context)?;
        let batch = self.complete(values, &records, partition).with_context(context)?;
        let (times, marks) = match &self.event_time {
            None => (None, None),
            Some((column, watermark)) => {
                let times = as_millis(batch.column(*column)).with_context(context)?;
                if times.null_count() > 0 {
                    bail!(
                        "{}: a row has a NULL event time ({})",
                        context(),
                        self.schema.field(*column).name()
                    );
                }
                let marks = as_millis(&watermark.evaluate(&batch)?.into_array(batch.num_rows())?)?;
                (Some(times), Some(marks))
            }
        };
        Ok(ReadBatch {
            batch,
            times,
            marks,
            next,
        })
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

/// Where a partition's reader puts its batches, and how many may be waiting there.
struct Feed {
    inbox: crossbeam_channel::Sender<Incoming>,
    ahead: Arc<tokio::sync::Semaphore>,
}

/// One source partition's reader: fetch, decode and hand its instance batches until the
/// partition's end, the job stops (the channel closes), or a fetch or decode fails.
async fn read_partition(
    reader: Arc<SourceReader>,
    client: Arc<Client>,
    decoding: Arc<tokio::sync::Semaphore>,
    partition: i32,
    start: i64,
    end: Option<i64>,
    feed: Feed,
) {
    let Feed { inbox, ahead } = feed;
    // A fetch is put in the inbox only while the instance has taken the ones before it
    // (up to `READER_AHEAD` outstanding): the inbox is unbounded, this bounds it.
    let deliver = |items: Vec<Option<Result<ReadBatch>>>| {
        let (inbox, ahead) = (inbox.clone(), ahead.clone());
        async move {
            match ahead.acquire().await {
                Ok(permit) => permit.forget(),
                Err(_) => return false,
            }
            let count = items.len();
            items.into_iter().enumerate().all(|(i, batch)| {
                let last = i + 1 == count;
                inbox.send(Incoming { partition, batch, last }).is_ok()
            })
        }
    };
    let mut offset = start;
    loop {
        if end.is_some_and(|end| offset >= end) {
            deliver(vec![None]).await;
            return;
        }
        let fetched = match client
            .fetch(&reader.topic, partition, offset, FETCH_MAX_BYTES, READER_FETCH_WAIT)
            .await
        {
            Ok(fetched) => fetched,
            Err(e) => {
                deliver(vec![Some(Err(e))]).await;
                return;
            }
        };
        let Some(mut next) = fetched.next_offset else {
            continue;
        };
        let mut records = fetched.records;
        if let Some(end) = end {
            records.retain(|r| r.offset < end);
            next = next.min(end);
        }
        let starts: Vec<i64> = records
            .iter()
            .skip(SLICE_ROWS)
            .step_by(SLICE_ROWS)
            .map(|r| r.offset)
            .collect();
        match reader.read(records, partition, offset, next, &decoding).await {
            Ok(batch) => {
                let slices = batch.slices(SLICE_ROWS, &starts);
                if !deliver(slices.into_iter().map(|slice| Some(Ok(slice))).collect()).await {
                    return;
                }
            }
            Err(e) => {
                deliver(vec![Some(Err(e))]).await;
                return;
            }
        }
        offset = next;
    }
}

/// Decode record values into rows in chunks of about `chunk_bytes` of record values,
/// keeping their order, on the blocking pool with at most the job's `cores` chunks at
/// once. Decoding a fetch in chunks gives the batch decoding it whole gives.
async fn decode_in_chunks(
    schema: SchemaRef,
    format: Format,
    records: &[Record],
    chunk_bytes: usize,
    decoding: &Arc<tokio::sync::Semaphore>,
) -> Result<RecordBatch> {
    let ranges = chunk_ranges(records, chunk_bytes);
    if ranges.is_empty() {
        return decode_values(&schema, format, records);
    }
    let mut chunks = Vec::with_capacity(ranges.len());
    for range in ranges {
        let permit = decoding
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| anyhow!("the decoding semaphore closed"))?;
        let (schema, records) = (schema.clone(), records[range].to_vec());
        chunks.push(tokio::task::spawn_blocking(move || {
            let decoded = decode_values(&schema, format, &records);
            drop(permit);
            decoded
        }));
    }
    let mut decoded = Vec::with_capacity(chunks.len());
    for chunk in futures::future::join_all(chunks).await {
        decoded.push(chunk.map_err(|e| anyhow!("a decoding chunk failed: {e}"))??);
    }
    Ok(datafusion::arrow::compute::concat_batches(&schema, &decoded)?)
}

/// Split records into ranges of about `chunk_bytes` of record values, in order. A record
/// larger than a chunk is a chunk of its own, so no chunk is ever empty.
fn chunk_ranges(records: &[Record], chunk_bytes: usize) -> Vec<Range<usize>> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut size = 0;
    for (i, record) in records.iter().enumerate() {
        let len = record.value.as_ref().map_or(0, |v| v.len()) + record.key.as_ref().map_or(0, |k| k.len());
        if i > start && size + len > chunk_bytes {
            chunks.push(start..i);
            start = i;
            size = 0;
        }
        size += len;
    }
    if start < records.len() {
        chunks.push(start..records.len());
    }
    chunks
}

fn decode_values(schema: &SchemaRef, format: Format, records: &[Record]) -> Result<RecordBatch> {
    match format {
        Format::Json => decode_json(schema, records),
        Format::Raw => decode_raw(schema, records),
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

/// The commands an instance sends a sink's writer task.
enum SinkCommand {
    /// Rows to write, with which of them are deletes; the writer replies when it takes
    /// the command (or with the send failure it already has), then encodes while the
    /// instance goes on.
    Write(
        RecordBatch,
        Option<BooleanArray>,
        tokio::sync::oneshot::Sender<Result<()>>,
    ),
    /// Reply once every batch handed over before this is acknowledged.
    Flush(tokio::sync::oneshot::Sender<Result<()>>),
}

/// A send round's produce step: the production one sends to Kafka. A test's may control
/// when one request completes; the writer's queueing, flush ordering and failure handling
/// are the same either way.
type Produce = Arc<dyn Fn(BTreeMap<i32, Vec<Record>>) -> tokio::task::JoinHandle<Result<()>> + Send + Sync>;

/// Writes rows to one Kafka topic as JSON or raw values: a handle to the sink's writer
/// task, which encodes and sends them.
pub struct KafkaSink {
    pub table: String,
    /// `PRIMARY KEY (...) NOT ENFORCED`: deletes are the key with no value.
    keyed: bool,
    commands: tokio::sync::mpsc::Sender<SinkCommand>,
    writer: tokio::task::JoinHandle<()>,
    /// The first send error, shared with the writer task so a later write fails too.
    error: Arc<std::sync::Mutex<Option<String>>>,
}

impl KafkaSink {
    /// Open the table's one writer (a job on one core).
    pub async fn open(table: &TableDef, clients: &mut Clients) -> Result<Self> {
        Ok(Self::open_instances(table, clients, 1).await?.remove(0))
    }

    /// Open `instances` writers of the table, one for each instance that hands it rows;
    /// writer `i` is instance `i`'s.
    pub async fn open_instances(table: &TableDef, clients: &mut Clients, instances: usize) -> Result<Vec<Self>> {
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
        // A row with no key goes to every partition in turn by default, as Kafka's own
        // partitioner spreads keyless records; 'fixed' sends each writer's rows to one
        // partition (Flink's `fixed`), and 'round-robin' spreads rows one at a time.
        let spread = match table.options.get("sink.partitioner").map(String::as_str) {
            None => Spread::Sticky,
            Some("fixed") => Spread::Fixed,
            Some("round-robin") => Spread::RoundRobin,
            Some(other) => bail!("table {}: sink.partitioner '{other}' is not supported", table.name),
        };
        if table.upsert_key.is_some() && table.options.contains_key("sink.partitioner") {
            bail!(
                "table {}: a table with a PRIMARY KEY is partitioned by its key; remove 'sink.partitioner'",
                table.name
            );
        }
        // The production produce step: one send round produces all its records to Kafka.
        let produce: Produce = {
            let (client, topic) = (client.clone(), topic.clone());
            Arc::new(move |by_partition| tokio::spawn(produce_round(client.clone(), topic.clone(), by_partition)))
        };
        Ok((0..instances)
            .map(|instance| {
                start_sink(SinkWriter {
                    table: table.name.clone(),
                    format,
                    partitions,
                    spread,
                    // Writer `i` starts at partition `i % P`, so several writers do not all
                    // begin on the same one.
                    next_partition: (instance as i32) % partitions,
                    key: table.upsert_key.clone(),
                    queued: BTreeMap::new(),
                    queued_batches: 0,
                    in_flight: None,
                    error: None,
                    produce: produce.clone(),
                })
            })
            .collect())
    }

    /// Write a batch. Its writer task encodes it and sends it, along with whatever it
    /// queued while a send was in flight. [`Self::flush`] waits until everything handed
    /// over is acknowledged. `deleted` marks rows whose key is deleted: written as the key
    /// with no value, as Kafka marks a deleted key.
    pub async fn write(&self, batch: &RecordBatch, deleted: Option<&BooleanArray>) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if deleted.is_some_and(|d| d.true_count() > 0) && !self.keyed {
            bail!("table {}: deletes need a PRIMARY KEY", self.table);
        }
        self.check_error()?;
        let (ack, accepted) = tokio::sync::oneshot::channel();
        self.commands
            .send(SinkCommand::Write(batch.clone(), deleted.cloned(), ack))
            .await
            .map_err(|_| self.command_error())?;
        accepted.await.map_err(|_| self.command_error())?
    }

    /// Stop the writer: a send in flight is abandoned, and later writes and flushes fail.
    pub fn abort(&self) {
        self.writer.abort();
    }

    /// Wait until every batch handed over before this is acknowledged by Kafka.
    pub async fn flush(&self) -> Result<()> {
        self.check_error()?;
        let (ack, flushed) = tokio::sync::oneshot::channel();
        self.commands
            .send(SinkCommand::Flush(ack))
            .await
            .map_err(|_| self.command_error())?;
        flushed.await.map_err(|_| self.command_error())?
    }

    /// The writer's first send error, if a send has failed: every later write fails too.
    fn check_error(&self) -> Result<()> {
        match self.error.lock().unwrap().clone() {
            Some(error) => bail!("{error}"),
            None => Ok(()),
        }
    }

    /// Why the writer is gone: its first send error, or a stopped task.
    fn command_error(&self) -> anyhow::Error {
        match self.error.lock().unwrap().clone() {
            Some(error) => anyhow!("{error}"),
            None => anyhow!("the writer task for {} stopped", self.table),
        }
    }
}

impl Drop for KafkaSink {
    /// A send still running when the job stops (by an error, or stopped in-process) is
    /// abandoned: it was not acknowledged, so its input is read again on restart.
    fn drop(&mut self) {
        self.writer.abort();
    }
}

/// Start a sink's writer task and return the handle an instance writes through.
fn start_sink(writer: SinkWriter) -> KafkaSink {
    let (commands, receiver) = tokio::sync::mpsc::channel(SINK_CHANNEL);
    let error = Arc::new(std::sync::Mutex::new(None));
    KafkaSink {
        table: writer.table.clone(),
        keyed: writer.key.is_some(),
        commands,
        writer: tokio::spawn(sink_task(writer, receiver, error.clone())),
        error,
    }
}

/// Where a writer sends records that have no key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Spread {
    /// All to one partition, `partitions[i % P]` for writer `i`: `'fixed'`.
    Fixed,
    /// Each to the next partition: `'round-robin'`.
    RoundRobin,
    /// All the records of one send to one partition, the next send's to the next: the
    /// default, a simplification of Kafka's own rule (KIP-794), which switches partitions
    /// after about 16 KiB and weighs them by broker load, as Koral's writer cannot.
    Sticky,
}

/// The state a sink's writer task owns: encoding, partition choice and the send in flight.
struct SinkWriter {
    table: String,
    format: Format,
    partitions: i32,
    spread: Spread,
    /// Where the next record with no key goes.
    next_partition: i32,
    /// `PRIMARY KEY (...) NOT ENFORCED`: these columns are each record's key, as JSON,
    /// and choose its partition as Kafka's default partitioner does.
    key: Option<Vec<usize>>,
    /// Records encoded and waiting for the next send round, per partition, in order.
    queued: BTreeMap<i32, Vec<Record>>,
    /// Batches in `queued`: the writer stops receiving at [`SINK_CHANNEL`] while a send
    /// is in flight, so the channel and this queue together bound the backlog.
    queued_batches: usize,
    /// The send round in flight.
    in_flight: Option<tokio::task::JoinHandle<Result<()>>>,
    /// The first send error; every later write and flush fails with it.
    error: Option<anyhow::Error>,
    produce: Produce,
}

impl SinkWriter {
    /// Encode a batch, choose each record's partition, and keep it for the next send.
    fn enqueue(&mut self, batch: &RecordBatch, deleted: Option<&BooleanArray>) -> Result<()> {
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
                    if self.spread == Spread::RoundRobin {
                        self.next_partition = (self.next_partition + 1) % self.partitions;
                    }
                    p
                }
            };
            self.queued.entry(partition).or_default().push(Record {
                offset: 0,
                timestamp,
                key,
                value,
            });
        }
        self.queued_batches += 1;
        Ok(())
    }

    /// Start sending everything queued as one round.
    fn start_send(&mut self) {
        if self.queued.is_empty() {
            return;
        }
        let by_partition = std::mem::take(&mut self.queued);
        self.queued_batches = 0;
        if self.spread == Spread::Sticky {
            // All the keyless records of this send went to one partition: the next send's
            // go to the next.
            self.next_partition = (self.next_partition + 1) % self.partitions;
        }
        self.in_flight = Some((self.produce)(by_partition));
    }

    /// The send round finished: keep the first error, and drop what it never sent.
    fn finish_send(&mut self, result: Result<Result<()>, tokio::task::JoinError>) {
        self.in_flight = None;
        let error = match result {
            Ok(Ok(())) => return,
            Ok(Err(e)) => e,
            Err(e) => anyhow!("a send task failed: {e}"),
        };
        self.error.get_or_insert(error);
        // The queued records were handed over but not sent; the job stops and its input
        // is read again, as for any unacknowledged send.
        self.queued.clear();
        self.queued_batches = 0;
    }

    /// Take a batch: reply before encoding it, so the instance runs meanwhile, then
    /// encode it into the queue. An encoding error is recorded for the next write or
    /// flush, which fails with it, and the batch is not sent.
    fn accept(
        &mut self,
        batch: RecordBatch,
        deleted: Option<BooleanArray>,
        ack: tokio::sync::oneshot::Sender<Result<()>>,
    ) {
        let _ = ack.send(Ok(()));
        if let Err(e) = self.enqueue(&batch, deleted.as_ref()) {
            self.error.get_or_insert(e);
        }
    }
}

impl Drop for SinkWriter {
    /// A send still running is abandoned: it was not acknowledged, so its input is read
    /// again on restart.
    fn drop(&mut self) {
        if let Some(sending) = self.in_flight.take() {
            sending.abort();
        }
    }
}

/// One sink's writer task: encode and send each batch an instance hands over, keeping
/// one send round in flight and queuing later batches for the next round, so a slow
/// broker makes the sends larger instead of stalling the loop per batch.
async fn sink_task(
    mut writer: SinkWriter,
    mut commands: tokio::sync::mpsc::Receiver<SinkCommand>,
    error: Arc<std::sync::Mutex<Option<String>>>,
) {
    // Flushes waiting for the writer to drain; an instance awaits each, but a test that
    // timed out one may still be here when the next arrives.
    let mut waiters: Vec<tokio::sync::oneshot::Sender<Result<()>>> = Vec::new();
    loop {
        // A failed send is permanent: answer this flush and every later one with it.
        if let Some(failure) = writer.error.as_ref().map(|e| format!("{e:#}")) {
            *error.lock().unwrap() = Some(failure.clone());
            for ack in waiters.drain(..) {
                let _ = ack.send(Err(anyhow!("{failure}")));
            }
            match commands.recv().await {
                // A batch accepted only now is never sent: tell its writer of the failure.
                Some(SinkCommand::Write(_, _, ack)) => {
                    let _ = ack.send(Err(anyhow!("{failure}")));
                }
                Some(SinkCommand::Flush(ack)) => {
                    let _ = ack.send(Err(anyhow!("{failure}")));
                }
                None => return,
            }
            continue;
        }
        if writer.in_flight.is_none() && !writer.queued.is_empty() {
            writer.start_send();
        }
        // Nothing is queued or in flight: every batch handed over before now is
        // acknowledged, so a waiting flush can return.
        if writer.in_flight.is_none() && writer.queued.is_empty() {
            for ack in waiters.drain(..) {
                let _ = ack.send(Ok(()));
            }
            match commands.recv().await {
                Some(SinkCommand::Write(batch, deleted, ack)) => writer.accept(batch, deleted, ack),
                Some(SinkCommand::Flush(ack)) => waiters.push(ack),
                None => return,
            }
            continue;
        }
        let Some(sending) = writer.in_flight.as_mut() else {
            unreachable!("a started send round is in flight until it finishes")
        };
        tokio::select! {
            // Stop receiving while enough batches are queued for the next send round:
            // the channel then backs up and bounds the writer's memory.
            command = commands.recv(), if writer.queued_batches < SINK_CHANNEL => match command {
                Some(SinkCommand::Write(batch, deleted, ack)) => writer.accept(batch, deleted, ack),
                Some(SinkCommand::Flush(ack)) => waiters.push(ack),
                None => return,
            },
            result = sending => writer.finish_send(result),
        }
    }
}

/// Send one round's records, one request per [`PRODUCE_BATCH_BYTES`] of a partition's
/// records. Partitions are written concurrently; each partition's records stay in order.
async fn produce_round(client: Arc<Client>, topic: String, by_partition: BTreeMap<i32, Vec<Record>>) -> Result<()> {
    let writes: Vec<_> = by_partition
        .into_iter()
        .map(|(partition, records)| {
            let (client, topic) = (client.clone(), topic.clone());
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
    futures::future::try_join_all(writes).await?;
    Ok(())
}

/// One JSON object per row, each a view of one shared buffer.
///
/// The common column types are written straight from the arrays: text, booleans, integers
/// and timestamps without a time zone. Any other type is written by arrow-json's own
/// encoder, so the bytes are what its writer produces for every type (see the test that
/// compares them).
fn encode_json(batch: &RecordBatch) -> Result<Vec<Option<Bytes>>> {
    let options = arrow_json::writer::EncoderOptions::default().with_explicit_nulls(true);
    let schema = batch.schema();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, array) in schema.fields().iter().zip(batch.columns()) {
        let mut name = vec![b'"'];
        escape_json(field.name(), &mut name);
        name.extend_from_slice(b"\":");
        columns.push((name, JsonColumn::new(field, array, &options)?));
    }
    let rows = batch.num_rows();
    let mut buf = Vec::with_capacity(rows * 64);
    let mut ends = Vec::with_capacity(rows);
    for row in 0..rows {
        buf.push(b'{');
        for (i, (name, column)) in columns.iter_mut().enumerate() {
            if i > 0 {
                buf.push(b',');
            }
            buf.extend_from_slice(name);
            column.write(row, &mut buf);
        }
        buf.push(b'}');
        ends.push(buf.len());
    }
    let buf = Bytes::from(buf);
    let mut start = 0;
    Ok(ends
        .into_iter()
        .map(|end| {
            let row = buf.slice(start..end);
            start = end;
            Some(row)
        })
        .collect())
}

/// One column of a batch being written as JSON.
enum JsonColumn<'a> {
    Text(TextValues<'a>, Option<&'a NullBuffer>),
    Boolean(&'a BooleanArray),
    Integer(Integers<'a>, Option<&'a NullBuffer>),
    /// A timestamp without a time zone, as in arrow's text form ("2024-05-06T07:08:09.123").
    Timestamp(&'a [i64], TimeUnit, Option<&'a NullBuffer>),
    /// Any other type, written by arrow-json.
    Arrow(NullableEncoder<'a>),
}

enum Integers<'a> {
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
}

impl Integers<'_> {
    /// Whether row `row` is negative, and its absolute value.
    fn get(&self, row: usize) -> (bool, u64) {
        match self {
            Integers::I8(v) => (v[row] < 0, v[row].unsigned_abs() as u64),
            Integers::I16(v) => (v[row] < 0, v[row].unsigned_abs() as u64),
            Integers::I32(v) => (v[row] < 0, v[row].unsigned_abs() as u64),
            Integers::I64(v) => (v[row] < 0, v[row].unsigned_abs()),
            Integers::U8(v) => (false, v[row] as u64),
            Integers::U16(v) => (false, v[row] as u64),
            Integers::U32(v) => (false, v[row] as u64),
            Integers::U64(v) => (false, v[row]),
        }
    }
}

enum TextValues<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
}

impl<'a> JsonColumn<'a> {
    fn new(field: &'a FieldRef, array: &'a ArrayRef, options: &'a EncoderOptions) -> Result<Self> {
        let nulls = array.nulls();
        Ok(match array.data_type() {
            DataType::Utf8 => JsonColumn::Text(TextValues::Utf8(array.as_string()), nulls),
            DataType::LargeUtf8 => JsonColumn::Text(TextValues::LargeUtf8(array.as_string()), nulls),
            DataType::Utf8View => JsonColumn::Text(TextValues::Utf8View(array.as_string_view()), nulls),
            DataType::Boolean => JsonColumn::Boolean(array.as_boolean()),
            DataType::Int8 => JsonColumn::Integer(Integers::I8(array.as_primitive::<Int8Type>().values()), nulls),
            DataType::Int16 => JsonColumn::Integer(Integers::I16(array.as_primitive::<Int16Type>().values()), nulls),
            DataType::Int32 => JsonColumn::Integer(Integers::I32(array.as_primitive::<Int32Type>().values()), nulls),
            DataType::Int64 => JsonColumn::Integer(Integers::I64(array.as_primitive::<Int64Type>().values()), nulls),
            DataType::UInt8 => JsonColumn::Integer(Integers::U8(array.as_primitive::<UInt8Type>().values()), nulls),
            DataType::UInt16 => JsonColumn::Integer(Integers::U16(array.as_primitive::<UInt16Type>().values()), nulls),
            DataType::UInt32 => JsonColumn::Integer(Integers::U32(array.as_primitive::<UInt32Type>().values()), nulls),
            DataType::UInt64 => JsonColumn::Integer(Integers::U64(array.as_primitive::<UInt64Type>().values()), nulls),
            DataType::Timestamp(unit, None) if timestamps_in_text_range(array, *unit) => {
                let values = match unit {
                    TimeUnit::Second => array.as_primitive::<TimestampSecondType>().values(),
                    TimeUnit::Millisecond => array.as_primitive::<TimestampMillisecondType>().values(),
                    TimeUnit::Microsecond => array.as_primitive::<TimestampMicrosecondType>().values(),
                    TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().values(),
                };
                JsonColumn::Timestamp(values, *unit, nulls)
            }
            _ => JsonColumn::Arrow(arrow_json::writer::make_encoder(field, array.as_ref(), options)?),
        })
    }

    /// Write row `row`'s value, `null` included.
    fn write(&mut self, row: usize, out: &mut Vec<u8>) {
        let is_null = |nulls: &Option<&NullBuffer>| nulls.is_some_and(|n| n.is_null(row));
        match self {
            JsonColumn::Text(_, nulls) | JsonColumn::Integer(_, nulls) | JsonColumn::Timestamp(_, _, nulls)
                if is_null(nulls) =>
            {
                out.extend_from_slice(b"null")
            }
            JsonColumn::Boolean(a) if a.is_null(row) => out.extend_from_slice(b"null"),
            JsonColumn::Arrow(e) if e.is_null(row) => out.extend_from_slice(b"null"),
            JsonColumn::Text(values, _) => {
                out.push(b'"');
                escape_json(
                    match values {
                        TextValues::Utf8(a) => a.value(row),
                        TextValues::LargeUtf8(a) => a.value(row),
                        TextValues::Utf8View(a) => a.value(row),
                    },
                    out,
                );
                out.push(b'"');
            }
            JsonColumn::Boolean(a) => out.extend_from_slice(if a.value(row) { b"true" } else { b"false" }),
            JsonColumn::Integer(values, _) => {
                let (negative, magnitude) = values.get(row);
                if negative {
                    out.push(b'-');
                }
                write_decimal(magnitude, out);
            }
            JsonColumn::Timestamp(values, unit, _) => {
                out.push(b'"');
                write_timestamp(values[row], *unit, out);
                out.push(b'"');
            }
            JsonColumn::Arrow(e) => e.encode(row, out),
        }
    }
}

/// A JSON string's content, escaped as serde_json (and so arrow-json) does: quote,
/// backslash and control characters; everything else, non-ASCII included, as it is.
fn escape_json(text: &str, out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let bytes = text.as_bytes();
    let mut plain = 0;
    for (i, &b) in bytes.iter().enumerate() {
        if b >= 0x20 && b != b'"' && b != b'\\' {
            continue;
        }
        out.extend_from_slice(&bytes[plain..i]);
        plain = i + 1;
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x09 => out.extend_from_slice(b"\\t"),
            0x0a => out.extend_from_slice(b"\\n"),
            0x0c => out.extend_from_slice(b"\\f"),
            0x0d => out.extend_from_slice(b"\\r"),
            _ => out.extend_from_slice(&[b'\\', b'u', b'0', b'0', HEX[(b >> 4) as usize], HEX[(b & 15) as usize]]),
        }
    }
    out.extend_from_slice(&bytes[plain..]);
}

fn write_decimal(mut value: u64, out: &mut Vec<u8>) {
    let mut digits = [0u8; 20];
    let mut at = digits.len();
    loop {
        at -= 1;
        digits[at] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[at..]);
}

/// `value` as `width` decimal digits.
fn write_padded(value: u64, width: usize, out: &mut Vec<u8>) {
    let start = out.len();
    out.resize(start + width, b'0');
    let mut value = value;
    for digit in out[start..].iter_mut().rev() {
        *digit = b'0' + (value % 10) as u8;
        value /= 10;
    }
}

/// Timestamps from year 0000 to 9999 have one text form, which [`write_timestamp`]
/// writes. A column with a value outside them is written by arrow-json, whose text for
/// those (and for what its calendar cannot hold) differs.
fn timestamps_in_text_range(array: &ArrayRef, unit: TimeUnit) -> bool {
    const FIRST: i128 = -62_167_219_200; // 0000-01-01T00:00:00
    const END: i128 = 253_402_300_800; // 10000-01-01T00:00:00
    let per_second: i128 = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };
    let (min, max) = match unit {
        TimeUnit::Second => (
            min(array.as_primitive::<TimestampSecondType>()),
            max(array.as_primitive::<TimestampSecondType>()),
        ),
        TimeUnit::Millisecond => (
            min(array.as_primitive::<TimestampMillisecondType>()),
            max(array.as_primitive::<TimestampMillisecondType>()),
        ),
        TimeUnit::Microsecond => (
            min(array.as_primitive::<TimestampMicrosecondType>()),
            max(array.as_primitive::<TimestampMicrosecondType>()),
        ),
        TimeUnit::Nanosecond => (
            min(array.as_primitive::<TimestampNanosecondType>()),
            max(array.as_primitive::<TimestampNanosecondType>()),
        ),
    };
    match (min, max) {
        (Some(min), Some(max)) => min as i128 >= FIRST * per_second && (max as i128) < END * per_second,
        _ => true,
    }
}

/// A timestamp as chrono's `Debug` writes it, which is arrow's text form: date, `T`,
/// time, and a fraction only when there is one, in 3, 6 or 9 digits.
fn write_timestamp(value: i64, unit: TimeUnit, out: &mut Vec<u8>) {
    let per_second: i64 = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };
    let seconds = value.div_euclid(per_second);
    let nanos = (value.rem_euclid(per_second) * (1_000_000_000 / per_second)) as u64;
    let (days, of_day) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    // Days since 1970-01-01 to the proleptic Gregorian calendar (Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era = (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    write_padded(year as u64, 4, out);
    out.push(b'-');
    write_padded(month as u64, 2, out);
    out.push(b'-');
    write_padded(day as u64, 2, out);
    out.push(b'T');
    write_padded(of_day as u64 / 3_600, 2, out);
    out.push(b':');
    write_padded(of_day as u64 / 60 % 60, 2, out);
    out.push(b':');
    write_padded(of_day as u64 % 60, 2, out);
    if nanos == 0 {
        return;
    }
    out.push(b'.');
    if nanos.is_multiple_of(1_000_000) {
        write_padded(nanos / 1_000_000, 3, out);
    } else if nanos.is_multiple_of(1_000) {
        write_padded(nanos / 1_000, 6, out);
    } else {
        write_padded(nanos, 9, out);
    }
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
    use super::*;

    fn source_of(partitions: &[i32], closed: &[i32]) -> KafkaSource {
        let (sender, inbox) = crossbeam_channel::unbounded();
        drop(sender);
        KafkaSource {
            table: "events".to_string(),
            instance: 0,
            offsets: partitions.iter().map(|p| (*p, 0)).collect(),
            watermarks: BTreeMap::new(),
            event_time: false,
            end: None,
            inbox,
            permits: BTreeMap::new(),
            tasks: Vec::new(),
            closed: closed.iter().copied().collect(),
        }
    }

    /// A disconnected inbox is the end of the input only when every reader said it had ended.
    #[test]
    fn readers_that_stopped_without_ending_their_partitions_are_an_error() {
        assert!(source_of(&[0, 2], &[0, 2]).readers_ended_cleanly().is_ok());
        assert!(
            source_of(&[], &[]).readers_ended_cleanly().is_ok(),
            "an idle instance owns none"
        );
        let error = source_of(&[0, 2], &[0]).readers_ended_cleanly().unwrap_err();
        assert!(error.to_string().contains("stopped before their end"), "{error}");
    }
    use datafusion::arrow::array::{
        BinaryViewArray, Date32Array, Decimal128Array, DictionaryArray, Float32Array, Float64Array, Int8Array,
        Int16Array, Int32Builder, Int64Builder, LargeBinaryArray, ListBuilder, MapBuilder, StringBuilder, StructArray,
        TimestampMicrosecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array,
        UInt32Array, UInt64Array,
    };
    use datafusion::arrow::datatypes::{Field, Int32Type};

    /// What the rows were before they were written directly: arrow-json's own writer.
    fn reference(batch: &RecordBatch) -> Vec<Option<Bytes>> {
        let mut buf = Vec::new();
        {
            let mut writer = arrow_json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow_json::writer::LineDelimited>(&mut buf);
            writer.write(batch).unwrap();
            writer.finish().unwrap();
        }
        let mut rows: Vec<Option<Bytes>> = buf
            .split(|&b| b == b'\n')
            .map(|r| Some(Bytes::copy_from_slice(r)))
            .collect();
        rows.pop();
        rows
    }

    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 11
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }

        fn some(&mut self) -> bool {
            self.below(5) != 0
        }

        /// A number across every size, so extremes and small values both turn up.
        fn wide(&mut self) -> i64 {
            let bits = self.below(64) as u32;
            let v = (self.next() << 13 ^ self.next()) as i64;
            match self.below(8) {
                0 => i64::MIN,
                1 => i64::MAX,
                2 => 0,
                _ => v >> (63 - bits.min(63)),
            }
        }

        fn text(&mut self) -> String {
            const PIECES: &[&str] = &[
                "a",
                "Z",
                "0",
                " ",
                "\"",
                "\\",
                "/",
                "\n",
                "\r",
                "\t",
                "\u{8}",
                "\u{c}",
                "\u{0}",
                "\u{1f}",
                "\u{7f}",
                "\u{80}",
                "\u{e9}",
                "\u{4e2d}",
                "\u{1f600}",
                "\u{2028}",
                "\u{ffff}",
                "{",
                "}",
                ":",
                ",",
            ];
            (0..self.below(12))
                .map(|_| PIECES[self.below(PIECES.len() as u64) as usize])
                .collect()
        }

        fn float(&mut self) -> f64 {
            match self.below(10) {
                0 => f64::NAN,
                1 => f64::INFINITY,
                2 => f64::NEG_INFINITY,
                3 => -0.0,
                4 => f64::MAX,
                5 => f64::MIN_POSITIVE,
                6 => self.wide() as f64,
                7 => self.wide() as f64 / 1e9,
                _ => f64::from_bits(self.next() << 13 ^ self.next()),
            }
        }

        /// A timestamp in `unit`, within years 0000 to 9999 unless `any` is set.
        fn timestamp(&mut self, unit: TimeUnit, any: bool) -> i64 {
            let per_second: i64 = match unit {
                TimeUnit::Second => 1,
                TimeUnit::Millisecond => 1_000,
                TimeUnit::Microsecond => 1_000_000,
                TimeUnit::Nanosecond => 1_000_000_000,
            };
            if any {
                return self.wide();
            }
            let seconds = match self.below(6) {
                0 => -62_167_219_200,
                1 => 253_402_300_799,
                2 => 0,
                // Around the leap days and year ends.
                3 => 951_782_400 + self.below(3) as i64 * 86_400 - 86_400,
                _ => -62_167_219_200 + (self.next() % 315_569_520_000) as i64,
            };
            let fraction = match self.below(4) {
                0 => 0,
                1 => self.below(1_000) as i64 * (per_second / 1_000).max(1),
                2 => self.below(1_000_000) as i64 * (per_second / 1_000_000).max(1),
                _ => self.below(per_second as u64) as i64,
            };
            let value = seconds as i128 * per_second as i128 + (fraction % per_second) as i128;
            value.clamp(i64::MIN as i128, i64::MAX as i128) as i64
        }
    }

    fn column<T>(random: &mut Random, rows: usize, mut make: impl FnMut(&mut Random) -> T) -> Vec<Option<T>> {
        (0..rows).map(|_| random.some().then(|| make(random))).collect()
    }

    /// A random batch with a column of every type the sink may hold. `any_time` lets
    /// timestamps be anywhere in the 64-bit range, past what text can hold.
    fn random_batch(random: &mut Random, rows: usize, any_time: bool) -> RecordBatch {
        let mut columns: Vec<(String, ArrayRef)> = Vec::new();
        let mut add = |name: String, array: ArrayRef| columns.push((name, array));
        let strings = column(random, rows, |r| r.text());
        add(
            "text \"quoted\" \u{e9}\n".into(),
            Arc::new(StringArray::from(strings.clone())),
        );
        add("large".into(), Arc::new(LargeStringArray::from(strings.clone())));
        add("view".into(), Arc::new(StringViewArray::from(strings)));
        add(
            "flag".into(),
            Arc::new(BooleanArray::from(column(random, rows, |r| r.below(2) == 0))),
        );
        add(
            "i8".into(),
            Arc::new(Int8Array::from(column(random, rows, |r| r.wide() as i8))),
        );
        add(
            "i16".into(),
            Arc::new(Int16Array::from(column(random, rows, |r| r.wide() as i16))),
        );
        add(
            "i32".into(),
            Arc::new(Int32Array::from(column(random, rows, |r| r.wide() as i32))),
        );
        add(
            "i64".into(),
            Arc::new(Int64Array::from(column(random, rows, |r| r.wide()))),
        );
        add(
            "u8".into(),
            Arc::new(UInt8Array::from(column(random, rows, |r| r.wide() as u8))),
        );
        add(
            "u16".into(),
            Arc::new(UInt16Array::from(column(random, rows, |r| r.wide() as u16))),
        );
        add(
            "u32".into(),
            Arc::new(UInt32Array::from(column(random, rows, |r| r.wide() as u32))),
        );
        add(
            "u64".into(),
            Arc::new(UInt64Array::from(column(random, rows, |r| r.wide() as u64))),
        );
        add(
            "f32".into(),
            Arc::new(Float32Array::from(column(random, rows, |r| r.float() as f32))),
        );
        add(
            "f64".into(),
            Arc::new(Float64Array::from(column(random, rows, |r| r.float()))),
        );
        add(
            "ts_s".into(),
            Arc::new(TimestampSecondArray::from(column(random, rows, |r| {
                r.timestamp(TimeUnit::Second, any_time)
            }))),
        );
        add(
            "ts_ms".into(),
            Arc::new(TimestampMillisecondArray::from(column(random, rows, |r| {
                r.timestamp(TimeUnit::Millisecond, any_time)
            }))),
        );
        add(
            "ts_us".into(),
            Arc::new(TimestampMicrosecondArray::from(column(random, rows, |r| {
                r.timestamp(TimeUnit::Microsecond, any_time)
            }))),
        );
        add(
            "ts_ns".into(),
            Arc::new(TimestampNanosecondArray::from(column(random, rows, |r| {
                r.timestamp(TimeUnit::Nanosecond, any_time)
            }))),
        );
        add(
            "ts_tz".into(),
            Arc::new(
                TimestampMillisecondArray::from(column(random, rows, |r| r.timestamp(TimeUnit::Millisecond, false)))
                    .with_timezone("Asia/Kolkata"),
            ),
        );
        add(
            "date".into(),
            Arc::new(Date32Array::from(column(random, rows, |r| {
                (r.wide() % 3_000_000) as i32
            }))),
        );
        add(
            "decimal".into(),
            Arc::new(
                Decimal128Array::from(column(random, rows, |r| r.wide() as i128 * 1_000_003))
                    .with_precision_and_scale(38, 4)
                    .unwrap(),
            ),
        );
        add(
            "bytes".into(),
            Arc::new(LargeBinaryArray::from_iter(column(random, rows, |r| {
                r.text().into_bytes()
            }))),
        );
        add(
            "bytes_view".into(),
            Arc::new(BinaryViewArray::from_iter(column(random, rows, |r| {
                r.text().into_bytes()
            }))),
        );
        let mut lists = ListBuilder::new(Int64Builder::new());
        for _ in 0..rows {
            if random.some() {
                for _ in 0..random.below(4) {
                    let v = random.wide();
                    lists.values().append_option(random.some().then_some(v));
                }
                lists.append(true);
            } else {
                lists.append(false);
            }
        }
        add("list".into(), Arc::new(lists.finish()));
        let mut nested = ListBuilder::new(ListBuilder::new(StringBuilder::new()));
        for _ in 0..rows {
            if random.some() {
                for _ in 0..random.below(3) {
                    if random.some() {
                        for _ in 0..random.below(3) {
                            let t = random.text();
                            nested.values().values().append_option(random.some().then_some(t));
                        }
                        nested.values().append(true);
                    } else {
                        nested.values().append(false);
                    }
                }
                nested.append(true);
            } else {
                nested.append(false);
            }
        }
        add("nested".into(), Arc::new(nested.finish()));
        let mut maps = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        for _ in 0..rows {
            if random.some() {
                for i in 0..random.below(3) {
                    maps.keys().append_value(format!("{i}{}", random.text()));
                    let v = random.wide() as i32;
                    maps.values().append_option(random.some().then_some(v));
                }
                maps.append(true).unwrap();
            } else {
                maps.append(false).unwrap();
            }
        }
        add("map".into(), Arc::new(maps.finish()));
        let inner = Int64Array::from(column(random, rows, |r| r.wide()));
        let words = StringArray::from(column(random, rows, |r| r.text()));
        add(
            "record".into(),
            Arc::new(StructArray::from(vec![
                (
                    Arc::new(Field::new("n", DataType::Int64, true)),
                    Arc::new(inner) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("w\"", DataType::Utf8, true)),
                    Arc::new(words) as ArrayRef,
                ),
            ])),
        );
        let keys = Int32Array::from_iter_values((0..rows).map(|_| random.below(3) as i32));
        let values = StringArray::from(vec!["x", "y\n", "\u{e9}"]);
        add(
            "dictionary".into(),
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).unwrap()),
        );
        RecordBatch::try_from_iter(columns).unwrap()
    }

    fn assert_same(batch: &RecordBatch) {
        let expected = reference(batch);
        let written = encode_json(batch).unwrap();
        assert_eq!(written.len(), expected.len());
        for (i, (written, expected)) in written.iter().zip(&expected).enumerate() {
            assert_eq!(
                String::from_utf8_lossy(written.as_ref().unwrap()),
                String::from_utf8_lossy(expected.as_ref().unwrap()),
                "row {i}"
            );
            assert_eq!(written, expected, "row {i}");
        }
    }

    #[test]
    fn json_rows_match_arrow_json_for_every_type() {
        let mut random = Random(11);
        for round in 0..300 {
            let rows = 1 + random.below(40) as usize;
            assert_same(&random_batch(&mut random, rows, false));
            // Timestamps anywhere in the 64-bit range, where text cannot hold them.
            if round % 3 == 0 {
                assert_same(&random_batch(&mut random, rows, true));
            }
        }
    }

    #[test]
    fn json_rows_match_arrow_json_for_edge_cases() {
        // No rows, one column of nothing but nulls, and a batch with no columns.
        let batch = random_batch(&mut Random(3), 5, false);
        assert_same(&batch.slice(0, 0));
        assert_same(&batch.slice(1, 3));
        let nulls = RecordBatch::try_from_iter([
            ("t", new_null_array(&DataType::Utf8, 4)),
            ("i", new_null_array(&DataType::Int64, 4)),
            (
                "s",
                new_null_array(&DataType::Timestamp(TimeUnit::Millisecond, None), 4),
            ),
            ("n", new_null_array(&DataType::Null, 4)),
        ])
        .unwrap();
        assert_same(&nulls);
        // Timestamps at the ends of the text range, and one past each end.
        for unit_values in [
            vec![
                -62_167_219_200_000i64,
                253_402_300_799_999,
                253_402_300_800_000,
                -62_167_219_200_001,
                0,
                -1,
            ],
            vec![
                951_782_399_999,
                951_782_400_000,
                951_868_799_999,
                4_107_542_400_000,
                -2_203_891_200_000,
            ],
        ] {
            let batch = RecordBatch::try_from_iter([(
                "ts",
                Arc::new(TimestampMillisecondArray::from(unit_values)) as ArrayRef,
            )])
            .unwrap();
            assert_same(&batch);
        }
    }

    #[test]
    fn json_keys_match_arrow_json() {
        let mut random = Random(5);
        let batch = random_batch(&mut random, 30, false);
        let key = batch.project(&[0, 7, 15]).unwrap();
        assert_same(&key);
    }

    /// A fetch decoded in chunks must give the batch decoding it whole gives, whatever
    /// the chunk size: many chunks, and a fetch smaller than one chunk.
    #[tokio::test]
    async fn a_fetch_decoded_in_chunks_matches_decoding_it_whole() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]));
        let json: Vec<Record> = (0..25)
            .map(|i| Record {
                offset: i,
                timestamp: 0,
                key: None,
                value: Some(Bytes::from(
                    serde_json::json!({"a": format!("value {i}"), "n": if i % 3 == 0 { serde_json::Value::Null } else { i.into() }})
                        .to_string(),
                )),
            })
            .collect();
        let raw_schema = Arc::new(Schema::new(vec![Field::new("raw", DataType::Utf8, true)]));
        let raw: Vec<Record> = ["", "short", "a longer record", "é", "x"]
            .iter()
            .enumerate()
            .map(|(i, v)| Record {
                offset: i as i64,
                timestamp: 0,
                key: None,
                value: Some(Bytes::from(v.to_string())),
            })
            .collect();
        let decoding = Arc::new(tokio::sync::Semaphore::new(4));
        // One record per chunk, chunks of a few records, and a fetch smaller than one
        // chunk (the last size is larger than the whole fetch).
        for chunk_bytes in [1, 17, usize::MAX] {
            let whole = decode_values(&schema, Format::Json, &json).unwrap();
            let chunked = decode_in_chunks(schema.clone(), Format::Json, &json, chunk_bytes, &decoding)
                .await
                .unwrap();
            assert_eq!(chunked, whole, "JSON in chunks of {chunk_bytes} bytes");
            let whole = decode_values(&raw_schema, Format::Raw, &raw).unwrap();
            let chunked = decode_in_chunks(raw_schema.clone(), Format::Raw, &raw, chunk_bytes, &decoding)
                .await
                .unwrap();
            assert_eq!(chunked, whole, "raw in chunks of {chunk_bytes} bytes");
        }
    }

    /// A batch for the writer tests: one string column.
    fn test_batch(rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
        let values: Vec<Option<&str>> = (0..rows).map(|_| Some("x")).collect();
        RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(values))]).unwrap()
    }

    /// A writer over `partitions` partitions that records the partitions each send round
    /// produced to.
    fn spreading_writer(
        spread: Spread,
        partitions: i32,
        instance: i32,
    ) -> (SinkWriter, Arc<std::sync::Mutex<Vec<Vec<i32>>>>) {
        let rounds: Arc<std::sync::Mutex<Vec<Vec<i32>>>> = Arc::default();
        let seen = rounds.clone();
        let produce: Produce = Arc::new(move |by_partition| {
            seen.lock().unwrap().push(by_partition.keys().copied().collect());
            tokio::spawn(async { Ok(()) })
        });
        let writer = SinkWriter {
            table: "test".to_string(),
            format: Format::Json,
            partitions,
            spread,
            next_partition: instance % partitions,
            key: None,
            queued: BTreeMap::new(),
            queued_batches: 0,
            in_flight: None,
            error: None,
            produce,
        };
        (writer, rounds)
    }

    /// Hand a writer `batches` batches of 3 rows each, sending after each.
    async fn spread_rounds(mut writer: SinkWriter, batches: usize) -> Vec<Vec<i32>> {
        let mut by_round = Vec::new();
        for _ in 0..batches {
            writer.enqueue(&test_batch(3), None).unwrap();
            by_round.push(writer.queued.keys().copied().collect());
            writer.start_send();
            if let Some(sending) = writer.in_flight.take() {
                sending.await.unwrap().unwrap();
            }
        }
        by_round
    }

    /// The default sends all the keyless rows of one send round to one partition, the next
    /// round's to the next, and writer `i` starts at partition `i % P`.
    #[tokio::test]
    async fn keyless_rows_go_to_one_partition_per_send_and_the_next_partition_after_it() {
        let (writer, rounds) = spreading_writer(Spread::Sticky, 4, 2);
        let by_round = spread_rounds(writer, 6).await;
        assert_eq!(by_round, vec![vec![2], vec![3], vec![0], vec![1], vec![2], vec![3]]);
        assert_eq!(rounds.lock().unwrap().len(), 6);
    }

    /// `'fixed'` is `partitions[i % P]` for writer `i`, whatever the sends.
    #[tokio::test]
    async fn fixed_keeps_a_writer_on_its_own_partition() {
        for (instance, partition) in [(0, 0), (1, 1), (5, 1), (4, 0)] {
            let (writer, _) = spreading_writer(Spread::Fixed, 4, instance);
            let by_round = spread_rounds(writer, 3).await;
            assert_eq!(by_round, vec![vec![partition]; 3], "writer {instance}");
        }
    }

    /// `'round-robin'` moves to the next partition after every row, so one batch of 3 rows
    /// over 4 partitions reaches three of them.
    #[tokio::test]
    async fn round_robin_moves_on_after_every_row() {
        let (writer, _) = spreading_writer(Spread::RoundRobin, 4, 0);
        let by_round = spread_rounds(writer, 2).await;
        assert_eq!(by_round, vec![vec![0, 1, 2], vec![0, 1, 3]]);
    }

    /// A sink writer with a test's produce step, so the test controls when a send
    /// completes; the writer task, its queue and its flush handling are the real ones.
    fn test_sink(produce: Produce) -> KafkaSink {
        test_sink_with_key(produce, None)
    }

    fn test_sink_with_key(produce: Produce, key: Option<Vec<usize>>) -> KafkaSink {
        start_sink(SinkWriter {
            table: "test".to_string(),
            format: Format::Json,
            partitions: 1,
            spread: Spread::Fixed,
            next_partition: 0,
            key,
            queued: BTreeMap::new(),
            queued_batches: 0,
            in_flight: None,
            error: None,
            produce,
        })
    }

    /// `flush` returns only once every batch handed over before it is acknowledged, even
    /// when the send is slow.
    #[tokio::test]
    async fn a_flush_waits_for_every_batch_handed_over_before_it() {
        let (started, mut sends) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Notify::new());
        let produce: Produce = {
            let (started, release) = (started.clone(), release.clone());
            Arc::new(move |by_partition| {
                let (started, release) = (started.clone(), release.clone());
                let rows: usize = by_partition.values().map(Vec::len).sum();
                tokio::spawn(async move {
                    let _ = started.send(rows);
                    release.notified().await;
                    Ok(())
                })
            })
        };
        let sink = test_sink(produce);
        sink.write(&test_batch(2), None).await.unwrap();
        assert_eq!(sends.recv().await, Some(2), "the writer starts its first send");
        // While the first send is unacknowledged, hand it another batch: that one is
        // queued and travels in the next send, not dropped.
        sink.write(&test_batch(3), None).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), sink.flush())
                .await
                .is_err(),
            "flush returned while a batch handed over before it was unacknowledged"
        );
        release.notify_one();
        assert_eq!(sends.recv().await, Some(3), "the queued batch goes in the next send");
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(10), sink.flush())
            .await
            .expect("flush returns once its sends are acknowledged")
            .unwrap();
    }

    /// A failed send fails that flush and every later write.
    #[tokio::test]
    async fn a_failed_send_fails_its_flush_and_every_later_write() {
        let produce: Produce = Arc::new(|_| tokio::spawn(async { anyhow::bail!("produce failed") }));
        let sink = test_sink(produce);
        sink.write(&test_batch(2), None).await.unwrap();
        let err = sink.flush().await.unwrap_err();
        assert!(format!("{err:#}").contains("produce failed"), "{err:#}");
        let err = sink.write(&test_batch(2), None).await.unwrap_err();
        assert!(format!("{err:#}").contains("produce failed"), "{err:#}");
    }

    /// The writer stops receiving at its queue bound, and a write still waiting to be
    /// taken is answered with the failure of the send round that held it.
    #[tokio::test]
    async fn a_queued_write_is_bounded_and_told_when_its_send_fails() {
        let (started, mut sends) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Notify::new());
        let produce: Produce = {
            let (started, release) = (started.clone(), release.clone());
            Arc::new(move |by_partition| {
                let (started, release) = (started.clone(), release.clone());
                let rows: usize = by_partition.values().map(Vec::len).sum();
                tokio::spawn(async move {
                    let _ = started.send(rows);
                    release.notified().await;
                    anyhow::bail!("produce failed")
                })
            })
        };
        let sink = test_sink(produce);
        sink.write(&test_batch(2), None).await.unwrap();
        assert_eq!(sends.recv().await, Some(2), "the writer starts its send");
        // Four more batches fill the writer's queue; the next one waits for the writer
        // to take commands again, because it stops receiving at the queue bound.
        for _ in 0..4 {
            sink.write(&test_batch(1), None).await.unwrap();
        }
        let queued_batch = test_batch(1);
        let queued = sink.write(&queued_batch, None);
        tokio::pin!(queued);
        tokio::select! {
            result = &mut queued => panic!("a write completed while the writer was at its queue bound: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
        // The held send fails: the queued write is told so, as are the flush and the
        // writes after it.
        release.notify_one();
        let err = queued.await.unwrap_err();
        assert!(format!("{err:#}").contains("produce failed"), "{err:#}");
        let err = sink.flush().await.unwrap_err();
        assert!(format!("{err:#}").contains("produce failed"), "{err:#}");
        let err = sink.write(&test_batch(1), None).await.unwrap_err();
        assert!(format!("{err:#}").contains("produce failed"), "{err:#}");
    }

    /// A batch the writer takes but cannot encode fails at the next flush, and every
    /// later write fails too: the acknowledgement only means the writer took the batch.
    #[tokio::test]
    async fn an_encoding_failure_fails_the_flush_and_every_later_write() {
        let produce: Produce = Arc::new(|_| tokio::spawn(async { Ok(()) }));
        // A key column this batch does not have: the writer cannot encode its keys.
        let sink = test_sink_with_key(produce, Some(vec![7]));
        sink.write(&test_batch(2), None).await.unwrap();
        assert!(
            sink.flush().await.is_err(),
            "the encoding failure surfaces at the flush"
        );
        assert!(
            sink.write(&test_batch(2), None).await.is_err(),
            "and at every later write"
        );
    }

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
