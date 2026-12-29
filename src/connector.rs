//! Kafka sources and sinks with the JSON and raw formats, configured with Flink's option names.

use crate::kafka::{
    Client, Compression, DecodedBatch, FetchLimits, FetchRecords, Producer, ProducerConfig, RawFetch, Record,
    StartOffset, Unpacked,
};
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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// The default `--read-buffer-size`: the unpacked bytes each source partition's reader
/// holds; it stops unpacking at this many, so it can go over by one record batch.
pub const DEFAULT_READ_BUFFER_SIZE: usize = 8 * 1024 * 1024;
/// `properties.max.partition.fetch.bytes` when not set: compressed bytes the broker may
/// return for one partition.
const DEFAULT_MAX_PARTITION_FETCH_BYTES: i32 = 1_048_576;
/// `properties.fetch.max.bytes` when not set: compressed bytes the broker may return for
/// one fetch request.
const DEFAULT_FETCH_MAX_BYTES: i32 = 52_428_800;
/// How long a reader lets one fetch wait for data before fetching again.
const READER_FETCH_WAIT: Duration = Duration::from_millis(500);
/// The most rows of a fetch its instance takes at once, and the most a keyed instance is
/// sent in one message: its caches are bounded between messages, so this bounds what one
/// adds to them, however many rows `UNNEST` makes of one.
pub(crate) const SLICE_ROWS: usize = 10_000;

/// Options every Kafka table accepts. Others are refused, not ignored.
const KAFKA_OPTIONS: &[&str] = &[
    "connector",
    "topic",
    "properties.bootstrap.servers",
    "format",
    "scan.startup.mode",
    "scan.bounded.mode",
    "sink.partitioner",
    "properties.batch.size",
    "properties.linger.ms",
    "properties.max.request.size",
    "properties.buffer.memory",
    "properties.delivery.timeout.ms",
    "properties.request.timeout.ms",
    "properties.compression.type",
    "properties.max.partition.fetch.bytes",
    "properties.fetch.max.bytes",
];

/// The compression codecs a sink can write, as Kafka names them.
pub(crate) const COMPRESSION_TYPES: &[&str] = &["none", "lz4", "snappy", "gzip", "zstd"];

/// The options that set up a sink's producer, under Kafka's names.
const PRODUCER_OPTIONS: &[&str] = &[
    "properties.batch.size",
    "properties.linger.ms",
    "properties.max.request.size",
    "properties.buffer.memory",
    "properties.delivery.timeout.ms",
    "properties.request.timeout.ms",
    "properties.compression.type",
];

/// Refuse producer settings on a table that is only read.
pub(crate) fn refuse_producer_options(table: &TableDef) -> Result<()> {
    match PRODUCER_OPTIONS.iter().find(|key| table.options.contains_key(**key)) {
        Some(key) => bail!(
            "table {}: '{key}' applies to a table that is written to, but this one is only read",
            table.name
        ),
        None => Ok(()),
    }
}

/// A sink table's producer settings.
fn producer_config(table: &TableDef) -> Result<ProducerConfig> {
    let number = |key: &str, default: usize| -> Result<usize> {
        let Some(value) = table.options.get(key) else {
            return Ok(default);
        };
        value.parse::<usize>().map_err(|_| {
            anyhow!(
                "table {}: '{key}' must be a whole number of 0 or more, not '{value}'",
                table.name
            )
        })
    };
    let default = ProducerConfig::default();
    let millis = |key: &str, default: Duration| -> Result<Duration> {
        Ok(Duration::from_millis(number(key, default.as_millis() as usize)? as u64))
    };
    let linger = millis("properties.linger.ms", default.linger)?;
    let request_timeout = millis("properties.request.timeout.ms", default.request_timeout)?;
    // As Kafka does: a delivery time that was not set is made long enough for the other
    // two, and only one that was set is refused for being too short.
    let delivery = "properties.delivery.timeout.ms";
    let delivery_timeout = if table.options.contains_key(delivery) {
        millis(delivery, default.delivery_timeout)?
    } else {
        let least = linger.saturating_add(request_timeout);
        if least > default.delivery_timeout {
            tracing::warn!(
                table = table.name,
                "'{delivery}' was not set and is raised to {} ms, 'properties.linger.ms' plus \
                 'properties.request.timeout.ms'",
                least.as_millis()
            );
        }
        default.delivery_timeout.max(least)
    };
    let compression = match table.options.get("properties.compression.type").map(String::as_str) {
        None => default.compression,
        Some("none") => Compression::None,
        Some("lz4") => Compression::Lz4,
        Some("snappy") => Compression::Snappy,
        Some("gzip") => Compression::Gzip,
        Some("zstd") => Compression::Zstd,
        Some(other) => bail!(
            "table {}: 'properties.compression.type' '{other}' is not supported; supported values are {}",
            table.name,
            COMPRESSION_TYPES.join(", ")
        ),
    };
    let config = ProducerConfig {
        batch_size: number("properties.batch.size", default.batch_size)?,
        linger,
        max_request_size: number("properties.max.request.size", default.max_request_size)?,
        buffer_memory: number("properties.buffer.memory", default.buffer_memory)?,
        delivery_timeout,
        request_timeout,
        compression,
    };
    if config.delivery_timeout < config.linger.saturating_add(config.request_timeout) {
        bail!(
            "table {}: 'properties.delivery.timeout.ms' ({}) is less than 'properties.linger.ms' ({}) plus \
             'properties.request.timeout.ms' ({})",
            table.name,
            config.delivery_timeout.as_millis(),
            config.linger.as_millis(),
            config.request_timeout.as_millis()
        );
    }
    if config.batch_size > config.buffer_memory {
        bail!(
            "table {}: 'properties.batch.size' ({}) is larger than 'properties.buffer.memory' ({})",
            table.name,
            config.batch_size,
            config.buffer_memory
        );
    }
    Ok(config)
}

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

/// The fetch limits a source table sets, under Kafka's names: `properties.fetch.max.bytes`
/// and `properties.max.partition.fetch.bytes`, the most compressed bytes the broker may
/// return for one fetch and for one partition. As in Kafka, a first batch larger than either
/// is still returned.
fn fetch_config(table: &TableDef) -> Result<FetchLimits> {
    let limit = |key: &str, default: i32| -> Result<i32> {
        let Some(value) = table.options.get(key) else {
            return Ok(default);
        };
        let bytes = value.parse::<i64>().map_err(|_| {
            anyhow!(
                "table {}: '{key}' must be a whole number of compressed bytes of 1 or more, not '{value}'",
                table.name
            )
        })?;
        if !(1..=i64::from(i32::MAX)).contains(&bytes) {
            bail!(
                "table {}: '{key}' must be from 1 to {} compressed bytes, not {bytes}",
                table.name,
                i32::MAX
            );
        }
        Ok(bytes as i32)
    };
    Ok(FetchLimits {
        max_bytes: limit("properties.fetch.max.bytes", DEFAULT_FETCH_MAX_BYTES)?,
        partition_max_bytes: limit(
            "properties.max.partition.fetch.bytes",
            DEFAULT_MAX_PARTITION_FETCH_BYTES,
        )?,
    })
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
    // Refuse invalid source fetch limits before waiting for a topic.
    fetch_config(table)?;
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
    /// How many chunks of one piece decode at once.
    cores: usize,
}

/// How a job decodes and divides a source's input.
pub struct Decoding {
    /// One budget of decoding chunks for the whole job: however many partitions and pieces
    /// decode together, at most `cores` chunks decode at once.
    pub budget: Arc<tokio::sync::Semaphore>,
    /// How many source instances read the table.
    pub instances: usize,
    /// The unpacked bytes each source partition's reader holds. The reader stops unpacking
    /// when it holds this many unpacked bytes, so it can go over by one record batch.
    pub read_buffer_size: usize,
    /// How many cores the job may use: the chunks of one piece decoded at once.
    pub cores: usize,
}

/// One source partition's read budget: the unpacked bytes its reader holds, of the batch
/// being unpacked, the records and rows being decoded, and the slices waiting for its
/// instance. Bytes are held with a [`Held`] token and released when it is dropped.
pub(crate) struct ReadBudget {
    limit: usize,
    held: std::sync::Mutex<usize>,
    changed: tokio::sync::Notify,
    /// The most bytes held at once, for tests and measurements.
    peak: AtomicUsize,
}

impl ReadBudget {
    fn new(limit: usize) -> Arc<Self> {
        Arc::new(ReadBudget {
            limit,
            held: std::sync::Mutex::new(0),
            changed: tokio::sync::Notify::new(),
            peak: AtomicUsize::new(0),
        })
    }

    fn limit(&self) -> usize {
        self.limit
    }

    fn add(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut held = self.held.lock().unwrap_or_else(|p| p.into_inner());
        *held += bytes;
        self.peak.fetch_max(*held, Ordering::Relaxed);
    }

    fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        {
            let mut held = self.held.lock().unwrap_or_else(|p| p.into_inner());
            *held = held
                .checked_sub(bytes)
                .expect("released more read-buffer bytes than were held");
        }
        self.changed.notify_one();
    }

    fn held(&self) -> usize {
        *self.held.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Wait until the reader holds less than its limit, so it may unpack another batch.
    /// Nothing held is always under the limit, so one batch larger than the limit is read
    /// when nothing else is held.
    async fn wait_for_room(&self) {
        loop {
            let notified = self.changed.notified();
            if self.held() < self.limit {
                return;
            }
            notified.await;
        }
    }
}

impl Unpacked for ReadBudget {
    fn hold(&self, bytes: usize) {
        self.add(bytes);
    }

    fn release(&self, bytes: usize) {
        ReadBudget::release(self, bytes);
    }
}

/// A charge of bytes on a partition's read budget, released when dropped. A batch being
/// decoded, records held while decoding, and each decoded slice waiting for the instance
/// each carry one.
pub(crate) struct Held {
    budget: Arc<ReadBudget>,
    bytes: usize,
}

impl Held {
    /// Charge `bytes` now.
    fn new(budget: Arc<ReadBudget>, bytes: usize) -> Self {
        budget.add(bytes);
        Held { budget, bytes }
    }

    /// Take over `bytes` that were already charged, as the decompressed batch was.
    fn already_held(budget: Arc<ReadBudget>, bytes: usize) -> Self {
        Held { budget, bytes }
    }

    /// Add another held charge's bytes to this one without changing the budget.
    fn merge(&mut self, mut other: Held) {
        self.bytes += other.bytes;
        other.bytes = 0;
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

/// What a partition's reader hands an instance: a decoded batch or its failure, or `None`
/// when the reader has delivered the partition's last batch and ended. Taking it drops
/// `held`, so rows handed to the instance no longer count against the read budget.
pub(crate) struct Incoming {
    pub partition: i32,
    pub batch: Option<Result<ReadBatch>>,
    pub held: Held,
}

/// Reads the partitions of one Kafka topic that one source instance owns (partition `p`
/// belongs to instance `p % instances`), from a position Koral keeps itself.
///
/// One task per partition fetches and decodes and puts its batches into the instance's
/// inbox (a crossbeam channel, so the instance's thread, which never awaits anything of the
/// runtime, waits on it together with its control channel); [`Self::take`] is the instance
/// taking what a reader has produced. `offsets` and `watermarks` describe what the instance
/// has taken, not what its readers have fetched ahead.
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
    /// The read budget of each owned partition's reader.
    budgets: BTreeMap<i32, Arc<ReadBudget>>,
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
            budget: decoding,
            instances,
            read_buffer_size,
            cores,
        } = decoding;
        if read_buffer_size == 0 {
            bail!("--read-buffer-size must be at least 1: 0 bytes leaves a source reader unable to hold a batch");
        }
        let fetch_limits = fetch_config(table)?;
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
        // Decoding a piece's chunks runs on the blocking pool, at most `cores` at once
        // in the whole job (the semaphore is the job's) however many partitions fetch.
        let mut sources = Vec::with_capacity(instances);
        for instance in 0..instances {
            let (inbox_tx, inbox) = crossbeam_channel::unbounded();
            let mut tasks = Vec::new();
            let mut budgets = BTreeMap::new();
            let owned: Vec<i32> = (0..partitions)
                .filter(|p| *p as usize % instances == instance)
                .collect();
            for &p in &owned {
                // Each reader has its own client and so its own connection: an idle
                // partition's long poll then cannot hold up a fetch of another partition,
                // nor a producer's send of the sink (they share no connection with this).
                let client = Arc::new(Client::new(&servers));
                let budget = ReadBudget::new(read_buffer_size);
                budgets.insert(p, budget.clone());
                tasks.push(tokio::spawn(read_partition(
                    reader.clone(),
                    client,
                    decoding.clone(),
                    p,
                    offsets[&p],
                    end.as_ref().map(|end| end[&p]),
                    fetch_limits,
                    Feed {
                        inbox: inbox_tx.clone(),
                        budget,
                    },
                )));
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
                budgets,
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
            budgets: BTreeMap::new(),
            tasks: Vec::new(),
            closed: BTreeSet::new(),
        };
        (source, sender)
    }

    /// The inbox the readers of the owned partitions put batches in.
    pub(crate) fn inbox(&self) -> &crossbeam_channel::Receiver<Incoming> {
        &self.inbox
    }

    /// The most unpacked bytes any of this instance's partition readers held at once.
    pub(crate) fn peak_read_held(&self) -> usize {
        self.budgets
            .values()
            .map(|budget| budget.peak.load(Ordering::Relaxed))
            .max()
            .unwrap_or(0)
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
            keys: None,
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
    /// Add metadata and generated columns, evaluate event time and the watermark, and
    /// finish a decoded batch with its next offset.
    fn finish(
        &self,
        values: RecordBatch,
        records: &[Record],
        partition: i32,
        offset: i64,
        next: i64,
    ) -> Result<ReadBatch> {
        let context = || format!("decode {}-{partition} at offset {offset}", self.topic);
        let batch = self.complete(values, records, partition).with_context(context)?;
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

/// The bytes an array's buffers actually use, without their spare capacity, including
/// nested children and null bitmaps.
fn array_bytes(array: &dyn Array) -> usize {
    fn data_bytes(data: &datafusion::arrow::array::ArrayData) -> usize {
        let mut bytes: usize = data.buffers().iter().map(|buffer| buffer.len()).sum();
        bytes += data.nulls().map_or(0, |nulls| nulls.buffer().len());
        bytes += data.child_data().iter().map(data_bytes).sum::<usize>();
        bytes
    }
    data_bytes(&array.to_data())
}

/// The bytes one decoded batch holds: its columns and its event-time and watermark values.
fn held_bytes(batch: &ReadBatch) -> usize {
    batch
        .batch
        .columns()
        .iter()
        .map(|array| array_bytes(array.as_ref()))
        .sum::<usize>()
        + batch.times.as_ref().map_or(0, |times| array_bytes(times))
        + batch.marks.as_ref().map_or(0, |marks| array_bytes(marks))
}

/// The offset of each record after the first slice of at most [`SLICE_ROWS`] rows.
fn slice_starts(records: &[Record]) -> Vec<i64> {
    records
        .iter()
        .skip(SLICE_ROWS)
        .step_by(SLICE_ROWS)
        .map(|r| r.offset)
        .collect()
}

/// Decode a piece's records in parallel chunks of about `chunk_bytes` record values on the
/// blocking pool, at most `cores` chunks at once in the job.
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

/// Decode one piece's records in parallel chunks and finish the piece.
async fn decode_piece(
    reader: &SourceReader,
    records: &[Record],
    partition: i32,
    offset: i64,
    next: i64,
    chunk_bytes: usize,
    decoding: &Arc<tokio::sync::Semaphore>,
) -> Result<ReadBatch> {
    let context = || format!("decode {}-{partition} at offset {offset}", reader.topic);
    let values = decode_in_chunks(
        reader.value_schema.clone(),
        reader.format,
        records,
        chunk_bytes,
        decoding,
    )
    .await
    .with_context(context)?;
    reader.finish(values, records, partition, offset, next)
}

/// Where a partition's reader puts its batches and what it counts its unpacked bytes on.
struct Feed {
    inbox: crossbeam_channel::Sender<Incoming>,
    budget: Arc<ReadBudget>,
}

/// Decode one piece and put its slices in the inbox, releasing the records' charge and
/// charging the decoded rows per slice. Returns false when the inbox is gone.
#[allow(clippy::too_many_arguments)]
async fn deliver_piece(
    reader: &Arc<SourceReader>,
    decoding: &Arc<tokio::sync::Semaphore>,
    budget: &Arc<ReadBudget>,
    inbox: &crossbeam_channel::Sender<Incoming>,
    partition: i32,
    records: &mut Vec<Record>,
    charge: &mut Held,
    offset: &mut i64,
    next: i64,
) -> Result<bool> {
    let piece = std::mem::take(records);
    let had_records = !piece.is_empty();
    let starts = slice_starts(&piece);
    let context_offset = piece.first().map_or(*offset, |r| r.offset);
    let piece_bytes: usize = piece
        .iter()
        .map(|r| r.key.as_ref().map_or(0, |k| k.len()) + r.value.as_ref().map_or(0, |v| v.len()))
        .sum();
    let cores = reader.cores.max(1);
    let chunk_bytes = piece_bytes.div_ceil(cores).max(1);
    let batch = decode_piece(reader, &piece, partition, context_offset, next, chunk_bytes, decoding).await?;
    let row_bytes = held_bytes(&batch);
    let total_rows = batch.batch.num_rows();
    let slices = batch.slices(SLICE_ROWS, &starts);
    let count = slices.len();
    let mut out = Vec::with_capacity(count);
    if !had_records {
        // An offset-only advance: keep the unpacked bytes charged on the empty slice, plus
        // the empty batch's own buffers, so a stalled instance cannot queue empty batches
        // without bound.
        let mut carried = std::mem::replace(charge, Held::new(budget.clone(), 0));
        if row_bytes > 0 {
            carried.merge(Held::new(budget.clone(), row_bytes));
        }
        let mut slices = slices.into_iter();
        if let Some(slice) = slices.next() {
            out.push((slice, carried));
        }
        debug_assert!(slices.next().is_none());
    } else {
        // The records and their unpacked batches are gone now that the rows are decoded:
        // release their charge before charging the decoded rows per slice.
        *charge = Held::new(budget.clone(), 0);
        let mut remaining = row_bytes;
        for (i, slice) in slices.into_iter().enumerate() {
            let rows = slice.batch.num_rows();
            let share = if i + 1 == count {
                remaining
            } else if total_rows > 0 {
                ((row_bytes as u128 * rows as u128) / total_rows as u128) as usize
            } else {
                0
            };
            remaining -= share;
            out.push((slice, Held::new(budget.clone(), share)));
        }
        debug_assert_eq!(remaining, 0);
    }
    if let Some((last, _)) = out.last() {
        *offset = last.next;
    }
    for (slice, held) in out {
        if inbox
            .send(Incoming {
                partition,
                batch: Some(Ok(slice)),
                held,
            })
            .is_err()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// One source partition's reader: fetch compressed, unpack record batches into a piece
/// until it fills the room left in the read buffer or the fetch ends, decode the piece in
/// parallel chunks, hand its slices to the instance, then unpack the next piece.
#[allow(clippy::too_many_arguments)]
async fn read_partition(
    reader: Arc<SourceReader>,
    client: Arc<Client>,
    decoding: Arc<tokio::sync::Semaphore>,
    partition: i32,
    start: i64,
    end: Option<i64>,
    limits: FetchLimits,
    feed: Feed,
) {
    let Feed { inbox, budget } = feed;
    let fail = |error: anyhow::Error| {
        let _ = inbox.send(Incoming {
            partition,
            batch: Some(Err(error)),
            held: Held::new(budget.clone(), 0),
        });
    };
    let mut offset = start;
    let mut piece: Vec<Record> = Vec::new();
    let mut charge = Held::new(budget.clone(), 0);
    let mut group_next: Option<i64> = None;
    loop {
        if end.is_some_and(|end| offset >= end) {
            let _ = inbox.send(Incoming {
                partition,
                batch: None,
                held: Held::new(budget.clone(), 0),
            });
            return;
        }
        let raw: RawFetch = match client
            .fetch_raw(&reader.topic, partition, offset, limits, READER_FETCH_WAIT)
            .await
        {
            Ok(raw) => raw,
            Err(e) => {
                fail(e);
                return;
            }
        };
        let mut batches = FetchRecords::new(raw);
        let mut reached_end = false;
        loop {
            // A piece that reaches the read limit is decoded before more is unpacked,
            // so waiting for room never blocks a piece the reader still holds.
            let pending = !piece.is_empty() || group_next.is_some_and(|next| next > offset);
            if pending && budget.held() >= budget.limit() {
                let next = group_next.unwrap_or(offset);
                match deliver_piece(
                    &reader,
                    &decoding,
                    &budget,
                    &inbox,
                    partition,
                    &mut piece,
                    &mut charge,
                    &mut offset,
                    next,
                )
                .await
                {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(e) => {
                        fail(e);
                        return;
                    }
                }
            }
            // With nothing held, one batch larger than the limit is still read.
            budget.wait_for_room().await;
            let decoded: DecodedBatch = match batches.next_batch(budget.as_ref()) {
                Ok(Some(decoded)) => decoded,
                Ok(None) => break,
                Err(e) => {
                    fail(e);
                    return;
                }
            };
            let held = Held::already_held(budget.clone(), decoded.held);
            let kept: Vec<Record> = match end {
                Some(end) => decoded.records.into_iter().filter(|r| r.offset < end).collect(),
                None => decoded.records,
            };
            if let Some(next) = decoded.next_offset {
                let capped = end.map_or(next, |end| next.min(end));
                group_next = Some(group_next.map_or(capped, |old| old.max(capped)));
            }
            if kept.is_empty() {
                if group_next.is_some_and(|next| next > offset) {
                    // Keep the unpacked bytes charged until the advance is delivered (or
                    // until a later batch's records carry this offset forward).
                    charge.merge(held);
                } else {
                    drop(held);
                }
            } else {
                piece.extend(kept);
                charge.merge(held);
            }
            if let Some(end) = end
                && group_next.is_some_and(|next| next >= end)
            {
                let next = group_next.unwrap_or(end);
                match deliver_piece(
                    &reader,
                    &decoding,
                    &budget,
                    &inbox,
                    partition,
                    &mut piece,
                    &mut charge,
                    &mut offset,
                    next,
                )
                .await
                {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(e) => {
                        fail(e);
                        return;
                    }
                }
                offset = end;
                reached_end = true;
                break;
            }
        }
        if reached_end {
            continue;
        }
        // The fetch is unpacked: decode what it left, including a control-only advance.
        if !piece.is_empty() || group_next.is_some_and(|next| next > offset) {
            let next = group_next.unwrap_or(offset);
            match deliver_piece(
                &reader,
                &decoding,
                &budget,
                &inbox,
                partition,
                &mut piece,
                &mut charge,
                &mut offset,
                next,
            )
            .await
            {
                Ok(true) => {}
                Ok(false) => return,
                Err(e) => {
                    fail(e);
                    return;
                }
            }
        }
        if let Some(next) = group_next {
            offset = offset.max(next);
        }
        group_next = None;
    }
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
    // One decoded batch holds every record of its chunk, so the decoder never stops early.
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
        Self::open_instances_for_job(table, clients, instances, false).await
    }

    /// Open the writers of a table that a job also reads (`read_also`): its source fetch
    /// limits are then kept and validated rather than refused.
    pub async fn open_instances_for_job(
        table: &TableDef,
        clients: &mut Clients,
        instances: usize,
        read_also: bool,
    ) -> Result<Vec<Self>> {
        let format = validate(table, &(0..table.schema.fields().len()).collect::<Vec<_>>())?;
        for key in ["scan.startup.mode", "scan.bounded.mode"] {
            if table.options.contains_key(key) {
                bail!(
                    "table {}: '{key}' applies to sources, but this table is written to",
                    table.name
                );
            }
        }
        if read_also {
            fetch_config(table)?;
        } else {
            for key in ["properties.max.partition.fetch.bytes", "properties.fetch.max.bytes"] {
                if table.options.contains_key(key) {
                    bail!(
                        "table {}: '{key}' applies to sources, but this table is only written to",
                        table.name
                    );
                }
            }
        }
        // These describe how rows are read; writing them is not supported yet.
        if table.event_time.is_some() || table.columns.iter().any(|c| !matches!(c, ColumnSource::Value)) {
            bail!(
                "table {}: WATERMARK, METADATA and GENERATED columns apply to sources, but this table is written to",
                table.name
            );
        }
        let config = producer_config(table)?;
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
        Ok((0..instances)
            .map(|instance| {
                start_sink(SinkWriter {
                    table: table.name.clone(),
                    format,
                    spread,
                    // Writer `i` starts at partition `i % P`, so several writers do not all
                    // begin on the same one.
                    next_partition: (instance as i32) % partitions,
                    spread_bytes: 0,
                    key: table.upsert_key.clone(),
                    producer: Producer::new(client.clone(), topic.clone(), partitions, config),
                    error: None,
                })
            })
            .collect())
    }

    /// Write a batch. Its writer task encodes it into its producer's batches, waiting
    /// while the producer's buffer is full. [`Self::flush`] waits until everything handed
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
    // A command is answered before its sender goes on, and only the instances that share
    // this writer send it any, so one waiting place is enough: the rest wait their turn.
    let (commands, receiver) = tokio::sync::mpsc::channel(1);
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
    /// A batch of `batch.size` bytes to one partition, then the next to the next: the
    /// default, which is Kafka's own rule (KIP-794) without its weighing by broker load.
    Sticky,
}

/// The state a sink's writer task owns: encoding, partition choice and the producer.
struct SinkWriter {
    table: String,
    format: Format,
    spread: Spread,
    /// Where the next record with no key goes.
    next_partition: i32,
    /// The bytes of keyless records `next_partition` has had since it became that.
    spread_bytes: usize,
    /// `PRIMARY KEY (...) NOT ENFORCED`: these columns are each record's key, as JSON,
    /// and choose its partition as Kafka's default partitioner does.
    key: Option<Vec<usize>>,
    producer: Producer,
    /// The first send error; every later write and flush fails with it.
    error: Option<anyhow::Error>,
}

impl SinkWriter {
    /// Encode a batch, choose each record's partition, and add it to that partition's.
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
        let partitions = self.producer.partitions();
        let batch_size = self.producer.config().batch_size;
        for (i, (value, key)) in values.into_iter().zip(keys).enumerate() {
            let value = if deleted.is_some_and(|d| d.value(i)) {
                None
            } else {
                value
            };
            let partition = match &key {
                Some(key) => (murmur2(key) & 0x7fff_ffff) as i32 % partitions,
                None => {
                    // The next partition once this one's batch is full, so no part of a
                    // batch is left behind; or once it has had a batch's bytes, when its
                    // batches go before they fill.
                    if self.spread == Spread::Sticky
                        && self.spread_bytes > 0
                        && (self.spread_bytes >= batch_size
                            || !self
                                .producer
                                .fits(self.next_partition, timestamp, None, value.as_deref()))
                    {
                        self.next_partition = (self.next_partition + 1) % partitions;
                        self.spread_bytes = 0;
                    }
                    self.next_partition
                }
            };
            let bytes = self
                .producer
                .append(partition, timestamp, key.as_deref(), value.as_deref())
                .with_context(|| format!("table {}", self.table))?;
            if key.is_none() {
                self.spread_bytes += bytes;
                if self.spread == Spread::RoundRobin {
                    self.next_partition = (self.next_partition + 1) % partitions;
                }
            }
        }
        Ok(())
    }

    /// Keep the first error. What was handed over and not acknowledged is dropped: the
    /// job stops and its input is read again.
    fn fail(&mut self, error: anyhow::Error) {
        self.error.get_or_insert(error);
        self.producer.abandon();
    }

    /// Take a batch: reply before encoding it, so the instance runs meanwhile. An
    /// encoding error is recorded for the next write or flush, which fails with it.
    fn accept(
        &mut self,
        batch: RecordBatch,
        deleted: Option<BooleanArray>,
        ack: tokio::sync::oneshot::Sender<Result<()>>,
    ) {
        let _ = ack.send(Ok(()));
        if let Err(e) = self.enqueue(&batch, deleted.as_ref()) {
            self.fail(e);
        }
    }
}

/// One sink's writer task: put each batch an instance hands over into the producer's
/// batches and send those that are ready. Dropping the task abandons its requests.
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
        if let Err(e) = writer.producer.send_ready(!waiters.is_empty()).await {
            writer.fail(e);
            continue;
        }
        // Everything handed over before now is acknowledged, so a waiting flush returns.
        if writer.producer.is_empty() {
            for ack in waiters.drain(..) {
                let _ = ack.send(Ok(()));
            }
        }
        tokio::select! {
            // While the producer's buffer is full the instance waits to hand over more.
            command = commands.recv(), if writer.producer.has_room() => match command {
                Some(SinkCommand::Write(batch, deleted, ack)) => writer.accept(batch, deleted, ack),
                Some(SinkCommand::Flush(ack)) => waiters.push(ack),
                None => return,
            },
            event = writer.producer.next_event() => {
                if let Err(e) = writer.producer.complete(event) {
                    writer.fail(e);
                }
            }
        }
    }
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
mod sink_tests;

#[cfg(test)]
mod source_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn source_of(partitions: &[i32], closed: &[i32]) -> KafkaSource {
        // The sender is dropped here, so the inbox is disconnected.
        let (mut source, _) = KafkaSource::without_readers(0, 0, None);
        source.offsets = partitions.iter().map(|p| (*p, 0)).collect();
        source.watermarks = BTreeMap::new();
        source.event_time = false;
        source.closed = closed.iter().copied().collect();
        source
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
