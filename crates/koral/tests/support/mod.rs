//! Test-only connector models, built from the public connector, table factory and plan
//! interfaces only. They prove the runner's wiring; they say nothing about the delivery
//! guarantees of a real connector.
#![allow(dead_code)]

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use koral::{Engine, EngineBuilder};
use koral_connector_api::config::{ConfigOption, ConfigOptions};
use koral_connector_api::eventtime::Watermark;
use koral_connector_api::io::InputStatus;
use koral_connector_api::sink::{
    CommitRequest, Committer, CommitterInit, Sink, SinkWriter, SinkWriterContext, WriterInit,
};
use koral_connector_api::source::{
    Boundedness, ReaderOutput, SourceError, SourceReader, SourceReaderContext, SourceSplit,
    SplitEnumerator, SplitEnumeratorContext,
};
use koral_connector_api::{ProcessingTimeService, SimpleVersionedSerializer, SinkError, Source};
use koral_plan::{ConnectorDefinition, ConnectorVersions};
use koral_table_factory::connector::sink::{
    DynamicTableSink, DynamicTableSinkContext, SinkRuntimeProvider, SinkV2Provider,
};
use koral_table_factory::connector::source::{
    DynamicTableSource, ScanContext, ScanRuntimeProvider, ScanTableSource, SourceProvider,
};
use koral_table_factory::factories::{
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory, Factory,
};
use koral_table_factory::{ChangelogMode, OptionRef, ValidationException, erase};
use koral_types::{
    AcceptedChange, BoundSchema, Change, ComponentId, EventClock, FieldId, LogicalChangeId,
    LogicalOrder, LogicalRowId, RowImage, RowRef, RowTransition, TimelineId, TriggerContext,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

pub const V1: ConnectorVersions = ConnectorVersions {
    component: 1,
    capability: 1,
    layout: 1,
};

static PATH: LazyLock<ConfigOption<String>> =
    LazyLock::new(|| ConfigOptions::key("path").string_type().no_default_value());

/// What happened, in order, across source, writer and committer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A source reader produced this row's id.
    Read(i64),
    /// The source reader was told this checkpoint is complete.
    SourceNotified(u64),
    /// The sink writer was created.
    WriterCreated,
    /// The writer received this value.
    Write(i64),
    /// The writer prepared a committable with this token.
    Prepare(u64),
    /// The committer published this token's values.
    Commit(u64),
}

/// Shared by the connectors a test creates, and observed by the test.
pub struct World {
    pub rows: Vec<i64>,
    pub bounded: bool,
    state: Mutex<WorldState>,
    next_token: AtomicU64,
}

#[derive(Default)]
struct WorldState {
    events: Vec<Event>,
    published: BTreeMap<u64, Vec<i64>>,
    /// Commits fail while this is set.
    fail_commit: bool,
    /// The writer fails when it receives this value.
    fail_write_at: Option<i64>,
    /// Called with the number of rows the reader has produced in this world.
    on_read: Option<Arc<dyn Fn(usize) + Send + Sync>>,
    reads: usize,
    /// The reader is unavailable once it produced this many rows, until the gate is released:
    /// the task thread stays free for checkpoints and stops while the test observes.
    gate_at: Option<usize>,
    gate_wakers: Vec<std::task::Waker>,
    /// The checkpoint root the committer checks for `_metadata` files.
    checkpoint_root: Option<std::path::PathBuf>,
    /// At each commit: how many `_metadata` files existed, and how many commits had run.
    commit_probes: Vec<(usize, usize)>,
    sink_columns: Vec<Vec<String>>,
    /// Every committed value is also appended here, so another process can observe it.
    publish_file: Option<std::path::PathBuf>,
    /// What each sink factory call was told about boundedness.
    sink_bounded: Vec<bool>,
    /// The source emits a timestamp and a watermark with its records.
    event_time: bool,
    send_events: bool,
    fail_snapshot: bool,
    enum_snapshots: Vec<u32>,
    enum_restored: Vec<u32>,
    /// (timestamp, current watermark) the writer saw with each change.
    sink_contexts: Vec<(Option<i64>, i64)>,
}

impl World {
    pub fn new(rows: Vec<i64>, bounded: bool) -> Arc<Self> {
        Arc::new(Self {
            rows,
            bounded,
            state: Mutex::new(WorldState::default()),
            next_token: AtomicU64::new(1),
        })
    }

    pub fn events(&self) -> Vec<Event> {
        self.state.lock().unwrap().events.clone()
    }

    pub fn clear_events(&self) {
        self.state.lock().unwrap().events.clear();
    }

    /// Every published value, in commit order.
    pub fn published(&self) -> Vec<i64> {
        self.state
            .lock()
            .unwrap()
            .published
            .values()
            .flatten()
            .copied()
            .collect()
    }

    pub fn set_fail_commit(&self, fail: bool) {
        self.state.lock().unwrap().fail_commit = fail;
    }

    pub fn set_fail_write_at(&self, value: Option<i64>) {
        self.state.lock().unwrap().fail_write_at = value;
    }

    /// The reader produces `rows` rows and is then unavailable until [`World::release_gate`].
    pub fn set_gate(&self, rows: usize) {
        self.move_gate(Some(rows));
    }

    pub fn release_gate(&self) {
        self.move_gate(None);
    }

    fn move_gate(&self, gate: Option<usize>) {
        let wakers = {
            let mut state = self.state.lock().unwrap();
            state.gate_at = gate;
            std::mem::take(&mut state.gate_wakers)
        };
        for waker in wakers {
            waker.wake();
        }
    }

    /// How many rows the reader produced.
    pub fn reads(&self) -> usize {
        self.state.lock().unwrap().reads
    }

    fn gated(&self) -> bool {
        let state = self.state.lock().unwrap();
        state.gate_at.is_some_and(|rows| state.reads >= rows)
    }

    pub fn set_on_read(&self, hook: impl Fn(usize) + Send + Sync + 'static) {
        self.state.lock().unwrap().on_read = Some(Arc::new(hook));
    }

    pub fn sink_bounded(&self) -> Vec<bool> {
        self.state.lock().unwrap().sink_bounded.clone()
    }

    /// The reader sends a source event to its enumerator after every row.
    /// The writer fails when its state is snapshotted, after the checkpoint's directory exists.
    pub fn set_fail_snapshot(&self, fail: bool) {
        self.state.lock().unwrap().fail_snapshot = fail;
    }

    pub fn set_send_events(&self, on: bool) {
        self.state.lock().unwrap().send_events = on;
    }

    /// The events handled, as each enumerator snapshot recorded them.
    pub fn enum_snapshots(&self) -> Vec<u32> {
        self.state.lock().unwrap().enum_snapshots.clone()
    }

    /// The events handled, as each restored enumerator was handed them.
    pub fn enum_restored(&self) -> Vec<u32> {
        self.state.lock().unwrap().enum_restored.clone()
    }

    pub fn set_event_time(&self, on: bool) {
        self.state.lock().unwrap().event_time = on;
    }

    pub fn sink_contexts(&self) -> Vec<(Option<i64>, i64)> {
        self.state.lock().unwrap().sink_contexts.clone()
    }

    pub fn set_publish_file(&self, path: &std::path::Path) {
        self.state.lock().unwrap().publish_file = Some(path.to_owned());
    }

    pub fn set_checkpoint_root(&self, root: &std::path::Path) {
        self.state.lock().unwrap().checkpoint_root = Some(root.to_owned());
    }

    /// For each commit: (`_metadata` files present, commits already run).
    pub fn commit_probes(&self) -> Vec<(usize, usize)> {
        self.state.lock().unwrap().commit_probes.clone()
    }

    pub fn sink_columns(&self) -> Vec<Vec<String>> {
        self.state.lock().unwrap().sink_columns.clone()
    }

    fn log(&self, event: Event) {
        self.state.lock().unwrap().events.push(event);
    }
}

fn metadata_files(root: &std::path::Path) -> usize {
    fn walk(path: &std::path::Path, count: &mut usize) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, count);
            } else if path.file_name().is_some_and(|name| name == "_metadata") {
                *count += 1;
            }
        }
    }
    let mut count = 0;
    walk(root, &mut count);
    count
}

// ---------------------------------------------------------------------------------------
// The source: one split that walks `rows`, emitting one change per poll
// ---------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListSplit {
    next: usize,
}

impl SourceSplit for ListSplit {
    fn split_id(&self) -> &str {
        "list"
    }
}

struct SplitSerializer;
impl SimpleVersionedSerializer<ListSplit> for SplitSerializer {
    fn version(&self) -> i32 {
        1
    }
    fn serialize(&self, value: &ListSplit) -> io::Result<Vec<u8>> {
        Ok((value.next as u64).to_be_bytes().to_vec())
    }
    fn deserialize(&self, _version: i32, bytes: &[u8]) -> io::Result<ListSplit> {
        let bytes: [u8; 8] = bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "split"))?;
        Ok(ListSplit {
            next: u64::from_be_bytes(bytes) as usize,
        })
    }
}

/// The enumerator's checkpoint: whether the split was assigned, and how many reader events
/// it has handled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EnumState {
    assigned: bool,
    events: u32,
}

struct AssignedSerializer;
impl SimpleVersionedSerializer<EnumState> for AssignedSerializer {
    fn version(&self) -> i32 {
        1
    }
    fn serialize(&self, value: &EnumState) -> io::Result<Vec<u8>> {
        let mut bytes = vec![u8::from(value.assigned)];
        bytes.extend(value.events.to_be_bytes());
        Ok(bytes)
    }
    fn deserialize(&self, _version: i32, bytes: &[u8]) -> io::Result<EnumState> {
        let events: [u8; 4] = bytes
            .get(1..5)
            .and_then(|slice| slice.try_into().ok())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "enumerator state"))?;
        Ok(EnumState {
            assigned: bytes[0] == 1,
            events: u32::from_be_bytes(events),
        })
    }
}

/// A source event the reader sends to its enumerator.
struct Ping;

struct ListEnumerator {
    context: Arc<dyn SplitEnumeratorContext<ListSplit>>,
    assigned: bool,
    events: u32,
    bounded: bool,
    world: Arc<World>,
}

impl SplitEnumerator<ListSplit, EnumState> for ListEnumerator {
    fn handle_source_event(
        &mut self,
        _subtask_id: usize,
        event: Box<dyn koral_connector_api::SourceEvent>,
    ) {
        if event.as_ref().as_any().is::<Ping>() {
            self.events += 1;
        }
    }

    fn handle_split_request(&mut self, _subtask_id: usize, _hostname: Option<&str>) {}

    fn add_splits_back(&mut self, _splits: Vec<ListSplit>, _subtask_id: usize) {
        self.assigned = false;
    }

    fn add_reader(&mut self, subtask_id: usize) {
        if !self.assigned {
            self.assigned = true;
            self.context.assign_split(ListSplit { next: 0 }, subtask_id);
        }
        if self.bounded {
            self.context.signal_no_more_splits(subtask_id);
        }
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Result<EnumState, SourceError> {
        self.world
            .state
            .lock()
            .unwrap()
            .enum_snapshots
            .push(self.events);
        Ok(EnumState {
            assigned: self.assigned,
            events: self.events,
        })
    }

    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Pending while the world's gate holds the reader; the release wakes it.
struct GateFuture(Arc<World>);

impl Future for GateFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        let mut state = self.0.state.lock().unwrap();
        if state.gate_at.is_none_or(|rows| state.reads < rows) {
            return std::task::Poll::Ready(());
        }
        state.gate_wakers.push(context.waker().clone());
        std::task::Poll::Pending
    }
}

struct ListReader {
    context: Rc<dyn SourceReaderContext>,
    world: Arc<World>,
    split: Option<ListSplit>,
    no_more_splits: bool,
    pace: std::time::Duration,
}

impl SourceReader<Change, ListSplit> for ListReader {
    fn start(&mut self) {}

    fn poll_next(
        &mut self,
        output: &mut dyn ReaderOutput<Change>,
    ) -> Result<InputStatus, SourceError> {
        if self.world.gated() {
            return Ok(InputStatus::NothingAvailable);
        }
        let Some(split) = self.split.as_mut() else {
            return Ok(if self.no_more_splits && self.world.bounded {
                InputStatus::EndOfInput
            } else {
                InputStatus::NothingAvailable
            });
        };
        if split.next >= self.world.rows.len() {
            if self.world.bounded {
                self.split = None;
                return Ok(if self.no_more_splits {
                    InputStatus::EndOfInput
                } else {
                    InputStatus::NothingAvailable
                });
            }
            return Ok(InputStatus::NothingAvailable);
        }
        if !self.pace.is_zero() {
            std::thread::sleep(self.pace);
        }
        let row = self.world.rows[split.next];
        split.next += 1;
        self.world.log(Event::Read(row));
        let event_time = self.world.state.lock().unwrap().event_time;
        if event_time {
            output.collect_with_timestamp(source_change(row, split.next as u128), 42)?;
            output.emit_watermark(Watermark::new(41));
        } else {
            output.collect(source_change(row, split.next as u128))?;
        }
        if self.world.state.lock().unwrap().send_events {
            self.context
                .send_source_event_to_coordinator(Box::new(Ping));
        }
        let (hook, reads) = {
            let mut state = self.world.state.lock().unwrap();
            state.reads += 1;
            (state.on_read.clone(), state.reads)
        };
        if let Some(hook) = hook {
            hook(reads);
        }
        Ok(InputStatus::MoreAvailable)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> io::Result<()> {
        self.world.log(Event::SourceNotified(checkpoint_id));
        Ok(())
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Vec<ListSplit> {
        self.split.iter().cloned().collect()
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        if self.world.gated() {
            return Box::pin(GateFuture(Arc::clone(&self.world)));
        }
        let exhausted = self
            .split
            .as_ref()
            .is_none_or(|split| split.next >= self.world.rows.len());
        if exhausted && !self.world.bounded {
            // An idle unbounded source is not at its end: it is simply not available.
            Box::pin(std::future::pending())
        } else {
            Box::pin(std::future::ready(()))
        }
    }

    fn add_splits(&mut self, splits: Vec<ListSplit>) {
        self.split = splits.into_iter().next();
    }

    fn notify_no_more_splits(&mut self) {
        self.no_more_splits = true;
    }

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(std::future::ready(()))
    }
}

#[derive(Clone)]
pub struct ListSource {
    world: Arc<World>,
    pace: std::time::Duration,
}

impl Source for ListSource {
    type Record = Change;
    type Split = ListSplit;
    type EnumCheckpoint = EnumState;

    fn boundedness(&self) -> Boundedness {
        if self.world.bounded {
            Boundedness::Bounded
        } else {
            Boundedness::ContinuousUnbounded
        }
    }

    fn create_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<ListSplit>>,
    ) -> Result<Box<dyn SplitEnumerator<ListSplit, EnumState>>, SourceError> {
        self.restore_enumerator(context, EnumState::default())
    }

    fn restore_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<ListSplit>>,
        state: EnumState,
    ) -> Result<Box<dyn SplitEnumerator<ListSplit, EnumState>>, SourceError> {
        if state != EnumState::default() {
            self.world
                .state
                .lock()
                .unwrap()
                .enum_restored
                .push(state.events);
        }
        Ok(Box::new(ListEnumerator {
            context,
            assigned: state.assigned,
            events: state.events,
            bounded: self.world.bounded,
            world: Arc::clone(&self.world),
        }))
    }

    fn create_reader(
        &self,
        context: Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<Change, ListSplit>>, SourceError> {
        Ok(Box::new(ListReader {
            context,
            world: Arc::clone(&self.world),
            split: None,
            no_more_splits: false,
            pace: self.pace,
        }))
    }

    fn split_serializer(&self) -> Arc<dyn SimpleVersionedSerializer<ListSplit> + Send + Sync> {
        Arc::new(SplitSerializer)
    }

    fn enumerator_checkpoint_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<EnumState> + Send + Sync> {
        Arc::new(AssignedSerializer)
    }
}

pub fn source_schema() -> Arc<BoundSchema> {
    schema(&[
        ("name", DataType::Utf8, true),
        ("id", DataType::Int64, false),
        ("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
    ])
}

pub fn sink_schema() -> Arc<BoundSchema> {
    schema(&[("k", DataType::Int64, false)])
}

fn schema(columns: &[(&str, DataType, bool)]) -> Arc<BoundSchema> {
    let arrow = Schema::new(
        columns
            .iter()
            .map(|(name, kind, nullable)| Field::new(*name, kind.clone(), *nullable))
            .collect::<Vec<_>>(),
    );
    let ids = (1..=columns.len() as u128).map(FieldId).collect();
    Arc::new(BoundSchema::new(Arc::new(arrow), ids).unwrap())
}

/// One insert of `("row-<row>", row, row seconds)`.
fn source_change(row: i64, ordinal: u128) -> Change {
    let schema = source_schema();
    let values = RecordBatch::try_new(
        schema.arrow().clone(),
        vec![
            Arc::new(StringArray::from(vec![format!("row-{row}")])),
            Arc::new(Int64Array::from(vec![row])),
            // The event time of a row is `row` seconds.
            Arc::new(arrow_array::TimestampMillisecondArray::from(vec![
                row * 1_000,
            ])),
        ],
    )
    .unwrap();
    let clock = EventClock {
        timeline: TimelineId(1),
        timestamp_nanos: 3,
    };
    let accepted = AcceptedChange {
        id: LogicalChangeId(ordinal),
        trigger: TriggerContext::Single {
            origin: ComponentId(1),
            clock,
        },
        order: LogicalOrder(ordinal),
        transitions: vec![RowTransition {
            row_id: LogicalRowId(ordinal),
            before: None,
            after: Some(RowImage {
                value: RowRef { row: 0 },
                original_clock: Some(clock),
                order: LogicalOrder(ordinal),
            }),
        }],
    };
    Change::new(schema, values, accepted).unwrap()
}

// ---------------------------------------------------------------------------------------
// The sink: values are prepared per checkpoint and published by the committer
// ---------------------------------------------------------------------------------------

struct ModelSink {
    world: Arc<World>,
    no_committer: bool,
}

struct ModelWriter {
    world: Arc<World>,
    pending: Vec<i64>,
    no_committer: bool,
}

impl SinkWriter for ModelWriter {
    fn write(&mut self, change: &Change, context: &dyn SinkWriterContext) -> Result<(), SinkError> {
        self.world
            .state
            .lock()
            .unwrap()
            .sink_contexts
            .push((context.timestamp(), context.current_watermark()));
        self.world.state.lock().unwrap().sink_columns.push(
            change
                .schema()
                .arrow()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect(),
        );
        let column = change
            .values()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("the first column is not an Int64")?;
        for index in 0..column.len() {
            let value = column.value(index);
            if self.world.state.lock().unwrap().fail_write_at == Some(value) {
                return Err("injected write failure".into());
            }
            self.world.log(Event::Write(value));
            self.pending.push(value);
        }
        Ok(())
    }

    fn flush(&mut self, _end_of_input: bool) -> Result<(), SinkError> {
        if self.no_committer && !self.pending.is_empty() {
            let token = self.world.next_token.fetch_add(1, Ordering::SeqCst);
            let values = std::mem::take(&mut self.pending);
            self.world
                .state
                .lock()
                .unwrap()
                .published
                .insert(token, values);
        }
        Ok(())
    }

    fn snapshot_state(&mut self, _checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        if self.world.state.lock().unwrap().fail_snapshot {
            return Err("injected snapshot failure".into());
        }
        Ok(Vec::new())
    }

    fn prepare_commit(&mut self) -> Result<Vec<Vec<u8>>, SinkError> {
        if self.pending.is_empty() {
            return Ok(Vec::new());
        }
        let token = self.world.next_token.fetch_add(1, Ordering::SeqCst);
        let mut committable = token.to_be_bytes().to_vec();
        for value in self.pending.drain(..) {
            committable.extend(value.to_be_bytes());
        }
        self.world.log(Event::Prepare(token));
        Ok(vec![committable])
    }
}

struct ModelCommitter {
    world: Arc<World>,
}

impl Committer for ModelCommitter {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        let mut state = self.world.state.lock().unwrap();
        if state.fail_commit {
            return Err("injected commit failure".into());
        }
        for request in requests.iter() {
            let bytes = request.committable();
            let token = u64::from_be_bytes(bytes[..8].try_into().unwrap());
            let values: Vec<i64> = bytes[8..]
                .chunks(8)
                .map(|chunk| i64::from_be_bytes(chunk.try_into().unwrap()))
                .collect();
            let commits_so_far = state.published.len();
            let present = state.checkpoint_root.as_deref().map_or(0, metadata_files);
            state.commit_probes.push((present, commits_so_far));
            // Committing is idempotent: a committable published once stays published once.
            if state.published.insert(token, values.clone()).is_none() {
                state.events.push(Event::Commit(token));
                if let Some(path) = state.publish_file.clone() {
                    use std::io::Write;
                    let mut file = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)
                        .map_err(|error| -> SinkError { Box::new(error) })?;
                    for value in values {
                        writeln!(file, "{value}")
                            .map_err(|error| -> SinkError { Box::new(error) })?;
                    }
                    file.sync_all()
                        .map_err(|error| -> SinkError { Box::new(error) })?;
                }
            }
        }
        Ok(())
    }
}

impl Sink for ModelSink {
    fn create_writer(
        &self,
        _init: WriterInit,
        _time: Rc<dyn ProcessingTimeService>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        self.world.log(Event::WriterCreated);
        Ok(Box::new(ModelWriter {
            world: Arc::clone(&self.world),
            pending: Vec::new(),
            no_committer: self.no_committer,
        }))
    }

    fn create_committer(
        &self,
        _init: CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError> {
        if self.no_committer {
            return Ok(None);
        }
        Ok(Some(Box::new(ModelCommitter {
            world: Arc::clone(&self.world),
        })))
    }

    fn as_supports_committer(&self) -> Option<&dyn koral_connector_api::SupportsCommitter> {
        (!self.no_committer).then_some(self as &dyn koral_connector_api::SupportsCommitter)
    }
}

impl koral_connector_api::SupportsCommitter for ModelSink {}

// ---------------------------------------------------------------------------------------
// The table factory, so the plan binds the models like any connector
// ---------------------------------------------------------------------------------------

/// Which part of the factory a test breaks.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    None,
    /// The created source provider is not a source provider.
    NoSourceProvider,
    /// The created sink provider is not a sink provider.
    NoSinkProvider,
    /// The sink has no committer: its writer publishes at flush.
    NoCommitter,
}

pub struct ModelConnector {
    pub id: &'static str,
    pub world: Arc<World>,
    pub pace: std::time::Duration,
    pub fault: Fault,
}

struct ModelTableSource {
    connector: Arc<ModelConnector>,
}

impl DynamicTableSource for ModelTableSource {
    fn copy(&self) -> Box<dyn DynamicTableSource> {
        Box::new(ModelTableSource {
            connector: Arc::clone(&self.connector),
        })
    }
    fn as_summary_string(&self) -> String {
        "ModelSource".into()
    }
    fn as_scan_table_source(&self) -> Option<&dyn ScanTableSource> {
        Some(self)
    }
}

struct NoProvider;
impl ScanRuntimeProvider for NoProvider {
    fn is_bounded(&self) -> bool {
        true
    }
}

impl ScanTableSource for ModelTableSource {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
    fn scan_runtime_provider(&self, _: &dyn ScanContext) -> Box<dyn ScanRuntimeProvider> {
        if self.connector.fault == Fault::NoSourceProvider {
            return Box::new(NoProvider);
        }
        Box::new(<dyn SourceProvider>::of(ListSource {
            world: Arc::clone(&self.connector.world),
            pace: self.connector.pace,
        }))
    }
}

struct ModelTableSink {
    connector: Arc<ModelConnector>,
}

struct NoSinkProvider;
impl SinkRuntimeProvider for NoSinkProvider {}

impl DynamicTableSink for ModelTableSink {
    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
    fn sink_runtime_provider(
        &self,
        context: &dyn DynamicTableSinkContext,
    ) -> Box<dyn SinkRuntimeProvider> {
        self.connector
            .world
            .state
            .lock()
            .unwrap()
            .sink_bounded
            .push(context.is_bounded());
        if self.connector.fault == Fault::NoSinkProvider {
            return Box::new(NoSinkProvider);
        }
        Box::new(<dyn SinkV2Provider>::of(Arc::new(ModelSink {
            world: Arc::clone(&self.connector.world),
            no_committer: self.connector.fault == Fault::NoCommitter,
        })))
    }
    fn copy(&self) -> Box<dyn DynamicTableSink> {
        Box::new(ModelTableSink {
            connector: Arc::clone(&self.connector),
        })
    }
    fn as_summary_string(&self) -> String {
        "ModelSink".into()
    }
}

/// The registered factory: shares the connector with the tables it creates.
pub struct Registered(pub Arc<ModelConnector>);

impl Factory for Registered {
    fn factory_identifier(&self) -> &str {
        self.0.id
    }
    fn required_options(&self) -> Vec<OptionRef> {
        vec![erase(PATH.clone())]
    }
    fn optional_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
}
impl DynamicTableFactory for Registered {}
impl DynamicTableSourceFactory for Registered {
    fn create_dynamic_table_source(
        &self,
        _context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
        Ok(Box::new(ModelTableSource {
            connector: Arc::clone(&self.0),
        }))
    }
}
impl DynamicTableSinkFactory for Registered {
    fn create_dynamic_table_sink(
        &self,
        _context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
        Ok(Box::new(ModelTableSink {
            connector: Arc::clone(&self.0),
        }))
    }
}

/// Registers the model connector `id`.
pub fn engine(connector: ModelConnector) -> Engine {
    let id = connector.id;
    let connector = Arc::new(connector);
    let mut builder = EngineBuilder::new();
    builder
        .factories()
        .register_source_factory(Arc::new(Registered(Arc::clone(&connector))));
    builder
        .factories()
        .register_sink_factory(Arc::new(Registered(connector)));
    builder
        .define(ConnectorDefinition::source(id, V1).with_sink())
        .unwrap();
    builder.freeze().unwrap()
}

pub fn model(id: &'static str, world: &Arc<World>) -> ModelConnector {
    ModelConnector {
        id,
        world: Arc::clone(world),
        pace: std::time::Duration::ZERO,
        fault: Fault::None,
    }
}

/// A script copying `id` from the source table to the sink table.
pub fn script(id: &str) -> String {
    format!(
        "CREATE TEMPORARY TABLE src (name STRING, id BIGINT NOT NULL, ts TIMESTAMP(3)) \
         WITH ('connector' = '{id}', 'path' = '/in'); \
         CREATE TEMPORARY TABLE snk (k BIGINT NOT NULL) \
         WITH ('connector' = '{id}', 'path' = '/out'); \
         INSERT INTO snk SELECT id FROM src;"
    )
}

/// The model's script with a `WATERMARK` on the event time of its rows: a bounded delay of 2 s.
pub fn script_with_watermark(id: &str) -> String {
    script(id).replace(
        "ts TIMESTAMP(3))",
        "ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '2' SECOND)",
    )
}
