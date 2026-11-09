//! Behaviour ported from Flink's `SinkV2SinkWriterOperatorTest`,
//! `SinkV2CommitterOperatorTest`, `CommittableCollectorTest`,
//! `CheckpointCommittableManagerImplTest` and `SubtaskCommittableManagerTest`.
//
// Pinned mapping:
// - SinkV2SinkWriterOperatorTest.testStateRestore ->
//   sink_writer_context_state_restores_writer_states and
//   writer_context_checkpoint_overrides_the_caller_init.
// - testLoadPreviousSinkState: skipped; legacy SinkV1 state is deferred.
// - testRestoreCommitterState -> committer_context_state_restores_the_collector.
// - SinkV2CommitterOperatorTest.testStateRestoreWithScaling ->
//   the merge_* tests in committable_serializer.rs; subtask-count rescaling
//   beyond the union is deferred.
// - testInitContext -> writer_init_carries_subtask_parallelism_checkpoint_and_restored_state.
// - testNotEmitCommittablesWithoutCommitter, testEmitOnFlushWithCommitter,
//   testEmitOnEndOfInputInBatchMode and testDoubleEndOfInput keep their existing
//   sink_operators coverage.
// - testWatermarkPropagatedToSinkWriter -> watermark_is_propagated_to_the_writer.
// - testTimeBasedBufferingSinkWriter: skipped; time-based buffering is deferred.
// - SinkV2SinkWriterOperatorTest.testHandleEndInputInStreamingMode: the writer
//   cases are covered by end_of_input_follows_the_last_barrier_checkpoint;
//   savepoint mode is deferred.
// - SinkV2CommitterOperatorTest.testHandleEndInputInStreamingMode: the committer
//   cases are covered by end_of_input_does_not_commit_when_checkpointing_decides
//   and end_of_input_commits_everything_pending; savepoint mode is deferred.
// - SinkV2CommitterOperatorTest.testEmitCommittables/testEmitCommittablesBatch ->
//   complete_checkpoint_commits_every_committable and
//   writer_messages_feed_the_committer_end_to_end.
// - testNumberOfRetries -> retry_later_is_attempted_again_until_retries_are_spent,
//   retries_exhausted_fails_the_checkpoint and known_failure_is_counted_and_not_retried.
// - ensureAllCommittablesArrivedBeforeCommitting ->
//   committer_rejects_an_incomplete_batch_then_commits_after_the_last_committable.
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use koral_connector_api::*;
use koral_runtime::{
    committable::{
        CollectorError, CommittableCollector, CommittableCollectorSerializer, CommittableMessage,
    },
    committer::CommitterOperator,
    jobgraph::OperatorId,
    operators::{
        BoundedOneInput, Input, OperatorError, Output, StreamOperator, StreamOperatorParameters,
    },
    sink_writer::SinkWriterOperator,
    state::{DefaultOperatorStateBackend, FunctionSnapshotContext, StateInitializationContext},
    streamrecord::{StreamElement, StreamRecord},
    test_utils::{CollectingOutput, TestProcessingTimeService},
};
use koral_types::*;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

fn change(value: i64) -> Change {
    let schema = Arc::new(
        BoundSchema::new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )])),
            vec![FieldId(1)],
        )
        .unwrap(),
    );
    let rows = RecordBatch::try_new(
        schema.arrow().clone(),
        vec![Arc::new(Int64Array::from(vec![value]))],
    )
    .unwrap();
    let clock = EventClock {
        timeline: TimelineId(1),
        timestamp_nanos: 3,
    };
    let accepted = AcceptedChange {
        id: LogicalChangeId(value as u128),
        trigger: TriggerContext::Single {
            origin: ComponentId(1),
            clock,
        },
        order: LogicalOrder(value as u128),
        transitions: vec![RowTransition {
            row_id: LogicalRowId(value as u128),
            before: None,
            after: Some(RowImage {
                value: RowRef { row: 0 },
                original_clock: Some(clock),
                order: LogicalOrder(value as u128),
            }),
        }],
    };
    Change::new(schema, rows, accepted).unwrap()
}

#[derive(Default)]
struct WriterProbe {
    inits: Vec<WriterInit>,
    writes: usize,
    flushes: Vec<bool>,
    watermarks: Vec<i64>,
    /// `(timestamp, current watermark)` that `write` was given.
    contexts: Vec<(Option<i64>, i64)>,
    prepares: usize,
    pending: Vec<Vec<u8>>,
    states: Vec<Vec<u8>>,
}

struct FakeWriter(Arc<Mutex<WriterProbe>>);

impl SinkWriter for FakeWriter {
    fn write(
        &mut self,
        _change: &Change,
        context: &dyn koral_connector_api::SinkWriterContext,
    ) -> Result<(), SinkError> {
        let mut probe = self.0.lock().unwrap();
        probe.writes += 1;
        probe
            .contexts
            .push((context.timestamp(), context.current_watermark()));
        Ok(())
    }
    fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError> {
        self.0.lock().unwrap().flushes.push(end_of_input);
        Ok(())
    }
    fn write_watermark(&mut self, watermark: Watermark) -> Result<(), SinkError> {
        self.0
            .lock()
            .unwrap()
            .watermarks
            .push(watermark.timestamp());
        Ok(())
    }
    fn snapshot_state(&mut self, _checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        Ok(self.0.lock().unwrap().states.clone())
    }
    fn prepare_commit(&mut self) -> Result<Vec<Vec<u8>>, SinkError> {
        let mut probe = self.0.lock().unwrap();
        probe.prepares += 1;
        Ok(std::mem::take(&mut probe.pending))
    }
}

struct FakeSink {
    probe: Arc<Mutex<WriterProbe>>,
    committer: bool,
}

impl Sink for FakeSink {
    fn create_writer(
        &self,
        init: WriterInit,
        _processing_time_service: std::rc::Rc<dyn koral_connector_api::ProcessingTimeService>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        self.probe.lock().unwrap().inits.push(init);
        Ok(Box::new(FakeWriter(self.probe.clone())))
    }
    fn create_committer(
        &self,
        _init: CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError> {
        Ok(self
            .committer
            .then(|| Box::new(ScriptedCommitter::accept()) as Box<dyn Committer>))
    }
}

fn writer_init(
    subtask: usize,
    restored_checkpoint: Option<u64>,
    restored: Vec<Vec<u8>>,
) -> WriterInit {
    WriterInit {
        subtask,
        parallelism: 3,
        restored_checkpoint,
        restored,
    }
}

/// Flink's `SinkV2SinkWriterOperatorTest` fixture: the operator, and what it emitted downstream.
struct Writer {
    op: SinkWriterOperator,
    out: Rc<RefCell<CollectingOutput<CommittableMessage>>>,
}

struct BytesSerializer;

impl SimpleVersionedSerializer<Vec<u8>> for BytesSerializer {
    fn version(&self) -> i32 {
        0
    }
    fn serialize(&self, value: &Vec<u8>) -> std::io::Result<Vec<u8>> {
        Ok(value.clone())
    }
    fn deserialize(&self, _version: i32, bytes: &[u8]) -> std::io::Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
}

/// The context of a restored (or fresh) writer: `restored` states in the `writer_raw_states` list.
fn writer_context(
    restored_checkpoint: Option<i64>,
    restored: &[Vec<u8>],
) -> StateInitializationContext {
    let backend = DefaultOperatorStateBackend::new();
    backend
        .get_list_state("writer_raw_states", Rc::new(BytesSerializer))
        .update(restored)
        .unwrap();
    StateInitializationContext::new(restored_checkpoint, backend)
}

fn writer_with_context(
    probe: &Arc<Mutex<WriterProbe>>,
    committer: bool,
    subtask: usize,
    context: &StateInitializationContext,
) -> Writer {
    let sink = Arc::new(FakeSink {
        probe: probe.clone(),
        committer,
    });
    let out = Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new()));
    let output: Rc<RefCell<dyn Output<CommittableMessage>>> = out.clone();
    let mut op = SinkWriterOperator::new(
        StreamOperatorParameters::new(OperatorId::new(2), output)
            .with_processing_time_service(Rc::new(TestProcessingTimeService::new())),
        sink,
        subtask,
        3,
        committer,
    );
    op.initialize_operator_state(context).unwrap();
    Writer { op, out }
}

/// A writer restored from `restored_checkpoint` with `restored` states, as `writer_init` says.
fn open_writer(probe: &Arc<Mutex<WriterProbe>>, committer: bool, init: WriterInit) -> Writer {
    let context = writer_context(init.restored_checkpoint.map(|id| id as i64), &init.restored);
    writer_with_context(probe, committer, init.subtask, &context)
}

impl Writer {
    /// What the operator has emitted since the last call.
    fn drain(&self) -> Vec<CommittableMessage> {
        let elements = self.out.borrow_mut().take();
        elements
            .into_iter()
            .map(|element| match element {
                StreamElement::Record(record) => record.into_value(),
                other => panic!("the writer emitted {other:?} instead of a committable"),
            })
            .collect()
    }

    fn process_element(
        &mut self,
        change: &Change,
        timestamp: Option<i64>,
    ) -> Result<(), OperatorError> {
        let record = match timestamp {
            Some(timestamp) => StreamRecord::with_timestamp(change.clone(), timestamp),
            None => StreamRecord::new(change.clone()),
        };
        self.op.process_element(&record)
    }

    fn process_watermark(&mut self, watermark: Watermark) -> Result<(), OperatorError> {
        self.op.process_watermark(watermark)
    }

    fn prepare_snapshot_pre_barrier(
        &mut self,
        checkpoint: i64,
    ) -> Result<Vec<CommittableMessage>, OperatorError> {
        self.op.prepare_snapshot_pre_barrier(checkpoint)?;
        Ok(self.drain())
    }

    fn end_input(&mut self) -> Result<Vec<CommittableMessage>, OperatorError> {
        self.op.end_input()?;
        Ok(self.drain())
    }

    fn snapshot_state(&mut self, checkpoint: i64) -> Result<(), OperatorError> {
        self.op
            .snapshot_operator_state(&FunctionSnapshotContext::new(checkpoint, 0))
    }
}

#[test]
fn writer_init_carries_subtask_parallelism_checkpoint_and_restored_state() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let _writer = open_writer(
        &probe,
        false,
        writer_init(2, Some(9), vec![b"state".to_vec()]),
    );
    let probe = probe.lock().unwrap();
    assert_eq!(
        probe.inits,
        vec![writer_init(2, Some(9), vec![b"state".to_vec()])]
    );
}

#[test]
fn writer_without_committer_emits_nothing_but_still_prepares() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().pending = vec![b"discarded".to_vec()];
    let mut writer = open_writer(&probe, false, writer_init(0, None, vec![]));
    writer.process_element(&change(1), None).unwrap();
    let messages = writer.prepare_snapshot_pre_barrier(1).unwrap();
    assert!(messages.is_empty());
    assert_eq!(probe.lock().unwrap().prepares, 1);
}

#[test]
fn barrier_flushes_then_emits_summary_and_committables() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().pending = vec![b"a".to_vec(), b"b".to_vec()];
    let mut writer = open_writer(&probe, true, writer_init(2, None, vec![]));
    writer.process_element(&change(1), None).unwrap();
    writer.process_element(&change(2), None).unwrap();
    let messages = writer.prepare_snapshot_pre_barrier(3).unwrap();
    assert_eq!(
        messages,
        vec![
            CommittableMessage::Summary {
                subtask: 2,
                checkpoint: 3,
                committables: 2,
            },
            CommittableMessage::Committable {
                subtask: 2,
                checkpoint: 3,
                committable: b"a".to_vec(),
            },
            CommittableMessage::Committable {
                subtask: 2,
                checkpoint: 3,
                committable: b"b".to_vec(),
            },
        ]
    );
    assert_eq!(probe.lock().unwrap().flushes, vec![false]);
}

#[test]
fn watermark_is_propagated_to_the_writer() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let mut writer = open_writer(&probe, true, writer_init(0, None, vec![]));
    writer.process_watermark(Watermark::new(7)).unwrap();
    writer.process_watermark(Watermark::new(9)).unwrap();
    assert_eq!(probe.lock().unwrap().watermarks, vec![7, 9]);
}

/// Flink `SinkWriterOperator`'s context: the element's timestamp, `null` for a record with none
/// or with `NO_TIMESTAMP`, and the watermark last seen, `Long.MIN_VALUE` before the first.
#[test]
fn the_write_context_carries_the_timestamp_and_the_current_watermark() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let mut writer = open_writer(&probe, false, writer_init(0, None, vec![]));
    writer.process_element(&change(1), Some(5)).unwrap();
    writer.process_element(&change(2), None).unwrap();
    writer
        .process_element(&change(3), Some(NO_TIMESTAMP))
        .unwrap();
    writer.process_watermark(Watermark::new(7)).unwrap();
    writer.process_element(&change(4), Some(8)).unwrap();
    writer.process_watermark(Watermark::new(9)).unwrap();
    writer.process_element(&change(5), Some(0)).unwrap();
    assert_eq!(
        probe.lock().unwrap().contexts,
        vec![
            (Some(5), i64::MIN),
            (None, i64::MIN),
            (None, i64::MIN),
            (Some(8), 7),
            (Some(0), 9),
        ]
    );
}

#[test]
fn end_of_input_emits_at_last_checkpoint_plus_one_in_batch_mode() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().pending = vec![b"tail".to_vec()];
    let mut writer = open_writer(&probe, true, writer_init(0, Some(4), vec![]));
    writer.process_element(&change(1), None).unwrap();
    let messages = writer.end_input().unwrap();
    assert_eq!(
        messages.first(),
        Some(&CommittableMessage::Summary {
            subtask: 0,
            checkpoint: 5,
            committables: 1,
        })
    );
    assert_eq!(probe.lock().unwrap().flushes, vec![true]);
}

#[test]
fn end_of_input_follows_the_last_barrier_checkpoint() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let mut writer = open_writer(&probe, true, writer_init(0, None, vec![]));
    probe.lock().unwrap().pending = vec![b"a".to_vec()];
    writer.prepare_snapshot_pre_barrier(7).unwrap();
    probe.lock().unwrap().pending = vec![b"b".to_vec()];
    assert_eq!(
        writer.end_input().unwrap().first(),
        Some(&CommittableMessage::Summary {
            subtask: 0,
            checkpoint: 8,
            committables: 1,
        })
    );
}

#[test]
fn end_of_input_does_not_commit_when_checkpointing_decides() {
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    // Flink's `isCheckpointingEnabled` and not batch mode: the final checkpoint commits.
    let mut op = CommitterOperator::new(
        StreamOperatorParameters::new(
            OperatorId::new(3),
            Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new())),
        ),
        Box::new(committer),
        0,
        false,
    );
    op.initialize_operator_state(&StateInitializationContext::new(
        None,
        DefaultOperatorStateBackend::new(),
    ))
    .unwrap();
    let mut op = CommitterHarness { op };
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"x")).unwrap();
    op.end_input().unwrap();
    assert!(attempts.lock().unwrap().is_empty());
    op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(attempts.lock().unwrap().len(), 1);
}

#[test]
fn second_end_of_input_is_a_no_op() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let mut writer = open_writer(&probe, true, writer_init(0, None, vec![]));
    writer.end_input().unwrap();
    assert!(writer.end_input().unwrap().is_empty());
    assert_eq!(probe.lock().unwrap().flushes, vec![true]);
}

#[test]
fn barrier_after_end_of_input_emits_nothing() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let mut writer = open_writer(&probe, true, writer_init(0, None, vec![]));
    writer.end_input().unwrap();
    assert!(writer.prepare_snapshot_pre_barrier(2).unwrap().is_empty());
    assert_eq!(probe.lock().unwrap().flushes, vec![true]);
}

#[test]
fn element_after_end_of_input_is_refused() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let mut writer = open_writer(&probe, true, writer_init(0, None, vec![]));
    writer.end_input().unwrap();
    assert!(writer.process_element(&change(1), None).is_err());
    assert_eq!(probe.lock().unwrap().writes, 0);
}

/// Committer whose behaviour is a closure over the request batch.
type Script = Box<dyn FnMut(&mut [CommitRequest]) -> Result<(), SinkError> + Send>;

struct ScriptedCommitter {
    script: Script,
    attempts: Arc<Mutex<Vec<Vec<Vec<u8>>>>>,
}

impl ScriptedCommitter {
    fn accept() -> Self {
        Self::with(|_| Ok(()))
    }
    fn with(
        script: impl FnMut(&mut [CommitRequest]) -> Result<(), SinkError> + Send + 'static,
    ) -> Self {
        Self {
            script: Box::new(script),
            attempts: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl Committer for ScriptedCommitter {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        self.attempts
            .lock()
            .unwrap()
            .push(requests.iter().map(|r| r.committable().to_vec()).collect());
        (self.script)(requests)
    }
}

/// Flink's `SinkV2CommitterOperatorTest` fixture.
struct CommitterHarness {
    op: CommitterOperator,
}

fn committer_operator(committer: Box<dyn Committer>, retries: u32) -> CommitterOperator {
    let output: Rc<RefCell<dyn Output<CommittableMessage>>> =
        Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new()));
    CommitterOperator::new(
        StreamOperatorParameters::new(OperatorId::new(3), output),
        committer,
        retries,
        true,
    )
}

/// A committer operator with no restored state, in batch mode.
fn committer_op(committer: ScriptedCommitter, retries: u32) -> CommitterHarness {
    committer_with_context(
        Box::new(committer),
        retries,
        &StateInitializationContext::new(None, DefaultOperatorStateBackend::new()),
    )
    .unwrap()
}

fn committer_with_context(
    committer: Box<dyn Committer>,
    retries: u32,
    context: &StateInitializationContext,
) -> Result<CommitterHarness, OperatorError> {
    let mut op = committer_operator(committer, retries);
    op.initialize_operator_state(context)?;
    Ok(CommitterHarness { op })
}

/// The context of a committer restored from `checkpoint` with `collector` as its state.
fn collector_context(
    collector: &CommittableCollector,
    checkpoint: i64,
) -> StateInitializationContext {
    let backend = DefaultOperatorStateBackend::new();
    backend
        .get_list_state(
            "streaming_committer_raw_states",
            Rc::new(CommittableCollectorSerializer::new()),
        )
        .add(collector)
        .unwrap();
    StateInitializationContext::new(Some(checkpoint), backend)
}

impl CommitterHarness {
    fn process_message(&mut self, message: CommittableMessage) -> Result<(), CollectorError> {
        self.op
            .process_element(&StreamRecord::new(message))
            .map_err(|error| {
                *error
                    .downcast::<CollectorError>()
                    .expect("a collector error")
            })
    }

    fn notify_checkpoint_complete(&mut self, checkpoint: i64) -> Result<(), OperatorError> {
        self.op.notify_checkpoint_complete(checkpoint)
    }

    fn end_input(&mut self) -> Result<(), OperatorError> {
        self.op.end_input()
    }

    /// What a checkpoint would write: the checkpoints still waiting to be committed.
    fn pending_checkpoints(&self) -> Vec<u64> {
        self.op.collector().checkpoints_up_to(u64::MAX)
    }
}

fn summary(subtask: usize, checkpoint: u64, committables: usize) -> CommittableMessage {
    CommittableMessage::Summary {
        subtask,
        checkpoint,
        committables,
    }
}

fn committable(subtask: usize, checkpoint: u64, bytes: &[u8]) -> CommittableMessage {
    CommittableMessage::Committable {
        subtask,
        checkpoint,
        committable: bytes.to_vec(),
    }
}

#[test]
fn checkpoint_with_missing_subtask_is_not_committed() {
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 0);
    op.process_message(summary(1, 1, 1)).unwrap();
    op.process_message(summary(2, 1, 2)).unwrap();
    op.process_message(committable(1, 1, b"x")).unwrap();
    op.process_message(committable(2, 1, b"y")).unwrap();
    assert!(op.notify_checkpoint_complete(1).is_err());
    assert!(attempts.lock().unwrap().is_empty());
}

#[test]
fn complete_checkpoint_commits_every_committable() {
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 0);
    op.process_message(summary(1, 1, 1)).unwrap();
    op.process_message(summary(2, 1, 2)).unwrap();
    op.process_message(committable(1, 1, b"3")).unwrap();
    op.process_message(committable(2, 1, b"4")).unwrap();
    op.process_message(committable(2, 1, b"5")).unwrap();
    op.notify_checkpoint_complete(1).unwrap();
    let attempts = attempts.lock().unwrap();
    assert_eq!(attempts.len(), 1);
    let mut seen = attempts[0].clone();
    seen.sort();
    assert_eq!(seen, vec![b"3".to_vec(), b"4".to_vec(), b"5".to_vec()]);
}

#[test]
fn duplicate_summary_is_rejected() {
    let mut op = committer_op(ScriptedCommitter::accept(), 0);
    op.process_message(summary(1, 1, 1)).unwrap();
    assert_eq!(
        op.process_message(summary(1, 1, 2)),
        Err(CollectorError::DuplicateSummary {
            checkpoint: 1,
            subtask: 1,
        })
    );
}

#[test]
fn committable_before_its_summary_is_rejected() {
    let mut op = committer_op(ScriptedCommitter::accept(), 0);
    assert_eq!(
        op.process_message(committable(0, 1, b"x")),
        Err(CollectorError::UnknownCheckpoint { checkpoint: 1 })
    );
    op.process_message(summary(0, 1, 1)).unwrap();
    assert_eq!(
        op.process_message(committable(5, 1, b"x")),
        Err(CollectorError::UnknownSubtask {
            checkpoint: 1,
            subtask: 5,
        })
    );
}

#[test]
fn more_committables_than_announced_are_rejected() {
    let mut op = committer_op(ScriptedCommitter::accept(), 0);
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"x")).unwrap();
    assert_eq!(
        op.process_message(committable(0, 1, b"y")),
        Err(CollectorError::TooManyCommittables {
            checkpoint: 1,
            subtask: 0,
        })
    );
}

#[test]
fn retry_later_is_attempted_again_until_retries_are_spent() {
    let mut first = true;
    let committer = ScriptedCommitter::with(move |requests| {
        for request in requests.iter_mut() {
            if std::mem::take(&mut first) {
                request.retry_later();
            }
        }
        Ok(())
    });
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 1);
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"x")).unwrap();
    op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(attempts.lock().unwrap().len(), 2);
    assert!(op.pending_checkpoints().is_empty());
}

#[test]
fn retries_exhausted_fails_the_checkpoint() {
    let committer = ScriptedCommitter::with(|requests| {
        for request in requests.iter_mut() {
            request.retry_later();
        }
        Ok(())
    });
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 2);
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"x")).unwrap();
    assert!(op.notify_checkpoint_complete(1).is_err());
    assert_eq!(attempts.lock().unwrap().len(), 3);
    assert_eq!(op.pending_checkpoints(), vec![1]);
}

#[test]
fn known_failure_is_counted_and_not_retried() {
    let committer = ScriptedCommitter::with(|requests| {
        requests[0].signal_failed_with_known_reason();
        Ok(())
    });
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 5);
    op.process_message(summary(0, 1, 2)).unwrap();
    op.process_message(committable(0, 1, b"bad")).unwrap();
    op.process_message(committable(0, 1, b"ok")).unwrap();
    op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(attempts.lock().unwrap().len(), 1);
    assert!(op.pending_checkpoints().is_empty());
}

/// The collector's own report: what Flink's `CheckpointCommittableManager` counts and the
/// post-commit emission (deferred) would carry.
#[test]
fn the_collector_counts_known_failures_and_already_committed_requests() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 2)).unwrap();
    collector.add_message(committable(0, 1, b"bad")).unwrap();
    collector.add_message(committable(0, 1, b"ok")).unwrap();
    let mut committer = ScriptedCommitter::with(|requests| {
        requests[0].signal_failed_with_known_reason();
        Ok(())
    });
    let report = collector.commit_checkpoint(1, &mut committer, 5).unwrap();
    assert_eq!((report.committed, report.failed), (1, 1));

    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 1)).unwrap();
    collector.add_message(committable(0, 1, b"x")).unwrap();
    let mut committer = ScriptedCommitter::with(|requests| {
        requests[0].signal_already_committed();
        Ok(())
    });
    let report = collector.commit_checkpoint(1, &mut committer, 0).unwrap();
    assert_eq!((report.committed, report.failed), (1, 0));
}

#[test]
fn already_committed_counts_as_committed() {
    let committer = ScriptedCommitter::with(|requests| {
        requests[0].signal_already_committed();
        Ok(())
    });
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 0);
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"x")).unwrap();
    op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(attempts.lock().unwrap().len(), 1);
    assert!(op.pending_checkpoints().is_empty());
}

#[test]
fn update_and_retry_replaces_the_committable() {
    let mut first = true;
    let committer = ScriptedCommitter::with(move |requests| {
        if std::mem::take(&mut first) {
            requests[0].update_and_retry_later(b"rewritten".to_vec());
        }
        Ok(())
    });
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 1);
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"original")).unwrap();
    op.notify_checkpoint_complete(1).unwrap();
    let attempts = attempts.lock().unwrap();
    assert_eq!(attempts[0], vec![b"original".to_vec()]);
    assert_eq!(attempts[1], vec![b"rewritten".to_vec()]);
}

#[test]
fn committer_error_fails_the_attempt() {
    let committer = ScriptedCommitter::with(|_| Err("external system unavailable".into()));
    let mut op = committer_op(committer, 3);
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"x")).unwrap();
    assert!(op.notify_checkpoint_complete(1).is_err());
}

#[test]
fn failed_attempt_keeps_its_committables_for_a_later_commit() {
    let mut fail_once = true;
    let committer = ScriptedCommitter::with(move |_| {
        if std::mem::take(&mut fail_once) {
            Err("external system unavailable".into())
        } else {
            Ok(())
        }
    });
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 0);
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"kept")).unwrap();
    assert!(op.notify_checkpoint_complete(1).is_err());
    op.notify_checkpoint_complete(1).unwrap();
    let attempts = attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[1], vec![b"kept".to_vec()]);
}

#[test]
fn notification_commits_only_checkpoints_up_to_its_id() {
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 0);
    for checkpoint in [1, 2] {
        op.process_message(summary(0, checkpoint, 1)).unwrap();
        op.process_message(committable(0, checkpoint, &[checkpoint as u8]))
            .unwrap();
    }
    op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(*attempts.lock().unwrap(), vec![vec![vec![1u8]]]);
    op.notify_checkpoint_complete(2).unwrap();
    assert_eq!(attempts.lock().unwrap().len(), 2);
}

#[test]
fn end_of_input_commits_everything_pending() {
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 0);
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"a")).unwrap();
    op.process_message(summary(0, 2, 1)).unwrap();
    op.process_message(committable(0, 2, b"b")).unwrap();
    op.end_input().unwrap();
    assert_eq!(attempts.lock().unwrap().len(), 2);
    assert!(op.pending_checkpoints().is_empty());
}

#[test]
fn restore_commits_checkpoints_up_to_the_restored_checkpoint() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 1)).unwrap();
    collector
        .add_message(committable(0, 1, b"restored"))
        .unwrap();
    collector.add_message(summary(0, 2, 1)).unwrap();
    collector.add_message(committable(0, 2, b"later")).unwrap();
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let op =
        committer_with_context(Box::new(committer), 0, &collector_context(&collector, 1)).unwrap();
    assert_eq!(*attempts.lock().unwrap(), vec![vec![b"restored".to_vec()]]);
    assert_eq!(op.pending_checkpoints(), vec![2]);
}

/// Flink `SinkV2CommitterOperatorTest.testEmitCommittables` at the chain level: the writer's
/// output is a chaining output into the committer, so the committables the writer emits are
/// the committer's input, with no test code in between.
#[test]
fn writer_messages_feed_the_committer_end_to_end() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().pending = vec![b"row-1".to_vec()];
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let committer_operator = Rc::new(RefCell::new(committer_operator(Box::new(committer), 0)));
    committer_operator
        .borrow_mut()
        .initialize_operator_state(&StateInitializationContext::new(
            None,
            DefaultOperatorStateBackend::new(),
        ))
        .unwrap();
    let input: Rc<RefCell<dyn Input<CommittableMessage>>> = committer_operator.clone();
    let output: Rc<RefCell<dyn Output<CommittableMessage>>> = Rc::new(RefCell::new(
        koral_runtime::chain::ChainingOutput::new(input),
    ));
    let mut writer = SinkWriterOperator::new(
        StreamOperatorParameters::new(OperatorId::new(2), output)
            .with_processing_time_service(Rc::new(TestProcessingTimeService::new())),
        Arc::new(FakeSink {
            probe: probe.clone(),
            committer: true,
        }),
        0,
        1,
        true,
    );
    writer
        .initialize_operator_state(&writer_context(None, &[]))
        .unwrap();
    writer.prepare_snapshot_pre_barrier(1).unwrap();
    committer_operator
        .borrow_mut()
        .notify_checkpoint_complete(1)
        .unwrap();
    assert_eq!(*attempts.lock().unwrap(), vec![vec![b"row-1".to_vec()]]);
}

/// A watermark passes the writer downstream, as `AbstractStreamOperator.processWatermark` does.
#[test]
fn the_writer_forwards_watermarks_and_statuses_downstream() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let mut writer = open_writer(&probe, true, writer_init(0, None, vec![]));
    writer.process_watermark(Watermark::new(7)).unwrap();
    writer
        .op
        .process_watermark_status(koral_runtime::watermarkstatus::WatermarkStatus::Idle)
        .unwrap();
    assert_eq!(
        writer.out.borrow().elements(),
        vec![
            StreamElement::Watermark(Watermark::new(7)),
            StreamElement::WatermarkStatus(koral_runtime::watermarkstatus::WatermarkStatus::Idle),
        ]
    );
}

#[test]
fn sink_writer_context_state_restores_writer_states() {
    use koral_runtime::coordination::JobId;
    use koral_runtime::state::{CheckpointStorage, JobManagerCheckpointStorage};

    let storage = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap();
    let location = storage.initialize_location_for_checkpoint(5).unwrap();
    let stream_factory = &*location;

    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().states = vec![b"offset-5".to_vec()];
    let context = StateInitializationContext::new(Some(5), DefaultOperatorStateBackend::new());
    let mut writer = writer_with_context(&probe, true, 0, &context);
    writer.snapshot_state(5).unwrap();
    let snapshot = context
        .operator_state_store()
        .snapshot(stream_factory)
        .unwrap()
        .expect("writer state is registered");

    let restored_backend = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    let restored_context = StateInitializationContext::new(Some(5), restored_backend);
    let restored_probe = Arc::new(Mutex::new(WriterProbe::default()));
    let _writer = writer_with_context(&restored_probe, true, 0, &restored_context);
    assert_eq!(
        restored_probe.lock().unwrap().inits[0].restored,
        vec![b"offset-5".to_vec()]
    );
}

#[test]
fn committer_context_state_restores_the_collector() {
    use koral_runtime::coordination::JobId;
    use koral_runtime::state::{CheckpointStorage, JobManagerCheckpointStorage};

    let storage = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap();
    let location = storage.initialize_location_for_checkpoint(1).unwrap();
    let stream_factory = &*location;

    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 1)).unwrap();
    collector
        .add_message(committable(0, 1, b"restored"))
        .unwrap();
    let context = collector_context(&collector, 1);

    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let mut op = committer_with_context(Box::new(committer), 0, &context).unwrap();
    assert_eq!(*attempts.lock().unwrap(), vec![vec![b"restored".to_vec()]]);
    assert!(op.pending_checkpoints().is_empty());

    op.process_message(summary(0, 2, 1)).unwrap();
    op.process_message(committable(0, 2, b"next")).unwrap();
    op.op
        .snapshot_operator_state(&FunctionSnapshotContext::new(2, 0))
        .unwrap();
    let snapshot = context
        .operator_state_store()
        .snapshot(stream_factory)
        .unwrap()
        .expect("committer state is registered");
    let restored_backend = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    let restored_context = StateInitializationContext::new(Some(2), restored_backend);
    let restored_committer = ScriptedCommitter::accept();
    let restored_attempts = restored_committer.attempts.clone();
    committer_with_context(Box::new(restored_committer), 0, &restored_context).unwrap();
    assert_eq!(
        *restored_attempts.lock().unwrap(),
        vec![vec![b"next".to_vec()]]
    );
}

/// The writer's restored checkpoint is the context's, not the caller's: the operator has no
/// other source.
#[test]
fn the_writer_takes_its_restored_checkpoint_from_the_context() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let context = writer_context(Some(5), &[b"state".to_vec()]);
    let _writer = writer_with_context(&probe, true, 0, &context);
    let probe = probe.lock().unwrap();
    assert_eq!(probe.inits[0].restored_checkpoint, Some(5));
    assert_eq!(probe.inits[0].restored, vec![b"state".to_vec()]);
}

#[test]
fn a_negative_restored_checkpoint_is_no_restored_checkpoint() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let _writer = writer_with_context(&probe, true, 0, &writer_context(Some(-1), &[]));
    assert_eq!(probe.lock().unwrap().inits[0].restored_checkpoint, None);
}

#[test]
fn committer_ignores_state_when_the_context_is_not_restored() {
    use koral_runtime::coordination::JobId;
    use koral_runtime::state::{CheckpointStorage, JobManagerCheckpointStorage};

    let storage = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap();
    let location = storage.initialize_location_for_checkpoint(1).unwrap();
    let stream_factory = &*location;

    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 1)).unwrap();
    collector
        .add_message(committable(0, 1, b"present"))
        .unwrap();
    let backend = DefaultOperatorStateBackend::new();
    backend
        .get_list_state(
            "streaming_committer_raw_states",
            Rc::new(CommittableCollectorSerializer::new()),
        )
        .add(&collector)
        .unwrap();
    for restored_checkpoint in [None, Some(-1)] {
        let context = StateInitializationContext::new(restored_checkpoint, {
            let backend = backend
                .snapshot(stream_factory)
                .unwrap()
                .expect("collector state");
            DefaultOperatorStateBackend::restore(Some(&backend)).unwrap()
        });
        let committer = ScriptedCommitter::accept();
        let attempts = committer.attempts.clone();
        let op = committer_with_context(Box::new(committer), 0, &context).unwrap();
        assert!(attempts.lock().unwrap().is_empty());
        assert!(op.pending_checkpoints().is_empty());
    }
}

struct FailingCloseCommitter {
    closed: Arc<Mutex<bool>>,
}

impl Committer for FailingCloseCommitter {
    fn commit(&mut self, _requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        Err("commit failed".into())
    }

    fn close(self: Box<Self>) -> Result<(), SinkError> {
        *self.closed.lock().unwrap() = true;
        Ok(())
    }
}

/// A restore that cannot re-commit fails the initialization; the task then closes the chain's
/// operators, and the committer is closed with the operator.
#[test]
fn a_committer_whose_recommit_fails_is_closed_with_its_operator() {
    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 1)).unwrap();
    collector.add_message(committable(0, 1, b"x")).unwrap();
    let closed = Arc::new(Mutex::new(false));
    let mut op = committer_operator(
        Box::new(FailingCloseCommitter {
            closed: closed.clone(),
        }),
        0,
    );
    assert!(
        op.initialize_operator_state(&collector_context(&collector, 1))
            .is_err()
    );
    assert!(!*closed.lock().unwrap(), "closing is the task's step");
    op.close().unwrap();
    assert!(*closed.lock().unwrap());
}

#[test]
fn a_writer_without_restore_starts_fresh() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let _writer = writer_with_context(&probe, true, 0, &writer_context(None, &[]));
    let probe = probe.lock().unwrap();
    assert_eq!(probe.inits[0].restored_checkpoint, None);
    assert!(probe.inits[0].restored.is_empty());
}

#[test]
fn committer_rejects_an_incomplete_batch_then_commits_after_the_last_committable() {
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 0);
    op.process_message(summary(0, 1, 2)).unwrap();
    op.process_message(committable(0, 1, b"first")).unwrap();
    assert!(op.notify_checkpoint_complete(1).is_err());
    assert!(attempts.lock().unwrap().is_empty());

    op.process_message(committable(0, 1, b"second")).unwrap();
    op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(attempts.lock().unwrap().len(), 1);
}

#[test]
fn corrupt_restored_collector_state_fails_the_initialization_and_the_committer_is_closed() {
    use koral_runtime::checkpoint::OperatorSubtaskState;
    use koral_runtime::state::{
        ByteStreamStateHandle, DefaultOperatorStateBackend, OperatorStateDistributionMode,
        OperatorStateMetaInfo, OperatorStatePartitions, OperatorStreamStateHandle,
        StateInitializationContext, write_operator_backend_serialization_proxy,
    };

    let name = "streaming_committer_raw_states";
    let element = vec![0, 0, 0, 0, 0, 0, 0, 3, 1, 2, 3]; // version 0 + bad collector bytes
    let mut data = write_operator_backend_serialization_proxy(&[(
        name.to_owned(),
        OperatorStateDistributionMode::SplitDistribute,
    )])
    .unwrap();
    let offset = data.len() as i64;
    data.extend_from_slice(&element);
    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        name,
        OperatorStateMetaInfo::new(vec![offset], OperatorStateDistributionMode::SplitDistribute),
    );
    let handle = Arc::new(OperatorStreamStateHandle::new(
        partitions,
        Arc::new(ByteStreamStateHandle::new("test", data)),
    ));
    let state = OperatorSubtaskState::new(Some(handle));
    let backend = DefaultOperatorStateBackend::restore(Some(&state)).unwrap();
    let context = StateInitializationContext::new(Some(1), backend);
    let closed = Arc::new(Mutex::new(false));
    let mut op = committer_operator(
        Box::new(FailingCloseCommitter {
            closed: closed.clone(),
        }),
        0,
    );
    assert!(op.initialize_operator_state(&context).is_err());
    op.close().unwrap();
    assert!(*closed.lock().unwrap());
}
