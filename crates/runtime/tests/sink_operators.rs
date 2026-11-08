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
    committable::{CollectorError, CommittableCollector, CommittableMessage},
    committer::CommitterOperator,
    sink_writer::SinkWriterOperator,
};
use koral_types::*;
use std::sync::{Arc, Mutex};

fn batch(values: &[i64]) -> ChangeBatch {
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
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )
    .unwrap();
    let changes = (0..values.len())
        .map(|i| AcceptedChange {
            id: LogicalChangeId(i as u128),
            trigger: TriggerContext::Single {
                origin: ComponentId(1),
                clock: EventClock {
                    timeline: TimelineId(1),
                    timestamp_nanos: 3,
                },
            },
            order: LogicalOrder(i as u128),
            transitions: vec![RowTransition {
                row_id: LogicalRowId(i as u128),
                before: None,
                after: Some(RowImage {
                    value: RowRef { batch: 0, row: i },
                    original_clock: Some(EventClock {
                        timeline: TimelineId(1),
                        timestamp_nanos: 3,
                    }),
                    order: LogicalOrder(i as u128),
                }),
            }],
        })
        .collect();
    ChangeBatch::new(schema, vec![rows], changes).unwrap()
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
        _batch: &ChangeBatch,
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

fn open_writer(
    probe: &Arc<Mutex<WriterProbe>>,
    committer: bool,
    init: WriterInit,
) -> SinkWriterOperator {
    let sink = FakeSink {
        probe: probe.clone(),
        committer,
    };
    SinkWriterOperator::open(
        &sink,
        init,
        committer,
        std::rc::Rc::new(koral_runtime::test_utils::TestProcessingTimeService::new()),
    )
    .unwrap()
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
    writer.process_element(&batch(&[1]), None).unwrap();
    let messages = writer.prepare_snapshot_pre_barrier(1).unwrap();
    assert!(messages.is_empty());
    assert_eq!(probe.lock().unwrap().prepares, 1);
}

#[test]
fn barrier_flushes_then_emits_summary_and_committables() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().pending = vec![b"a".to_vec(), b"b".to_vec()];
    let mut writer = open_writer(&probe, true, writer_init(2, None, vec![]));
    writer.process_element(&batch(&[1, 2]), None).unwrap();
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
    writer.process_element(&batch(&[1]), Some(5)).unwrap();
    writer.process_element(&batch(&[2]), None).unwrap();
    writer
        .process_element(&batch(&[3]), Some(NO_TIMESTAMP))
        .unwrap();
    writer.process_watermark(Watermark::new(7)).unwrap();
    writer.process_element(&batch(&[4]), Some(8)).unwrap();
    writer.process_watermark(Watermark::new(9)).unwrap();
    writer.process_element(&batch(&[5]), Some(0)).unwrap();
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
    writer.process_element(&batch(&[1]), None).unwrap();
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
    let mut op = CommitterOperator::open(Box::new(committer), 0, false, None).unwrap();
    op.process_message(summary(0, 1, 1)).unwrap();
    op.process_message(committable(0, 1, b"x")).unwrap();
    assert_eq!(op.end_input().unwrap().committed, 0);
    assert!(attempts.lock().unwrap().is_empty());
    assert_eq!(op.notify_checkpoint_complete(1).unwrap().committed, 1);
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
    assert!(writer.process_element(&batch(&[1]), None).is_err());
    assert_eq!(probe.lock().unwrap().writes, 0);
}

#[test]
fn snapshot_state_returns_writer_states() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().states = vec![b"offset-5".to_vec()];
    let mut writer = open_writer(&probe, true, writer_init(0, None, vec![]));
    assert_eq!(
        writer.snapshot_state(5).unwrap(),
        vec![b"offset-5".to_vec()]
    );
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

fn committer_op(committer: ScriptedCommitter, retries: u32) -> CommitterOperator {
    CommitterOperator::open(Box::new(committer), retries, true, None).unwrap()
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
    let report = op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(report.committed, 3);
    assert_eq!(report.failed, 0);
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
    let report = op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(report.committed, 1);
    assert_eq!(attempts.lock().unwrap().len(), 2);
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
    assert_eq!(op.snapshot_state().checkpoints_up_to(u64::MAX), vec![1]);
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
    let report = op.notify_checkpoint_complete(1);
    assert_eq!(attempts.lock().unwrap().len(), 1);
    let report = report.unwrap();
    assert_eq!((report.committed, report.failed), (1, 1));
    assert!(op.snapshot_state().checkpoints_up_to(u64::MAX).is_empty());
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
    let report = op.notify_checkpoint_complete(1).unwrap();
    assert_eq!(report.committed, 1);
    assert_eq!(attempts.lock().unwrap().len(), 1);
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
    assert_eq!(op.notify_checkpoint_complete(1).unwrap().committed, 1);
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
    assert_eq!(op.notify_checkpoint_complete(1).unwrap().committed, 1);
    assert_eq!(*attempts.lock().unwrap(), vec![vec![vec![1u8]]]);
    assert_eq!(op.notify_checkpoint_complete(2).unwrap().committed, 1);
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
    assert_eq!(op.end_input().unwrap().committed, 2);
    assert_eq!(attempts.lock().unwrap().len(), 2);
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
    let op = CommitterOperator::open(Box::new(committer), 0, true, Some((collector, 1))).unwrap();
    assert_eq!(*attempts.lock().unwrap(), vec![vec![b"restored".to_vec()]]);
    assert_eq!(op.snapshot_state().checkpoints_up_to(u64::MAX), vec![2]);
}

#[test]
fn writer_messages_feed_the_committer_end_to_end() {
    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().pending = vec![b"row-1".to_vec()];
    let mut writer = open_writer(&probe, true, writer_init(0, None, vec![]));
    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let mut op = committer_op(committer, 0);
    for message in writer.prepare_snapshot_pre_barrier(1).unwrap() {
        op.process_message(message).unwrap();
    }
    assert_eq!(op.notify_checkpoint_complete(1).unwrap().committed, 1);
    assert_eq!(*attempts.lock().unwrap(), vec![vec![b"row-1".to_vec()]]);
}

#[test]
fn sink_writer_context_state_restores_writer_states() {
    use koral_runtime::coordination::JobId;
    use koral_runtime::state::{
        CheckpointStorage, DefaultOperatorStateBackend, JobManagerCheckpointStorage,
        StateInitializationContext,
    };

    let storage = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap();
    let location = storage.initialize_location_for_checkpoint(5).unwrap();
    let stream_factory = &*location;

    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    probe.lock().unwrap().states = vec![b"offset-5".to_vec()];
    let backend = DefaultOperatorStateBackend::new();
    let context = StateInitializationContext::new(Some(5), backend);
    let sink = FakeSink {
        probe: probe.clone(),
        committer: true,
    };
    let mut writer = SinkWriterOperator::open_with_context(
        &sink,
        writer_init(0, Some(5), vec![]),
        true,
        std::rc::Rc::new(koral_runtime::test_utils::TestProcessingTimeService::new()),
        &context,
    )
    .unwrap();
    writer.snapshot_state_to_context(5).unwrap();
    let snapshot = context
        .operator_state_store()
        .snapshot(stream_factory)
        .unwrap()
        .expect("writer state is registered");

    let restored_backend = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    let restored_context = StateInitializationContext::new(Some(5), restored_backend);
    let restored_probe = Arc::new(Mutex::new(WriterProbe::default()));
    let restored_sink = FakeSink {
        probe: restored_probe.clone(),
        committer: true,
    };
    let _writer = SinkWriterOperator::open_with_context(
        &restored_sink,
        writer_init(0, Some(5), vec![]),
        true,
        std::rc::Rc::new(koral_runtime::test_utils::TestProcessingTimeService::new()),
        &restored_context,
    )
    .unwrap();
    assert_eq!(
        restored_probe.lock().unwrap().inits[0].restored,
        vec![b"offset-5".to_vec()]
    );
}

#[test]
fn committer_context_state_restores_the_collector() {
    use koral_runtime::committable::CommittableCollectorSerializer;
    use koral_runtime::coordination::JobId;
    use koral_runtime::state::{
        CheckpointStorage, DefaultOperatorStateBackend, JobManagerCheckpointStorage,
        StateInitializationContext,
    };
    use std::rc::Rc;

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
    let backend = DefaultOperatorStateBackend::new();
    backend
        .get_list_state(
            "streaming_committer_raw_states",
            Rc::new(CommittableCollectorSerializer::new()),
        )
        .add(&collector)
        .unwrap();
    let context = StateInitializationContext::new(Some(1), backend);

    let committer = ScriptedCommitter::accept();
    let attempts = committer.attempts.clone();
    let mut op =
        CommitterOperator::open_with_context(Box::new(committer), 0, true, &context).unwrap();
    assert_eq!(*attempts.lock().unwrap(), vec![vec![b"restored".to_vec()]]);
    assert!(op.snapshot_state().checkpoints_up_to(u64::MAX).is_empty());

    op.process_message(summary(0, 2, 1)).unwrap();
    op.process_message(committable(0, 2, b"next")).unwrap();
    op.snapshot_state_to_context().unwrap();
    let snapshot = context
        .operator_state_store()
        .snapshot(stream_factory)
        .unwrap()
        .expect("committer state is registered");
    let restored_backend = DefaultOperatorStateBackend::restore(Some(&snapshot)).unwrap();
    let restored_context = StateInitializationContext::new(Some(2), restored_backend);
    let restored_committer = ScriptedCommitter::accept();
    let restored_attempts = restored_committer.attempts.clone();
    CommitterOperator::open_with_context(Box::new(restored_committer), 0, true, &restored_context)
        .unwrap();
    assert_eq!(
        *restored_attempts.lock().unwrap(),
        vec![vec![b"next".to_vec()]]
    );
}

#[test]
fn writer_context_checkpoint_overrides_the_caller_init() {
    use koral_runtime::state::{DefaultOperatorStateBackend, StateInitializationContext};

    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let sink = FakeSink {
        probe: probe.clone(),
        committer: true,
    };
    let backend = DefaultOperatorStateBackend::new();
    let context = StateInitializationContext::new(Some(5), backend);
    let _writer = SinkWriterOperator::open_with_context(
        &sink,
        writer_init(0, Some(9), vec![]),
        true,
        std::rc::Rc::new(koral_runtime::test_utils::TestProcessingTimeService::new()),
        &context,
    )
    .unwrap();
    assert_eq!(probe.lock().unwrap().inits[0].restored_checkpoint, Some(5));
}

#[test]
fn committer_ignores_state_when_the_context_is_not_restored() {
    use koral_runtime::committable::CommittableCollectorSerializer;
    use koral_runtime::coordination::JobId;
    use koral_runtime::state::{
        CheckpointStorage, DefaultOperatorStateBackend, JobManagerCheckpointStorage,
        StateInitializationContext,
    };
    use std::rc::Rc;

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
        let op =
            CommitterOperator::open_with_context(Box::new(committer), 0, true, &context).unwrap();
        assert!(attempts.lock().unwrap().is_empty());
        assert!(op.snapshot_state().checkpoints_up_to(u64::MAX).is_empty());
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

#[test]
fn committer_context_closes_the_committer_when_recommit_fails() {
    use koral_runtime::committable::CommittableCollectorSerializer;
    use koral_runtime::state::{DefaultOperatorStateBackend, StateInitializationContext};
    use std::rc::Rc;

    let mut collector = CommittableCollector::default();
    collector.add_message(summary(0, 1, 1)).unwrap();
    collector.add_message(committable(0, 1, b"x")).unwrap();
    let backend = DefaultOperatorStateBackend::new();
    backend
        .get_list_state(
            "streaming_committer_raw_states",
            Rc::new(CommittableCollectorSerializer::new()),
        )
        .add(&collector)
        .unwrap();
    let context = StateInitializationContext::new(Some(1), backend);
    let closed = Arc::new(Mutex::new(false));
    let result = CommitterOperator::open_with_context(
        Box::new(FailingCloseCommitter {
            closed: closed.clone(),
        }),
        0,
        true,
        &context,
    );
    assert!(result.is_err());
    assert!(*closed.lock().unwrap());
}

#[test]
fn writer_context_without_restore_clears_the_caller_checkpoint_and_state() {
    use koral_runtime::state::{DefaultOperatorStateBackend, StateInitializationContext};

    let probe = Arc::new(Mutex::new(WriterProbe::default()));
    let sink = FakeSink {
        probe: probe.clone(),
        committer: true,
    };
    let context = StateInitializationContext::new(None, DefaultOperatorStateBackend::new());
    let _writer = SinkWriterOperator::open_with_context(
        &sink,
        writer_init(0, Some(9), vec![b"caller".to_vec()]),
        true,
        std::rc::Rc::new(koral_runtime::test_utils::TestProcessingTimeService::new()),
        &context,
    )
    .unwrap();
    let inits = probe.lock().unwrap();
    assert_eq!(inits.inits[0].restored_checkpoint, None);
    assert!(inits.inits[0].restored.is_empty());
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
    assert_eq!(op.notify_checkpoint_complete(1).unwrap().committed, 2);
    assert_eq!(attempts.lock().unwrap().len(), 1);
}

#[test]
fn committer_context_closes_the_committer_on_corrupt_restored_state() {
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
    let result = CommitterOperator::open_with_context(
        Box::new(FailingCloseCommitter {
            closed: closed.clone(),
        }),
        0,
        true,
        &context,
    );
    assert!(result.is_err());
    assert!(*closed.lock().unwrap());
}
