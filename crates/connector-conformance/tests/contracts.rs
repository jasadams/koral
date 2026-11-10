//! Flink-shaped sink conformance against an in-memory transactional model.
//! Tests drive only `koral_connector_api` traits, in the order the runtime calls them.
#[path = "support/transactional_sink.rs"]
mod transactional_sink;

use koral_connector_api::{Committer, CommitterInit, Sink, SinkError, SinkWriter, WriterInit};
use koral_runtime::{
    committable::{CommitReport, CommittableCollector, CommittableMessage},
    committer::CommitterOperator,
    jobgraph::OperatorId,
    operators::{Input, Output, StreamOperator, StreamOperatorParameters},
    state::{DefaultOperatorStateBackend, StateInitializationContext},
    streamrecord::StreamRecord,
    test_utils::CollectingOutput,
};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use transactional_sink::*;

/// Commit one checkpoint's committables through the real `CommitterOperator`.
fn commit_all(committer: Box<dyn Committer>, committables: Vec<Vec<u8>>) -> Result<(), SinkError> {
    let output: Rc<RefCell<dyn Output<CommittableMessage>>> =
        Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new()));
    let mut operator = CommitterOperator::new(
        StreamOperatorParameters::new(OperatorId::new(3), output),
        committer,
        MAX_RETRIES,
        true,
    );
    operator.initialize_operator_state(&StateInitializationContext::new(
        None,
        DefaultOperatorStateBackend::new(),
    ))?;
    operator.process_element(&StreamRecord::new(CommittableMessage::Summary {
        subtask: 0,
        checkpoint: 1,
        committables: committables.len(),
    }))?;
    for committable in committables {
        operator.process_element(&StreamRecord::new(CommittableMessage::Committable {
            subtask: 0,
            checkpoint: 1,
            committable,
        }))?;
    }
    operator.notify_checkpoint_complete(1)
}

/// What the committer's checkpoint manager counted for one checkpoint's committables. The
/// operator exposes no count: the post-commit emission that Flink reports it in is deferred.
fn commit_report(
    mut committer: Box<dyn Committer>,
    committables: Vec<Vec<u8>>,
) -> Result<CommitReport, SinkError> {
    let mut collector = CommittableCollector::default();
    collector.add_message(CommittableMessage::Summary {
        subtask: 0,
        checkpoint: 1,
        committables: committables.len(),
    })?;
    for committable in committables {
        collector.add_message(CommittableMessage::Committable {
            subtask: 0,
            checkpoint: 1,
            committable,
        })?;
    }
    collector.commit_checkpoint(1, committer.as_mut(), MAX_RETRIES)
}

fn new_external() -> Arc<Mutex<External>> {
    Arc::default()
}

fn sink_on(external: &Arc<Mutex<External>>, fault: Fault) -> TransactionalSink {
    TransactionalSink::with_fault(external.clone(), fault)
}

/// The context of an element with no timestamp before any watermark.
struct NoContext;

impl koral_connector_api::SinkWriterContext for NoContext {
    fn current_watermark(&self) -> i64 {
        i64::MIN
    }

    fn timestamp(&self) -> Option<i64> {
        None
    }
}

fn writer_of(
    sink: &TransactionalSink,
    subtask: usize,
    restored: Vec<Vec<u8>>,
) -> Box<dyn SinkWriter> {
    sink.create_writer(
        WriterInit {
            subtask,
            parallelism: 2,
            restored_checkpoint: (!restored.is_empty()).then_some(1),
            restored,
        },
        std::rc::Rc::new(koral_runtime::test_utils::TestProcessingTimeService::new()),
    )
    .unwrap()
}

fn committer_of(sink: &TransactionalSink) -> Box<dyn Committer> {
    sink.create_committer(CommitterInit {
        restored_checkpoint: None,
    })
    .unwrap()
    .unwrap()
}

/// `instanceof SupportsCommitter` agrees with `createCommitter`: a planner expands the sink into
/// a writer and a committer from the capability, before a committer exists.
#[test]
fn a_sink_with_a_committer_says_so_before_creating_it() {
    let sink = TransactionalSink::new(new_external());
    assert!(sink.as_supports_committer().is_some());
    assert!(
        sink.create_committer(CommitterInit {
            restored_checkpoint: None
        })
        .unwrap()
        .is_some()
    );
}

/// One checkpoint interval: write, flush(false), prepare_commit, as the barrier does.
fn checkpoint(writer: &mut dyn SinkWriter, rows: &[i64], ordinal: u128) -> Vec<Vec<u8>> {
    for change in changes(rows, ordinal) {
        writer.write(&change, &NoContext).unwrap();
    }
    writer.flush(false).unwrap();
    writer.prepare_commit().unwrap()
}

#[test]
fn write_prepare_commit_publishes_exactly_the_written_rows() {
    let external = new_external();
    let sink = TransactionalSink::new(external.clone());
    let mut writer = writer_of(&sink, 0, vec![]);
    for change in changes(&[1, 2], 1) {
        writer.write(&change, &NoContext).unwrap();
    }
    for change in changes(&[3], 3) {
        writer.write(&change, &NoContext).unwrap();
    }
    writer.flush(false).unwrap();
    let committables = writer.prepare_commit().unwrap();
    assert_eq!(committables.len(), 1);
    assert!(external.lock().unwrap().rows().is_empty());
    assert!(writer.prepare_commit().unwrap().is_empty());
    commit_all(committer_of(&sink), committables).unwrap();
    assert_eq!(external.lock().unwrap().rows(), vec![1, 2, 3]);
}

#[test]
fn committing_twice_does_not_duplicate_rows() {
    let external = new_external();
    let sink = TransactionalSink::new(external.clone());
    let committables = checkpoint(writer_of(&sink, 0, vec![]).as_mut(), &[1, 2], 1);
    commit_all(committer_of(&sink), committables.clone()).unwrap();
    // A restarted committer replays the same committables.
    commit_all(committer_of(&sink), committables).unwrap();
    assert_eq!(external.lock().unwrap().rows(), vec![1, 2]);
}

#[test]
fn restored_writer_state_round_trips_buffered_rows_and_batch_identity() {
    let external = new_external();
    let sink = TransactionalSink::new(external.clone());
    let mut first = writer_of(&sink, 0, vec![]);
    let mut committed = checkpoint(first.as_mut(), &[7], 1);
    for change in changes(&[7], 2) {
        first.write(&change, &NoContext).unwrap();
    }
    let states = first.snapshot_state(1).unwrap();
    drop(first);
    let mut second = writer_of(&sink, 0, states);
    second.flush(false).unwrap();
    let restored = second.prepare_commit().unwrap();
    assert_eq!(restored.len(), 1);
    // Same rows, so only a restored batch counter can make the identity differ.
    assert_ne!(committed, restored);
    committed.extend(restored);
    commit_all(committer_of(&sink), committed).unwrap();
    assert_eq!(external.lock().unwrap().rows(), vec![7, 7]);
}

#[test]
fn retry_then_success_publishes_once() {
    let external = new_external();
    let sink = sink_on(&external, Fault::RetryTimes(2));
    let committables = checkpoint(writer_of(&sink, 0, vec![]).as_mut(), &[5], 1);
    commit_all(committer_of(&sink), committables).unwrap();
    let published = external.lock().unwrap();
    assert_eq!(published.rows(), vec![5]);
    assert_eq!(published.commit_calls, 3);
}

#[test]
fn retries_exhausted_is_an_error_and_publishes_nothing() {
    let external = new_external();
    let sink = sink_on(&external, Fault::RetryTimes(i32::MAX));
    let committables = checkpoint(writer_of(&sink, 0, vec![]).as_mut(), &[5], 1);
    assert!(commit_all(committer_of(&sink), committables).is_err());
    let published = external.lock().unwrap();
    assert!(published.rows().is_empty());
    assert_eq!(
        published.commit_calls,
        usize::try_from(MAX_RETRIES).unwrap() + 1
    );
}

#[test]
fn known_failure_is_counted_and_not_retried() {
    let external = new_external();
    let sink = sink_on(&external, Fault::KnownFailure);
    let committables = checkpoint(writer_of(&sink, 0, vec![]).as_mut(), &[5], 1);
    let report = commit_report(committer_of(&sink), committables).unwrap();
    assert_eq!((report.committed, report.failed), (0, 1));
    let published = external.lock().unwrap();
    assert_eq!(published.commit_calls, 1);
    assert!(published.rows().is_empty());
}

#[test]
fn unknown_error_return_fails_the_attempt() {
    let external = new_external();
    let sink = sink_on(&external, Fault::UnknownError);
    let committables = checkpoint(writer_of(&sink, 0, vec![]).as_mut(), &[5], 1);
    assert!(commit_all(committer_of(&sink), committables).is_err());
    assert!(external.lock().unwrap().rows().is_empty());
}

#[test]
fn update_and_retry_later_publishes_the_rewritten_committable() {
    let external = new_external();
    let rewritten = encode_committable(0, 9, &[5]);
    let sink = sink_on(&external, Fault::RewriteTo(rewritten.clone()));
    let committables = checkpoint(writer_of(&sink, 0, vec![]).as_mut(), &[5], 1);
    assert_ne!(committables[0], rewritten);
    commit_all(committer_of(&sink), committables).unwrap();
    let published = external.lock().unwrap();
    assert_eq!(published.rows(), vec![5]);
    assert_eq!(published.committables(), vec![rewritten]);
}

#[test]
fn subtasks_publish_disjoint_committables() {
    let external = new_external();
    let sink = TransactionalSink::new(external.clone());
    let mut committables = checkpoint(writer_of(&sink, 0, vec![]).as_mut(), &[10], 1);
    committables.extend(checkpoint(writer_of(&sink, 1, vec![]).as_mut(), &[11], 1));
    commit_all(committer_of(&sink), committables).unwrap();
    assert_eq!(external.lock().unwrap().rows(), vec![10, 11]);
}
