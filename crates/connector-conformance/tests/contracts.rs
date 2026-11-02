#[path = "support/authoring.rs"]
mod authoring;
#[path = "support/foundation.rs"]
mod foundation;
#[path = "support/foundation_identity.rs"]
mod foundation_identity;
#[path = "support/public_driver.rs"]
mod public_driver;
#[path = "support/review_regressions.rs"]
mod review_regressions;
#[path = "support/snapshot.rs"]
mod snapshot;
mod support;
use arrow_array::{
    Array, Decimal128Array, ListArray, RecordBatch, StringArray, StructArray, types::Int64Type,
};
use arrow_schema::{DataType, Field, Schema};
use koral_checkpoint::*;
use koral_connector_api::{format::*, *};
use koral_operator_api::*;
use koral_types::*;
use std::{
    sync::{Arc, atomic::Ordering},
    task::{Context, Poll},
};
use support::*;

fn ready(p: &mut dyn Participant, cx: &mut Context<'_>) {
    assert!(matches!(p.poll_notice(cx), Poll::Ready(Ok(Notice::Ready))));
}
fn accepted<T: std::fmt::Debug>(result: Submit<T>) {
    assert!(matches!(result, Submit::Accepted(_)), "{result:?}");
}
fn decision(
    client: &mut Decisions<store::Store>,
    request: StoreRequest,
    cx: &mut Context<'_>,
) -> Result<Decision, StoreFailure> {
    client.submit(request).unwrap();
    assert!(client.poll(cx).is_pending());
    match client.poll(cx) {
        Poll::Ready(r) => r,
        _ => panic!("explicit model storage completion"),
    }
}
fn publish(
    client: &mut Decisions<store::Store>,
    owner: Owner,
    checkpoint: CheckpointId,
    predecessor: Option<CheckpointId>,
    source: Option<&SourceRecovery>,
    prepared: Option<&PreparedSink>,
    cx: &mut Context<'_>,
) -> (PublicationProof, Vec<CommitAuthorization>) {
    let mut records = vec![];
    let mut keys = vec![];
    if let Some(s) = source {
        records.push(ParticipantRecord::Source(s.clone()));
    }
    if let Some(p) = prepared {
        records.push(ParticipantRecord::Writer(p.writer_state.clone()));
        keys.extend(p.committables.iter().cloned());
    }
    let publication =
        Publication::new(owner, checkpoint, predecessor, records, keys, MANIFEST).unwrap();
    match decision(client, StoreRequest::Publish(publication), cx).unwrap() {
        Decision::Published {
            proof,
            authorizations,
            ..
        } => (proof, authorizations),
        _ => panic!("published"),
    }
}
fn capture(source: &mut dyn SourceReader, cp: u128, cx: &mut Context<'_>) -> SourceCaptured {
    accepted(
        source.submit_control(SourceCommand::Capture(CaptureRequest {
            operation: OperationId(cp * 10),
            checkpoint: CheckpointId(cp),
        })),
    );
    match source.poll_notice(cx) {
        Poll::Ready(Ok(Notice::SourceCaptured { capture, .. })) => capture,
        other => panic!("{other:?}"),
    }
}
fn release_source(
    source: &mut dyn SourceReader,
    cp: u128,
    proof: PublicationProof,
    cx: &mut Context<'_>,
) {
    accepted(source.submit_control(SourceCommand::Release {
        operation: OperationId(cp * 10 + 1),
        release: CaptureRelease::Published {
            checkpoint: CheckpointId(cp),
            proof,
        },
    }));
    assert!(matches!(
        source.poll_notice(cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
}
fn prepare(writer: &mut dyn SinkWriter, cp: u128, cx: &mut Context<'_>) -> PreparedSink {
    accepted(writer.submit_control(WriterCommand::Prepare {
        request: CaptureRequest {
            operation: OperationId(100 + cp),
            checkpoint: CheckpointId(cp),
        },
        preparation: PreparationId(cp),
    }));
    match writer.poll_notice(cx) {
        Poll::Ready(Ok(Notice::Prepared { prepared, .. })) => prepared,
        other => panic!("{other:?}"),
    }
}
fn write(writer: &mut dyn SinkWriter, rows: &[i64], sequence: u128, credit: &mut RowCredit) {
    accepted(writer.submit_write(WriteInput {
        operation: OperationId(sequence),
        sequence: DeliverySeq(sequence),
        changes: credit.lease(batch(rows, sequence)).unwrap(),
    }));
}
// Test-only alignment oracle: notification is not downstream acceptance.
#[derive(Default)]
struct AcceptedQueue {
    rows: std::collections::VecDeque<(DeliverySeq, LeasedBatch)>,
    delivered: DeliverySeq,
}
impl AcceptedQueue {
    fn push(&mut self, sequence: DeliverySeq, changes: LeasedBatch) {
        assert!(self.rows.back().is_none_or(|(last, _)| *last < sequence));
        self.rows.push_back((sequence, changes));
    }
    fn align(&self, barrier: &Barrier) -> Result<(), Invalid> {
        if self
            .rows
            .iter()
            .any(|(sequence, _)| *sequence <= barrier.through)
            || self.delivered < barrier.through
        {
            return Err(Invalid::State);
        }
        Ok(())
    }
    fn process(&mut self) {
        let (sequence, changes) = self.rows.pop_front().unwrap();
        self.delivered = sequence;
        drop(changes);
    }
}

fn source_suite(f: &dyn Fixture) {
    let (counter, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let store = store::Store::default();
    store.fence(owner(1));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let mut credit = RowCredit::new(4);
    let mut zero = RowCredit::new(0);
    assert!(source.poll_output(&mut cx, &mut zero).is_pending());
    let first = capture(source.as_mut(), 1, &mut cx);
    assert_eq!(first.barrier.through, DeliverySeq(0));
    f.signal_input();
    assert!(counter.0.load(Ordering::SeqCst) > 0);
    assert!(source.poll_output(&mut cx, &mut credit).is_pending()); // cut is paused
    let (proof, _) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        Some(&first.state),
        None,
        &mut cx,
    );
    release_source(source.as_mut(), 1, proof, &mut cx);
    assert!(source.poll_output(&mut cx, &mut credit).is_pending()); // only partial format record
    assert_eq!(credit.used(), 0);
    let partial = capture(source.as_mut(), 2, &mut cx);
    assert_eq!(partial.barrier.through, DeliverySeq(0));
    let (_proof, _) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(2),
        Some(CheckpointId(1)),
        Some(&partial.state),
        None,
        &mut cx,
    );
    drop(source);
    drop(first);
    drop(partial);
    drop(_proof);
    drop(decisions); // cold instances, no live reader/decoder is retained
    store.fence(owner(2));
    let mut fresh_decisions = Decisions::new(store.crash_clone());
    let mut recovered = match decision(
        &mut fresh_decisions,
        StoreRequest::Recover {
            owner: owner(2),
            bounds: RESTART,
        },
        &mut cx,
    )
    .unwrap()
    {
        Decision::Recovered(r) => r,
        _ => panic!(),
    };
    let permit = restore_permit(&mut recovered, ActorRole::Source);
    let restored = recovered
        .selected
        .unwrap()
        .participants()
        .iter()
        .find_map(|p| match p {
            ParticipantRecord::Source(s) => Some(s.clone()),
            _ => None,
        })
        .unwrap();
    let mut source = f.source_with_permit(owner(2), Some(restored), Some(permit));
    ready(source.as_mut(), &mut cx);
    let mut observed = vec![];
    let mut previous = DeliverySeq(0);
    let mut ended = false;
    for _ in 0..5 {
        f.signal_input();
        match source.poll_output(&mut cx, &mut credit) {
            Poll::Ready(Ok(SourceOutput::Data { sequence, changes })) => {
                assert!(sequence > previous);
                previous = sequence;
                assert_eq!(
                    changes.batch().changes()[0].trigger,
                    TriggerContext::Single {
                        origin: ComponentId(1),
                        clock: EventClock {
                            timeline: TimelineId(1),
                            timestamp_nanos: 3
                        }
                    }
                );
                observed.extend(values(changes.batch()));
                // Accepted output owns rows until processing, even during capture.
                assert!(credit.used() > 0);
                let cut = capture(source.as_mut(), 3 + sequence.0, &mut cx);
                assert_eq!(cut.barrier.through, sequence);
                assert!(source.poll_output(&mut cx, &mut zero).is_pending());
                // Driver cannot route barrier until its accepted queue through this
                // sequence is processed; capture notification alone is not alignment.
                let mut accepted_queue = AcceptedQueue {
                    delivered: DeliverySeq(sequence.0 - 1),
                    ..Default::default()
                };
                accepted_queue.push(sequence, changes);
                assert!(accepted_queue.align(&cut.barrier).is_err());
                accepted_queue.process();
                assert!(accepted_queue.align(&cut.barrier).is_ok());
                assert_eq!(credit.used(), 0);
                let cp = cut.barrier.checkpoint;
                let predecessor = store.persistent.lock().unwrap().frontier;
                let (proof, _) = publish(
                    &mut fresh_decisions,
                    owner(2),
                    cp,
                    predecessor,
                    Some(&cut.state),
                    None,
                    &mut cx,
                );
                release_source(source.as_mut(), cp.0, proof, &mut cx);
            }
            Poll::Ready(Ok(SourceOutput::End { sequence })) => {
                assert!(sequence > previous);
                ended = true;
                break;
            }
            Poll::Pending => {
                assert_eq!(observed, vec![12, 3]);
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(observed, vec![12, 3]);
    assert_eq!(ended, f.expected_boundedness() == Boundedness::Bounded);
    if ended {
        assert!(matches!(
            source.submit_control(SourceCommand::Finish(OperationId(999))),
            Submit::Refused { .. }
        ));
        let final_cut = capture(source.as_mut(), 20, &mut cx);
        let predecessor = store.persistent.lock().unwrap().frontier;
        let (proof, _) = publish(
            &mut fresh_decisions,
            owner(2),
            CheckpointId(20),
            predecessor,
            Some(&final_cut.state),
            None,
            &mut cx,
        );
        release_source(source.as_mut(), 20, proof, &mut cx);
        accepted(source.submit_control(SourceCommand::Finish(OperationId(999))));
    } else {
        source.request_cancel(CancelReason::Requested);
    }
    assert!(matches!(
        source.poll_closed(&mut cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
    assert!(matches!(
        source.poll_output(&mut cx, &mut zero),
        Poll::Ready(Err(Refusal::Closed))
    ));
    assert!(matches!(
        source.submit_control(SourceCommand::Capture(CaptureRequest {
            operation: OperationId(1000),
            checkpoint: CheckpointId(21)
        })),
        Submit::Refused { .. }
    ));
}

fn writer_suite(f: &dyn Fixture) {
    let (counter, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let store = store::Store::default();
    store.fence(owner(1));
    f.fence(owner(1));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(8);
    write(writer.as_mut(), &[5, 6], 1, &mut credit);
    assert_eq!(credit.used(), 2);
    assert!(writer.poll_notice(&mut cx).is_pending());
    let input = WriteInput {
        operation: OperationId(2),
        sequence: DeliverySeq(2),
        changes: credit.lease(batch(&[7], 2)).unwrap(),
    };
    let retry = match writer.submit_write(input) {
        Submit::Busy(input) => input,
        other => panic!("{other:?}"),
    };
    assert_eq!(values(retry.changes.batch()), vec![7]);
    assert_eq!(retry.operation, OperationId(2));
    f.complete_write();
    assert!(counter.0.load(Ordering::SeqCst) > 0);
    assert_eq!(credit.used(), 1);
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(OperationId(1))))
    ));
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    let retry = match writer.submit_write(retry) {
        Submit::Refused {
            input,
            reason: Refusal::NotReady,
        } => input,
        other => panic!("{other:?}"),
    };
    assert_eq!(credit.used(), 1);
    drop(retry);
    assert_eq!(credit.used(), 0);
    match f.commitment() {
        Commitment::RecoverableMarker => assert_eq!(f.visible(), vec![5, 6]),
        Commitment::RecoverableTransaction => assert!(f.visible().is_empty()),
        _ => panic!("model commitment"),
    }
    let (proof, auth) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&prepared),
        &mut cx,
    );
    assert!(EpochRelease::new(proof, &[]).is_err());
    let material = prepared.committables[0].clone();
    let key = material.key();
    assert!(store.retained(&key));
    assert!(auth[0].validate(&material, owner(2)).is_err());
    let mut committer = f.committer(owner(1));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(501),
        resolution: Resolution::Commit {
            material: material.clone(),
            authorization: auth[0].clone(),
        },
    }));
    assert!(committer.poll_notice(&mut cx).is_pending());
    f.complete_resolution(true);
    assert!(matches!(
        committer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved {
            resolution: CommitResolution::Retryable,
            ..
        }))
    ));
    assert_eq!(f.visible(), vec![5, 6]);
    assert_eq!(f.completed_transactions(), 1);
    drop(writer);
    drop(committer);
    drop(decisions);
    drop(prepared);
    drop(material);
    drop(auth);
    assert!(store.retained(&key));
    assert_eq!(f.resources(), 0);
    // Published pending material survives dropped handles and a fresh owner fence.
    store.fence(owner(2));
    f.fence(owner(2));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut recovered = match decision(
        &mut decisions,
        StoreRequest::Recover {
            owner: owner(2),
            bounds: RESTART,
        },
        &mut cx,
    )
    .unwrap()
    {
        Decision::Recovered(recovered) => recovered,
        _ => panic!(),
    };
    let permit = restore_permit(&mut recovered, ActorRole::Writer);
    let proof = recovered.proof.unwrap();
    let selected = recovered.selected.unwrap();
    let restored = selected
        .participants()
        .iter()
        .find_map(|p| match p {
            ParticipantRecord::Writer(s) => Some(s.clone()),
            _ => None,
        })
        .unwrap();
    let material = recovered.commits[0].material.clone();
    let auth: Vec<_> = recovered
        .commits
        .into_iter()
        .map(|c| c.authorization)
        .collect();
    let mut writer = f.writer_with_permit(
        owner(2),
        Some(restored),
        vec![material.clone()],
        Some(permit),
    );
    assert!(writer.poll_notice(&mut cx).is_pending());
    assert_eq!(writer.status(), Lifecycle::Prepared);
    let input = WriteInput {
        operation: OperationId(2),
        sequence: DeliverySeq(2),
        changes: credit.lease(batch(&[7], 2)).unwrap(),
    };
    let retry = match writer.submit_write(input) {
        Submit::Refused { input, .. } => input,
        other => panic!("{other:?}"),
    };
    let mut committer = f.committer(owner(2));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(502),
        resolution: Resolution::Commit {
            material: material.clone(),
            authorization: auth[0].clone(),
        },
    }));
    f.complete_resolution(false);
    assert!(matches!(
        committer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved {
            resolution: CommitResolution::AlreadyCommitted,
            ..
        }))
    ));
    let ack = match decision(
        &mut decisions,
        StoreRequest::Acknowledge {
            owner: owner(2),
            key: key.clone(),
        },
        &mut cx,
    )
    .unwrap()
    {
        Decision::Acknowledged(ack) => ack,
        _ => panic!(),
    };
    assert!(!store.retained(&key));
    accepted(writer.submit_control(WriterCommand::Release {
        operation: OperationId(201),
        checkpoint: CheckpointId(1),
        evidence: EpochRelease::new(proof, &[ack]).unwrap(),
    }));
    ready(writer.as_mut(), &mut cx);
    accepted(writer.submit_write(retry));
    f.complete_write();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    assert!(matches!(
        writer.submit_control(WriterCommand::Finish(OperationId(899))),
        Submit::Refused { .. }
    ));
    // A second complete epoch on the same live writer proves explicit continuation.
    let second = prepare(writer.as_mut(), 2, &mut cx);
    let (proof, auth) = publish(
        &mut decisions,
        owner(2),
        CheckpointId(2),
        Some(CheckpointId(1)),
        None,
        Some(&second),
        &mut cx,
    );
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(503),
        resolution: Resolution::Commit {
            material: second.committables[0].clone(),
            authorization: auth[0].clone(),
        },
    }));
    f.complete_resolution(false);
    assert!(matches!(
        committer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved {
            resolution: CommitResolution::Committed,
            ..
        }))
    ));
    let ack = match decision(
        &mut decisions,
        StoreRequest::Acknowledge {
            owner: owner(2),
            key: second.committables[0].key(),
        },
        &mut cx,
    )
    .unwrap()
    {
        Decision::Acknowledged(ack) => ack,
        _ => panic!(),
    };
    accepted(writer.submit_control(WriterCommand::Release {
        operation: OperationId(202),
        checkpoint: CheckpointId(2),
        evidence: EpochRelease::new(proof, &[ack]).unwrap(),
    }));
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    assert_eq!(f.visible(), vec![5, 6, 7]);
    assert_eq!(f.completed_transactions(), 2);
    assert_eq!(credit.used(), 0);
    accepted(writer.submit_control(WriterCommand::Finish(OperationId(900))));
    assert!(matches!(writer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    accepted(committer.finish(OperationId(901)));
    assert!(matches!(committer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(f.resources(), 0);
}

fn cancel_suite(f: &dyn Fixture) {
    f.fence(owner(1));
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(2);
    write(writer.as_mut(), &[8, 9], 1, &mut credit);
    writer.request_cancel(CancelReason::Requested);
    writer.request_cancel(CancelReason::Requested);
    assert!(writer.poll_closed(&mut cx).is_pending());
    assert_eq!(credit.used(), 2);
    assert_eq!(f.resources(), 1);
    f.complete_write();
    assert_eq!(credit.used(), 0);
    assert!(matches!(
        writer.poll_closed(&mut cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
    assert_eq!(f.resources(), 0);
    // A dropped process-local handle still leaves the accepted operation supervised.
    f.fence(owner(2));
    let mut writer = f.writer(owner(2), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    write(writer.as_mut(), &[10], 2, &mut credit);
    drop(writer);
    assert_eq!(credit.used(), 1);
    f.complete_write();
    assert_eq!(credit.used(), 0);
    assert_eq!(f.resources(), 0);
    // Cancellation after the effect but before its completion notification cannot
    // remove completed output, resurrect the row lease or leave queued work.
    f.fence(owner(3));
    let mut writer = f.writer(owner(3), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    write(writer.as_mut(), &[11], 3, &mut credit);
    f.complete_write();
    writer.request_cancel(CancelReason::Requested);
    assert!(matches!(writer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(credit.used(), 0);
    assert_eq!(f.resources(), 0);
    let mut source = f.source(owner(3), None);
    ready(source.as_mut(), &mut cx);
    let mut zero = RowCredit::new(0);
    assert!(source.poll_output(&mut cx, &mut zero).is_pending());
    source.request_cancel(CancelReason::Requested);
    assert!(matches!(source.poll_closed(&mut cx), Poll::Ready(Ok(_))));
}

fn progress_and_credit_suite(f: &dyn Fixture) {
    let (counter, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let mut zero = RowCredit::new(0);
    assert!(source.poll_output(&mut cx, &mut zero).is_pending());
    f.partial_progress();
    assert!(source.poll_output(&mut cx, &mut zero).is_pending()); // one partition/idle isn't completeness
    f.progress();
    assert!(matches!(
        source.poll_output(&mut cx, &mut zero),
        Poll::Ready(Ok(SourceOutput::Progress {
            progress: Progress {
                complete_through_nanos: 2,
                ..
            },
            ..
        }))
    ));
    let mut credit = RowCredit::new(4);
    let held = credit.lease(batch(&[90, 91, 92, 93], 100)).unwrap();
    f.signal_input();
    assert!(source.poll_output(&mut cx, &mut credit).is_pending()); // first partial record
    f.signal_input();
    assert!(source.poll_output(&mut cx, &mut credit).is_pending());
    assert_eq!(credit.used(), 4);
    accepted(source.submit_control(SourceCommand::Pause(OperationId(700))));
    assert!(matches!(
        source.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    accepted(source.submit_control(SourceCommand::Resume(OperationId(701))));
    assert!(matches!(
        source.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    let before = counter.0.load(Ordering::SeqCst);
    drop(held);
    assert!(counter.0.load(Ordering::SeqCst) > before);
    // Permanent oversize refusal does not consume the pending complete change.
    assert!(matches!(
        source.poll_output(&mut cx, &mut zero),
        Poll::Ready(Err(Refusal::Oversized { .. }))
    ));
    match source.poll_output(&mut cx, &mut credit) {
        Poll::Ready(Ok(SourceOutput::Data { changes, .. })) => {
            assert_eq!(values(changes.batch())[0], 12)
        }
        other => panic!("{other:?}"),
    }
    source.request_cancel(CancelReason::Requested);
    assert!(matches!(source.poll_closed(&mut cx), Poll::Ready(Ok(_))));
}

fn cancelled_commit_suite(f: &dyn Fixture) {
    f.fence(owner(1));
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let store = store::Store::default();
    store.fence(owner(1));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(2);
    write(writer.as_mut(), &[44], 1, &mut credit);
    f.complete_write();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    let (_, auth) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&prepared),
        &mut cx,
    );
    let material = prepared.committables[0].clone();
    let key = material.key();
    let mut committer = f.committer(owner(1));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(800),
        resolution: Resolution::Commit {
            material,
            authorization: auth[0].clone(),
        },
    }));
    committer.request_cancel(CancelReason::Requested);
    assert!(committer.poll_closed(&mut cx).is_pending());
    assert_eq!(f.resources(), 1);
    f.complete_resolution(false);
    assert!(matches!(committer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(f.visible(), vec![44]);
    assert!(store.retained(&key));
    assert_eq!(f.resources(), 0);
}

fn decisions_suite(f: &dyn Fixture) {
    f.fence(owner(1));
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let store = store::Store::default();
    store.fence(owner(1));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(2);
    write(writer.as_mut(), &[1], 1, &mut credit);
    f.complete_write();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    let material = prepared.committables[0].clone();
    let key = material.key();
    let publication = Publication::new(
        owner(1),
        CheckpointId(1),
        None,
        vec![ParticipantRecord::Writer(prepared.writer_state.clone())],
        vec![material.clone()],
        MANIFEST,
    )
    .unwrap();
    store.persistent.lock().unwrap().ambiguous = true;
    assert!(matches!(
        decision(&mut decisions, StoreRequest::Publish(publication), &mut cx),
        Err(StoreFailure::Ambiguous)
    ));
    assert!(matches!(
        decisions.submit(StoreRequest::Abandon {
            owner: owner(1),
            key: key.clone()
        }),
        Err((_, StoreFailure::Fatal))
    ));
    assert_eq!(f.completed_transactions(), 0);
    drop(decisions);
    let mut decisions = Decisions::new(store.crash_clone());
    assert!(matches!(
        decision(
            &mut decisions,
            StoreRequest::Abandon {
                owner: owner(1),
                key: key.clone()
            },
            &mut cx
        ),
        Err(StoreFailure::Conflict)
    ));
    let mut decisions = Decisions::new(store.crash_clone());
    let auth = match decision(
        &mut decisions,
        StoreRequest::Resolve {
            owner: owner(1),
            checkpoint: CheckpointId(1),
        },
        &mut cx,
    )
    .unwrap()
    {
        Decision::Published { authorizations, .. } => authorizations[0].clone(),
        _ => panic!(),
    };
    let mut committer = f.committer(owner(1));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(600),
        resolution: Resolution::Commit {
            material: material.clone(),
            authorization: auth.clone(),
        },
    }));
    // Fence changes after admission, before actual external work: stale commit fails.
    f.fence(owner(2));
    f.complete_resolution(false);
    assert!(matches!(
        committer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved {
            resolution: CommitResolution::Fatal,
            ..
        }))
    ));
    assert_eq!(f.completed_transactions(), 0);
    assert!(matches!(
        committer.submit_resolution(ResolutionRequest {
            operation: OperationId(601),
            resolution: Resolution::Commit {
                material,
                authorization: auth
            }
        }),
        Submit::Refused { .. }
    ));
}

fn abandonment_suite(f: &dyn Fixture) {
    f.fence(owner(1));
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let store = store::Store::default();
    store.fence(owner(1));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    let material = prepared.committables[0].clone();
    let authorization = match decision(
        &mut decisions,
        StoreRequest::Abandon {
            owner: owner(1),
            key: material.key(),
        },
        &mut cx,
    )
    .unwrap()
    {
        Decision::Abandoned(a) => a,
        _ => panic!(),
    };
    let mut committer = f.committer(owner(1));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Abandon {
            material: material.clone(),
            authorization,
        },
    }));
    f.complete_resolution(false);
    assert!(matches!(
        committer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved {
            resolution: CommitResolution::Committed,
            ..
        }))
    ));
    let publication = Publication::new(
        owner(1),
        CheckpointId(1),
        None,
        vec![ParticipantRecord::Writer(prepared.writer_state.clone())],
        vec![material.clone()],
        MANIFEST,
    )
    .unwrap();
    assert!(matches!(
        decision(&mut decisions, StoreRequest::Publish(publication), &mut cx),
        Err(StoreFailure::Conflict)
    ));
    accepted(writer.submit_control(WriterCommand::FailCapture {
        operation: OperationId(800),
        checkpoint: CheckpointId(1),
    }));
    assert_eq!(writer.status(), Lifecycle::Poisoned);
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Err(AttemptFailure::PossibleEffects))
    ));
}

fn poison_and_stale_callbacks_suite(f: &dyn Fixture) {
    f.fence(owner(1));
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let mut credit = RowCredit::new(4);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    write(writer.as_mut(), &[2, 3], 1, &mut credit);
    assert!(writer.poll_notice(&mut cx).is_pending());
    f.fail_write_after_effect();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Err(AttemptFailure::PossibleEffects))
    ));
    assert_eq!(writer.status(), Lifecycle::Poisoned);
    assert_eq!(credit.used(), 0);
    let input = WriteInput {
        operation: OperationId(2),
        sequence: DeliverySeq(2),
        changes: credit.lease(batch(&[4], 2)).unwrap(),
    };
    assert!(matches!(writer.submit_write(input), Submit::Refused { .. }));
    assert!(matches!(
        writer.submit_control(WriterCommand::Prepare {
            request: CaptureRequest {
                operation: OperationId(800),
                checkpoint: CheckpointId(1)
            },
            preparation: PreparationId(1)
        }),
        Submit::Refused { .. }
    ));
    writer.request_cancel(CancelReason::SupervisionFailure);
    assert!(matches!(writer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    // A late completion from a dropped predecessor cannot complete a fresh
    // operation even when that fresh attempt reuses its numeric operation ID.
    f.fence(owner(2)); // a poisoned attempt cannot be reused by a new handle
    let mut old = f.writer(owner(2), None, vec![]);
    ready(old.as_mut(), &mut cx);
    write(old.as_mut(), &[5], 1, &mut credit);
    drop(old);
    f.fence(owner(3));
    f.complete_write();
    let mut fresh = f.writer(owner(3), None, vec![]);
    ready(fresh.as_mut(), &mut cx);
    write(fresh.as_mut(), &[6], 1, &mut credit);
    assert!(fresh.poll_notice(&mut cx).is_pending());
    assert_eq!(credit.used(), 1);
    f.complete_write();
    assert!(matches!(
        fresh.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(OperationId(1))))
    ));
    assert_eq!(credit.used(), 0);
    let mut source = f.source(owner(3), None);
    ready(source.as_mut(), &mut cx);
    let cut = capture(source.as_mut(), 1, &mut cx);
    assert!(matches!(
        source.submit_control(SourceCommand::Release {
            operation: OperationId(11),
            release: CaptureRelease::Failed {
                checkpoint: CheckpointId(2)
            }
        }),
        Submit::Refused { .. }
    ));
    accepted(source.submit_control(SourceCommand::Release {
        operation: OperationId(11),
        release: CaptureRelease::Failed {
            checkpoint: cut.barrier.checkpoint,
        },
    }));
    assert!(matches!(
        source.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    assert_eq!(source.status(), Lifecycle::Poisoned);
    let mut zero = RowCredit::new(0);
    f.signal_input();
    assert!(matches!(
        source.poll_output(&mut cx, &mut zero),
        Poll::Ready(Err(Refusal::Closed))
    ));
    source.request_cancel(CancelReason::SupervisionFailure);
    assert!(matches!(source.poll_closed(&mut cx), Poll::Ready(Ok(_))));
}

fn binding_suite(f: &dyn Fixture) {
    let definition = f.definition();
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    assert!(FrozenConnectors::new(vec![definition.clone(), definition.clone()]).is_err());
    let registry = FrozenConnectors::new(vec![definition.clone()]).unwrap();
    assert!(registry.resolve("unknown").is_err());
    let p = source_profile(f.expected_boundedness());
    assert!(
        definition
            .bind_source(SourceBindRequest {
                config: default_config(definition.as_ref()),
                schema: schema(),
                profile: p.clone(),
                verified: vec![]
            })
            .is_err()
    );
    let mut bad = p.clone();
    bad.changes = ChangeMode::CompleteReplace(vec![FieldId(1)]);
    assert!(
        definition
            .bind_source(SourceBindRequest {
                config: default_config(definition.as_ref()),
                schema: schema(),
                profile: bad,
                verified: p.prerequisites.clone()
            })
            .is_err()
    );
    let mut bad = sink_profile(f.commitment());
    bad.visibility = Visibility::AtomicPerPreparation;
    bad.commitment = Commitment::RecoverableMarker;
    assert!(
        definition
            .bind_sink(SinkBindRequest {
                config: default_config(definition.as_ref()),
                schema: schema(),
                profile: bad,
                verified: vec![]
            })
            .is_err()
    );
    let bound = definition
        .bind_source(SourceBindRequest {
            config: default_config(definition.as_ref()),
            schema: schema(),
            profile: p.clone(),
            verified: p.prerequisites,
        })
        .unwrap();
    assert!(
        bound
            .factory
            .create(SourceInit {
                restoration: None,
                owner: owner(1),
                component: ComponentId(1),
                binding: Fingerprint::of(b"wrong"),
                restore: None,
                limits: LIMITS
            })
            .is_err()
    );
    let mut discovery = definition
        .start_discovery(DiscoveryRequest {
            config: default_config(definition.as_ref()),
            max_bytes: 4096,
            max_fields: 4,
        })
        .unwrap();
    assert!(discovery.poll_result(&mut cx).is_pending());
    discovery.request_cancel();
    assert!(matches!(
        discovery.poll_result(&mut cx),
        Poll::Ready(Err(AttemptFailure::Cancelled))
    ));
    assert!(
        config_schema()
            .validate([("unknown".into(), ConfigValue::Boolean(false))].into())
            .is_err()
    );
    assert!(
        config_schema()
            .validate([("mode".into(), ConfigValue::Text("x".repeat(200)))].into())
            .is_err()
    );
    // Connector restore validates external input identity as well as the envelope.
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let state = capture(source.as_mut(), 1, &mut cx).state;
    f.invalidate_input();
    assert!(
        bound
            .factory
            .create(SourceInit {
                restoration: None,
                owner: owner(2),
                component: ComponentId(1),
                binding: bound.binding.fingerprint(),
                restore: Some(state),
                limits: LIMITS
            })
            .is_err()
    );
}

fn committer_callback_suite(f: &dyn Fixture) {
    f.fence(owner(1));
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let store = store::Store::default();
    store.fence(owner(1));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(2);
    write(writer.as_mut(), &[77], 1, &mut credit);
    f.complete_write();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    let (_, auth) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&prepared),
        &mut cx,
    );
    let material = prepared.committables[0].clone();
    let mut old = f.committer(owner(1));
    ready(old.as_mut(), &mut cx);
    accepted(old.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Commit {
            material: material.clone(),
            authorization: auth[0].clone(),
        },
    }));
    drop(old);
    f.fence(owner(2));
    store.fence(owner(2));
    let mut fresh_decisions = Decisions::new(store.crash_clone());
    let auth = match decision(
        &mut fresh_decisions,
        StoreRequest::Resolve {
            owner: owner(2),
            checkpoint: CheckpointId(1),
        },
        &mut cx,
    )
    .unwrap()
    {
        Decision::Published { authorizations, .. } => authorizations[0].clone(),
        _ => panic!(),
    };
    let mut fresh = f.committer(owner(2));
    ready(fresh.as_mut(), &mut cx);
    let request = ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Commit {
            material,
            authorization: auth,
        },
    };
    let request = match fresh.submit_resolution(request) {
        Submit::Busy(request) => request,
        other => panic!("{other:?}"),
    };
    f.complete_resolution(false); // predecessor was fenced, not committed
    accepted(fresh.submit_resolution(request));
    assert!(fresh.poll_notice(&mut cx).is_pending()); // stale callback cannot complete this same-numbered operation
    f.complete_resolution(false);
    assert!(matches!(
        fresh.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved {
            resolution: CommitResolution::Committed,
            ..
        }))
    ));
    assert_eq!(f.visible(), vec![77]);
    assert_eq!(f.completed_transactions(), 1);
    assert_eq!(f.resources(), 0);
}

#[test]
fn file_source_contract() {
    source_suite(&file::FileModel::new());
}
#[test]
fn kafka_source_contract() {
    source_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_writer_epochs_and_cold_commit() {
    writer_suite(&file::FileModel::new());
}
#[test]
fn kafka_writer_epochs_and_cold_commit() {
    writer_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_cancellation_ownership() {
    cancel_suite(&file::FileModel::new());
}
#[test]
fn kafka_cancellation_ownership() {
    cancel_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_ambiguous_publication_and_fencing() {
    decisions_suite(&file::FileModel::new());
}
#[test]
fn kafka_ambiguous_publication_and_fencing() {
    decisions_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_abandonment_excludes_publication() {
    abandonment_suite(&file::FileModel::new());
}
#[test]
fn kafka_abandonment_excludes_publication() {
    abandonment_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_binding_and_restore_rejections() {
    binding_suite(&file::FileModel::new());
}
#[test]
fn kafka_binding_and_restore_rejections() {
    binding_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_stale_committer_callback_is_not_fresh_completion() {
    committer_callback_suite(&file::FileModel::new());
}
#[test]
fn kafka_stale_committer_callback_is_not_fresh_completion() {
    committer_callback_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_partial_effect_poison_and_stale_callbacks() {
    poison_and_stale_callbacks_suite(&file::FileModel::new());
}
#[test]
fn kafka_partial_effect_poison_and_stale_callbacks() {
    poison_and_stale_callbacks_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_progress_and_credit_wakers() {
    progress_and_credit_suite(&file::FileModel::new());
}
#[test]
fn kafka_progress_and_credit_wakers() {
    progress_and_credit_suite(&kafka::KafkaModel::new());
}
#[test]
fn file_cancelled_authorized_commit() {
    cancelled_commit_suite(&file::FileModel::new());
}
#[test]
fn kafka_cancelled_authorized_commit() {
    cancelled_commit_suite(&kafka::KafkaModel::new());
}

#[test]
fn envelopes_validate_kind_identity_version_digest_and_preallocation_bounds() {
    let id = identity(
        owner(1),
        CheckpointId(1),
        ComponentId(1),
        ComponentType(11),
        None,
    );
    let source = SourceRecovery::new(id.clone(), Payload::Inline(vec![1, 2, 3]), RECOVERY).unwrap();
    let bytes = source.encode();
    assert!(SourceRecovery::decode(&bytes, &id, RECOVERY).is_ok());
    assert!(WriterRecovery::decode(&bytes, &id, RECOVERY).is_err());
    assert!(Committable::decode(&bytes, &id, RECOVERY).is_err());
    for mutate in [0, 1, 2, 3, 4] {
        let mut wrong = id.clone();
        match mutate {
            0 => wrong.job = JobId(9),
            1 => wrong.component = ComponentId(9),
            2 => wrong.version = 2,
            3 => wrong.binding = Fingerprint::of(b"bad"),
            _ => wrong.captured_by = AttemptId(9),
        };
        assert!(SourceRecovery::decode(&bytes, &wrong, RECOVERY).is_err());
    }
    let mut corrupt = bytes.clone();
    corrupt[4] ^= 1;
    assert!(matches!(
        SourceRecovery::decode(&corrupt, &id, RECOVERY),
        Err(Invalid::Integrity)
    ));
    assert!(
        SourceRecovery::decode(
            &bytes,
            &id,
            RecoveryLimits {
                inline: 2,
                ..RECOVERY
            }
        )
        .is_err()
    );
    assert!(
        SourceRecovery::decode(
            &bytes,
            &id,
            RecoveryLimits {
                encoded: bytes.len() - 1,
                ..RECOVERY
            }
        )
        .is_err()
    );
    let refs = vec![ArtifactRef {
        id: binding(),
        digest: binding(),
        bytes: 8,
    }];
    let state = SourceRecovery::new(id.clone(), Payload::Artifacts(refs), RECOVERY).unwrap();
    assert!(
        SourceRecovery::decode(
            &state.encode(),
            &id,
            RecoveryLimits {
                references: 0,
                ..RECOVERY
            }
        )
        .is_err()
    );
    assert!(
        SourceRecovery::decode(
            &state.encode(),
            &id,
            RecoveryLimits {
                artifact_bytes: 7,
                ..RECOVERY
            }
        )
        .is_err()
    );
    assert!(
        SourceRecovery::new(
            id,
            Payload::Artifacts(vec![
                ArtifactRef {
                    id: binding(),
                    digest: binding(),
                    bytes: u64::MAX
                },
                ArtifactRef {
                    id: binding(),
                    digest: binding(),
                    bytes: 1
                }
            ]),
            RECOVERY
        )
        .is_err()
    );
}

#[test]
fn exact_arrow_values_and_coherent_multiple_replacements() {
    let decimal = Arc::new(
        Decimal128Array::from(vec![Some(1234567890123456789i128), None])
            .with_precision_and_scale(30, 7)
            .unwrap(),
    );
    let strings = Arc::new(StringArray::from(vec![Some(""), None]));
    let lists = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(1), None]),
        Some(vec![]),
    ]));
    let fields = [
        Arc::new(Field::new("decimal", decimal.data_type().clone(), true)),
        Arc::new(Field::new("text", DataType::Utf8, true)),
        Arc::new(Field::new("array", lists.data_type().clone(), false)),
    ];
    let record = Arc::new(StructArray::from(vec![
        (fields[0].clone(), decimal.clone() as Arc<dyn Array>),
        (fields[1].clone(), strings.clone() as Arc<dyn Array>),
        (fields[2].clone(), lists.clone() as Arc<dyn Array>),
    ]));
    let arrow = Arc::new(Schema::new(vec![Field::new(
        "record",
        record.data_type().clone(),
        false,
    )]));
    let schema = Arc::new(BoundSchema::new(arrow.clone(), vec![FieldId(7)], 1, 4096).unwrap());
    let values = RecordBatch::try_new(arrow, vec![record]).unwrap();
    let change = AcceptedChange {
        id: LogicalChangeId(7),
        order: LogicalOrder(99),
        trigger: TriggerContext::Single {
            origin: ComponentId(1),
            clock: EventClock {
                timeline: TimelineId(3),
                timestamp_nanos: 3,
            },
        },
        transitions: vec![
            RowTransition {
                row_id: LogicalRowId(4),
                before: Some(RowImage {
                    value: RowRef { batch: 0, row: 0 },
                    original_clock: Some(EventClock {
                        timeline: TimelineId(3),
                        timestamp_nanos: -7,
                    }),
                    order: LogicalOrder(1),
                }),
                after: Some(RowImage {
                    value: RowRef { batch: 0, row: 1 },
                    original_clock: Some(EventClock {
                        timeline: TimelineId(3),
                        timestamp_nanos: -5,
                    }),
                    order: LogicalOrder(2),
                }),
            },
            RowTransition {
                row_id: LogicalRowId(5),
                before: None,
                after: Some(RowImage {
                    value: RowRef { batch: 0, row: 0 },
                    original_clock: None,
                    order: LogicalOrder(3),
                }),
            },
        ],
    };
    let batch = ChangeBatch::new(
        schema.clone(),
        vec![values.clone()],
        vec![change.clone()],
        LIMITS,
    )
    .unwrap();
    assert_eq!(batch.values()[0], values);
    assert_eq!(batch.changes()[0], change);
    let mut broken = change;
    broken.transitions[0].after.as_mut().unwrap().value = RowRef { batch: 0, row: 9 };
    assert!(ChangeBatch::new(schema.clone(), vec![values.clone()], vec![broken], LIMITS).is_err());
    assert!(
        ChangeBatch::new(
            schema,
            vec![values],
            batch.changes().to_vec(),
            Limits { rows: 1, ..LIMITS }
        )
        .is_err()
    );
}

#[test]
fn format_fragment_multirecord_restore_bounds_and_encoder_cursor() {
    let mut decoder = text::Lines::new();
    let step = decoder
        .decode(b"1", InputBoundary::MessageEnd, text::budget())
        .unwrap();
    assert!(step.records.is_empty());
    let state = Decoder::capture(&decoder).unwrap();
    let bytes = state
        .validate(CodecId(7), 1, schema().fingerprint(), 16)
        .unwrap();
    let mut decoder = text::Lines::restore(bytes).unwrap();
    let result = text::decoded(&mut decoder, b"2\n3\n").unwrap();
    assert_eq!(result, vec![12, 3]);
    assert!(
        decoder
            .decode(
                b"123456789012345678901",
                InputBoundary::Fragment,
                text::budget()
            )
            .is_err()
    );
    assert!(decoder.partial.is_empty());
    let data = batch(&[12, 3], 1);
    let mut encoder = text::Lines::new();
    let step = encoder
        .encode(
            &data,
            0,
            FormatBudget {
                output_bytes: 3,
                ..text::budget()
            },
        )
        .unwrap();
    assert_eq!(step.bytes, b"12\n");
    assert_eq!(step.next_change, 1);
    assert_eq!(step.status, StepStatus::NeedOutput);
    let step = encoder
        .encode(&data, step.next_change, text::budget())
        .unwrap();
    assert_eq!(step.bytes, b"3\n");
    assert_eq!(step.status, StepStatus::Complete);
    let factory: &dyn FormatFactory = &text::LineFormat;
    let mut decoder = factory.decoder(schema(), None, text::budget()).unwrap();
    decoder
        .decode(b"1", InputBoundary::Fragment, text::budget())
        .unwrap();
    let state = decoder.capture().unwrap();
    drop(decoder);
    let mut decoder = factory
        .decoder(schema(), Some(state), text::budget())
        .unwrap();
    let step = decoder
        .decode(b"2\n3\n", InputBoundary::MessageEnd, text::budget())
        .unwrap();
    assert_eq!(step.records[0].num_rows(), 2);
    let mut encoder = factory.encoder(schema(), None, text::budget()).unwrap();
    assert_eq!(
        encoder.encode(&data, 0, text::budget()).unwrap().bytes,
        b"12\n3\n"
    );
}

#[test]
fn row_credit_release_wakes_and_never_splits_complete_changes() {
    let (counter, waker) = task();
    let cx = Context::from_waker(&waker);
    let mut credit = RowCredit::new(2);
    let leased = credit.lease(batch(&[1, 2], 1)).unwrap();
    credit.register(&cx);
    assert!(credit.lease(batch(&[3], 3)).is_err());
    drop(leased);
    assert_eq!(credit.used(), 0);
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
}

#[test]
fn schema_config_and_nested_null_invariants_are_checked() {
    let field = Arc::new(Field::new("member", DataType::Int64, false));
    let record = StructArray::new(
        vec![field].into(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![None, Some(2)]))],
        Some(vec![false, true].into()),
    );
    let schema = Arc::new(
        BoundSchema::new(
            Arc::new(Schema::new(vec![Field::new(
                "record",
                record.data_type().clone(),
                true,
            )])),
            vec![FieldId(1)],
            1,
            4096,
        )
        .unwrap(),
    );
    let values = RecordBatch::try_new(schema.arrow().clone(), vec![Arc::new(record)]).unwrap();
    let changes = batch(&[1, 2], 1).changes().to_vec();
    assert!(
        ChangeBatch::new(
            schema.clone(),
            vec![values.clone()],
            changes.clone(),
            LIMITS
        )
        .is_ok()
    ); // masked child NULL is not a nonnull child value
    assert!(
        ChangeBatch::new(
            schema,
            vec![values],
            changes,
            Limits {
                elements: 1,
                ..LIMITS
            }
        )
        .is_err()
    );
    assert!(
        BoundSchema::new(
            Arc::new(Schema::new(vec![Field::new(
                "bad",
                DataType::Decimal128(39, 1),
                true
            )])),
            vec![FieldId(1)],
            1,
            4096
        )
        .is_err()
    );
    assert!(
        BoundSchema::new(
            Arc::new(Schema::new(vec![Field::new("huge", DataType::Utf8, true)])),
            vec![FieldId(1)],
            1,
            1
        )
        .is_err()
    );
    let a = Schema::new(vec![Field::new("x", DataType::Int64, false)])
        .with_metadata([("a".into(), "1".into()), ("b".into(), "2".into())].into());
    let b = Schema::new(vec![Field::new("x", DataType::Int64, false)])
        .with_metadata([("b".into(), "2".into()), ("a".into(), "1".into())].into());
    assert_eq!(
        BoundSchema::new(Arc::new(a), vec![FieldId(1)], 1, 4096)
            .unwrap()
            .fingerprint(),
        BoundSchema::new(Arc::new(b), vec![FieldId(1)], 1, 4096)
            .unwrap()
            .fingerprint()
    );
    let foreign = ConfigSchema::new(vec![], 128)
        .unwrap()
        .validate(Default::default())
        .unwrap();
    assert!(config_schema().check(&foreign).is_err());
}

#[test]
fn format_preserves_signed_extremes_and_refuses_without_partial_output() {
    let factory: &dyn FormatFactory = &text::LineFormat;
    let data = batch(&[i64::MIN, i64::MAX], 1);
    let mut encoder = factory.encoder(schema(), None, text::budget()).unwrap();
    let refused = encoder
        .encode(
            &data,
            0,
            FormatBudget {
                output_rows: 0,
                ..text::budget()
            },
        )
        .unwrap();
    assert_eq!(refused.next_change, 0);
    assert!(refused.bytes.is_empty());
    assert_eq!(refused.status, StepStatus::NeedOutput);
    let encoded = encoder.encode(&data, 0, text::budget()).unwrap();
    let mut decoder = factory.decoder(schema(), None, text::budget()).unwrap();
    let result = decoder
        .decode(&encoded.bytes, InputBoundary::MessageEnd, text::budget())
        .unwrap();
    assert_eq!(
        result.records[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap()
            .values()
            .to_vec(),
        vec![i64::MIN, i64::MAX]
    );
    assert!(
        decoder
            .decode(b"\n", InputBoundary::MessageEnd, text::budget())
            .is_err()
    ); // malformed/missing value is not NULL or zero
}

#[test]
fn durable_decisions_are_scoped_repeatable_and_exclusive_by_preparation() {
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let store = store::Store::default();
    store.fence(owner(1));
    let material = Committable::new(
        identity(
            owner(1),
            CheckpointId(1),
            ComponentId(2),
            ComponentType(99),
            Some(PreparationId(1)),
        ),
        Payload::Inline(vec![1]),
        RECOVERY,
    )
    .unwrap();
    let record = ParticipantRecord::Writer(
        WriterRecovery::prepared(
            identity(
                owner(1),
                CheckpointId(1),
                ComponentId(2),
                ComponentType(99),
                None,
            ),
            Payload::Inline(b"captured-writer-state".to_vec()),
            std::slice::from_ref(&material),
            RECOVERY,
        )
        .unwrap(),
    );
    let publication = Publication::new(
        owner(1),
        CheckpointId(1),
        None,
        vec![record],
        vec![material.clone()],
        MANIFEST,
    )
    .unwrap();
    let mut decisions = Decisions::new(store.crash_clone());
    for _ in 0..2 {
        assert!(matches!(
            decision(
                &mut decisions,
                StoreRequest::Publish(publication.clone()),
                &mut cx
            ),
            Ok(Decision::Published { .. })
        ));
    }
    let mut changed = material.identity().clone();
    changed.checkpoint = CheckpointId(2);
    let changed = Committable::new(changed, Payload::Inline(vec![2]), RECOVERY).unwrap();
    assert!(matches!(
        decision(
            &mut decisions,
            StoreRequest::Abandon {
                owner: owner(1),
                key: changed.key()
            },
            &mut cx
        ),
        Err(StoreFailure::Conflict)
    ));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut wrong = material.key();
    wrong.job = JobId(44);
    assert!(matches!(
        decisions.submit(StoreRequest::Abandon {
            owner: owner(1),
            key: wrong
        }),
        Err((_, StoreFailure::Conflict))
    ));
    // Advancing the storage frontier must not reclaim unresolved old material.
    let later = Publication::new(
        owner(1),
        CheckpointId(2),
        Some(CheckpointId(1)),
        vec![ParticipantRecord::Source(
            SourceRecovery::new(
                identity(
                    owner(1),
                    CheckpointId(2),
                    ComponentId(1),
                    ComponentType(99),
                    None,
                ),
                Payload::Inline(vec![]),
                RECOVERY,
            )
            .unwrap(),
        )],
        vec![],
        MANIFEST,
    )
    .unwrap();
    assert!(matches!(
        decision(&mut decisions, StoreRequest::Publish(later), &mut cx),
        Ok(Decision::Published { .. })
    ));
    assert!(store.retained(&material.key()));
    assert!(matches!(
        decision(
            &mut decisions,
            StoreRequest::Resolve {
                owner: owner(1),
                checkpoint: CheckpointId(1)
            },
            &mut cx
        ),
        Ok(Decision::Published { .. })
    ));
}

struct WrongReceipt {
    receipt: Option<StoreReceipt>,
}
impl CheckpointStore for WrongReceipt {
    fn submit(&mut self, _: StoreRequest) -> Result<(), (StoreRequest, StoreFailure)> {
        Ok(())
    }
    fn poll_result(&mut self, _: &mut Context<'_>) -> Poll<Result<StoreReceipt, StoreFailure>> {
        Poll::Ready(Ok(self.receipt.take().unwrap()))
    }
}
#[test]
fn mismatched_store_receipt_cannot_issue_authorization() {
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let record = ParticipantRecord::Source(
        SourceRecovery::new(
            identity(
                owner(1),
                CheckpointId(2),
                ComponentId(1),
                ComponentType(99),
                None,
            ),
            Payload::Inline(vec![]),
            RECOVERY,
        )
        .unwrap(),
    );
    let expected = Publication::new(
        owner(1),
        CheckpointId(2),
        Some(CheckpointId(1)),
        vec![record.clone()],
        vec![],
        MANIFEST,
    )
    .unwrap();
    let wrong = Publication::new(
        owner(1),
        CheckpointId(2),
        None,
        vec![record],
        vec![],
        MANIFEST,
    )
    .unwrap();
    let mut decisions = Decisions::new(WrongReceipt {
        receipt: Some(StoreReceipt::Published {
            owner: owner(1),
            publication: wrong,
        }),
    });
    decisions.submit(StoreRequest::Publish(expected)).unwrap();
    assert!(matches!(
        decisions.poll(&mut cx),
        Poll::Ready(Err(StoreFailure::Conflict))
    ));
    assert!(matches!(
        decisions.submit(StoreRequest::Resolve {
            owner: owner(1),
            checkpoint: CheckpointId(2)
        }),
        Err((_, StoreFailure::Fatal))
    ));
}
