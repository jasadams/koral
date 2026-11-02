//! Public-contract-only authoring driver. Concrete composition belongs elsewhere.
use koral_checkpoint::*;
use koral_connector_api::*;
use koral_operator_api::*;
use koral_types::*;
use std::{
    collections::BTreeMap,
    sync::Arc,
    task::{Context, Poll},
};

pub struct Request {
    pub name: String,
    pub config: BTreeMap<String, ConfigValue>,
    pub schema: Arc<BoundSchema>,
    pub source: SourceRequirements,
    pub sink: SinkRequirements,
    /// Evidence established by the caller, never copied from offerings.
    pub verified_source: Vec<Requirement>,
    pub verified_sink: Vec<Requirement>,
}
pub fn bind(registry: &FrozenConnectors, r: &Request) -> Result<(BoundSource, BoundSink), Invalid> {
    let d = registry.resolve(&r.name)?;
    let config = d.config_schema().validate(r.config.clone())?;
    let sources = d.source_profiles(&config, &r.schema)?;
    let sinks = d.sink_profiles(&config, &r.schema)?;
    let source = sources.select(&r.source)?;
    let sink = sinks.select(&r.sink)?;
    Ok((
        d.bind_selected_source(
            config.clone(),
            r.schema.clone(),
            source,
            r.verified_source.clone(),
        )?,
        d.bind_selected_sink(config, r.schema.clone(), sink, r.verified_sink.clone())?,
    ))
}
pub fn accepted<T: std::fmt::Debug>(result: Submit<T>) {
    assert!(matches!(result, Submit::Accepted(_)), "{result:?}");
}
pub fn ready(p: &mut dyn Participant, cx: &mut Context<'_>) {
    assert!(matches!(p.poll_notice(cx), Poll::Ready(Ok(Notice::Ready))));
}
pub fn decide<S: CheckpointStore>(
    d: &mut Decisions<S>,
    request: StoreRequest,
    cx: &mut Context<'_>,
) -> Decision {
    d.submit(request).unwrap();
    for _ in 0..8 {
        if let Poll::Ready(result) = d.poll(cx) {
            return result.unwrap();
        }
    }
    panic!("bounded storage harness did not complete")
}
pub fn assert_batch(actual: &ChangeBatch, expected: &ChangeBatch) {
    assert_eq!(
        actual.schema().fingerprint(),
        expected.schema().fingerprint()
    );
    assert_eq!(actual.values(), expected.values());
    assert_eq!(actual.changes(), expected.changes());
}
pub fn restore_source(
    bound: &BoundSource,
    owner: Owner,
    limits: Limits,
    state: SourceRecovery,
    permit: RestorePermit,
) -> Result<Box<dyn SourceReader>, Invalid> {
    bound.factory.create(SourceInit {
        owner,
        component: ComponentId(1),
        binding: bound.binding.fingerprint(),
        restore: Some(state),
        restoration: Some(permit),
        limits,
    })
}
fn recover<S: CheckpointStore>(
    decisions: &mut Decisions<S>,
    owner: Owner,
    bounds: RecoveryBounds,
    cx: &mut Context<'_>,
) -> Recovered {
    match decide(decisions, StoreRequest::Recover { owner, bounds }, cx) {
        Decision::Recovered(r) => r,
        other => panic!("{other:?}"),
    }
}
/// All transport and ownership setup is injected; state remains opaque here.
pub struct RestoreCase<'a> {
    pub original: &'a Request,
    pub rotated: &'a Request,
    pub incompatible: &'a Request,
    pub owners: [Owner; 2],
    pub limits: Limits,
    pub manifest: ManifestLimits,
    pub bounds: RecoveryBounds,
    pub expected: &'a [ChangeBatch],
}
pub fn exercise_restore<S: CheckpointStore>(
    registry: &FrozenConnectors,
    case: RestoreCase<'_>,
    signal: &dyn Fn(),
    advance: &dyn Fn(),
    decisions: &mut Decisions<S>,
    cx: &mut Context<'_>,
) {
    let RestoreCase {
        original,
        rotated,
        incompatible,
        owners,
        limits,
        manifest,
        bounds,
        expected,
    } = case;
    assert!(expected.len() > 1);
    let (old, _) = bind(registry, original).unwrap();
    let mut reader = old
        .factory
        .create(SourceInit {
            owner: owners[0],
            component: ComponentId(1),
            binding: old.binding.fingerprint(),
            restoration: None,
            restore: None,
            limits,
        })
        .unwrap();
    ready(reader.as_mut(), cx);
    row(reader.as_mut(), &expected[0], 1, signal, cx);
    accepted(
        reader.submit_control(SourceCommand::Capture(CaptureRequest {
            operation: OperationId(1),
            checkpoint: CheckpointId(1),
        })),
    );
    let state = match reader.poll_notice(cx) {
        Poll::Ready(Ok(Notice::SourceCaptured { capture, .. })) => {
            assert_eq!(capture.barrier.through, DeliverySeq(1));
            capture.state
        }
        other => panic!("{other:?}"),
    };
    let publication = Publication::new(
        owners[0],
        CheckpointId(1),
        None,
        vec![ParticipantRecord::Source(state.clone())],
        vec![],
        manifest,
    )
    .unwrap();
    assert!(matches!(
        decide(decisions, StoreRequest::Publish(publication), cx),
        Decision::Published { .. }
    ));
    drop(reader);
    advance();
    let (new, _) = bind(registry, rotated).unwrap();
    let (bad, _) = bind(registry, incompatible).unwrap();
    assert_ne!(old.binding.fingerprint(), new.binding.fingerprint());
    assert_eq!(
        old.binding.recovery_fingerprint(),
        new.binding.recovery_fingerprint()
    );
    assert!(
        new.factory
            .create(SourceInit {
                owner: owners[1],
                component: ComponentId(1),
                binding: old.binding.fingerprint(),
                restoration: None,
                restore: None,
                limits
            })
            .is_err()
    );
    let mut selected = recover(decisions, owners[1], bounds, cx);
    assert_eq!(
        restore_source(
            &bad,
            owners[1],
            limits,
            state.clone(),
            selected.restores.remove(0)
        )
        .err()
        .unwrap()
        .code(),
        InvalidCode::Identity
    );
    let mut selected = recover(decisions, owners[1], bounds, cx);
    let mut resumed = restore_source(
        &new,
        owners[1],
        limits,
        state.clone(),
        selected.restores.remove(0),
    )
    .unwrap();
    ready(resumed.as_mut(), cx);
    for (index, expected) in expected.iter().enumerate().skip(1) {
        row(resumed.as_mut(), expected, index as u128 + 1, signal, cx);
    }
    let mut selected = recover(decisions, owners[1], bounds, cx);
    assert!(restore_source(&new, owners[1], limits, state, selected.restores.remove(0)).is_err());
    resumed.request_cancel(CancelReason::Requested);
    assert!(matches!(
        resumed.poll_closed(cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
}
pub fn row(
    reader: &mut dyn SourceReader,
    expected: &ChangeBatch,
    seq: u128,
    signal: &dyn Fn(),
    cx: &mut Context<'_>,
) {
    let mut credit = RowCredit::new(32);
    for _ in 0..8 {
        signal();
        match reader.poll_output(cx, &mut credit) {
            Poll::Pending => continue,
            Poll::Ready(Ok(SourceOutput::Data { sequence, changes })) => {
                assert_eq!(sequence, DeliverySeq(seq));
                assert_batch(changes.batch(), expected);
                return;
            }
            other => panic!("expected caller-specified data: {other:?}"),
        }
    }
    panic!("caller transport did not supply expected data")
}
pub struct Harness<'a> {
    pub input_ready: &'a dyn Fn(),
    pub write_complete: &'a dyn Fn(),
    pub resolution_complete: &'a dyn Fn(),
    pub visible: &'a dyn Fn() -> Vec<i64>,
    pub resources: &'a dyn Fn() -> usize,
}
/// One path for all registered connectors; only negotiated protocol capabilities branch.
pub struct Case<'a> {
    pub owner: Owner,
    pub limits: Limits,
    pub manifest: ManifestLimits,
    pub source: &'a [ChangeBatch],
    pub write: ChangeBatch,
    pub visible: &'a [i64],
}
pub fn exercise<S: CheckpointStore>(
    registry: &FrozenConnectors,
    request: &Request,
    case: Case<'_>,
    h: Harness<'_>,
    decisions: &mut Decisions<S>,
    cx: &mut Context<'_>,
) {
    let Case {
        owner,
        limits,
        manifest,
        source: expected_source,
        write,
        visible: expected_visible,
    } = case;
    let (source, sink) = bind(registry, request).unwrap();
    let mut reader = source
        .factory
        .create(SourceInit {
            owner,
            component: ComponentId(1),
            binding: source.binding.fingerprint(),
            restoration: None,
            restore: None,
            limits,
        })
        .unwrap();
    let mut writer = sink
        .factory
        .create_writer(WriterInit {
            owner,
            component: ComponentId(2),
            binding: sink.binding.fingerprint(),
            restoration: None,
            restore: None,
            pending: vec![],
            resolved: None,
            limits,
        })
        .unwrap();
    ready(reader.as_mut(), cx);
    ready(writer.as_mut(), cx);
    for (index, expected) in expected_source.iter().enumerate() {
        row(
            reader.as_mut(),
            expected,
            index as u128 + 1,
            h.input_ready,
            cx,
        );
    }
    let mut credit = RowCredit::new(32);
    (h.input_ready)();
    if source.binding.profile().boundedness == Boundedness::Bounded {
        assert!(matches!(
            reader.poll_output(cx, &mut credit),
            Poll::Ready(Ok(SourceOutput::End { .. }))
        ));
    } else {
        assert!(reader.poll_output(cx, &mut credit).is_pending());
    }
    accepted(writer.submit_write(WriteInput {
        operation: OperationId(1),
        sequence: DeliverySeq(1),
        changes: credit.lease(write).unwrap(),
    }));
    (h.write_complete)();
    assert!(matches!(
        writer.poll_notice(cx),
        Poll::Ready(Ok(Notice::Written(OperationId(1))))
    ));
    assert_eq!(credit.used(), 0);
    accepted(
        reader.submit_control(SourceCommand::Capture(CaptureRequest {
            operation: OperationId(10),
            checkpoint: CheckpointId(1),
        })),
    );
    let captured = match reader.poll_notice(cx) {
        Poll::Ready(Ok(Notice::SourceCaptured { capture, .. })) => capture,
        other => panic!("{other:?}"),
    };
    let mut records = vec![ParticipantRecord::Source(captured.state)];
    let mut materials = vec![];
    let mut writer_capture = None;
    if sink.binding.profile().commitment != Commitment::None {
        accepted(writer.submit_control(WriterCommand::Prepare {
            request: CaptureRequest {
                operation: OperationId(2),
                checkpoint: CheckpointId(1),
            },
            preparation: PreparationId(1),
        }));
        let prepared = match writer.poll_notice(cx) {
            Poll::Ready(Ok(Notice::Prepared { prepared, .. })) => prepared,
            other => panic!("{other:?}"),
        };
        writer_capture = Some(prepared.writer_state.clone());
        records.push(ParticipantRecord::Writer(prepared.writer_state));
        materials = prepared.committables;
    } else {
        assert_eq!(
            sink.factory
                .create_committer(CommitterInit {
                    owner,
                    component: ComponentId(2),
                    binding: sink.binding.fingerprint()
                })
                .err()
                .unwrap()
                .code(),
            InvalidCode::Unsupported
        );
    }
    let publication =
        Publication::new(owner, CheckpointId(1), None, records, materials, manifest).unwrap();
    let (proof, authorizations) = match decide(decisions, StoreRequest::Publish(publication), cx) {
        Decision::Published {
            proof,
            authorizations,
            ..
        } => (proof, authorizations),
        other => panic!("{other:?}"),
    };
    let mut acks = vec![];
    if sink.binding.profile().commitment != Commitment::None {
        let mut committer = sink
            .factory
            .create_committer(CommitterInit {
                owner,
                component: ComponentId(2),
                binding: sink.binding.fingerprint(),
            })
            .unwrap();
        ready(committer.as_mut(), cx);
        for (index, authorization) in authorizations.into_iter().enumerate() {
            let material = proof.publication().materials()[index].clone();
            accepted(committer.submit_resolution(ResolutionRequest {
                operation: OperationId(index as u128 + 1),
                resolution: Resolution::Commit {
                    material,
                    authorization,
                },
            }));
            (h.resolution_complete)();
            let key = match committer.poll_notice(cx) {
                Poll::Ready(Ok(Notice::Resolved {
                    key, resolution, ..
                })) => {
                    assert!(matches!(
                        resolution.class(),
                        ResolutionClass::Committed | ResolutionClass::AlreadyCommitted
                    ));
                    key
                }
                other => panic!("{other:?}"),
            };
            match decide(decisions, StoreRequest::Acknowledge { owner, key }, cx) {
                Decision::Acknowledged(ack) => acks.push(ack),
                other => panic!("{other:?}"),
            }
        }
        accepted(committer.finish(OperationId(20)));
        assert!(matches!(
            committer.poll_closed(cx),
            Poll::Ready(Ok(CloseReport {
                outstanding_resources: 0,
                ..
            }))
        ));
    }
    if writer_capture.is_some() {
        accepted(writer.submit_control(WriterCommand::Release {
            operation: OperationId(3),
            checkpoint: CheckpointId(1),
            evidence: EpochRelease::new(proof.clone(), &acks).unwrap(),
        }));
        assert!(matches!(
            writer.poll_notice(cx),
            Poll::Ready(Ok(Notice::Controlled(_)))
        ));
    }
    accepted(writer.submit_control(WriterCommand::Finish(OperationId(4))));
    assert!(matches!(
        writer.poll_closed(cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
    accepted(reader.submit_control(SourceCommand::Release {
        operation: OperationId(11),
        release: CaptureRelease::Published {
            checkpoint: CheckpointId(1),
            proof,
        },
    }));
    assert!(matches!(
        reader.poll_notice(cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    if source.binding.profile().boundedness == Boundedness::Bounded {
        accepted(reader.submit_control(SourceCommand::Finish(OperationId(12))));
    } else {
        reader.request_cancel(CancelReason::Requested);
    }
    assert!(matches!(
        reader.poll_closed(cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
    assert_eq!((h.visible)(), expected_visible);
    assert_eq!((h.resources)(), 0);
}
