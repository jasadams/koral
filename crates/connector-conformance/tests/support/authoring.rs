//! Composition alone knows the concrete test transports.
use crate::{
    public_driver as driver, snapshot,
    support::{self, Fixture},
};
use koral_checkpoint::*;
use koral_connector_api::*;
use koral_operator_api::*;
use koral_types::*;
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
    task::{Context, Poll},
};

fn config(credential: &str, prefetch: i64, input: &str) -> BTreeMap<String, ConfigValue> {
    [
        ("snapshot".into(), ConfigValue::Text(input.into())),
        ("credential".into(), ConfigValue::Text(credential.into())),
        ("page_prefetch".into(), ConfigValue::Integer(prefetch)),
    ]
    .into()
}
fn request(
    name: &str,
    config: BTreeMap<String, ConfigValue>,
    evidence: Vec<Requirement>,
) -> driver::Request {
    driver::Request {
        name: name.into(),
        config,
        schema: support::schema(),
        source: SourceRequirements {
            changes: Some(ChangeMode::Append),
            capture: Some(true),
            ..Default::default()
        },
        sink: SinkRequirements {
            changes: Some(ChangeMode::Append),
            ..Default::default()
        },
        verified_source: evidence,
        verified_sink: vec![],
    }
}
fn pages(schema: Arc<BoundSchema>) -> snapshot::Snapshot {
    snapshot::Snapshot::new(
        schema,
        Fingerprint::of(b"caller-pinned-snapshot"),
        [1, 23, 45, 6]
            .into_iter()
            .enumerate()
            .map(|(i, value)| snapshot::Page {
                token: [17 + i as u8 * 11; 16],
                rows: support::batch(&[value], i as u128 + 1),
            })
            .collect(),
    )
    .unwrap()
}
fn snapshot_request() -> driver::Request {
    request(
        "paged",
        config("private-a", 1, "snapshot-a"),
        vec![Requirement {
            name: "immutable-snapshot".into(),
            value: "pinned".into(),
        }],
    )
}
#[test]
fn authoring_public_registry_driver_runs_three_distinct_protocols() {
    let frames: Vec<Vec<u8>> = [b"1\n".as_slice(), b"2", b"3\n", b"4", b"5\n", b"6\n"]
        .into_iter()
        .map(<[u8]>::to_vec)
        .collect();
    let file = support::file::FileModel::with_input(frames.clone());
    let kafka = support::kafka::KafkaModel::with_input(vec![
        (4, frames[..5].to_vec()),
        (9, frames[5..].to_vec()),
    ]);
    let third = pages(support::schema());
    let registry = FrozenConnectors::new(vec![
        file.definition(),
        kafka.definition(),
        third.definition(),
    ])
    .unwrap();
    let fixture_config: BTreeMap<String, ConfigValue> = [
        ("mode".into(), ConfigValue::Text("explicit".into())),
        (
            "input".into(),
            ConfigValue::Text("caller-rotation-input".into()),
        ),
    ]
    .into();
    let evidence = vec![Requirement {
        name: "fixture-stability".into(),
        value: "verified".into(),
    }];
    let (_, waker) = support::task();
    let mut cx = Context::from_waker(&waker);
    let expected: Vec<_> = [1, 23, 45, 6]
        .into_iter()
        .enumerate()
        .map(|(i, v)| support::batch(&[v], i as u128 + 1))
        .collect();
    for (name, fixture) in [
        ("bounded", &file as &dyn Fixture),
        ("partitioned", &kafka as &dyn Fixture),
    ] {
        let r = request(name, fixture_config.clone(), evidence.clone());
        fixture.fence(support::owner(1));
        // Both refusal paths happen before factory acquisition or visible effects.
        let mut absent = request(name, fixture_config.clone(), vec![]);
        assert_eq!(
            driver::bind(&registry, &absent).err().unwrap().code(),
            InvalidCode::Unsupported
        );
        absent.verified_source = evidence.clone();
        absent.source.changes = Some(ChangeMode::CompleteReplace(vec![FieldId(1)]));
        assert!(driver::bind(&registry, &absent).is_err());
        absent.source.changes = Some(ChangeMode::Append);
        absent.sink.commitment = Some(Commitment::None);
        assert!(driver::bind(&registry, &absent).is_err());
        assert_eq!(fixture.resources(), 0);
        assert!(fixture.visible().is_empty());
        let store = support::store::Store::default();
        store.fence(support::owner(1));
        driver::exercise(
            &registry,
            &r,
            driver::Case {
                owner: support::owner(1),
                limits: support::LIMITS,
                manifest: support::MANIFEST,
                source: &expected,
                write: support::batch(&[7, 8], 1),
                visible: &[7, 8],
            },
            driver::Harness {
                input_ready: &|| fixture.signal_input(),
                write_complete: &|| fixture.complete_write(),
                resolution_complete: &|| fixture.complete_resolution(false),
                visible: &|| fixture.visible(),
                resources: &|| fixture.resources(),
            },
            &mut Decisions::new(store),
            &mut cx,
        );
    }
    third.fence(support::owner(1));
    let r = snapshot_request();
    let mut absent = snapshot_request();
    absent.verified_source.clear();
    assert!(driver::bind(&registry, &absent).is_err());
    absent.verified_source = r.verified_source.clone();
    absent.sink.commitment = Some(Commitment::RecoverableTransaction);
    assert!(driver::bind(&registry, &absent).is_err());
    assert_eq!(third.live(), 0);
    assert!(third.visible().is_empty());
    let store = support::store::Store::default();
    store.fence(support::owner(1));
    driver::exercise(
        &registry,
        &r,
        driver::Case {
            owner: support::owner(1),
            limits: support::LIMITS,
            manifest: support::MANIFEST,
            source: &expected,
            write: support::batch(&[7, 8], 1),
            visible: &[7, 8],
        },
        driver::Harness {
            input_ready: &|| {},
            write_complete: &|| {},
            resolution_complete: &|| panic!("no committer for this protocol"),
            visible: &|| third.visible().iter().flat_map(support::values).collect(),
            resources: &|| third.live(),
        },
        &mut Decisions::new(store),
        &mut cx,
    );
}
fn fresh(bound: &BoundSource, attempt: u128) -> Result<Box<dyn SourceReader>, Invalid> {
    bound.factory.create(SourceInit {
        owner: support::owner(attempt),
        component: ComponentId(1),
        binding: bound.binding.fingerprint(),
        restoration: None,
        restore: None,
        limits: support::LIMITS,
    })
}
fn recover(store: &support::store::Store, cx: &mut Context<'_>) -> Recovered {
    match driver::decide(
        &mut Decisions::new(store.crash_clone()),
        StoreRequest::Recover {
            owner: support::owner(2),
            bounds: support::RESTART,
        },
        cx,
    ) {
        Decision::Recovered(r) => r,
        other => panic!("{other:?}"),
    }
}
fn restore(
    bound: &BoundSource,
    state: SourceRecovery,
    permit: RestorePermit,
) -> Result<Box<dyn SourceReader>, Invalid> {
    driver::restore_source(bound, support::owner(2), support::LIMITS, state, permit)
}
#[test]
fn authoring_snapshot_nonempty_cut_rotation_and_authoritative_restore() {
    let model = pages(support::schema());
    model.fence(support::owner(1));
    let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
    let r = snapshot_request();
    let (old, _) = driver::bind(&registry, &r).unwrap();
    let (_, waker) = support::task();
    let mut cx = Context::from_waker(&waker);
    let mut reader = fresh(&old, 1).unwrap();
    driver::ready(reader.as_mut(), &mut cx);
    driver::row(
        reader.as_mut(),
        &support::batch(&[1], 1),
        1,
        &|| {},
        &mut cx,
    );
    driver::accepted(
        reader.submit_control(SourceCommand::Capture(CaptureRequest {
            operation: OperationId(1),
            checkpoint: CheckpointId(1),
        })),
    );
    let state = match reader.poll_notice(&mut cx) {
        Poll::Ready(Ok(Notice::SourceCaptured { capture, .. })) => {
            assert_eq!(capture.barrier.through, DeliverySeq(1));
            capture.state
        }
        other => panic!("{other:?}"),
    };
    let store = support::store::Store::default();
    store.fence(support::owner(1));
    let publication = Publication::new(
        support::owner(1),
        CheckpointId(1),
        None,
        vec![ParticipantRecord::Source(state.clone())],
        vec![],
        support::MANIFEST,
    )
    .unwrap();
    driver::decide(
        &mut Decisions::new(store.crash_clone()),
        StoreRequest::Publish(publication),
        &mut cx,
    );
    assert!(!format!("{old:?}", old = old.binding).contains("private-a"));
    assert!(!state.encode().windows(9).any(|b| b == b"private-a"));
    drop(reader);
    model.fence(support::owner(2));
    store.fence(support::owner(2));
    let mut rotated = snapshot_request();
    rotated.config = config("private-b", 4, "snapshot-a");
    let (new, _) = driver::bind(&registry, &rotated).unwrap();
    assert_ne!(old.binding.fingerprint(), new.binding.fingerprint());
    assert_eq!(
        old.binding.recovery_fingerprint(),
        new.binding.recovery_fingerprint()
    );
    assert!(
        new.factory
            .create(SourceInit {
                owner: support::owner(2),
                component: ComponentId(1),
                binding: old.binding.fingerprint(),
                restoration: None,
                restore: None,
                limits: support::LIMITS
            })
            .is_err()
    );
    let mut incompatible = snapshot_request();
    incompatible.config = config("private-b", 4, "other-snapshot");
    let (bad, _) = driver::bind(&registry, &incompatible).unwrap();
    let permit = recover(&store, &mut cx).restores.remove(0);
    assert_eq!(
        restore(&bad, state.clone(), permit).err().unwrap().code(),
        InvalidCode::Identity
    );
    assert_eq!(model.live(), 0);
    assert!(model.visible().is_empty());
    let mut selected = recover(&store, &mut cx);
    let mut resumed = restore(&new, state.clone(), selected.restores.remove(0)).unwrap();
    driver::ready(resumed.as_mut(), &mut cx);
    // Token/sequence/identity reset would replay 1 or renumber these external changes.
    for (seq, value) in [(2, 23), (3, 45), (4, 6)] {
        driver::row(
            resumed.as_mut(),
            &support::batch(&[value], seq),
            seq,
            &|| {},
            &mut cx,
        );
    }
    assert!(matches!(
        resumed.poll_output(&mut cx, &mut RowCredit::new(0)),
        Poll::Ready(Ok(SourceOutput::End {
            sequence: DeliverySeq(5)
        }))
    ));
    // Repeated authoritative selection cannot authorize a second construction.
    let permit = recover(&store, &mut cx).restores.remove(0);
    assert!(restore(&new, state, permit).is_err());
    resumed.request_cancel(CancelReason::Requested);
    assert!(matches!(resumed.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(model.live(), 0);
}
#[test]
fn authoring_snapshot_refusal_exclusivity_wakers_and_redacted_diagnostics() {
    let model = pages(support::schema());
    model.fence(support::owner(1));
    let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
    let mut r = snapshot_request();
    r.config = config("reject-this-secret", 1, "snapshot-a");
    let (denied, _) = driver::bind(&registry, &r).unwrap();
    let error = fresh(&denied, 1).err().unwrap();
    assert_eq!(error.code(), InvalidCode::Identity);
    let d = error.diagnostic().unwrap();
    assert_eq!(d.component(), snapshot::KIND);
    assert_eq!(d.operation(), Operation::CreateSource);
    assert_eq!(d.cause(), FailureCause::Authentication);
    assert!(d.detail().contains("replace"));
    assert!(d.detail().len() <= MAX_DIAGNOSTIC_BYTES);
    assert!(!format!("{error:?} {error}").contains("reject-this-secret"));
    let (bound, sink) = driver::bind(&registry, &snapshot_request()).unwrap();
    assert!(
        bound
            .factory
            .create(SourceInit {
                owner: support::owner(1),
                component: ComponentId(1),
                binding: bound.binding.fingerprint(),
                restoration: None,
                restore: None,
                limits: Limits {
                    rows: 0,
                    ..support::LIMITS
                }
            })
            .is_err()
    );
    assert_eq!(model.live(), 0);
    let mut reader = fresh(&bound, 1).unwrap();
    assert!(fresh(&bound, 1).is_err());
    let (again, _) = driver::bind(&registry, &snapshot_request()).unwrap();
    assert!(fresh(&again, 1).is_err());
    let (count, waker) = support::task();
    let mut cx = Context::from_waker(&waker);
    driver::ready(reader.as_mut(), &mut cx);
    assert!(matches!(
        reader.submit_control(SourceCommand::Finish(OperationId(1))),
        Submit::Refused { .. }
    ));
    driver::accepted(reader.submit_control(SourceCommand::Pause(OperationId(1))));
    assert!(matches!(
        reader.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    assert!(
        reader
            .poll_output(&mut cx, &mut RowCredit::new(32))
            .is_pending()
    );
    let before = count.0.load(Ordering::SeqCst);
    driver::accepted(reader.submit_control(SourceCommand::Resume(OperationId(2))));
    assert!(count.0.load(Ordering::SeqCst) > before);
    assert!(matches!(
        reader.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    assert!(matches!(
        reader.poll_output(&mut cx, &mut RowCredit::new(0)),
        Poll::Ready(Err(Refusal::Oversized { required_rows: 1 }))
    ));
    assert!(reader.poll_notice(&mut cx).is_pending());
    let before = count.0.load(Ordering::SeqCst);
    reader.request_cancel(CancelReason::Requested);
    assert!(count.0.load(Ordering::SeqCst) > before);
    assert!(matches!(
        reader.poll_closed(&mut cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
    assert!(fresh(&bound, 1).is_err());
    let mut writer = sink
        .factory
        .create_writer(WriterInit {
            owner: support::owner(1),
            component: ComponentId(2),
            binding: sink.binding.fingerprint(),
            restore: None,
            restoration: None,
            pending: vec![],
            resolved: None,
            limits: support::LIMITS,
        })
        .unwrap();
    driver::ready(writer.as_mut(), &mut cx);
    for command in [
        WriterCommand::Capture(CaptureRequest {
            operation: OperationId(1),
            checkpoint: CheckpointId(1),
        }),
        WriterCommand::Prepare {
            request: CaptureRequest {
                operation: OperationId(2),
                checkpoint: CheckpointId(1),
            },
            preparation: PreparationId(1),
        },
    ] {
        assert!(matches!(
            writer.submit_control(command),
            Submit::Refused {
                reason: Refusal::Unsupported,
                ..
            }
        ));
    }
    model.fence(support::owner(2));
    let failure = match writer.poll_notice(&mut cx) {
        Poll::Ready(Err(e)) => e,
        other => panic!("{other:?}"),
    };
    assert_eq!(failure.class(), FailureClass::StaleFence);
    assert_eq!(
        failure.diagnostic().unwrap().cause(),
        FailureCause::IncompatibleState
    );
    writer.request_cancel(CancelReason::Requested);
    assert!(matches!(writer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(model.live(), 0);
    assert!(model.visible().is_empty());
}
#[test]
fn authoring_driver_and_third_model_import_only_public_contracts() {
    for source in [
        include_str!("public_driver.rs"),
        include_str!("snapshot.rs"),
    ] {
        for forbidden in [
            "use super::",
            "use crate::",
            "support::",
            "file::",
            "kafka::",
            "Fixture",
            "expected_boundedness",
            ".commitment()",
        ] {
            assert!(
                !source.contains(forbidden),
                "private fixture dependency: {forbidden}"
            );
        }
    }
}

#[test]
fn authoring_snapshot_schema_and_profile_identity_refuse_before_effects() {
    let model = pages(support::schema());
    let d = model.definition();
    let r = snapshot_request();
    let config = d.config_schema().validate(r.config).unwrap();
    let offered = d.source_profiles(&config, &r.schema).unwrap();
    let selection = offered.select(&r.source).unwrap();
    // Public but foreign format/layout/profile selections cannot enter this definition.
    for variant in 0..4 {
        let mut identity = BindingIdentity {
            component_type: snapshot::KIND,
            version: 1,
            layout: 1,
            format: Fingerprint::of(b"typed-snapshot-pages-v1"),
        };
        let mut profile = selection.profile().clone();
        match variant {
            0 => identity.layout = 2,
            1 => identity.format = Fingerprint::of(b"other-format"),
            2 => profile.clocks = ClockSupport::None,
            _ => profile.replay = Replay::None,
        }
        let foreign = OfferedProfiles::new(identity, &config, &r.schema, vec![profile]).unwrap();
        assert_eq!(
            d.bind_selected_source(
                config.clone(),
                r.schema.clone(),
                &foreign.entries()[0],
                r.verified_source.clone()
            )
            .err()
            .unwrap()
            .code(),
            InvalidCode::Identity
        );
    }
    let changed_schema =
        Arc::new(BoundSchema::new(r.schema.arrow().clone(), vec![FieldId(1234)], 1, 4096).unwrap());
    assert!(
        d.bind_selected_source(config, changed_schema, selection, r.verified_source)
            .is_err()
    );
    assert!(model.visible().is_empty());
    assert_eq!(model.live(), 0);
    assert!(FrozenConnectors::new(vec![model.definition(), model.definition()]).is_err());
}

#[test]
fn authoring_snapshot_accepts_caller_schema_not_application_field_names() {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    let schema = Arc::new(
        BoundSchema::new(
            Arc::new(Schema::new(vec![Field::new(
                "caller_chosen_column",
                DataType::Int64,
                false,
            )])),
            vec![FieldId(901)],
            1,
            4096,
        )
        .unwrap(),
    );
    let make = |value, ordinal| {
        let values = RecordBatch::try_new(
            schema.arrow().clone(),
            vec![Arc::new(Int64Array::from(vec![value]))],
        )
        .unwrap();
        ChangeBatch::new(
            schema.clone(),
            vec![values],
            support::batch(&[value], ordinal).changes().to_vec(),
            support::LIMITS,
        )
        .unwrap()
    };
    let model = snapshot::Snapshot::new(
        schema.clone(),
        Fingerprint::of(b"second-caller-snapshot"),
        vec![snapshot::Page {
            token: [87; 16],
            rows: make(-99, 1),
        }],
    )
    .unwrap();
    model.fence(support::owner(1));
    let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
    let mut r = snapshot_request();
    r.schema = schema.clone();
    let store = support::store::Store::default();
    store.fence(support::owner(1));
    let (_, waker) = support::task();
    let mut cx = Context::from_waker(&waker);
    driver::exercise(
        &registry,
        &r,
        driver::Case {
            owner: support::owner(1),
            limits: support::LIMITS,
            manifest: support::MANIFEST,
            source: &[make(-99, 1)],
            write: make(i64::MIN, 3),
            visible: &[i64::MIN],
        },
        driver::Harness {
            input_ready: &|| {},
            write_complete: &|| {},
            resolution_complete: &|| panic!("unexpected commit"),
            visible: &|| model.visible().iter().flat_map(support::values).collect(),
            resources: &|| model.live(),
        },
        &mut Decisions::new(store),
        &mut cx,
    );
}

#[test]
fn authoring_snapshot_credit_control_wakers_and_capture_release() {
    let model = pages(support::schema());
    model.fence(support::owner(1));
    let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
    let (bound, _) = driver::bind(&registry, &snapshot_request()).unwrap();
    let mut reader = fresh(&bound, 1).unwrap();
    let (output, ow) = support::task();
    let mut ocx = Context::from_waker(&ow);
    let (notice, nw) = support::task();
    let mut ncx = Context::from_waker(&nw);
    driver::ready(reader.as_mut(), &mut ncx);
    let mut credit = RowCredit::new(1);
    let held = credit.lease(support::batch(&[10], 1)).unwrap();
    assert!(reader.poll_output(&mut ocx, &mut credit).is_pending());
    assert!(reader.poll_notice(&mut ncx).is_pending());
    assert_eq!(output.0.load(Ordering::SeqCst), 0);
    driver::accepted(reader.submit_control(SourceCommand::Pause(OperationId(1))));
    assert!(notice.0.load(Ordering::SeqCst) > 0);
    assert!(matches!(
        reader.poll_notice(&mut ncx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    driver::accepted(reader.submit_control(SourceCommand::Resume(OperationId(2))));
    assert!(output.0.load(Ordering::SeqCst) > 0);
    assert!(matches!(
        reader.poll_notice(&mut ncx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    let before = output.0.load(Ordering::SeqCst);
    for _ in 0..3 {
        assert!(reader.poll_output(&mut ocx, &mut credit).is_pending());
    }
    assert_eq!(
        output.0.load(Ordering::SeqCst),
        before,
        "credit suspension must not busy-wake"
    );
    drop(held);
    assert!(output.0.load(Ordering::SeqCst) > before);
    driver::row(
        reader.as_mut(),
        &support::batch(&[1], 1),
        1,
        &|| {},
        &mut ocx,
    );
    driver::accepted(
        reader.submit_control(SourceCommand::Capture(CaptureRequest {
            operation: OperationId(3),
            checkpoint: CheckpointId(1),
        })),
    );
    assert!(reader.poll_output(&mut ocx, &mut credit).is_pending());
    assert!(matches!(
        reader.submit_control(SourceCommand::Resume(OperationId(4))),
        Submit::Refused { .. }
    ));
    let state = match reader.poll_notice(&mut ncx) {
        Poll::Ready(Ok(Notice::SourceCaptured { capture, .. })) => {
            assert_eq!(capture.barrier.through, DeliverySeq(1));
            capture.state
        }
        other => panic!("{other:?}"),
    };
    let store = support::store::Store::default();
    store.fence(support::owner(1));
    let publication = Publication::new(
        support::owner(1),
        CheckpointId(1),
        None,
        vec![ParticipantRecord::Source(state)],
        vec![],
        support::MANIFEST,
    )
    .unwrap();
    let proof = match driver::decide(
        &mut Decisions::new(store),
        StoreRequest::Publish(publication),
        &mut ncx,
    ) {
        Decision::Published { proof, .. } => proof,
        other => panic!("{other:?}"),
    };
    let before = output.0.load(Ordering::SeqCst);
    driver::accepted(reader.submit_control(SourceCommand::Release {
        operation: OperationId(4),
        release: CaptureRelease::Published {
            checkpoint: CheckpointId(1),
            proof,
        },
    }));
    assert!(output.0.load(Ordering::SeqCst) > before);
    assert!(matches!(
        reader.poll_notice(&mut ncx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    driver::row(
        reader.as_mut(),
        &support::batch(&[23], 2),
        2,
        &|| {},
        &mut ocx,
    );
    assert!(reader.poll_notice(&mut ncx).is_pending());
    let before = notice.0.load(Ordering::SeqCst);
    reader.request_cancel(CancelReason::Requested);
    assert!(notice.0.load(Ordering::SeqCst) > before);
    assert!(matches!(reader.poll_closed(&mut ncx), Poll::Ready(Ok(_))));
    assert_eq!(model.live(), 0);
}

#[test]
fn authoring_snapshot_bounded_sink_refuses_unchanged_input_and_drains() {
    let model = pages(support::schema());
    model.fence(support::owner(1));
    let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
    let (_, bound) = driver::bind(&registry, &snapshot_request()).unwrap();
    let mut writer = bound
        .factory
        .create_writer(WriterInit {
            owner: support::owner(1),
            component: ComponentId(2),
            binding: bound.binding.fingerprint(),
            restore: None,
            restoration: None,
            pending: vec![],
            resolved: None,
            limits: support::LIMITS,
        })
        .unwrap();
    let (_, waker) = support::task();
    let mut cx = Context::from_waker(&waker);
    driver::ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(32);
    let input = |credit: &mut RowCredit, op| WriteInput {
        operation: OperationId(op),
        sequence: DeliverySeq(op),
        changes: credit.lease(support::batch(&[op as i64], op)).unwrap(),
    };
    driver::accepted(writer.submit_write(input(&mut credit, 1)));
    let rejected = input(&mut credit, 2);
    match writer.submit_write(rejected) {
        Submit::Refused {
            input,
            reason: Refusal::NotReady,
        } => {
            assert_eq!(input.operation, OperationId(2));
            driver::assert_batch(input.changes.batch(), &support::batch(&[2], 2));
            assert_eq!(credit.used(), 1);
            drop(input);
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(model.visible().len(), 1);
    assert_eq!(credit.used(), 0);
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    assert!(matches!(
        writer.submit_write(input(&mut credit, 1)),
        Submit::Refused {
            reason: Refusal::DuplicateOperation,
            ..
        }
    ));
    for op in 2..=16 {
        driver::accepted(writer.submit_write(input(&mut credit, op)));
        assert!(matches!(
            writer.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Written(_)))
        ));
    }
    assert!(matches!(
        writer.submit_write(input(&mut credit, 17)),
        Submit::Refused {
            reason: Refusal::Invalid(Invalid::Bounds),
            ..
        }
    ));
    assert_eq!(model.visible().len(), 16);
    assert_eq!(credit.used(), 0);
    driver::accepted(writer.submit_control(WriterCommand::Finish(OperationId(17))));
    assert!(matches!(
        writer.poll_closed(&mut cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
    assert_eq!(model.live(), 0);
}

#[test]
fn authoring_public_restore_driver_runs_three_opaque_representations() {
    let frames: Vec<Vec<u8>> = [b"1\n".as_slice(), b"2", b"3\n", b"4", b"5\n", b"6\n"]
        .into_iter()
        .map(<[u8]>::to_vec)
        .collect();
    let file = support::file::FileModel::with_input(frames.clone());
    let kafka = support::kafka::KafkaModel::with_input(vec![
        (4, frames[..5].to_vec()),
        (9, frames[5..].to_vec()),
    ]);
    let third = pages(support::schema());
    let registry = FrozenConnectors::new(vec![
        file.definition(),
        kafka.definition(),
        third.definition(),
    ])
    .unwrap();
    let (_, waker) = support::task();
    let mut cx = Context::from_waker(&waker);
    let expected: Vec<_> = [1, 23, 45, 6]
        .into_iter()
        .enumerate()
        .map(|(i, v)| support::batch(&[v], i as u128 + 1))
        .collect();
    let evidence = vec![Requirement {
        name: "fixture-stability".into(),
        value: "verified".into(),
    }];
    let fixture_config = |credential: &str, input: &str| -> BTreeMap<String, ConfigValue> {
        [
            ("mode".into(), ConfigValue::Text("explicit".into())),
            ("credential".into(), ConfigValue::Text(credential.into())),
            ("tuning".into(), ConfigValue::Integer(2)),
            ("input".into(), ConfigValue::Text(input.into())),
        ]
        .into()
    };
    for (name, fixture) in [
        ("bounded", &file as &dyn Fixture),
        ("partitioned", &kafka as &dyn Fixture),
    ] {
        fixture.fence(support::owner(1));
        let store = support::store::Store::default();
        store.fence(support::owner(1));
        driver::exercise_restore(
            &registry,
            driver::RestoreCase {
                original: &request(name, fixture_config("old-private", "a"), evidence.clone()),
                rotated: &request(name, fixture_config("new-private", "a"), evidence.clone()),
                incompatible: &request(name, fixture_config("new-private", "b"), evidence.clone()),
                owners: [support::owner(1), support::owner(2)],
                limits: support::LIMITS,
                manifest: support::MANIFEST,
                bounds: support::RESTART,
                expected: &expected,
            },
            &|| fixture.signal_input(),
            &|| {
                fixture.fence(support::owner(2));
                store.fence(support::owner(2));
            },
            &mut Decisions::new(store.crash_clone()),
            &mut cx,
        );
        assert_eq!(fixture.resources(), 0);
        assert!(fixture.visible().is_empty());
    }
    third.fence(support::owner(1));
    let store = support::store::Store::default();
    store.fence(support::owner(1));
    let mut rotated = snapshot_request();
    rotated.config = config("new-private", 4, "snapshot-a");
    let mut incompatible = snapshot_request();
    incompatible.config = config("new-private", 4, "snapshot-b");
    driver::exercise_restore(
        &registry,
        driver::RestoreCase {
            original: &snapshot_request(),
            rotated: &rotated,
            incompatible: &incompatible,
            owners: [support::owner(1), support::owner(2)],
            limits: support::LIMITS,
            manifest: support::MANIFEST,
            bounds: support::RESTART,
            expected: &expected,
        },
        &|| {},
        &|| {
            third.fence(support::owner(2));
            store.fence(support::owner(2));
        },
        &mut Decisions::new(store.crash_clone()),
        &mut cx,
    );
    assert_eq!(third.live(), 0);
    assert!(third.visible().is_empty());
}

#[test]
fn authoring_snapshot_restore_checks_current_authority_and_preserves_end() {
    let model = pages(support::schema());
    model.fence(support::owner(1));
    let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
    let (bound, _) = driver::bind(&registry, &snapshot_request()).unwrap();
    let (_, waker) = support::task();
    let mut cx = Context::from_waker(&waker);
    let mut reader = fresh(&bound, 1).unwrap();
    driver::ready(reader.as_mut(), &mut cx);
    for (i, v) in [1, 23, 45, 6].into_iter().enumerate() {
        driver::row(
            reader.as_mut(),
            &support::batch(&[v], i as u128 + 1),
            i as u128 + 1,
            &|| {},
            &mut cx,
        );
    }
    assert!(matches!(
        reader.poll_output(&mut cx, &mut RowCredit::new(0)),
        Poll::Ready(Ok(SourceOutput::End {
            sequence: DeliverySeq(5)
        }))
    ));
    let state = crate::capture(reader.as_mut(), 1, &mut cx).state;
    let store = support::store::Store::default();
    store.fence(support::owner(1));
    crate::publish(
        &mut Decisions::new(store.crash_clone()),
        support::owner(1),
        CheckpointId(1),
        None,
        Some(&state),
        None,
        &mut cx,
    );
    drop(reader);
    model.fence(support::owner(2));
    store.fence(support::owner(2));
    let stale = recover(&store, &mut cx).restores.remove(0);
    // Change storage authority alone: the connector's own owner still matches 2.
    // A cached selection or connector-local fence check cannot detect this.
    store.fence(support::owner(3));
    assert_eq!(
        restore(&bound, state.clone(), stale).err().unwrap().code(),
        InvalidCode::Identity
    );
    assert_eq!(model.live(), 0);
    model.fence(support::owner(3));
    let mut selected = match driver::decide(
        &mut Decisions::new(store.crash_clone()),
        StoreRequest::Recover {
            owner: support::owner(3),
            bounds: support::RESTART,
        },
        &mut cx,
    ) {
        Decision::Recovered(r) => r,
        other => panic!("{other:?}"),
    };
    let mut resumed = driver::restore_source(
        &bound,
        support::owner(3),
        support::LIMITS,
        state,
        selected.restores.remove(0),
    )
    .unwrap();
    let (readiness, output_waker) = support::task();
    let mut output_cx = Context::from_waker(&output_waker);
    assert!(
        resumed
            .poll_output(&mut output_cx, &mut RowCredit::new(0))
            .is_pending()
    );
    assert_eq!(readiness.0.load(Ordering::SeqCst), 0);
    driver::ready(resumed.as_mut(), &mut cx);
    assert_eq!(resumed.status(), Lifecycle::Ended);
    assert_eq!(
        readiness.0.load(Ordering::SeqCst),
        1,
        "restored terminal readiness also wakes the output task"
    );
    assert!(
        resumed
            .poll_output(&mut output_cx, &mut RowCredit::new(0))
            .is_pending(),
        "restored End must not be emitted a second time"
    );
    assert_eq!(
        readiness.0.load(Ordering::SeqCst),
        1,
        "restored End must not busy-self-wake"
    );
    assert!(
        matches!(
            resumed.submit_control(SourceCommand::Finish(OperationId(1))),
            Submit::Refused { .. }
        ),
        "restored End still needs final capture/publication release"
    );
    let capture = crate::capture(resumed.as_mut(), 2, &mut cx);
    assert_eq!(capture.barrier.through, DeliverySeq(5));
    let (proof, _) = crate::publish(
        &mut Decisions::new(store.crash_clone()),
        support::owner(3),
        CheckpointId(2),
        Some(CheckpointId(1)),
        Some(&capture.state),
        None,
        &mut cx,
    );
    crate::release_source(resumed.as_mut(), 2, proof, &mut cx);
    driver::accepted(resumed.submit_control(SourceCommand::Finish(OperationId(22))));
    assert!(matches!(resumed.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(model.live(), 0);
    assert!(matches!(
        resumed.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Controlled(OperationId(22))))
    ));
    assert!(matches!(
        resumed.poll_notice(&mut cx),
        Poll::Ready(Err(AttemptFailure::Closed))
    ));
}

#[test]
fn authoring_snapshot_inventory_and_setup_bounds() {
    let page = snapshot::Page {
        token: [8; 16],
        rows: support::batch(&[1], 1),
    };
    assert!(
        snapshot::Snapshot::new(
            support::schema(),
            Fingerprint::of(b"a"),
            vec![page.clone(); 17]
        )
        .is_err()
    );
    assert!(
        snapshot::Snapshot::new(
            support::schema(),
            Fingerprint::of(b"a"),
            vec![page.clone(), page.clone()]
        )
        .is_err()
    );
    assert!(
        snapshot::Snapshot::new(
            support::schema(),
            Fingerprint::of(b"a"),
            vec![snapshot::Page {
                token: [0; 16],
                ..page
            }]
        )
        .is_err()
    );
    let model = pages(support::schema());
    let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
    let mut r = snapshot_request();
    r.config = config("private-a", 5, "snapshot-a");
    assert_eq!(
        driver::bind(&registry, &r).err().unwrap().code(),
        InvalidCode::Bounds
    );
    r.config = config("reject-this-secret", 1, "snapshot-a");
    let (_, sink) = driver::bind(&registry, &r).unwrap();
    let error = sink
        .factory
        .create_writer(WriterInit {
            owner: support::owner(1),
            component: ComponentId(2),
            binding: sink.binding.fingerprint(),
            restore: None,
            restoration: None,
            pending: vec![],
            resolved: None,
            limits: support::LIMITS,
        })
        .err()
        .unwrap();
    assert_eq!(
        error.diagnostic().unwrap().operation(),
        Operation::CreateWriter
    );
    assert!(!format!("{error:?}").contains("reject-this-secret"));
    let d = registry.resolve("paged").unwrap();
    let config = d.config_schema().validate(r.config).unwrap();
    let error = d
        .start_discovery(DiscoveryRequest {
            config,
            max_fields: 1,
            max_bytes: 4096,
        })
        .err()
        .unwrap();
    assert_eq!(error.diagnostic().unwrap().operation(), Operation::Discover);
    assert_eq!(model.live(), 0);
    assert!(model.visible().is_empty());
}

fn snapshot_writer(bound: &BoundSink, attempt: u128) -> Box<dyn SinkWriter> {
    bound
        .factory
        .create_writer(WriterInit {
            owner: support::owner(attempt),
            component: ComponentId(2),
            binding: bound.binding.fingerprint(),
            restore: None,
            restoration: None,
            pending: vec![],
            resolved: None,
            limits: support::LIMITS,
        })
        .unwrap()
}

#[test]
fn authoring_review_fence_between_admission_and_effect_refuses_unchanged() {
    use std::sync::Barrier;
    let model = pages(support::schema());
    model.fence(support::owner(1));
    let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
    let (_, bound) = driver::bind(&registry, &snapshot_request()).unwrap();
    let mut writer = snapshot_writer(&bound, 1);
    let (_, waker) = support::task();
    let mut cx = Context::from_waker(&waker);
    driver::ready(writer.as_mut(), &mut cx);
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let (at_effect, continue_effect) = (entered.clone(), resume.clone());
    model.before_next_write(move || {
        at_effect.wait();
        continue_effect.wait();
    });
    let mut credit = RowCredit::new(1);
    let input = WriteInput {
        operation: OperationId(1),
        sequence: DeliverySeq(1),
        changes: credit.lease(support::batch(&[7], 1)).unwrap(),
    };
    let worker = std::thread::spawn(move || {
        let result = writer.submit_write(input);
        (writer, result)
    });
    entered.wait();
    model.fence(support::owner(2));
    resume.wait();
    let (mut writer, result) = worker.join().unwrap();
    match result {
        Submit::Refused {
            input,
            reason: Refusal::Invalid(error),
        } => {
            assert_eq!(error.code(), InvalidCode::Identity);
            assert_eq!(input.operation, OperationId(1));
            assert_eq!(input.sequence, DeliverySeq(1));
            driver::assert_batch(input.changes.batch(), &support::batch(&[7], 1));
            assert_eq!(credit.used(), 1);
            drop(input);
        }
        other => panic!("completed fence must refuse unchanged input, got {other:?}"),
    }
    assert_eq!(credit.used(), 0);
    assert!(model.visible().is_empty());
    writer.request_cancel(CancelReason::Requested);
    assert!(matches!(
        writer.poll_closed(&mut cx),
        Poll::Ready(Ok(CloseReport {
            completed_operations: 0,
            outstanding_resources: 0
        }))
    ));
    let mut fresh = snapshot_writer(&bound, 2);
    driver::ready(fresh.as_mut(), &mut cx);
    driver::accepted(fresh.submit_write(WriteInput {
        operation: OperationId(1),
        sequence: DeliverySeq(1),
        changes: credit.lease(support::batch(&[9], 1)).unwrap(),
    }));
    assert!(matches!(
        fresh.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(OperationId(1))))
    ));
    assert_eq!(
        model
            .visible()
            .iter()
            .flat_map(support::values)
            .collect::<Vec<_>>(),
        vec![9]
    );
    fresh.request_cancel(CancelReason::Requested);
    assert!(matches!(fresh.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(model.live(), 0);
}

#[test]
fn authoring_review_close_preserves_accepted_write_capture_and_control_notices() {
    for cancel in [false, true] {
        let model = pages(support::schema());
        model.fence(support::owner(1));
        let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
        let (source, sink) = driver::bind(&registry, &snapshot_request()).unwrap();
        let mut writer = snapshot_writer(&sink, 1);
        let mut reader = fresh(&source, 1).unwrap();
        let (_, waker) = support::task();
        let mut cx = Context::from_waker(&waker);
        driver::ready(writer.as_mut(), &mut cx);
        driver::ready(reader.as_mut(), &mut cx);
        let mut credit = RowCredit::new(1);
        driver::accepted(writer.submit_write(WriteInput {
            operation: OperationId(1),
            sequence: DeliverySeq(1),
            changes: credit.lease(support::batch(&[7], 1)).unwrap(),
        }));
        assert_eq!(
            credit.used(),
            0,
            "synchronous write must release its row lease before close"
        );
        assert!(matches!(
            writer.submit_control(WriterCommand::Finish(OperationId(2))),
            Submit::Refused {
                reason: Refusal::NotReady,
                ..
            }
        ));
        if cancel {
            writer.request_cancel(CancelReason::Requested);
            writer.request_cancel(CancelReason::Requested);
            assert!(matches!(
                writer.poll_closed(&mut cx),
                Poll::Ready(Ok(CloseReport {
                    completed_operations: 1,
                    outstanding_resources: 0
                }))
            ));
        }
        assert!(
            matches!(
                writer.poll_notice(&mut cx),
                Poll::Ready(Ok(Notice::Written(OperationId(1))))
            ),
            "accepted Written must survive close"
        );
        if !cancel {
            driver::accepted(writer.submit_control(WriterCommand::Finish(OperationId(2))));
        }
        assert!(matches!(writer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
        if !cancel {
            assert!(
                matches!(
                    writer.poll_notice(&mut cx),
                    Poll::Ready(Ok(Notice::Controlled(OperationId(2))))
                ),
                "accepted Finish completion must survive close"
            );
        }
        assert!(matches!(
            writer.poll_notice(&mut cx),
            Poll::Ready(Err(AttemptFailure::Closed))
        ));
        assert!(matches!(writer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
        driver::accepted(
            reader.submit_control(SourceCommand::Capture(CaptureRequest {
                operation: OperationId(10),
                checkpoint: CheckpointId(1),
            })),
        );
        assert!(matches!(
            reader.submit_control(SourceCommand::Finish(OperationId(11))),
            Submit::Refused { .. }
        ));
        reader.request_cancel(CancelReason::Requested);
        reader.request_cancel(CancelReason::Requested);
        assert!(matches!(
            reader.poll_closed(&mut cx),
            Poll::Ready(Ok(CloseReport {
                completed_operations: 1,
                outstanding_resources: 0
            }))
        ));
        let captured = match reader.poll_notice(&mut cx) {
            Poll::Ready(Ok(Notice::SourceCaptured {
                operation: OperationId(10),
                capture,
            })) => capture,
            other => panic!("accepted capture payload lost: {other:?}"),
        };
        assert_eq!(captured.barrier.checkpoint, CheckpointId(1));
        assert_eq!(captured.barrier.through, DeliverySeq(0));
        assert_eq!(captured.state.identity().component, ComponentId(1));
        assert!(matches!(
            reader.poll_notice(&mut cx),
            Poll::Ready(Err(AttemptFailure::Closed))
        ));
        assert!(matches!(reader.poll_closed(&mut cx), Poll::Ready(Ok(_))));
        assert_eq!(model.live(), 0);
    }
}

#[test]
fn authoring_review_failed_capture_survives_cancellation_before_and_after_failure() {
    for observe_first in [false, true] {
        let model = pages(support::schema());
        model.fence(support::owner(1));
        let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
        let (bound, _) = driver::bind(&registry, &snapshot_request()).unwrap();
        let mut reader = fresh(&bound, 1).unwrap();
        let (_, waker) = support::task();
        let mut cx = Context::from_waker(&waker);
        driver::ready(reader.as_mut(), &mut cx);
        crate::capture(reader.as_mut(), 1, &mut cx);
        driver::accepted(reader.submit_control(SourceCommand::Release {
            operation: OperationId(11),
            release: CaptureRelease::Failed {
                checkpoint: CheckpointId(1),
            },
        }));
        assert_eq!(reader.status(), Lifecycle::Poisoned);
        assert!(matches!(
            reader.submit_control(SourceCommand::Capture(CaptureRequest {
                operation: OperationId(12),
                checkpoint: CheckpointId(2)
            })),
            Submit::Refused { .. }
        ));
        if observe_first {
            assert!(matches!(
                reader.poll_notice(&mut cx),
                Poll::Ready(Ok(Notice::Controlled(OperationId(11))))
            ));
            match reader.poll_notice(&mut cx) {
                Poll::Ready(Err(e)) => assert_eq!(e.class(), FailureClass::PossibleEffects),
                other => panic!("{other:?}"),
            }
        }
        reader.request_cancel(CancelReason::Requested);
        reader.request_cancel(CancelReason::Requested);
        if !observe_first {
            assert!(matches!(
                reader.poll_notice(&mut cx),
                Poll::Ready(Ok(Notice::Controlled(OperationId(11))))
            ));
        }
        match reader.poll_notice(&mut cx) {
            Poll::Ready(Err(e)) => assert_eq!(e.class(), FailureClass::PossibleEffects),
            other => panic!("cancel erased latched failure: {other:?}"),
        }
        assert!(matches!(
            reader.poll_closed(&mut cx),
            Poll::Ready(Ok(CloseReport {
                completed_operations: 2,
                outstanding_resources: 0
            }))
        ));
        match reader.poll_notice(&mut cx) {
            Poll::Ready(Err(e)) => assert_eq!(e.class(), FailureClass::PossibleEffects),
            other => panic!("close erased latched failure: {other:?}"),
        }
        reader.request_cancel(CancelReason::Requested);
        assert!(matches!(reader.poll_closed(&mut cx), Poll::Ready(Ok(_))));
        assert_eq!(model.live(), 0);
    }
}

#[test]
fn authoring_review_readiness_wakes_distinct_output_without_pending_self_wakes() {
    for empty in [false, true] {
        let model = if empty {
            snapshot::Snapshot::new(support::schema(), Fingerprint::of(b"empty"), vec![]).unwrap()
        } else {
            pages(support::schema())
        };
        model.fence(support::owner(1));
        let registry = FrozenConnectors::new(vec![model.definition()]).unwrap();
        let (bound, _) = driver::bind(&registry, &snapshot_request()).unwrap();
        let mut reader = fresh(&bound, 1).unwrap();
        let (output, ow) = support::task();
        let mut ocx = Context::from_waker(&ow);
        let (notice, nw) = support::task();
        let mut ncx = Context::from_waker(&nw);
        let mut credit = RowCredit::new(1);
        for _ in 0..3 {
            assert!(reader.poll_output(&mut ocx, &mut credit).is_pending());
        }
        assert_eq!(output.0.load(Ordering::SeqCst), 0);
        driver::ready(reader.as_mut(), &mut ncx);
        assert_eq!(
            output.0.load(Ordering::SeqCst),
            1,
            "Ready must wake output before any manual repoll"
        );
        assert_eq!(
            notice.0.load(Ordering::SeqCst),
            0,
            "output wake must be actor-port-local"
        );
        if empty {
            assert!(matches!(
                reader.poll_output(&mut ocx, &mut credit),
                Poll::Ready(Ok(SourceOutput::End {
                    sequence: DeliverySeq(1)
                }))
            ));
        } else {
            let held = credit.lease(support::batch(&[0], 1)).unwrap();
            let before = output.0.load(Ordering::SeqCst);
            for _ in 0..3 {
                assert!(reader.poll_output(&mut ocx, &mut credit).is_pending());
            }
            assert_eq!(output.0.load(Ordering::SeqCst), before);
            drop(held);
            assert!(output.0.load(Ordering::SeqCst) > before);
            driver::row(
                reader.as_mut(),
                &support::batch(&[1], 1),
                1,
                &|| {},
                &mut ocx,
            );
        }
        reader.request_cancel(CancelReason::Requested);
        assert!(matches!(reader.poll_closed(&mut ncx), Poll::Ready(Ok(_))));
        assert_eq!(model.live(), 0);
    }
}
