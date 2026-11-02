use super::*;
use crate::{accepted, capture, decision, prepare, publish, ready, release_source, write};

fn config_for(
    d: &dyn ConnectorDefinition,
    credential: &str,
    tuning: i64,
    input: &str,
) -> ValidatedConfig {
    d.config_schema()
        .validate(
            [
                ("mode".into(), ConfigValue::Text("explicit".into())),
                ("credential".into(), ConfigValue::Text(credential.into())),
                ("tuning".into(), ConfigValue::Integer(tuning)),
                ("input".into(), ConfigValue::Text(input.into())),
            ]
            .into(),
        )
        .unwrap()
}
fn source(d: &dyn ConnectorDefinition, config: ValidatedConfig) -> BoundSource {
    let profiles = d.source_profiles(&config, &schema()).unwrap();
    let selection = profiles
        .select(&SourceRequirements {
            capture: Some(true),
            changes: Some(ChangeMode::Append),
            ..Default::default()
        })
        .unwrap();
    // Independent fixture prerequisite evidence; never copy offered prerequisites.
    d.bind_selected_source(
        config,
        schema(),
        selection,
        vec![Requirement {
            name: "fixture-stability".into(),
            value: "verified".into(),
        }],
    )
    .unwrap()
}
fn sink(d: &dyn ConnectorDefinition, config: ValidatedConfig) -> BoundSink {
    let profiles = d.sink_profiles(&config, &schema()).unwrap();
    let selection = profiles
        .select(&SinkRequirements {
            recoverable_writer: Some(true),
            changes: Some(ChangeMode::Append),
            ..Default::default()
        })
        .unwrap();
    d.bind_selected_sink(config, schema(), selection, vec![])
        .unwrap()
}

#[test]
fn foundation_operational_config_does_not_change_recovery_identity() {
    let conservative = ConfigSchema::new(
        vec![ConfigField {
            name: "credential".into(),
            kind: ConfigType::Text,
            required: true,
        }],
        256,
    )
    .unwrap();
    let first = conservative
        .validate([("credential".into(), ConfigValue::Text("old-secret".into()))].into())
        .unwrap();
    let rotated = conservative
        .validate([("credential".into(), ConfigValue::Text("new-secret".into()))].into())
        .unwrap();
    assert_ne!(
        first.recovery_fingerprint(),
        rotated.recovery_fingerprint(),
        "compatibility must require an explicit connector policy"
    );
    for f in [
        Box::new(file::FileModel::new()) as Box<dyn Fixture>,
        Box::new(kafka::KafkaModel::new()),
    ] {
        let d = f.definition();
        let old = sink(
            d.as_ref(),
            config_for(d.as_ref(), "old-secret", 1, "input-a"),
        );
        let new = sink(
            d.as_ref(),
            config_for(d.as_ref(), "rotated-secret", 2, "input-a"),
        );
        assert_ne!(
            old.binding.config().fingerprint(),
            new.binding.config().fingerprint()
        );
        assert_ne!(old.binding.fingerprint(), new.binding.fingerprint());
        assert_eq!(
            old.binding.recovery_fingerprint(),
            new.binding.recovery_fingerprint()
        );
        let semantic = sink(
            d.as_ref(),
            config_for(d.as_ref(), "rotated-secret", 2, "input-b"),
        );
        assert_ne!(
            new.binding.recovery_fingerprint(),
            semantic.binding.recovery_fingerprint()
        );
        for change in 0..4 {
            let mut identity = new.binding.identity().clone();
            let mut profile = new.binding.profile().clone();
            let mut bound_schema = schema();
            match change {
                0 => identity.format = Fingerprint::of(b"different-format"),
                1 => identity.layout += 1,
                2 => profile.durability = Durability::SharedExternal,
                _ => {
                    bound_schema = Arc::new(
                        BoundSchema::new(schema().arrow().clone(), vec![FieldId(2)], 1, 4096)
                            .unwrap(),
                    )
                }
            }
            let changed = SinkBinding::bind(
                identity,
                new.binding.config().clone(),
                bound_schema,
                profile.clone(),
                &[profile],
                &[],
            )
            .unwrap();
            assert_ne!(
                new.binding.recovery_fingerprint(),
                changed.recovery_fingerprint()
            );
        }
        let debug = format!("{:?} {:?}", new.binding, new.binding.config());
        assert!(!debug.contains("rotated-secret"));
        assert_eq!(f.resources(), 0);
        assert!(f.visible().is_empty());
    }
}

#[test]
fn foundation_profiles_are_public_bounded_and_provenance_checked() {
    let file = file::FileModel::new();
    let kafka = kafka::KafkaModel::new();
    let file_def = file.definition();
    let kafka_def = kafka.definition();
    let foreign = config_for(file_def.as_ref(), "safe", 1, "a");
    assert!(kafka_def.source_profiles(&foreign, &schema()).is_err());
    // A caller cannot redefine the projection to ignore input identity.
    let forged = ConfigSchema::for_connector(
        file_def.descriptor().identity,
        vec![
            ConfigField {
                name: "mode".into(),
                kind: ConfigType::Text,
                required: true,
            },
            ConfigField {
                name: "input".into(),
                kind: ConfigType::Text,
                required: false,
            },
            ConfigField {
                name: "credential".into(),
                kind: ConfigType::Text,
                required: false,
            },
            ConfigField {
                name: "tuning".into(),
                kind: ConfigType::Integer,
                required: false,
            },
        ],
        1024,
        vec!["credential".into(), "tuning".into(), "input".into()],
    )
    .unwrap()
    .validate([("mode".into(), ConfigValue::Text("explicit".into()))].into())
    .unwrap();
    assert!(file_def.source_profiles(&forged, &schema()).is_err());
    for d in [file_def, kafka_def] {
        let config = config_for(d.as_ref(), "safe", 1, "a");
        let profiles = d.source_profiles(&config, &schema()).unwrap();
        let selected = profiles.select(&SourceRequirements::default()).unwrap();
        let again = d.source_profiles(&config, &schema()).unwrap();
        assert_eq!(selected.id(), again.entries()[0].id());
        assert!(
            d.bind_selected_source(config.clone(), schema(), selected, vec![])
                .is_err()
        );
        assert!(
            d.bind_selected_source(
                config_for(d.as_ref(), "rotated", 2, "a"),
                schema(),
                selected,
                vec![]
            )
            .is_err()
        );
        let impossible = SourceRequirements {
            changes: Some(ChangeMode::CompleteReplace(vec![FieldId(1)])),
            ..Default::default()
        };
        assert!(profiles.select(&impossible).is_err());
        let mut mutated = selected.profile().clone();
        mutated.clocks = ClockSupport::None;
        assert!(
            d.bind_source(SourceBindRequest {
                config: config.clone(),
                schema: schema(),
                profile: mutated,
                verified: vec![Requirement {
                    name: "fixture-stability".into(),
                    value: "verified".into()
                }]
            })
            .is_err()
        );
        let p = selected.profile().clone();
        assert!(
            OfferedProfiles::new(
                bind_identity(d.descriptor().identity),
                &config,
                &schema(),
                vec![p.clone(); MAX_PROFILES + 1]
            )
            .is_err()
        );
        let mut oversized = p;
        oversized.prerequisites[0].value = "x".repeat(MAX_PROFILE_BYTES + 1);
        assert!(
            OfferedProfiles::new(
                bind_identity(d.descriptor().identity),
                &config,
                &schema(),
                vec![oversized]
            )
            .is_err()
        );
    }
    assert_eq!(file.resources(), 0);
    assert_eq!(kafka.resources(), 0);
    assert!(file.visible().is_empty());
    assert!(kafka.visible().is_empty());
}

fn recovery(f: &dyn Fixture, historical: bool) {
    f.rotation_input();
    let d = f.definition();
    let first_config = config_for(d.as_ref(), "old-secret", 1, "a");
    let old_source = source(d.as_ref(), first_config.clone());
    let old_sink = sink(d.as_ref(), first_config);
    f.fence(owner(1));
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let store = store::Store::default();
    store.fence(owner(1));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut reader = old_source
        .factory
        .create(SourceInit {
            owner: owner(1),
            component: ComponentId(1),
            binding: old_source.binding.fingerprint(),
            restore: None,
            restoration: None,
            limits: LIMITS,
        })
        .unwrap();
    let mut writer = old_sink
        .factory
        .create_writer(WriterInit {
            owner: owner(1),
            component: ComponentId(2),
            binding: old_sink.binding.fingerprint(),
            restore: None,
            restoration: None,
            pending: vec![],
            resolved: None,
            limits: LIMITS,
        })
        .unwrap();
    ready(reader.as_mut(), &mut cx);
    ready(writer.as_mut(), &mut cx);
    // Independent expected accepted prefix. Comparing two implementations would
    // not detect a common cursor/identity reset bug.
    assert_source_row(reader.as_mut(), f, &mut cx, 1, 1);
    f.signal_input();
    let mut source_credit = RowCredit::new(32);
    assert!(reader.poll_output(&mut cx, &mut source_credit).is_pending()); // retained "2"
    let mut credit = RowCredit::new(32);
    write(writer.as_mut(), &[7, 8], 1, &mut credit);
    f.complete_write();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    let cut = capture(reader.as_mut(), 1, &mut cx);
    assert_eq!(
        cut.barrier.through,
        DeliverySeq(1),
        "rotation coverage requires an accepted prefix, not the initial empty cut"
    );
    let mut captured = cut.state;
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    let (proof, _) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        Some(&captured),
        Some(&prepared),
        &mut cx,
    );
    if historical {
        release_source(reader.as_mut(), 1, proof, &mut cx);
        assert_source_row(reader.as_mut(), f, &mut cx, 23, 2);
        f.signal_input();
        assert!(reader.poll_output(&mut cx, &mut source_credit).is_pending()); // retained "4"
        let next = capture(reader.as_mut(), 2, &mut cx);
        assert_eq!(next.barrier.through, DeliverySeq(2));
        assert_ne!(captured.digest(), next.state.digest());
        captured = next.state;
        publish(
            &mut decisions,
            owner(1),
            CheckpointId(2),
            Some(CheckpointId(1)),
            Some(&captured),
            None,
            &mut cx,
        );
    }
    for serialized in [
        captured.encode(),
        prepared.writer_state.encode(),
        prepared.committables[0].encode(),
    ] {
        assert!(
            !serialized
                .windows(b"old-secret".len())
                .any(|window| window == b"old-secret")
        );
    }
    drop(reader);
    drop(writer);
    f.fence(owner(2));
    store.fence(owner(2));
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
        Decision::Recovered(r) => r,
        other => panic!("{other:?}"),
    };
    let current_config = config_for(d.as_ref(), "new-secret", 4, "a");
    let new_source = source(d.as_ref(), current_config.clone());
    let new_sink = sink(d.as_ref(), current_config);
    // Old exact identity is never accepted by a newly frozen factory.
    assert!(
        new_source
            .factory
            .create(SourceInit {
                owner: owner(2),
                component: ComponentId(1),
                binding: old_source.binding.fingerprint(),
                restore: None,
                restoration: None,
                limits: LIMITS
            })
            .is_err()
    );
    let incompatible = source(d.as_ref(), config_for(d.as_ref(), "new-secret", 4, "b"));
    // Genuine selected authority cannot make changed semantic input compatible.
    let incompatible_permit = restore_permit(&mut recovered, ActorRole::Source);
    let error = incompatible
        .factory
        .create(SourceInit {
            owner: owner(2),
            component: ComponentId(1),
            binding: incompatible.binding.fingerprint(),
            restore: Some(captured.clone()),
            restoration: Some(incompatible_permit),
            limits: LIMITS,
        })
        .err()
        .unwrap();
    assert_eq!(error.code(), InvalidCode::Identity);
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
        Decision::Recovered(r) => r,
        other => panic!("{other:?}"),
    };
    let mut restored = new_source
        .factory
        .create(SourceInit {
            owner: owner(2),
            component: ComponentId(1),
            binding: new_source.binding.fingerprint(),
            restore: Some(captured),
            restoration: Some(restore_permit(&mut recovered, ActorRole::Source)),
            limits: LIMITS,
        })
        .unwrap();
    ready(restored.as_mut(), &mut cx);
    // A reset cursor would replay 1; a reset decoder would emit 3 rather than
    // 23 (or 5 rather than 45); a reset sequence/order would fail metadata checks.
    if !historical {
        assert_source_row(restored.as_mut(), f, &mut cx, 23, 2);
    } else {
        assert_source_row(restored.as_mut(), f, &mut cx, 45, 3);
    }
    if !historical {
        f.signal_input();
        assert!(
            restored
                .poll_output(&mut cx, &mut source_credit)
                .is_pending()
        );
        assert_source_row(restored.as_mut(), f, &mut cx, 45, 3);
    }
    assert_source_row(restored.as_mut(), f, &mut cx, 6, 4);
    // No duplicate/prefix replay after the independently specified continuation.
    f.signal_input();
    assert!(matches!(
        restored.poll_output(&mut cx, &mut source_credit),
        Poll::Pending
            | Poll::Ready(Ok(SourceOutput::End {
                sequence: DeliverySeq(5)
            }))
    ));
    let mut resumed_writer = if !historical {
        let writer = new_sink
            .factory
            .create_writer(WriterInit {
                owner: owner(2),
                component: ComponentId(2),
                binding: new_sink.binding.fingerprint(),
                restore: Some(prepared.writer_state.clone()),
                restoration: Some(restore_permit(&mut recovered, ActorRole::Writer)),
                pending: prepared.committables.clone(),
                resolved: None,
                limits: LIMITS,
            })
            .unwrap();
        assert_eq!(writer.status(), Lifecycle::Prepared);
        Some(writer)
    } else {
        None
    };
    let mut committer = new_sink
        .factory
        .create_committer(CommitterInit {
            owner: owner(2),
            component: ComponentId(2),
            binding: new_sink.binding.fingerprint(),
        })
        .unwrap();
    ready(committer.as_mut(), &mut cx);
    assert_eq!(recovered.commits.len(), 1);
    let pending = recovered.commits.remove(0);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Commit {
            material: pending.material,
            authorization: pending.authorization,
        },
    }));
    f.complete_resolution(false);
    assert!(matches!(
        committer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved {
            resolution: CommitResolution::Committed | CommitResolution::AlreadyCommitted,
            ..
        }))
    ));
    assert_eq!(f.visible(), vec![7, 8]);
    if let Some(writer) = &mut resumed_writer {
        assert_eq!(writer.status(), Lifecycle::Prepared); // no implicit release
        writer.request_cancel(CancelReason::Requested);
        assert!(matches!(writer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    }
    restored.request_cancel(CancelReason::Requested);
    committer.request_cancel(CancelReason::Requested);
    assert!(matches!(restored.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert!(matches!(committer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(f.resources(), 0);
}
fn assert_source_row(
    reader: &mut dyn SourceReader,
    fixture: &dyn Fixture,
    cx: &mut Context<'_>,
    expected_value: i64,
    ordinal: u128,
) {
    fixture.signal_input();
    let mut credit = RowCredit::new(32);
    match reader.poll_output(cx, &mut credit) {
        Poll::Ready(Ok(SourceOutput::Data { sequence, changes })) => {
            assert_eq!(sequence, DeliverySeq(ordinal));
            assert_eq!(values(changes.batch()), vec![expected_value]);
            assert_eq!(
                changes.batch().changes(),
                &[AcceptedChange {
                    id: LogicalChangeId(ordinal),
                    trigger: TriggerContext::Single {
                        origin: ComponentId(1),
                        clock: EventClock {
                            timeline: TimelineId(1),
                            timestamp_nanos: 3
                        },
                    },
                    order: LogicalOrder(ordinal),
                    transitions: vec![RowTransition {
                        row_id: LogicalRowId(ordinal),
                        before: None,
                        after: Some(RowImage {
                            value: RowRef { batch: 0, row: 0 },
                            original_clock: Some(EventClock {
                                timeline: TimelineId(1),
                                timestamp_nanos: 3
                            }),
                            order: LogicalOrder(ordinal),
                        }),
                    }],
                }]
            );
        }
        other => {
            panic!("expected independently specified row {expected_value} at {ordinal}: {other:?}")
        }
    }
}
#[test]
fn foundation_file_compatible_restore() {
    recovery(&file::FileModel::new(), false);
}
#[test]
fn foundation_kafka_compatible_restore() {
    recovery(&kafka::KafkaModel::new(), false);
}
#[test]
fn foundation_file_historical_commit_rotation() {
    recovery(&file::FileModel::new(), true);
}
#[test]
fn foundation_kafka_historical_commit_rotation() {
    recovery(&kafka::KafkaModel::new(), true);
}

#[test]
fn foundation_failure_keeps_actionable_context() {
    let diagnostic = Diagnostic::new(
        ComponentType(11),
        Operation::CreateSource,
        FailureCause::Authentication,
        "authentication rejected; verify connector credentials",
    )
    .unwrap();
    let failure = AttemptFailure::Invalid(Invalid::Identity).with_diagnostic(diagnostic.clone());
    assert!(failure.to_string().contains("authentication"));
    assert_eq!(
        failure.class(),
        FailureClass::Invalid(InvalidCode::Identity)
    );
    assert_eq!(
        failure.diagnostic().unwrap().operation(),
        Operation::CreateSource
    );
    for class in [
        FailureClass::PossibleEffects,
        FailureClass::Retryable,
        FailureClass::Fatal,
        FailureClass::Cancelled,
        FailureClass::StaleFence,
    ] {
        assert_eq!(
            AttemptFailure::diagnosed(class, diagnostic.clone()).class(),
            class
        );
    }
    let refusal = Refusal::Invalid(Invalid::Bounds).with_diagnostic(diagnostic.clone());
    assert_eq!(refusal.class(), RefusalClass::Invalid(InvalidCode::Bounds));
    let resolution = CommitResolution::Retryable.with_diagnostic(diagnostic.clone());
    assert_eq!(resolution.class(), ResolutionClass::Retryable);
    assert!(std::error::Error::source(&failure).is_none());
    const LIMIT: &str = concat!(
        "12345678901234567890123456789012",
        "12345678901234567890123456789012",
        "12345678901234567890123456789012",
        "12345678901234567890123456789012",
        "12345678901234567890123456789012",
        "12345678901234567890123456789012",
        "12345678901234567890123456789012",
        "12345678901234567890123456789012"
    );
    assert_eq!(LIMIT.len(), MAX_DIAGNOSTIC_BYTES);
    assert!(
        Diagnostic::new(
            ComponentType(11),
            Operation::Write,
            FailureCause::Internal,
            LIMIT
        )
        .is_ok()
    );
    assert!(
        Diagnostic::new(
            ComponentType(11),
            Operation::Write,
            FailureCause::Internal,
            "unsafe\ncontrol"
        )
        .is_err()
    );
    assert!(
        Diagnostic::new(
            ComponentType(11),
            Operation::Write,
            FailureCause::Internal,
            concat!(
                "12345678901234567890123456789012",
                "12345678901234567890123456789012",
                "12345678901234567890123456789012",
                "12345678901234567890123456789012",
                "12345678901234567890123456789012",
                "12345678901234567890123456789012",
                "12345678901234567890123456789012",
                "12345678901234567890123456789012",
                "é"
            )
        )
        .is_err()
    );
    for f in [
        Box::new(file::FileModel::new()) as Box<dyn Fixture>,
        Box::new(kafka::KafkaModel::new()),
    ] {
        let d = f.definition();
        let config = config_for(d.as_ref(), "denied-secret", 1, "a");
        f.fence(owner(1));
        let bound = source(d.as_ref(), config.clone());
        let error = match bound.factory.create(SourceInit {
            owner: owner(1),
            component: ComponentId(1),
            binding: bound.binding.fingerprint(),
            restoration: None,
            restore: None,
            limits: LIMITS,
        }) {
            Err(e) => e,
            Ok(_) => panic!("auth accepted"),
        };
        assert_eq!(error.code(), InvalidCode::Identity);
        assert_eq!(
            error.diagnostic().unwrap().cause(),
            FailureCause::Authentication
        );
        assert!(!format!("{error:?} {error}").contains("denied-secret"));
        assert!(
            d.start_discovery(DiscoveryRequest {
                config: config.clone(),
                max_bytes: 4096,
                max_fields: 4
            })
            .err()
            .unwrap()
            .diagnostic()
            .is_some()
        );
        let bound = sink(d.as_ref(), config);
        assert_eq!(
            bound
                .factory
                .create_writer(WriterInit {
                    owner: owner(1),
                    component: ComponentId(2),
                    binding: bound.binding.fingerprint(),
                    restoration: None,
                    restore: None,
                    pending: vec![],
                    resolved: None,
                    limits: LIMITS
                })
                .err()
                .unwrap()
                .diagnostic()
                .unwrap()
                .operation(),
            Operation::CreateWriter
        );
        assert_eq!(
            bound
                .factory
                .create_committer(CommitterInit {
                    owner: owner(1),
                    component: ComponentId(2),
                    binding: bound.binding.fingerprint()
                })
                .err()
                .unwrap()
                .diagnostic()
                .unwrap()
                .operation(),
            Operation::CreateCommitter
        );
        assert_eq!(f.resources(), 0);
        assert!(f.visible().is_empty());
    }
}
