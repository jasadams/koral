use super::*;

fn control_reopens_output(f: &dyn Fixture, release: bool) {
    for exhausted_credit in [false, true] {
        // Each case uses a fresh fenced actor, never a second same-attempt reader.
        let current = owner(if exhausted_credit { 2 } else { 1 });
        f.fence(current);
        let store = store::Store::default();
        store.fence(current);
        let mut decisions = Decisions::new(store.crash_clone());
        let (notice_count, notice_waker) = task();
        let (output_count, output_waker) = task();
        let mut notice_cx = Context::from_waker(&notice_waker);
        let mut output_cx = Context::from_waker(&output_waker);
        let mut source = f.source(current, None);
        ready(source.as_mut(), &mut notice_cx);
        let mut credit = RowCredit::new(4);
        f.signal_input();
        assert!(source.poll_output(&mut output_cx, &mut credit).is_pending()); // partial record
        let proof = if release {
            let captured = capture(source.as_mut(), 1, &mut notice_cx);
            Some(
                publish(
                    &mut decisions,
                    current,
                    CheckpointId(1),
                    None,
                    Some(&captured.state),
                    None,
                    &mut notice_cx,
                )
                .0,
            )
        } else {
            accepted(source.submit_control(SourceCommand::Pause(OperationId(1))));
            assert!(matches!(
                source.poll_notice(&mut notice_cx),
                Poll::Ready(Ok(Notice::Controlled(_)))
            ));
            None
        };
        f.signal_input(); // complete rows are available while control blocks output
        let held = exhausted_credit.then(|| credit.lease(batch(&[80, 81, 82, 83], 90)).unwrap());
        assert!(source.poll_notice(&mut notice_cx).is_pending());
        assert!(source.poll_output(&mut output_cx, &mut credit).is_pending());
        let output_before = output_count.0.load(Ordering::SeqCst);
        let notice_before = notice_count.0.load(Ordering::SeqCst);
        let command = match proof {
            Some(proof) => SourceCommand::Release {
                operation: OperationId(11),
                release: CaptureRelease::Published {
                    checkpoint: CheckpointId(1),
                    proof,
                },
            },
            None => SourceCommand::Resume(OperationId(2)),
        };
        accepted(source.submit_control(command));
        assert!(matches!(
            source.poll_notice(&mut notice_cx),
            Poll::Ready(Ok(Notice::Controlled(_)))
        ));
        assert!(notice_count.0.load(Ordering::SeqCst) > notice_before);
        // Do not mask a lost wake by polling the output task before this assertion.
        assert!(
            output_count.0.load(Ordering::SeqCst) > output_before,
            "release={release}: ready output task was not woken"
        );
        if exhausted_credit {
            let wakes = output_count.0.load(Ordering::SeqCst);
            for _ in 0..3 {
                assert!(source.poll_output(&mut output_cx, &mut credit).is_pending());
            }
            assert_eq!(
                output_count.0.load(Ordering::SeqCst),
                wakes,
                "credit-blocked Pending self-wakes in a busy loop"
            );
            drop(held);
            assert!(output_count.0.load(Ordering::SeqCst) > wakes);
        }
        match source.poll_output(&mut output_cx, &mut credit) {
            Poll::Ready(Ok(SourceOutput::Data { changes, .. })) => {
                assert!(values(changes.batch()).contains(&12))
            }
            other => panic!("woken source did not resume ready rows: {other:?}"),
        }
    }
}
#[test]
fn review22_file_resume_wakes_distinct_output_task() {
    control_reopens_output(&file::FileModel::new(), false);
}
#[test]
fn review22_kafka_resume_wakes_distinct_output_task() {
    control_reopens_output(&kafka::KafkaModel::new(), false);
}
#[test]
fn review22_file_capture_release_wakes_distinct_output_task() {
    control_reopens_output(&file::FileModel::new(), true);
}
#[test]
fn review22_kafka_capture_release_wakes_distinct_output_task() {
    control_reopens_output(&kafka::KafkaModel::new(), true);
}

fn retained_source_output_registration(f: &dyn Fixture) {
    f.fence(owner(1));
    let (old_count, old_waker) = task();
    let (_, notice_waker) = task();
    let (current_count, current_waker) = task();
    let mut old_cx = Context::from_waker(&old_waker);
    let mut notice_cx = Context::from_waker(&notice_waker);
    let mut current_cx = Context::from_waker(&current_waker);
    let mut old = f.source(owner(1), None);
    ready(old.as_mut(), &mut old_cx);
    accepted(old.submit_control(SourceCommand::Pause(OperationId(1))));
    assert!(matches!(
        old.poll_notice(&mut old_cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    f.fence(owner(2));
    let mut current = f.source(owner(2), None);
    ready(current.as_mut(), &mut notice_cx);
    let mut credit = RowCredit::new(4);
    f.signal_input();
    assert!(
        current
            .poll_output(&mut current_cx, &mut credit)
            .is_pending()
    );
    accepted(current.submit_control(SourceCommand::Pause(OperationId(1))));
    assert!(matches!(
        current.poll_notice(&mut notice_cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    f.signal_input();
    assert!(
        current
            .poll_output(&mut current_cx, &mut credit)
            .is_pending()
    );
    // An old actor polls after the current actor registered its output task.
    assert!(old.poll_output(&mut old_cx, &mut credit).is_pending());
    let old_before = old_count.0.load(Ordering::SeqCst);
    let current_before = current_count.0.load(Ordering::SeqCst);
    accepted(current.submit_control(SourceCommand::Resume(OperationId(2))));
    assert!(matches!(
        current.poll_notice(&mut notice_cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    assert!(
        current_count.0.load(Ordering::SeqCst) > current_before,
        "old source replaced current control-output registration"
    );
    assert_eq!(
        old_count.0.load(Ordering::SeqCst),
        old_before,
        "current control woke an unrelated actor"
    );
    assert!(matches!(
        current.poll_output(&mut current_cx, &mut credit),
        Poll::Ready(Ok(SourceOutput::Data { .. }))
    ));
}
#[test]
fn review22_file_retained_source_cannot_replace_control_output_registration() {
    retained_source_output_registration(&file::FileModel::new());
}
#[test]
fn review22_kafka_retained_source_cannot_replace_control_output_registration() {
    retained_source_output_registration(&kafka::KafkaModel::new());
}

fn abandon_authorization(
    decisions: &mut Decisions<store::Store>,
    current: Owner,
    material: &Committable,
    cx: &mut Context<'_>,
) -> AbandonAuthorization {
    match decision(
        decisions,
        StoreRequest::Abandon {
            owner: current,
            key: material.key(),
        },
        cx,
    )
    .unwrap()
    {
        Decision::Abandoned(authorization) => authorization,
        other => panic!("{other:?}"),
    }
}
fn abandon_retry(mut f: Box<dyn Fixture>, cold: bool) {
    let (store, mut decisions) = rig(f.as_ref());
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let mut credit = RowCredit::new(2);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    write(writer.as_mut(), &[7], 1, &mut credit);
    f.complete_write();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    let material_bytes = prepared.committables[0].encode();
    let material = Committable::inspect(&material_bytes, RECOVERY).unwrap();
    let authorization = abandon_authorization(&mut decisions, owner(1), &material, &mut cx);
    let mut committer = f.committer(owner(1));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Abandon {
            material: material.clone(),
            authorization: authorization.clone(),
        },
    }));
    f.complete_resolution(true);
    let before_visible = f.visible();
    let before_completed = f.completed_transactions();
    assert_eq!(before_completed, 0);
    let (material, authorization) = if cold {
        // Leave completion entirely unpolled, then destroy all process-local actors,
        // proof objects and envelopes. Reopen only the external storage projection.
        drop(committer);
        drop(writer);
        drop(prepared);
        drop(material);
        let _ = Some(authorization); // Consume the old non-Drop proof before reopening.
        drop(decisions);
        let reopened = f.restart_external();
        drop(f);
        f = reopened;
        f.fence(owner(2));
        let reopened_store = store::Store::reopen(store.persistent.clone());
        drop(store);
        reopened_store.fence(owner(2));
        let mut decisions = Decisions::new(reopened_store.crash_clone());
        let material = Committable::inspect(&material_bytes, RECOVERY).unwrap();
        let authorization = abandon_authorization(&mut decisions, owner(2), &material, &mut cx);
        committer = f.committer(owner(2));
        ready(committer.as_mut(), &mut cx);
        (material, authorization)
    } else {
        // Account for the old operation, but lose its notification at the caller.
        // Retrying an unpolled mailbox may remain Busy; that is not this case.
        assert!(matches!(
            committer.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Resolved { .. }))
        ));
        (material, authorization)
    };
    for op in [2, 3] {
        accepted(committer.submit_resolution(ResolutionRequest {
            operation: OperationId(op),
            resolution: Resolution::Abandon {
                material: material.clone(),
                authorization: authorization.clone(),
            },
        }));
        f.complete_resolution(false);
        assert!(
            matches!(committer.poll_notice(&mut cx), Poll::Ready(Ok(Notice::Resolved { operation, key, resolution: CommitResolution::Committed | CommitResolution::AlreadyCommitted })) if operation == OperationId(op) && key == material.key())
        );
        assert_eq!(
            f.visible(),
            before_visible,
            "abandon retry repeated a physical effect"
        );
        assert_eq!(f.completed_transactions(), before_completed);
        assert_eq!(f.resources(), 0);
    }
}
#[test]
fn review23_file_abandon_retries_after_lost_notification() {
    abandon_retry(Box::new(file::FileModel::new()), false);
}
#[test]
fn review23_kafka_abandon_retries_after_lost_notification() {
    abandon_retry(Box::new(kafka::KafkaModel::new()), false);
}
#[test]
fn review23_file_abandon_retries_after_cold_restart() {
    abandon_retry(Box::new(file::FileModel::new()), true);
}
#[test]
fn review23_kafka_abandon_retries_after_cold_restart() {
    abandon_retry(Box::new(kafka::KafkaModel::new()), true);
}

fn terminal_capacity(f: &dyn Fixture) {
    let store = store::Store::default();
    let (_, waker) = task();
    let mut cx = Context::from_waker(&waker);
    let mut first = None;
    for n in 1..=33 {
        f.fence(owner(n));
        store.fence(owner(n));
        let mut writer = f.writer(owner(n), None, vec![]);
        ready(writer.as_mut(), &mut cx);
        if n == 33 {
            assert!(
                matches!(
                    writer.submit_control(WriterCommand::Prepare {
                        request: CaptureRequest {
                            operation: OperationId(133),
                            checkpoint: CheckpointId(n)
                        },
                        preparation: PreparationId(n)
                    }),
                    Submit::Refused {
                        reason: Refusal::Invalid(Invalid::Bounds),
                        ..
                    }
                ),
                "terminal evidence inventory grew beyond its declared 32-entry capacity"
            );
            assert_eq!(writer.status(), Lifecycle::Ready);
            assert_eq!(f.resources(), 0);
            break;
        }
        let prepared = prepare(writer.as_mut(), n, &mut cx);
        let material = prepared.committables[0].clone();
        if first.is_none() {
            first = Some(material.clone());
        }
        let mut decisions = Decisions::new(store.crash_clone());
        let authorization = abandon_authorization(&mut decisions, owner(n), &material, &mut cx);
        let mut committer = f.committer(owner(n));
        ready(committer.as_mut(), &mut cx);
        accepted(committer.submit_resolution(ResolutionRequest {
            operation: OperationId(1),
            resolution: Resolution::Abandon {
                material,
                authorization,
            },
        }));
        f.complete_resolution(false);
        assert!(matches!(
            committer.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Resolved { .. }))
        ));
    }
    f.fence(owner(34));
    store.fence(owner(34));
    let mut decisions = Decisions::new(store.crash_clone());
    let material = first.unwrap();
    let authorization = abandon_authorization(&mut decisions, owner(34), &material, &mut cx);
    let mut committer = f.committer(owner(34));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Abandon {
            material,
            authorization,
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
    assert_eq!(f.completed_transactions(), 0);
}
#[test]
fn review23_file_terminal_capacity_refuses_before_effect_without_evicting_retry_evidence() {
    terminal_capacity(&file::FileModel::new());
}
#[test]
fn review23_kafka_terminal_capacity_refuses_before_effect_without_evicting_retry_evidence() {
    terminal_capacity(&kafka::KafkaModel::new());
}

fn rig(f: &dyn Fixture) -> (store::Store, Decisions<store::Store>) {
    f.fence(owner(1));
    let store = store::Store::default();
    store.fence(owner(1));
    let decisions = Decisions::new(store.crash_clone());
    (store, decisions)
}
fn omitted(f: &dyn Fixture) {
    let (store, mut decisions) = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    assert!(
        Publication::new(
            owner(1),
            CheckpointId(1),
            None,
            vec![ParticipantRecord::Writer(prepared.writer_state.clone())],
            vec![],
            MANIFEST
        )
        .is_err()
    );
    let replacement = Committable::new(
        prepared.committables[0].identity().clone(),
        Payload::Inline(vec![42]),
        RECOVERY,
    )
    .unwrap();
    assert!(
        Publication::new(
            owner(1),
            CheckpointId(1),
            None,
            vec![ParticipantRecord::Writer(prepared.writer_state.clone())],
            vec![replacement],
            MANIFEST
        )
        .is_err()
    );
    // Stripping the common obligation header changes the state digest. Such a
    // noncommitting writer manifest cannot release this actual prepared writer.
    let forged_state = WriterRecovery::new(
        prepared.writer_state.identity().clone(),
        prepared.writer_state.payload().clone(),
        RECOVERY,
    )
    .unwrap();
    let publication = Publication::new(
        owner(1),
        CheckpointId(1),
        None,
        vec![ParticipantRecord::Writer(forged_state)],
        vec![],
        MANIFEST,
    )
    .unwrap();
    let proof = match decision(&mut decisions, StoreRequest::Publish(publication), &mut cx).unwrap()
    {
        Decision::Published { proof, .. } => proof,
        _ => panic!(),
    };
    let evidence = EpochRelease::new(proof, &[]).unwrap();
    assert!(
        matches!(
            writer.submit_control(WriterCommand::Release {
                operation: OperationId(201),
                checkpoint: CheckpointId(1),
                evidence
            }),
            Submit::Refused { .. }
        ),
        "omitted material must not release a prepared writer"
    );
    f.fence(owner(2));
    store.fence(owner(2));
    let mut fresh = Decisions::new(store.crash_clone());
    let recovery = recover(&mut fresh, &mut cx);
    let bound = f
        .definition()
        .bind_sink(SinkBindRequest {
            config: default_config(f.definition().as_ref()),
            schema: schema(),
            profile: sink_profile(f.commitment()),
            verified: vec![],
        })
        .unwrap();
    assert!(
        bound
            .factory
            .create_writer(WriterInit {
                restoration: None,
                owner: owner(2),
                component: ComponentId(2),
                binding: bound.binding.fingerprint(),
                restore: Some(prepared.writer_state),
                pending: vec![],
                resolved: Some(EpochRelease::new(recovery.proof.unwrap(), &[]).unwrap()),
                limits: LIMITS
            })
            .is_err()
    );
}
#[test]
fn review02_file_omitted_commit_cannot_release() {
    omitted(&file::FileModel::new());
}
#[test]
fn review02_kafka_omitted_commit_cannot_release() {
    omitted(&kafka::KafkaModel::new());
}

fn recover(client: &mut Decisions<store::Store>, cx: &mut Context<'_>) -> Recovered {
    match decision(
        client,
        StoreRequest::Recover {
            owner: owner(2),
            bounds: RESTART,
        },
        cx,
    )
    .unwrap()
    {
        Decision::Recovered(recovery) => recovery,
        other => panic!("{other:?}"),
    }
}
fn cold_boot(f: &dyn Fixture) {
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut credit = RowCredit::new(32);
    let durable = {
        let (store, mut decisions) = rig(f);
        let mut source = f.source(owner(1), None);
        ready(source.as_mut(), &mut cx);
        f.signal_input();
        assert!(source.poll_output(&mut cx, &mut credit).is_pending());
        let cut = capture(source.as_mut(), 7, &mut cx);
        let mut writer = f.writer(owner(1), None, vec![]);
        ready(writer.as_mut(), &mut cx);
        let p = prepare(writer.as_mut(), 7, &mut cx);
        publish(
            &mut decisions,
            owner(1),
            CheckpointId(7),
            None,
            Some(&cut.state),
            Some(&p),
            &mut cx,
        );
        store.persistent.clone()
    }; // ALL coordinator-local envelopes, IDs, proofs and live participants dropped.
    f.fence(owner(2));
    let store = store::Store::reopen(durable);
    store.fence(owner(2));
    let mut fresh = Decisions::new(store.crash_clone());
    let mut recovered = recover(&mut fresh, &mut cx);
    let selected = recovered.selected.take().unwrap();
    let state = selected
        .participants()
        .iter()
        .find_map(|p| match p {
            ParticipantRecord::Source(s) => Some(s.clone()),
            _ => None,
        })
        .unwrap();
    let permit = restore_permit(&mut recovered, ActorRole::Source);
    let mut source = f.source_with_permit(owner(2), Some(state), Some(permit));
    ready(source.as_mut(), &mut cx);
    let state = selected
        .participants()
        .iter()
        .find_map(|p| match p {
            ParticipantRecord::Writer(s) => Some(s.clone()),
            _ => None,
        })
        .unwrap();
    let permit = restore_permit(&mut recovered, ActorRole::Writer);
    let mut writer = f.writer_with_permit(
        owner(2),
        Some(state),
        selected.materials().to_vec(),
        Some(permit),
    );
    assert!(writer.poll_notice(&mut cx).is_pending());
    let mut committer = f.committer(owner(2));
    ready(committer.as_mut(), &mut cx);
    for (n, commit) in recovered.commits.into_iter().enumerate() {
        let key = commit.material.key();
        accepted(committer.submit_resolution(ResolutionRequest {
            operation: OperationId(n as u128 + 1),
            resolution: Resolution::Commit {
                material: commit.material,
                authorization: commit.authorization,
            },
        }));
        f.complete_resolution(false);
        assert!(matches!(
            committer.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Resolved { .. }))
        ));
        match decision(
            &mut fresh,
            StoreRequest::Acknowledge {
                owner: owner(2),
                key,
            },
            &mut cx,
        )
        .unwrap()
        {
            Decision::Acknowledged(ack) => recovered.acknowledgements.push(ack),
            _ => panic!(),
        }
    }
    accepted(writer.submit_control(WriterCommand::Release {
        operation: OperationId(201),
        checkpoint: selected.checkpoint(),
        evidence: EpochRelease::new(recovered.proof.unwrap(), &recovered.acknowledgements).unwrap(),
    }));
    ready(writer.as_mut(), &mut cx);
    let mut observed = vec![];
    for _ in 0..4 {
        f.signal_input();
        if let Poll::Ready(Ok(SourceOutput::Data { changes, .. })) =
            source.poll_output(&mut cx, &mut credit)
        {
            observed.extend(values(changes.batch()));
        }
    }
    assert_eq!(observed, vec![12, 3]);
}
#[test]
fn review01_restart_discovers_authoritative_frontier_without_local_id() {
    cold_boot(&kafka::KafkaModel::new());
}
#[test]
fn review01_file_restart_from_only_durable_bytes() {
    cold_boot(&file::FileModel::new());
}
#[test]
fn review03_outstanding_old_publication_remains_resolvable() {
    let f = kafka::KafkaModel::new();
    let (store, mut decisions) = rig(&f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&p),
        &mut cx,
    );
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let s = capture(source.as_mut(), 2, &mut cx);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(2),
        Some(CheckpointId(1)),
        Some(&s.state),
        None,
        &mut cx,
    );
    drop(decisions);
    drop(p);
    drop(s);
    drop(writer);
    drop(source);
    store.fence(owner(2));
    f.fence(owner(2));
    let mut fresh = Decisions::new(store.crash_clone());
    let mut recovered = recover(&mut fresh, &mut cx);
    assert_eq!(recovered.selected.unwrap().checkpoint(), CheckpointId(2));
    assert_eq!(recovered.commits.len(), 1);
    let commit = recovered.commits.pop().unwrap();
    let key = commit.material.key();
    assert_eq!(key.checkpoint, CheckpointId(1));
    let mut committer = f.committer(owner(2));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Commit {
            material: commit.material,
            authorization: commit.authorization,
        },
    }));
    f.complete_resolution(false);
    assert!(matches!(
        committer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved { .. }))
    ));
    assert!(store.retained(&key));
    decision(
        &mut fresh,
        StoreRequest::Acknowledge {
            owner: owner(2),
            key: key.clone(),
        },
        &mut cx,
    )
    .unwrap();
    assert!(!store.retained(&key));
    assert_eq!(store.persistent.lock().unwrap().publications.len(), 1);
}

fn resolve_one(
    f: &dyn Fixture,
    decisions: &mut Decisions<store::Store>,
    prepared: &PreparedSink,
    proof: PublicationProof,
    auth: CommitAuthorization,
    op: u128,
    cx: &mut Context<'_>,
) -> EpochRelease {
    let current = auth.owner();
    let mut committer = f.committer(current);
    ready(committer.as_mut(), cx);
    resolve_with(
        f,
        committer.as_mut(),
        decisions,
        prepared,
        proof,
        auth,
        op,
        cx,
    )
}
#[allow(clippy::too_many_arguments)]
fn resolve_with(
    f: &dyn Fixture,
    committer: &mut dyn Committer,
    decisions: &mut Decisions<store::Store>,
    prepared: &PreparedSink,
    proof: PublicationProof,
    auth: CommitAuthorization,
    op: u128,
    cx: &mut Context<'_>,
) -> EpochRelease {
    let current = auth.owner();
    let material = prepared.committables[0].clone();
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(op),
        resolution: Resolution::Commit {
            material: material.clone(),
            authorization: auth,
        },
    }));
    f.complete_resolution(false);
    assert!(matches!(
        committer.poll_notice(cx),
        Poll::Ready(Ok(Notice::Resolved { .. }))
    ));
    let ack = match decision(
        decisions,
        StoreRequest::Acknowledge {
            owner: current,
            key: material.key(),
        },
        cx,
    )
    .unwrap()
    {
        Decision::Acknowledged(ack) => ack,
        _ => panic!(),
    };
    EpochRelease::new(proof, &[ack]).unwrap()
}
fn rollback(f: &dyn Fixture) {
    let (store, mut decisions) = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut credit = RowCredit::new(32);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    let (proof, auth) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&p),
        &mut cx,
    );
    let evidence = resolve_one(f, &mut decisions, &p, proof, auth[0].clone(), 1, &mut cx);
    accepted(writer.submit_control(WriterCommand::Release {
        operation: OperationId(201),
        checkpoint: CheckpointId(1),
        evidence,
    }));
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Controlled(_)))
    ));
    write(writer.as_mut(), &[7], 1, &mut credit);
    f.complete_write();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    drop(writer);
    f.fence(owner(2));
    store.fence(owner(2));
    let mut fresh = Decisions::new(store.crash_clone());
    let mut recovered = recover(&mut fresh, &mut cx);
    let permit = restore_permit(&mut recovered, ActorRole::Writer);
    let cp = recovered.selected.as_ref().unwrap().checkpoint();
    let proof = recovered.proof.unwrap();
    let auth = match decision(
        &mut fresh,
        StoreRequest::Resolve {
            owner: owner(2),
            checkpoint: cp,
        },
        &mut cx,
    )
    .unwrap()
    {
        Decision::Published { authorizations, .. } => authorizations,
        _ => panic!(),
    };
    let mut writer = f.writer_with_permit(
        owner(2),
        Some(p.writer_state.clone()),
        p.committables.clone(),
        Some(permit),
    );
    assert!(writer.poll_notice(&mut cx).is_pending());
    let mut committer = f.committer(owner(2));
    ready(committer.as_mut(), &mut cx);
    let evidence = resolve_with(
        f,
        committer.as_mut(),
        &mut fresh,
        &p,
        proof,
        auth[0].clone(),
        2,
        &mut cx,
    );
    accepted(writer.submit_control(WriterCommand::Release {
        operation: OperationId(202),
        checkpoint: CheckpointId(1),
        evidence,
    }));
    ready(writer.as_mut(), &mut cx);
    write(writer.as_mut(), &[7], 1, &mut credit);
    f.complete_write();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    let p = prepare(writer.as_mut(), 2, &mut cx);
    let (proof, auth) = publish(
        &mut fresh,
        owner(2),
        CheckpointId(2),
        Some(CheckpointId(1)),
        None,
        Some(&p),
        &mut cx,
    );
    resolve_with(
        f,
        committer.as_mut(),
        &mut fresh,
        &p,
        proof,
        auth[0].clone(),
        3,
        &mut cx,
    );
    assert_eq!(f.visible(), vec![7], "unpublished tail was replayed twice");
}
#[test]
fn review04_file_unpublished_tail_reconciled() {
    rollback(&file::FileModel::new());
}
#[test]
fn review04_kafka_unpublished_tail_reconciled() {
    rollback(&kafka::KafkaModel::new());
}

fn stale_prepare(f: &dyn Fixture) {
    let (store, _) = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut old = f.writer(owner(1), None, vec![]);
    ready(old.as_mut(), &mut cx);
    let mut credit = RowCredit::new(4);
    write(old.as_mut(), &[5], 1, &mut credit);
    f.fence(owner(2));
    store.fence(owner(2));
    let mut new = f.writer(owner(2), None, vec![]);
    ready(new.as_mut(), &mut cx);
    f.complete_write(); // stale accepted work must not affect current data
    write(new.as_mut(), &[9], 1, &mut credit);
    f.complete_write();
    assert!(matches!(
        new.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(_)))
    ));
    assert!(
        matches!(
            old.submit_control(WriterCommand::Prepare {
                request: CaptureRequest {
                    operation: OperationId(101),
                    checkpoint: CheckpointId(1)
                },
                preparation: PreparationId(1)
            }),
            Submit::Refused { .. }
        ),
        "stale preparation touched new owner's external state"
    );
    let p = prepare(new.as_mut(), 1, &mut cx);
    let mut decisions = Decisions::new(store.crash_clone());
    let (proof, auth) = publish(
        &mut decisions,
        owner(2),
        CheckpointId(1),
        None,
        None,
        Some(&p),
        &mut cx,
    );
    resolve_one(f, &mut decisions, &p, proof, auth[0].clone(), 1, &mut cx);
    assert_eq!(f.visible(), vec![9]);
}
#[test]
fn review05_file_stale_prepare_refused() {
    stale_prepare(&file::FileModel::new());
}
#[test]
fn review05_kafka_stale_prepare_refused() {
    stale_prepare(&kafka::KafkaModel::new());
}
fn delayed(f: &dyn Fixture, fail: bool) {
    let _ = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(8);
    write(writer.as_mut(), &[1], 1, &mut credit);
    if fail {
        f.fail_write_after_effect();
    } else {
        f.complete_write();
    }
    let input = WriteInput {
        operation: OperationId(2),
        sequence: DeliverySeq(2),
        changes: credit.lease(batch(&[2], 2)).unwrap(),
    };
    let returned = match writer.submit_write(input) {
        Submit::Busy(input) | Submit::Refused { input, .. } => input,
        other => panic!("unaccounted completion overwritten: {other:?}"),
    };
    assert_eq!(returned.operation, OperationId(2));
    assert_eq!(values(returned.changes.batch()), vec![2]);
    assert!(
        !matches!(
            writer.submit_control(WriterCommand::Prepare {
                request: CaptureRequest {
                    operation: OperationId(101),
                    checkpoint: CheckpointId(1)
                },
                preparation: PreparationId(1)
            }),
            Submit::Accepted(_)
        ),
        "prepare bypassed unaccounted completion/failure"
    );
    if fail {
        assert_eq!(writer.status(), Lifecycle::Poisoned);
        assert!(matches!(
            writer.poll_notice(&mut cx),
            Poll::Ready(Err(AttemptFailure::PossibleEffects))
        ));
        drop(returned);
    } else {
        assert!(matches!(
            writer.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Written(OperationId(1))))
        ));
        accepted(writer.submit_write(returned));
        f.complete_write();
        assert!(matches!(
            writer.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Written(OperationId(2))))
        ));
    }
    assert_eq!(credit.used(), 0);
}
#[test]
fn review06_file_delayed_success_is_not_overwritten() {
    delayed(&file::FileModel::new(), false);
}
#[test]
fn review06_kafka_delayed_success_is_not_overwritten() {
    delayed(&kafka::KafkaModel::new(), false);
}
#[test]
fn review06_file_failure_is_latched_without_poll() {
    delayed(&file::FileModel::new(), true);
}
#[test]
fn review06_kafka_failure_is_latched_without_poll() {
    delayed(&kafka::KafkaModel::new(), true);
}
fn wakers(f: &dyn Fixture) {
    let _ = rig(f);
    let (a, wa) = task();
    let (b, wb) = task();
    let mut ca = Context::from_waker(&wa);
    let mut cb = Context::from_waker(&wb);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut ca);
    let mut committer = f.committer(owner(1));
    ready(committer.as_mut(), &mut cb);
    let mut credit = RowCredit::new(2);
    write(writer.as_mut(), &[1], 1, &mut credit);
    assert!(writer.poll_notice(&mut ca).is_pending());
    assert!(committer.poll_notice(&mut cb).is_pending());
    assert_eq!(a.0.load(Ordering::SeqCst), 0);
    assert_eq!(b.0.load(Ordering::SeqCst), 0);
    f.complete_write();
    assert!(
        a.0.load(Ordering::SeqCst) > 0,
        "writer's registered waker was overwritten by committer"
    );
}
#[test]
fn review07_file_distinct_participant_wakers() {
    wakers(&file::FileModel::new());
}
#[test]
fn review07_kafka_distinct_participant_wakers() {
    wakers(&kafka::KafkaModel::new());
}
#[test]
fn review08_control_memory_and_duplicate_tracking_bounded() {
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut life = Life::new();
    ready_life(&mut life, &mut cx);
    for n in 1..=1000 {
        life.accept(OperationId(n)).unwrap();
        life.notify(Notice::Controlled(OperationId(n)));
        assert!(life.poll(&mut cx).is_ready());
    }
    assert!(
        life.seen.len() <= 32,
        "duplicate tracking grows with lifetime operations"
    );
}
fn ready_life(life: &mut Life, cx: &mut Context<'_>) {
    assert!(life.poll(cx).is_ready());
}
#[test]
fn review08_control_queue_backpressures_without_drain() {
    let mut life = Life::new();
    life.state = Lifecycle::Ready;
    life.notices.clear();
    let mut refused = false;
    for n in 1..=1000 {
        if life.accept(OperationId(n)).is_err() {
            refused = true;
            break;
        }
        life.notify(Notice::Controlled(OperationId(n)));
    }
    assert!(
        refused && life.notices.len() <= 2,
        "control notices are unbounded"
    );
}

#[test]
fn review09_decimal_values_must_fit_declared_precision() {
    let array = Arc::new(
        Decimal128Array::from(vec![1000i128])
            .with_precision_and_scale(1, 0)
            .unwrap(),
    );
    let arrow = Arc::new(Schema::new(vec![Field::new(
        "d",
        array.data_type().clone(),
        false,
    )]));
    let schema = Arc::new(BoundSchema::new(arrow.clone(), vec![FieldId(1)], 1, 4096).unwrap());
    let values = RecordBatch::try_new(arrow, vec![array]).unwrap();
    assert!(
        ChangeBatch::new(
            schema,
            vec![values],
            batch(&[1], 1).changes().to_vec(),
            LIMITS
        )
        .is_err(),
        "1000 cannot inhabit DECIMAL(1,0)"
    );
}
fn chunks(f: &dyn Fixture) {
    let _ = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(32);
    write(writer.as_mut(), &[i64::MAX; 32], 1, &mut credit);
    let mut steps = 0;
    while credit.used() != 0 {
        f.complete_write();
        steps += 1;
        if credit.used() != 0 {
            assert!(writer.poll_notice(&mut cx).is_pending());
            assert_eq!(credit.used(), 32);
        }
        assert!(steps <= 4);
    }
    assert!(steps > 1);
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Written(OperationId(1))))
    ));
}
#[test]
fn review10_file_writer_drives_bounded_encoding_chunks() {
    chunks(&file::FileModel::new());
}
#[test]
fn review10_kafka_writer_drives_bounded_encoding_chunks() {
    chunks(&kafka::KafkaModel::new());
}
fn cancel_chunked(f: &dyn Fixture) {
    let _ = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(32);
    write(writer.as_mut(), &[i64::MAX; 32], 1, &mut credit);
    f.complete_write();
    assert_eq!(credit.used(), 32);
    writer.request_cancel(CancelReason::Requested);
    assert!(writer.poll_closed(&mut cx).is_pending());
    assert_eq!(f.resources(), 1);
    for _ in 0..3 {
        if credit.used() == 0 {
            break;
        }
        f.complete_write();
    }
    assert_eq!(credit.used(), 0);
    assert!(matches!(
        writer.poll_closed(&mut cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
    assert_eq!(writer.status(), Lifecycle::Closed);
    assert_eq!(f.resources(), 0);
}
#[test]
fn review10_file_cancel_after_partial_encoding_retains_lease() {
    cancel_chunked(&file::FileModel::new());
}
#[test]
fn review10_kafka_cancel_after_partial_encoding_retains_lease() {
    cancel_chunked(&kafka::KafkaModel::new());
}
fn artifacts(f: &dyn Fixture) {
    let _ = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let state = capture(source.as_mut(), 1, &mut cx).state;
    let state = SourceRecovery::new(
        state.identity().clone(),
        Payload::Artifacts(vec![ArtifactRef {
            id: binding(),
            digest: binding(),
            bytes: 8,
        }]),
        RECOVERY,
    )
    .unwrap();
    let d = f.definition();
    let p = source_profile(f.expected_boundedness());
    let bound = d
        .bind_source(SourceBindRequest {
            config: default_config(f.definition().as_ref()),
            schema: schema(),
            verified: p.prerequisites.clone(),
            profile: p,
        })
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        bound.factory.create(SourceInit {
            restoration: None,
            owner: owner(2),
            component: ComponentId(1),
            binding: bound.binding.fingerprint(),
            restore: Some(state),
            limits: LIMITS,
        })
    }));
    assert!(
        matches!(result, Ok(Err(Invalid::Unsupported))),
        "legal artifact payload must produce Unsupported, not panic"
    );
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    let state = WriterRecovery::prepared(
        p.writer_state.identity().clone(),
        Payload::Artifacts(vec![ArtifactRef {
            id: binding(),
            digest: binding(),
            bytes: 8,
        }]),
        &p.committables,
        RECOVERY,
    )
    .unwrap();
    f.fence(owner(2));
    let bound = d
        .bind_sink(SinkBindRequest {
            config: default_config(f.definition().as_ref()),
            schema: schema(),
            profile: sink_profile(f.commitment()),
            verified: vec![],
        })
        .unwrap();
    assert_eq!(
        bound.binding.profile().recovery,
        RecoveryRepresentation::InlineOnly
    );
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        bound.factory.create_writer(WriterInit {
            restoration: None,
            owner: owner(2),
            component: ComponentId(2),
            binding: bound.binding.fingerprint(),
            restore: Some(state),
            pending: p.committables,
            resolved: None,
            limits: LIMITS,
        })
    }));
    assert!(
        matches!(result, Ok(Err(Invalid::Unsupported))),
        "writer artifacts must be refused without panic or external effect"
    );
}

fn control_cycles(f: &dyn Fixture) {
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    for n in 1..=2000 {
        let command = if n % 2 == 1 {
            SourceCommand::Pause(OperationId(n))
        } else {
            SourceCommand::Resume(OperationId(n))
        };
        accepted(source.submit_control(command));
        assert!(matches!(
            source.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Controlled(_)))
        ));
    }
    assert!(matches!(
        source.submit_control(SourceCommand::Pause(OperationId(1))),
        Submit::Refused { .. }
    ));
    accepted(source.submit_control(SourceCommand::Pause(OperationId(2001))));
    accepted(source.submit_control(SourceCommand::Resume(OperationId(2002))));
    assert!(matches!(
        source.submit_control(SourceCommand::Pause(OperationId(2003))),
        Submit::Refused { .. }
    ));
    assert_eq!(source.status(), Lifecycle::Ready);
    source.request_cancel(CancelReason::Requested);
    assert!(matches!(
        source.poll_closed(&mut cx),
        Poll::Ready(Ok(CloseReport {
            outstanding_resources: 0,
            ..
        }))
    ));
}
#[test]
fn review08_file_many_public_control_cycles_are_bounded() {
    control_cycles(&file::FileModel::new());
}
#[test]
fn review08_kafka_many_public_control_cycles_are_bounded() {
    control_cycles(&kafka::KafkaModel::new());
}

fn checked_array(array: Arc<dyn Array>) -> Result<ChangeBatch, Invalid> {
    let count = array.len();
    let arrow = Arc::new(Schema::new(vec![Field::new(
        "value",
        array.data_type().clone(),
        true,
    )]));
    let schema = Arc::new(BoundSchema::new(arrow.clone(), vec![FieldId(1)], 1, 8192)?);
    let values = RecordBatch::try_new(arrow, vec![array]).map_err(|_| Invalid::Schema)?;
    ChangeBatch::new(
        schema,
        vec![values],
        batch(&vec![0; count], 1).changes().to_vec(),
        LIMITS,
    )
}
#[test]
fn review09_precision_checks_visible_128_256_struct_list_and_null_masks() {
    for value in [-99i128, 99, 0] {
        assert!(
            checked_array(Arc::new(
                Decimal128Array::from(vec![value])
                    .with_precision_and_scale(2, 0)
                    .unwrap()
            ))
            .is_ok()
        );
    }
    for value in [-100i128, 100, i128::MIN, i128::MAX] {
        assert!(
            checked_array(Arc::new(
                Decimal128Array::from(vec![value])
                    .with_precision_and_scale(2, 0)
                    .unwrap()
            ))
            .is_err()
        );
    }
    let masked = Decimal128Array::new(vec![1000i128].into(), Some(vec![false].into()))
        .with_precision_and_scale(1, 0)
        .unwrap();
    assert!(checked_array(Arc::new(masked)).is_ok());
    for visible in [false, true] {
        let child = Arc::new(
            Decimal128Array::from(vec![1000i128])
                .with_precision_and_scale(1, 0)
                .unwrap(),
        );
        let record = StructArray::new(
            vec![Arc::new(Field::new("d", child.data_type().clone(), false))].into(),
            vec![child],
            Some(vec![visible].into()),
        );
        assert_eq!(checked_array(Arc::new(record)).is_err(), visible);
        let builder = arrow_array::builder::Decimal128Builder::with_capacity(1)
            .with_data_type(DataType::Decimal128(1, 0));
        let mut list = arrow_array::builder::ListBuilder::with_capacity(builder, 1);
        list.values().append_value(1000);
        list.append(visible);
        let result = checked_array(Arc::new(list.finish()));
        assert_eq!(result.is_err(), visible, "{result:?}");
    }
    type Wide =
        <arrow_array::types::Decimal256Type as arrow_array::types::ArrowPrimitiveType>::Native;
    for value in [-999i128, 999, 0] {
        assert!(
            checked_array(Arc::new(
                arrow_array::Decimal256Array::from(vec![Wide::from_i128(value)])
                    .with_precision_and_scale(3, 0)
                    .unwrap()
            ))
            .is_ok()
        );
    }
    for value in [-1000i128, 1000] {
        assert!(
            checked_array(Arc::new(
                arrow_array::Decimal256Array::from(vec![Wide::from_i128(value)])
                    .with_precision_and_scale(3, 0)
                    .unwrap()
            ))
            .is_err()
        );
    }
    assert!(
        checked_array(Arc::new(
            arrow_array::Decimal256Array::from(vec![Wide::MIN])
                .with_precision_and_scale(76, 0)
                .unwrap()
        ))
        .is_err()
    );
    let child = Arc::new(
        arrow_array::Decimal256Array::from(vec![Wide::MIN])
            .with_precision_and_scale(76, 0)
            .unwrap(),
    );
    let record = StructArray::new(
        vec![Arc::new(Field::new("d", child.data_type().clone(), false))].into(),
        vec![child],
        Some(vec![false].into()),
    );
    assert!(checked_array(Arc::new(record)).is_ok());
}
#[test]
fn review13_map_entry_and_time_metadata_exactness() {
    use arrow_schema::TimeUnit::*;
    for dt in [
        DataType::Time32(Second),
        DataType::Time32(Millisecond),
        DataType::Time64(Microsecond),
        DataType::Time64(Nanosecond),
    ] {
        assert!(
            BoundSchema::new(
                Arc::new(Schema::new(vec![Field::new("time", dt, true)])),
                vec![FieldId(1)],
                1,
                4096
            )
            .is_ok()
        );
    }
    for (nullable_entry, nullable_key, fields_count, valid) in [
        (false, false, 2, true),
        (true, false, 2, false),
        (false, true, 2, false),
        (false, false, 1, false),
    ] {
        let mut fields = vec![Arc::new(Field::new("key", DataType::Utf8, nullable_key))];
        if fields_count == 2 {
            fields.push(Arc::new(Field::new("value", DataType::Int64, true)));
        }
        let dt = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(fields.into()),
                nullable_entry,
            )),
            false,
        );
        assert_eq!(
            BoundSchema::new(
                Arc::new(Schema::new(vec![Field::new("map", dt, true)])),
                vec![FieldId(1)],
                1,
                4096
            )
            .is_ok(),
            valid
        );
    }
}
#[test]
fn review01_manifest_wire_is_complete_typed_and_bounded() {
    let f = kafka::KafkaModel::new();
    let _ = rig(&f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    let publication = Publication::new(
        owner(1),
        CheckpointId(1),
        None,
        vec![ParticipantRecord::Writer(p.writer_state.clone())],
        p.committables.clone(),
        MANIFEST,
    )
    .unwrap();
    let bytes = publication.encode();
    assert_eq!(Publication::decode(&bytes, MANIFEST).unwrap(), publication);
    for limits in [
        ManifestLimits {
            encoded: bytes.len() - 1,
            ..MANIFEST
        },
        ManifestLimits {
            participants: 0,
            ..MANIFEST
        },
        ManifestLimits {
            materials: 0,
            ..MANIFEST
        },
        ManifestLimits {
            recovery: RecoveryLimits {
                commits: 0,
                ..RECOVERY
            },
            ..MANIFEST
        },
    ] {
        assert!(matches!(
            Publication::decode(&bytes, limits),
            Err(Invalid::Bounds)
        ));
    }
    let mut huge_count = bytes.clone();
    huge_count[98..106].copy_from_slice(&u64::MAX.to_le_bytes());
    rehash(&mut huge_count);
    assert!(matches!(
        Publication::decode(&huge_count, MANIFEST),
        Err(Invalid::Bounds)
    ));
    let mut bad_version = bytes.clone();
    bad_version[0] = 99;
    rehash(&mut bad_version);
    assert!(matches!(
        Publication::decode(&bad_version, MANIFEST),
        Err(Invalid::Version)
    ));
    let mut bad = bytes;
    bad[120] ^= 1;
    assert!(matches!(
        Publication::decode(&bad, MANIFEST),
        Err(Invalid::Integrity)
    ));
    let mut envelope = p.writer_state.encode();
    envelope[167..175].copy_from_slice(&u64::MAX.to_le_bytes());
    rehash(&mut envelope);
    assert!(matches!(
        WriterRecovery::inspect(&envelope, RECOVERY),
        Err(Invalid::Bounds)
    ));
}
fn rehash(bytes: &mut [u8]) {
    let end = bytes.len() - 32;
    let digest = Fingerprint::of(&bytes[..end]);
    bytes[end..].copy_from_slice(digest.bytes());
}

fn retained_writer_completion(f: &dyn Fixture, close_first: bool) {
    let _ = rig(f);
    let (_, old_wake) = task();
    let (_, new_wake) = task();
    let mut old_cx = Context::from_waker(&old_wake);
    let mut new_cx = Context::from_waker(&new_wake);
    let mut old = f.writer(owner(1), None, vec![]);
    ready(old.as_mut(), &mut old_cx);
    f.fence(owner(2));
    let mut current = f.writer(owner(2), None, vec![]);
    ready(current.as_mut(), &mut new_cx);
    let mut credit = RowCredit::new(2);
    write(current.as_mut(), &[9], 1, &mut credit);
    if close_first {
        old.request_cancel(CancelReason::Requested);
        assert!(
            matches!(
                old.poll_closed(&mut old_cx),
                Poll::Ready(Ok(CloseReport {
                    outstanding_resources: 0,
                    ..
                }))
            ),
            "old close waited on another actor's work"
        );
    }
    f.complete_write();
    let _ = old.poll_notice(&mut old_cx);
    assert!(
        matches!(
            current.poll_notice(&mut new_cx),
            Poll::Ready(Ok(Notice::Written(OperationId(1))))
        ),
        "old actor consumed current actor's completion"
    );
}
#[test]
fn review14_file_old_writer_cannot_consume_current_completion() {
    retained_writer_completion(&file::FileModel::new(), false);
}
#[test]
fn review14_kafka_old_writer_cannot_consume_current_completion() {
    retained_writer_completion(&kafka::KafkaModel::new(), false);
}
#[test]
fn review14_file_old_close_is_actor_scoped() {
    retained_writer_completion(&file::FileModel::new(), true);
}
#[test]
fn review14_kafka_old_close_is_actor_scoped() {
    retained_writer_completion(&kafka::KafkaModel::new(), true);
}

fn retained_committer_completion(f: &dyn Fixture) {
    let (store, mut decisions) = rig(f);
    let (_, old_wake) = task();
    let (_, new_wake) = task();
    let mut old_cx = Context::from_waker(&old_wake);
    let mut cx = Context::from_waker(&new_wake);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&p),
        &mut cx,
    );
    let mut old = f.committer(owner(1));
    ready(old.as_mut(), &mut old_cx);
    f.fence(owner(2));
    store.fence(owner(2));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut r = recover(&mut decisions, &mut cx);
    let commit = r.commits.pop().unwrap();
    let mut current = f.committer(owner(2));
    ready(current.as_mut(), &mut cx);
    accepted(current.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Commit {
            material: commit.material,
            authorization: commit.authorization,
        },
    }));
    f.complete_resolution(false);
    let _ = old.poll_notice(&mut old_cx);
    assert!(
        matches!(
            current.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Resolved {
                operation: OperationId(1),
                ..
            }))
        ),
        "old committer consumed new actor's completion"
    );
}
#[test]
fn review14_file_old_committer_cannot_consume_current_completion() {
    retained_committer_completion(&file::FileModel::new());
}
#[test]
fn review14_kafka_old_committer_cannot_consume_current_completion() {
    retained_committer_completion(&kafka::KafkaModel::new());
}

#[test]
fn review15_gapped_ticket_cannot_be_retired_while_outstanding() {
    let f = kafka::KafkaModel::new();
    let (_, mut decisions) = rig(&f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    let (_, auth) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&p),
        &mut cx,
    );
    let mut committer = f.committer(owner(1));
    ready(committer.as_mut(), &mut cx);
    for n in 1..=33 {
        accepted(committer.submit_resolution(ResolutionRequest {
            operation: OperationId(n * 100),
            resolution: Resolution::Commit {
                material: p.committables[0].clone(),
                authorization: auth[0].clone(),
            },
        }));
        f.complete_resolution(true);
        assert!(matches!(
            committer.poll_notice(&mut cx),
            Poll::Ready(Ok(Notice::Resolved { .. }))
        ));
    }
    match committer.submit_resolution(ResolutionRequest {
        operation: OperationId(150),
        resolution: Resolution::Commit {
            material: p.committables[0].clone(),
            authorization: auth[0].clone(),
        },
    }) {
        Submit::Accepted(_) => {
            f.complete_resolution(false);
            assert!(
                matches!(
                    committer.poll_notice(&mut cx),
                    Poll::Ready(Ok(Notice::Resolved {
                        operation: OperationId(150),
                        ..
                    }))
                ),
                "accepted ticket was immediately retired"
            );
        }
        Submit::Refused {
            reason: Refusal::DuplicateOperation,
            ..
        } => assert_eq!(f.resources(), 0),
        other => panic!("unexpected ticket disposition: {other:?}"),
    }
}
fn close_after_failure(f: &dyn Fixture) {
    let _ = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let mut credit = RowCredit::new(2);
    write(writer.as_mut(), &[8], 1, &mut credit);
    writer.request_cancel(CancelReason::Requested);
    f.fail_write_after_effect();
    assert!(matches!(
        writer.poll_notice(&mut cx),
        Poll::Ready(Err(AttemptFailure::PossibleEffects))
    ));
    assert!(
        matches!(
            writer.poll_closed(&mut cx),
            Poll::Ready(Ok(CloseReport {
                outstanding_resources: 0,
                ..
            }))
        ),
        "fatal completion undid close latch"
    );
    assert_eq!(credit.used(), 0);
}
#[test]
fn review16_file_failure_does_not_undo_requested_close() {
    close_after_failure(&file::FileModel::new());
}
#[test]
fn review16_kafka_failure_does_not_undo_requested_close() {
    close_after_failure(&kafka::KafkaModel::new());
}
fn close_committer_after_failure(f: &dyn Fixture) {
    let (_, mut decisions) = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    let (_, auth) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&p),
        &mut cx,
    );
    let mut committer = f.committer(owner(1));
    ready(committer.as_mut(), &mut cx);
    accepted(committer.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Commit {
            material: p.committables[0].clone(),
            authorization: auth[0].clone(),
        },
    }));
    committer.request_cancel(CancelReason::Requested);
    f.fence(owner(2));
    f.complete_resolution(false);
    assert!(matches!(
        committer.poll_notice(&mut cx),
        Poll::Ready(Ok(Notice::Resolved {
            resolution: CommitResolution::Fatal,
            ..
        }))
    ));
    assert!(
        matches!(committer.poll_closed(&mut cx), Poll::Ready(Ok(_))),
        "fatal committer completion undid close latch"
    );
}
#[test]
fn review16_file_fatal_committer_can_finish_close() {
    close_committer_after_failure(&file::FileModel::new());
}
#[test]
fn review16_kafka_fatal_committer_can_finish_close() {
    close_committer_after_failure(&kafka::KafkaModel::new());
}

fn stale_restore_release(f: &dyn Fixture) {
    let (store, mut decisions) = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p1 = prepare(writer.as_mut(), 1, &mut cx);
    let (proof, auth) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&p1),
        &mut cx,
    );
    let release = resolve_one(f, &mut decisions, &p1, proof, auth[0].clone(), 1, &mut cx);
    accepted(writer.submit_control(WriterCommand::Release {
        operation: OperationId(201),
        checkpoint: CheckpointId(1),
        evidence: release,
    }));
    assert!(writer.poll_notice(&mut cx).is_ready());
    drop(writer);
    f.fence(owner(2));
    store.fence(owner(2));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut recovered = recover(&mut decisions, &mut cx);
    let permit = restore_permit(&mut recovered, ActorRole::Writer);
    let cached = EpochRelease::new(recovered.proof.unwrap(), &recovered.acknowledgements).unwrap();
    let bound = f
        .definition()
        .bind_sink(SinkBindRequest {
            config: default_config(f.definition().as_ref()),
            schema: schema(),
            profile: sink_profile(f.commitment()),
            verified: vec![],
        })
        .unwrap();
    let mut repeated = recover(&mut decisions, &mut cx);
    let duplicate = restore_permit(&mut repeated, ActorRole::Writer);
    let mut repeated = recover(&mut decisions, &mut cx);
    let stale = restore_permit(&mut repeated, ActorRole::Writer);
    let init = |permit| WriterInit {
        restoration: Some(permit),
        owner: owner(2),
        component: ComponentId(2),
        binding: bound.binding.fingerprint(),
        restore: Some(p1.writer_state.clone()),
        pending: vec![],
        resolved: Some(cached.clone()),
        limits: LIMITS,
    };
    let mut writer = bound.factory.create_writer(init(permit)).unwrap();
    ready(writer.as_mut(), &mut cx);
    assert!(
        duplicate
            .consume(
                owner(2),
                ComponentId(2),
                ActorRole::Writer,
                bound.binding.recovery_fingerprint(),
                p1.writer_state.digest()
            )
            .is_err(),
        "recovery issued duplicate bootstrap ownership"
    );
    let mut credit = RowCredit::new(2);
    write(writer.as_mut(), &[7], 1, &mut credit);
    f.complete_write();
    assert!(writer.poll_notice(&mut cx).is_ready());
    let p2 = prepare(writer.as_mut(), 2, &mut cx);
    let (proof, auth) = publish(
        &mut decisions,
        owner(2),
        CheckpointId(2),
        Some(CheckpointId(1)),
        None,
        Some(&p2),
        &mut cx,
    );
    let release = resolve_one(f, &mut decisions, &p2, proof, auth[0].clone(), 2, &mut cx);
    accepted(writer.submit_control(WriterCommand::Release {
        operation: OperationId(202),
        checkpoint: CheckpointId(2),
        evidence: release,
    }));
    assert!(writer.poll_notice(&mut cx).is_ready());
    drop(writer);
    assert_eq!(f.visible(), vec![7]);
    assert!(
        bound.factory.create_writer(init(stale)).is_err(),
        "cached CP1 evidence still authorizes destructive restore after CP2"
    );
    assert_eq!(f.visible(), vec![7]);
}
#[test]
fn review17_file_cached_restore_cannot_rollback_committed_frontier() {
    stale_restore_release(&file::FileModel::new());
}
#[test]
fn review17_kafka_cached_restore_cannot_rollback_committed_frontier() {
    stale_restore_release(&kafka::KafkaModel::new());
}

fn stale_pending_restore(f: &dyn Fixture) {
    let (store, mut decisions) = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&prepared),
        &mut cx,
    );
    drop(writer);
    f.fence(owner(2));
    store.fence(owner(2));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut recovered = recover(&mut decisions, &mut cx);
    let permit = restore_permit(&mut recovered, ActorRole::Writer);
    let mut duplicate = recover(&mut decisions, &mut cx);
    let stale = restore_permit(&mut duplicate, ActorRole::Writer);
    let mut writer = f.writer_with_permit(
        owner(2),
        Some(prepared.writer_state.clone()),
        prepared.committables.clone(),
        Some(permit),
    );
    assert!(writer.poll_notice(&mut cx).is_pending());
    let mut source = f.source(owner(2), None);
    ready(source.as_mut(), &mut cx);
    let cut = capture(source.as_mut(), 2, &mut cx);
    publish(
        &mut decisions,
        owner(2),
        CheckpointId(2),
        Some(CheckpointId(1)),
        Some(&cut.state),
        None,
        &mut cx,
    );
    assert!(
        stale
            .consume(
                owner(2),
                ComponentId(2),
                ActorRole::Writer,
                prepared.writer_state.identity().binding,
                prepared.writer_state.digest()
            )
            .is_err()
    );
    let release = resolve_one(
        f,
        &mut decisions,
        &prepared,
        recovered.proof.unwrap(),
        recovered.commits.remove(0).authorization,
        1,
        &mut cx,
    );
    // Commit authorization remains valid for the retained historical publication;
    // it must not turn into permission to reconcile an obsolete restore cut.
    assert!(matches!(
        writer.submit_control(WriterCommand::Release {
            operation: OperationId(201),
            checkpoint: CheckpointId(1),
            evidence: release
        }),
        Submit::Refused { .. }
    ));
    assert_eq!(writer.status(), Lifecycle::Prepared);
    assert!(writer.poll_notice(&mut cx).is_pending());
    writer.request_cancel(CancelReason::Requested);
    assert!(matches!(writer.poll_closed(&mut cx), Poll::Ready(Ok(_))));
}
#[test]
fn review17_file_pending_restore_revalidates_before_reconciliation() {
    stale_pending_restore(&file::FileModel::new());
}
#[test]
fn review17_kafka_pending_restore_revalidates_before_reconciliation() {
    stale_pending_restore(&kafka::KafkaModel::new());
}

#[test]
fn review17_restore_leases_consult_live_frontier_and_owner() {
    let f = kafka::KafkaModel::new();
    let (store, mut decisions) = rig(&f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let cut = capture(source.as_mut(), 1, &mut cx);
    let (proof, _) = publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        Some(&cut.state),
        None,
        &mut cx,
    );
    release_source(source.as_mut(), 1, proof, &mut cx);
    let mut recovered = match decision(
        &mut decisions,
        StoreRequest::Recover {
            owner: owner(1),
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
    let lease = permit
        .consume(
            owner(1),
            ComponentId(1),
            ActorRole::Source,
            cut.state.identity().binding,
            cut.state.digest(),
        )
        .unwrap();
    assert!(lease.validate_current().is_ok());
    let next = capture(source.as_mut(), 2, &mut cx);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(2),
        Some(CheckpointId(1)),
        Some(&next.state),
        None,
        &mut cx,
    );
    assert!(
        lease.validate_current().is_err(),
        "lease cached obsolete selected frontier"
    );
    let mut recovered = match decision(
        &mut decisions,
        StoreRequest::Recover {
            owner: owner(1),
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
    store.fence(owner(2));
    assert!(
        permit
            .consume(
                owner(1),
                ComponentId(1),
                ActorRole::Source,
                next.state.identity().binding,
                next.state.digest()
            )
            .is_err(),
        "permit ignored current owner fence"
    );
}

struct AmbiguousSubmit {
    store: store::Store,
    injected: bool,
}
impl CheckpointStore for AmbiguousSubmit {
    fn submit(&mut self, request: StoreRequest) -> Result<(), (StoreRequest, StoreFailure)> {
        if !self.injected && matches!(request, StoreRequest::Publish(_)) {
            self.injected = true;
            self.store.submit(request.clone())?;
            let (_, w) = task();
            let mut cx = Context::from_waker(&w);
            assert!(self.store.poll_result(&mut cx).is_pending());
            assert!(matches!(
                self.store.poll_result(&mut cx),
                Poll::Ready(Ok(StoreReceipt::Published { .. }))
            ));
            return Err((request, StoreFailure::Ambiguous));
        }
        self.store.submit(request)
    }
    fn poll_result(&mut self, cx: &mut Context<'_>) -> Poll<Result<StoreReceipt, StoreFailure>> {
        self.store.poll_result(cx)
    }
}
#[test]
fn review18_synchronous_submit_ambiguity_poisons_decision_client() {
    let f = kafka::KafkaModel::new();
    let (store, _) = rig(&f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let cut = capture(source.as_mut(), 1, &mut cx);
    let publication = Publication::new(
        owner(1),
        CheckpointId(1),
        None,
        vec![ParticipantRecord::Source(cut.state)],
        vec![],
        MANIFEST,
    )
    .unwrap();
    let mut client = Decisions::new(AmbiguousSubmit {
        store: store.crash_clone(),
        injected: false,
    });
    assert!(matches!(
        client.submit(StoreRequest::Publish(publication)),
        Err((_, StoreFailure::Ambiguous))
    ));
    assert_eq!(
        store.persistent.lock().unwrap().frontier,
        Some(CheckpointId(1))
    );
    assert!(
        matches!(
            client.submit(StoreRequest::Recover {
                owner: owner(1),
                bounds: RESTART
            }),
            Err((_, StoreFailure::Fatal))
        ),
        "ambiguous submission was treated as no effect"
    );
}

fn unknown_material(f: &dyn Fixture) {
    let (_, mut decisions) = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let prepared = prepare(writer.as_mut(), 1, &mut cx);
    let mut id = prepared.committables[0].identity().clone();
    id.preparation = Some(PreparationId(99));
    let material = Committable::new(id, Payload::Inline(vec![0; 32]), RECOVERY).unwrap();
    let auth = match decision(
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
    match committer.submit_resolution(ResolutionRequest {
        operation: OperationId(1),
        resolution: Resolution::Abandon {
            material,
            authorization: auth,
        },
    }) {
        Submit::Refused { .. } => (),
        Submit::Accepted(_) => {
            f.complete_resolution(false);
            assert!(matches!(
                committer.poll_notice(&mut cx),
                Poll::Ready(Ok(Notice::Resolved {
                    resolution: CommitResolution::Fatal,
                    ..
                })) | Poll::Ready(Err(_))
            ));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(f.completed_transactions(), 0);
    assert!(f.visible().is_empty());
}
#[test]
fn review19_file_unknown_private_token_is_not_accepted_as_success() {
    unknown_material(&file::FileModel::new());
}
#[test]
fn review19_kafka_unknown_private_token_never_panics() {
    unknown_material(&kafka::KafkaModel::new());
}

fn malformed_restore_decoder(f: &dyn Fixture) {
    let (store, mut decisions) = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let original = capture(source.as_mut(), 1, &mut cx).state;
    let corrupt = f.corrupt_source_capture(original);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        Some(&corrupt),
        None,
        &mut cx,
    );
    f.fence(owner(2));
    store.fence(owner(2));
    let mut decisions = Decisions::new(store.crash_clone());
    let mut recovered = recover(&mut decisions, &mut cx);
    let permit = restore_permit(&mut recovered, ActorRole::Source);
    let p = source_profile(f.expected_boundedness());
    let bound = f
        .definition()
        .bind_source(SourceBindRequest {
            config: default_config(f.definition().as_ref()),
            schema: schema(),
            verified: p.prerequisites.clone(),
            profile: p,
        })
        .unwrap();
    let result = bound.factory.create(SourceInit {
        restoration: Some(permit),
        owner: owner(2),
        component: ComponentId(1),
        binding: bound.binding.fingerprint(),
        restore: Some(corrupt),
        limits: LIMITS,
    });
    assert!(
        result.is_err(),
        "inconsistent private cursor/decoder state reached readiness"
    );
}
#[test]
fn review20_file_inconsistent_decoder_restore_rejected_before_ready() {
    malformed_restore_decoder(&file::FileModel::new());
}
#[test]
fn review20_kafka_inconsistent_decoder_restore_rejected_before_ready() {
    malformed_restore_decoder(&kafka::KafkaModel::new());
}

fn live_codec_failure(f: &dyn Fixture) {
    let _ = rig(f);
    let (notice_count, notice_waker) = task();
    let (output_count, output_waker) = task();
    let mut notice_cx = Context::from_waker(&notice_waker);
    let mut output_cx = Context::from_waker(&output_waker);
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut notice_cx);
    assert!(source.poll_notice(&mut notice_cx).is_pending());
    let mut credit = RowCredit::new(4);
    assert!(source.poll_output(&mut output_cx, &mut credit).is_pending());
    let notices_before = notice_count.0.load(Ordering::SeqCst);
    let output_before = output_count.0.load(Ordering::SeqCst);
    f.inject_bad_input();
    assert!(output_count.0.load(Ordering::SeqCst) > output_before);
    assert_eq!(notice_count.0.load(Ordering::SeqCst), notices_before);
    assert!(source.poll_output(&mut output_cx, &mut credit).is_pending());
    assert!(
        notice_count.0.load(Ordering::SeqCst) > notices_before,
        "codec failure did not wake the independently registered notice task"
    );
    assert_eq!(source.status(), Lifecycle::Poisoned);
    match source.poll_notice(&mut notice_cx) {
        Poll::Ready(Err(failure)) => {
            assert!(matches!(failure.class(), FailureClass::Invalid(_)));
            let diagnostic = failure
                .diagnostic()
                .expect("safe codec context survives notice port");
            assert_eq!(diagnostic.operation(), Operation::Decode);
            assert_eq!(diagnostic.cause(), FailureCause::InvalidInput);
        }
        other => panic!("{other:?}"),
    }
    f.progress();
    assert!(matches!(
        source.poll_output(&mut output_cx, &mut credit),
        Poll::Ready(Err(Refusal::Closed))
    ));
    assert!(matches!(
        source.submit_control(SourceCommand::Capture(CaptureRequest {
            operation: OperationId(91),
            checkpoint: CheckpointId(1)
        })),
        Submit::Refused { .. }
    ));
    assert_eq!(credit.used(), 0);
    source.request_cancel(CancelReason::Requested);
    assert!(matches!(
        source.poll_closed(&mut notice_cx),
        Poll::Ready(Ok(_))
    ));
}
#[test]
fn review20_file_live_codec_failure_poison_wakes_notice_without_output() {
    live_codec_failure(&file::FileModel::new());
}
#[test]
fn review20_kafka_live_codec_failure_poison_wakes_notice_without_output() {
    live_codec_failure(&kafka::KafkaModel::new());
}

fn invalid_material_matrix(make: impl Fn() -> Box<dyn Fixture>) {
    for commit in [false, true] {
        for variant in 0..3 {
            let f = make();
            let (_, mut decisions) = rig(f.as_ref());
            let (_, w) = task();
            let mut cx = Context::from_waker(&w);
            let mut writer = f.writer(owner(1), None, vec![]);
            ready(writer.as_mut(), &mut cx);
            let prepared = prepare(writer.as_mut(), 1, &mut cx);
            let mut identity = prepared.committables[0].identity().clone();
            let payload = match variant {
                0 => {
                    identity.preparation = Some(PreparationId(99));
                    prepared.committables[0].payload().clone()
                }
                1 => Payload::Inline(vec![]),
                _ => Payload::Artifacts(vec![ArtifactRef {
                    id: Fingerprint::of(b"token"),
                    digest: Fingerprint::of(b"token"),
                    bytes: 5,
                }]),
            };
            let material = Committable::new(identity, payload, RECOVERY).unwrap();
            let resolution = if commit {
                let state = WriterRecovery::prepared(
                    prepared.writer_state.identity().clone(),
                    prepared.writer_state.payload().clone(),
                    std::slice::from_ref(&material),
                    RECOVERY,
                )
                .unwrap();
                let publication = Publication::new(
                    owner(1),
                    CheckpointId(1),
                    None,
                    vec![ParticipantRecord::Writer(state)],
                    vec![material.clone()],
                    MANIFEST,
                )
                .unwrap();
                let authorization =
                    match decision(&mut decisions, StoreRequest::Publish(publication), &mut cx)
                        .unwrap()
                    {
                        Decision::Published {
                            mut authorizations, ..
                        } => authorizations.remove(0),
                        _ => panic!(),
                    };
                Resolution::Commit {
                    material,
                    authorization,
                }
            } else {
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
                Resolution::Abandon {
                    material,
                    authorization,
                }
            };
            let mut committer = f.committer(owner(1));
            ready(committer.as_mut(), &mut cx);
            assert!(
                matches!(
                    committer.submit_resolution(ResolutionRequest {
                        operation: OperationId(1),
                        resolution
                    }),
                    Submit::Refused {
                        reason: Refusal::Invalid(_),
                        ..
                    }
                ),
                "commit={commit}, variant={variant} accepted invalid native token"
            );
            assert_eq!(f.resources(), 0);
            assert_eq!(f.completed_transactions(), 0);
            assert!(f.visible().is_empty());
        }
    }
}
#[test]
fn review19_file_commit_and_abandon_validate_unknown_malformed_artifact_tokens() {
    invalid_material_matrix(|| Box::new(file::FileModel::new()));
}
#[test]
fn review19_kafka_commit_and_abandon_validate_unknown_malformed_artifact_tokens() {
    invalid_material_matrix(|| Box::new(kafka::KafkaModel::new()));
}

#[test]
fn review21_gc_preserves_corrupt_unresolved_manifest_and_fails_closed() {
    let f = kafka::KafkaModel::new();
    let (store, mut decisions) = rig(&f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&p),
        &mut cx,
    );
    let source_state = |cp| {
        ParticipantRecord::Source(
            SourceRecovery::new(
                identity(
                    owner(1),
                    CheckpointId(cp),
                    ComponentId(1),
                    ComponentType(22),
                    None,
                ),
                Payload::Inline(vec![]),
                RECOVERY,
            )
            .unwrap(),
        )
    };
    let p2 = Publication::new(
        owner(1),
        CheckpointId(2),
        Some(CheckpointId(1)),
        vec![source_state(2)],
        vec![],
        MANIFEST,
    )
    .unwrap();
    decision(&mut decisions, StoreRequest::Publish(p2), &mut cx).unwrap();
    store
        .persistent
        .lock()
        .unwrap()
        .publications
        .get_mut(&CheckpointId(1))
        .unwrap()[0] ^= 1;
    let p3 = Publication::new(
        owner(1),
        CheckpointId(3),
        Some(CheckpointId(2)),
        vec![source_state(3)],
        vec![],
        MANIFEST,
    )
    .unwrap();
    assert!(
        decision(&mut decisions, StoreRequest::Publish(p3), &mut cx).is_err(),
        "publication reclaimed integrity-unknown old recovery data"
    );
    assert!(
        store
            .persistent
            .lock()
            .unwrap()
            .publications
            .contains_key(&CheckpointId(1))
    );
    assert_eq!(
        store.persistent.lock().unwrap().frontier,
        Some(CheckpointId(2))
    );
}
#[test]
fn review03_bounded_recovery_refuses_instead_of_omitting_obligations() {
    let f = kafka::KafkaModel::new();
    let (store, mut decisions) = rig(&f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let p = prepare(writer.as_mut(), 1, &mut cx);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(1),
        None,
        None,
        Some(&p),
        &mut cx,
    );
    let mut source = f.source(owner(1), None);
    ready(source.as_mut(), &mut cx);
    let cut = capture(source.as_mut(), 2, &mut cx);
    publish(
        &mut decisions,
        owner(1),
        CheckpointId(2),
        Some(CheckpointId(1)),
        Some(&cut.state),
        None,
        &mut cx,
    );
    drop(p);
    drop(cut);
    drop(writer);
    drop(source);
    drop(decisions);
    store.fence(owner(2));
    for bounds in [
        RecoveryBounds {
            manifests: 1,
            ..RESTART
        },
        RecoveryBounds {
            bytes: 1,
            ..RESTART
        },
        RecoveryBounds {
            materials: 0,
            ..RESTART
        },
    ] {
        let mut fresh = Decisions::new(store.crash_clone());
        assert!(matches!(
            decision(
                &mut fresh,
                StoreRequest::Recover {
                    owner: owner(2),
                    bounds
                },
                &mut cx
            ),
            Err(StoreFailure::Bounds)
        ));
        assert_eq!(store.persistent.lock().unwrap().publications.len(), 2);
    }
    let mut fresh = Decisions::new(store.crash_clone());
    let r = recover(&mut fresh, &mut cx);
    assert_eq!(r.commits.len(), 1);
    assert_eq!(r.selected.unwrap().checkpoint(), CheckpointId(2));
}
#[test]
fn review11_file_artifact_restore_never_panics() {
    artifacts(&file::FileModel::new());
}
#[test]
fn review11_kafka_artifact_restore_never_panics() {
    artifacts(&kafka::KafkaModel::new());
}
#[test]
fn review12_oversized_coherent_change_refused_before_output() {
    let data = batch(&[i64::MAX; 32], 1);
    let mut changes = data.changes().to_vec();
    let transitions = changes.iter().flat_map(|c| c.transitions.clone()).collect();
    changes.truncate(1);
    changes[0].transitions = transitions;
    let data = ChangeBatch::new(
        data.schema().clone(),
        data.values().to_vec(),
        changes,
        LIMITS,
    )
    .unwrap();
    let mut encoder = text::Lines::new();
    assert!(
        matches!(
            encoder.encode(
                &data,
                0,
                FormatBudget {
                    output_bytes: 1,
                    ..text::budget()
                }
            ),
            Err(Invalid::Bounds)
        ),
        "oversized coherent change must explicitly refuse, not allocate a full temporary then return NeedOutput"
    );
}
fn oversized_writer(f: &dyn Fixture) {
    let _ = rig(f);
    let (_, w) = task();
    let mut cx = Context::from_waker(&w);
    let mut writer = f.writer(owner(1), None, vec![]);
    ready(writer.as_mut(), &mut cx);
    let data = batch(&[i64::MAX; 32], 1);
    let mut changes = data.changes().to_vec();
    let transitions = changes.iter().flat_map(|c| c.transitions.clone()).collect();
    changes.truncate(1);
    changes[0].transitions = transitions;
    let data = ChangeBatch::new(
        data.schema().clone(),
        data.values().to_vec(),
        changes,
        LIMITS,
    )
    .unwrap();
    let mut credit = RowCredit::new(32);
    let input = WriteInput {
        operation: OperationId(1),
        sequence: DeliverySeq(1),
        changes: credit.lease(data).unwrap(),
    };
    let returned = match writer.submit_write(input) {
        Submit::Refused {
            input,
            reason: Refusal::Invalid(Invalid::Bounds),
        } => input,
        other => panic!("oversized coherent write admitted: {other:?}"),
    };
    assert_eq!(returned.changes.batch().changes()[0].transitions.len(), 32);
    assert_eq!(f.resources(), 0);
    assert!(f.visible().is_empty());
    drop(returned);
    assert_eq!(credit.used(), 0);
}
#[test]
fn review12_file_writer_refuses_oversized_coherent_change() {
    oversized_writer(&file::FileModel::new());
}
#[test]
fn review12_kafka_writer_refuses_oversized_coherent_change() {
    oversized_writer(&kafka::KafkaModel::new());
}
fn component_scope(f: &dyn Fixture) {
    let _ = rig(f);
    let _writer = f.writer(owner(1), None, vec![]);
    let bound = f
        .definition()
        .bind_sink(SinkBindRequest {
            config: default_config(f.definition().as_ref()),
            schema: schema(),
            profile: sink_profile(f.commitment()),
            verified: vec![],
        })
        .unwrap();
    assert!(
        bound
            .factory
            .create_writer(WriterInit {
                restoration: None,
                owner: owner(1),
                component: ComponentId(3),
                binding: bound.binding.fingerprint(),
                restore: None,
                pending: vec![],
                resolved: None,
                limits: LIMITS
            })
            .is_err(),
        "a second component must not share the first component's recovery target"
    );
}
#[test]
fn review04_file_recovery_target_is_component_owned() {
    component_scope(&file::FileModel::new());
}
#[test]
fn review04_kafka_recovery_target_is_component_owned() {
    component_scope(&kafka::KafkaModel::new());
}
#[test]
fn review13_invalid_arrow_metadata_rejected_at_binding() {
    for dt in [
        DataType::Time32(arrow_schema::TimeUnit::Microsecond),
        DataType::Time64(arrow_schema::TimeUnit::Second),
        DataType::Map(Arc::new(Field::new("entry", DataType::Int64, false)), false),
    ] {
        assert!(
            BoundSchema::new(
                Arc::new(Schema::new(vec![Field::new("invalid", dt, true)])),
                vec![FieldId(1)],
                1,
                4096
            )
            .is_err(),
            "invalid Arrow datatype accepted by BoundSchema"
        );
    }
}
