// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified: public-contract fixtures replace Flink harnesses; see README test mapping.

mod support;
use koral_checkpoint::*;
use koral_operator_api::*;
use koral_runtime::committer::*;
use koral_types::*;
use std::{
    sync::Arc,
    task::{Context, Poll},
};
use support::{store::Store, *};

type Driver = CommitterOperator<Port>;
fn bounds() -> Bounds {
    Bounds {
        materials: 64,
        bytes: 128 * 1024,
        attempts: 2,
    }
}
fn driver(external: &External, actor: ActorId, bounds: Bounds) -> (Driver, Signal) {
    let (port, signal) = external.port(actor);
    (
        CommitterOperator::new(port, actor, binding(), bounds).unwrap(),
        signal,
    )
}
fn published(actor: ActorId, decision: Decision) -> Batch {
    let Decision::Published {
        publication,
        authorizations,
        ..
    } = decision
    else {
        panic!("not Published")
    };
    Batch {
        actor,
        materials: Materials::Published {
            publication,
            authorizations,
        },
    }
}
fn recovery(actor: ActorId, recovered: Recovered) -> Batch {
    Batch {
        actor,
        materials: Materials::Recovered {
            frontier: recovered.selected.as_ref().map(Publication::checkpoint),
            commits: recovered.commits,
        },
    }
}
fn accepted(driver: &mut Driver, batch: Batch) {
    assert!(matches!(driver.admit(batch), Admission::Accepted));
}
fn poll(driver: &mut Driver) -> Poll<Result<Event, Failure>> {
    driver.poll_event(&mut Context::from_waker(std::task::Waker::noop()))
}
fn start(driver: &mut Driver, signal: &Signal) -> OperationId {
    assert!(poll(driver).is_pending());
    signal.operation()
}
fn complete(driver: &mut Driver, signal: &Signal, actor: ActorId) -> Completion {
    let operation = start(driver, signal);
    assert!(signal.complete(actor, operation));
    match poll(driver) {
        Poll::Ready(Ok(Event::Completed(c))) => *c,
        other => panic!("not complete: {other:?}"),
    }
}
fn retry(driver: &mut Driver) -> Retry {
    match poll(driver) {
        Poll::Ready(Ok(Event::RetryNeeded { retry, .. })) => *retry,
        other => panic!("not retry: {other:?}"),
    }
}
fn refused(batch: Admission) -> (Batch, Refusal) {
    match batch {
        Admission::Refused { input, reason } => (input, reason),
        other => panic!("not refused: {other:?}"),
    }
}

fn first_payload(batch: &Batch) -> *const u8 {
    let material = match &batch.materials {
        Materials::Published { publication, .. } => &publication.materials()[0],
        Materials::Recovered { commits, .. } => &commits[0].material,
    };
    let Payload::Inline(bytes) = material.payload() else {
        panic!("fixture payload")
    };
    bytes.as_ptr()
}

#[test]
fn flink_emit_complete_batches_in_checkpoint_order_and_handoff_ack_obligation() {
    for external in External::models() {
        let actor = actor(10);
        let mut store = Store::default();
        let first = vec![
            external.prepare(actor.owner, 0, 1),
            external.prepare(actor.owner, 0, 2),
        ];
        let p = publication(actor.owner, 0, None, first.clone());
        let decision = store.publish(p);
        let proof = match &decision {
            Decision::Published { proof, .. } => proof.clone(),
            _ => unreachable!(),
        };
        let (mut driver, signal) = driver(&external, actor, bounds());
        accepted(&mut driver, published(actor, decision));
        let second = external.prepare(actor.owner, 9, 3);
        accepted(
            &mut driver,
            published(
                actor,
                store.publish(publication(actor.owner, 9, Some(0), vec![second.clone()])),
            ),
        );
        assert_eq!(external.visible(), 0);
        assert_eq!(signal.submitted().len(), 0); // admission itself has no effects
        let c1 = complete(&mut driver, &signal, actor);
        assert_eq!(c1.commit.material, first[0]);
        assert!(!c1.already_committed);
        assert_eq!(driver.pending().count(), 2);
        assert!(EpochRelease::new(proof.clone(), &[]).is_err());
        // Even after local success the durable store still carries all obligations.
        assert_eq!(store.recover(actor.owner).commits.len(), 3);
        let a1 = store.acknowledge(actor.owner, c1.commit.material.key());
        let c2 = complete(&mut driver, &signal, actor);
        assert_eq!(c2.commit.material, first[1]);
        assert!(EpochRelease::new(proof.clone(), std::slice::from_ref(&a1)).is_err());
        let a2 = store.acknowledge(actor.owner, c2.commit.material.key());
        assert!(EpochRelease::new(proof, &[a1, a2]).is_ok());
        let c3 = complete(&mut driver, &signal, actor);
        assert_eq!(c3.commit.material, second);
        let submitted = signal.submitted();
        assert_eq!(
            submitted
                .iter()
                .map(|(_, k)| k.checkpoint.0)
                .collect::<Vec<_>>(),
            [0, 0, 9]
        );
        assert_eq!(
            submitted.iter().map(|(op, _)| op.0).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(external.visible(), 3);
        assert_eq!(driver.pending().count(), 0);
    }
}

#[test]
fn flink_all_material_must_arrive_before_effect_and_authorizations_must_match() {
    for external in External::models() {
        let actor = actor(10);
        let materials = vec![
            external.prepare(actor.owner, 1, 1),
            external.prepare(actor.owner, 1, 2),
        ];
        let publication = publication(actor.owner, 1, None, materials);
        let wire = publication.encode();
        let mut store = Store::default();
        let (mut driver, signal) = driver(&external, actor, bounds());
        let mut batch = published(actor, store.publish(publication.clone()));
        if let Materials::Published { authorizations, .. } = &mut batch.materials {
            authorizations.pop();
        }
        let (batch, reason) = refused(driver.admit(batch));
        assert_eq!(reason, Refusal::Invalid(Invalid::State));
        let Materials::Published {
            publication: returned,
            authorizations,
        } = batch.materials
        else {
            unreachable!()
        };
        assert_eq!(returned.encode(), wire);
        assert_eq!(authorizations.len(), 1);
        let mut batch = published(actor, store.publish(publication.clone()));
        if let Materials::Published { authorizations, .. } = &mut batch.materials {
            authorizations.swap(0, 1);
        }
        assert_eq!(
            refused(driver.admit(batch)).1,
            Refusal::Invalid(Invalid::Identity)
        );
        assert_eq!(driver.pending().count(), 0);
        assert_eq!(signal.submitted().len(), 0);
        assert_eq!(external.visible(), 0);
        accepted(&mut driver, published(actor, store.publish(publication)));
        assert_eq!(
            complete(&mut driver, &signal, actor)
                .commit
                .material
                .key()
                .preparation,
            PreparationId(1)
        );
    }
}

#[test]
fn admission_checks_full_actor_binding_and_stale_authorization() {
    for external in External::models() {
        let a = actor(10);
        let m = external.prepare(a.owner, 0, 1);
        let p = publication(a.owner, 0, None, vec![m]);
        let mut store = Store::default();
        let (mut d, signal) = driver(&external, a, bounds());
        let mut variants = vec![
            ActorId {
                instance: a.instance + 1,
                ..a
            },
            ActorId {
                role: ActorRole::Writer,
                ..a
            },
            ActorId {
                component: ComponentId(8),
                ..a
            },
        ];
        for owner in [
            Owner {
                job: JobId(8),
                ..a.owner
            },
            Owner {
                generation: Generation(8),
                ..a.owner
            },
            Owner {
                attempt: AttemptId(8),
                ..a.owner
            },
            Owner {
                fence: 8,
                ..a.owner
            },
        ] {
            variants.push(ActorId { owner, ..a });
        }
        for bad in variants {
            let batch = published(bad, store.publish(p.clone()));
            let (returned, reason) = refused(d.admit(batch));
            assert_eq!(returned.actor, bad);
            assert_eq!(reason, Refusal::Invalid(Invalid::Identity));
        }
        let (port, _) = external.port(a);
        let mut wrong_binding =
            CommitterOperator::new(port, a, Fingerprint::of(b"wrong binding"), bounds()).unwrap();
        assert_eq!(
            refused(wrong_binding.admit(published(a, store.publish(p.clone())))).1,
            Refusal::Invalid(Invalid::Identity)
        );
        let fresh = actor(11);
        let (mut fresh_driver, _) = driver(&external, fresh, bounds());
        assert_eq!(
            refused(fresh_driver.admit(published(fresh, store.publish(p)))).1,
            Refusal::Invalid(Invalid::Identity)
        );
        assert!(signal.submitted().is_empty());
        assert_eq!(external.visible(), 0);
    }
}

#[test]
fn flink_duplicate_summary_and_zero_equal_old_checkpoints_refuse() {
    for external in External::models() {
        let a = actor(10);
        let mut store = Store::default();
        let p = publication(a.owner, 0, None, vec![]);
        let (mut d, signal) = driver(&external, a, bounds());
        accepted(&mut d, published(a, store.publish(p.clone())));
        assert_eq!(
            refused(d.admit(published(a, store.publish(p)))).1,
            Refusal::Invalid(Invalid::Identity)
        );
        let m = external.prepare(a.owner, 1, 1);
        accepted(
            &mut d,
            published(
                a,
                store.publish(publication(a.owner, 1, Some(0), vec![m.clone()])),
            ),
        );
        assert_eq!(complete(&mut d, &signal, a).commit.material, m);
        let duplicate = published(a, store.publish(publication(a.owner, 1, Some(0), vec![m])));
        assert_eq!(
            refused(d.admit(duplicate)).1,
            Refusal::Invalid(Invalid::Identity)
        );
        assert_eq!(
            refused(d.admit(published(
                a,
                store.publish(publication(a.owner, 0, None, vec![]))
            )))
            .1,
            Refusal::Invalid(Invalid::Identity)
        );
        assert_eq!(signal.submitted().len(), 1);
    }
}

#[test]
fn flink_recovery_orders_historical_material_and_cold_lost_ack_rechecks_terminal_evidence() {
    for external in External::models() {
        let old = actor(10);
        let mut store = Store::default();
        let m0 = external.prepare(old.owner, 0, 1);
        let m1 = external.prepare(old.owner, 7, 2);
        let (mut d, signal) = driver(&external, old, bounds());
        accepted(
            &mut d,
            published(
                old,
                store.publish(publication(old.owner, 0, None, vec![m0])),
            ),
        );
        let completed = complete(&mut d, &signal, old);
        drop(completed); // recipient loses acknowledgement; durable obligation remains
        store.publish(publication(old.owner, 7, Some(0), vec![m1]));
        store.publish(publication(old.owner, 9, Some(7), vec![]));
        drop(d); // no remembered IDs, writer, batch or authorization in new driver
        let fresh = actor(11);
        let mut recovered = store.recover(fresh.owner);
        recovered.commits.reverse(); // collection sorts lineage, not receipt order
        let (mut d, signal) = driver(&external, fresh, bounds());
        accepted(&mut d, recovery(fresh, recovered));
        let c0 = complete(&mut d, &signal, fresh);
        assert_eq!(c0.commit.material.identity().checkpoint, CheckpointId(0));
        assert_eq!(c0.commit.material.identity().captured_by, old.owner.attempt);
        assert!(c0.already_committed);
        let c1 = complete(&mut d, &signal, fresh);
        assert_eq!(c1.commit.material.identity().checkpoint, CheckpointId(7));
        assert!(!c1.already_committed);
        store.acknowledge(fresh.owner, c0.commit.material.key());
        store.acknowledge(fresh.owner, c1.commit.material.key());
        assert!(store.recover(actor(12).owner).commits.is_empty());
        assert_eq!(external.visible(), 2);
        // Empty selected frontier still retires equal/old publication IDs.
        assert_eq!(
            refused(d.admit(published(
                fresh,
                store.publish(publication(fresh.owner, 9, Some(7), vec![]))
            )))
            .1,
            Refusal::Invalid(Invalid::Identity)
        );
    }
}

#[test]
fn recovery_rejects_duplicate_conflicting_or_stale_complete_lists_without_effects() {
    for external in External::models() {
        let old = actor(10);
        let m = external.prepare(old.owner, 0, 1);
        let mut store = Store::default();
        store.publish(publication(old.owner, 0, None, vec![m]));
        let fresh = actor(11);
        let (mut d, signal) = driver(&external, fresh, bounds());
        let mut recovered = store.recover(fresh.owner);
        let duplicate = AuthorizedCommit {
            material: recovered.commits[0].material.clone(),
            authorization: recovered.commits[0].authorization.clone(),
        };
        recovered.commits.push(duplicate);
        let (returned, reason) = refused(d.admit(recovery(fresh, recovered)));
        assert_eq!(reason, Refusal::Invalid(Invalid::Identity));
        let Materials::Recovered { commits, .. } = returned.materials else {
            unreachable!()
        };
        assert_eq!(commits.len(), 2);
        assert_eq!(
            refused(d.admit(recovery(fresh, store.recover(old.owner)))).1,
            Refusal::Invalid(Invalid::Identity)
        );
        let mut recovered = store.recover(fresh.owner);
        recovered.commits[0].material = material(old.owner, 0, 1, b"conflicting payload".to_vec());
        assert_eq!(
            refused(d.admit(recovery(fresh, recovered))).1,
            Refusal::Invalid(Invalid::Identity)
        );
        assert!(signal.submitted().is_empty());
        accepted(&mut d, recovery(fresh, store.recover(fresh.owner)));
        assert_eq!(
            refused(d.admit(recovery(fresh, store.recover(fresh.owner)))).1,
            Refusal::Invalid(Invalid::State)
        );
    }
}

#[test]
fn flink_retry_only_unresolved_material_waits_for_explicit_woken_next_attempt() {
    for external in External::models() {
        let a = actor(10);
        let mut store = Store::default();
        let mats = vec![
            external.prepare(a.owner, 0, 1),
            external.prepare(a.owner, 0, 2),
        ];
        let (mut d, signal) = driver(&external, a, bounds());
        accepted(
            &mut d,
            published(a, store.publish(publication(a.owner, 0, None, mats))),
        );
        let later = external.prepare(a.owner, 1, 3);
        accepted(
            &mut d,
            published(
                a,
                store.publish(publication(a.owner, 1, Some(0), vec![later])),
            ),
        );
        signal.outcomes([
            ResolutionClass::Committed,
            ResolutionClass::Retryable,
            ResolutionClass::Committed,
        ]);
        assert_eq!(
            complete(&mut d, &signal, a)
                .commit
                .material
                .key()
                .preparation,
            PreparationId(1)
        );
        let operation = start(&mut d, &signal);
        assert!(signal.complete(a, operation));
        let retry = retry(&mut d);
        let probe = Arc::new(Probe::default());
        let waker = probe.waker();
        for _ in 0..10 {
            assert!(d.poll_event(&mut Context::from_waker(&waker)).is_pending());
        }
        assert_eq!(probe.count(), 0); // not a self-waking retry loop
        assert_eq!(signal.submitted().len(), 2);
        let mut bad = retry.clone();
        bad.actor.instance += 1;
        assert!(d.next_attempt(&bad).is_err());
        let mut bad = retry.clone();
        bad.operation.0 += 1;
        assert!(d.next_attempt(&bad).is_err());
        let mut bad = retry.clone();
        bad.key.digest = Fingerprint::of(b"different");
        assert!(d.next_attempt(&bad).is_err());
        d.next_attempt(&retry).unwrap();
        assert_eq!(probe.count(), 1);
        assert!(d.next_attempt(&retry).is_err());
        assert_eq!(
            complete(&mut d, &signal, a).commit.material.key(),
            retry.key
        );
        assert_eq!(
            complete(&mut d, &signal, a)
                .commit
                .material
                .identity()
                .checkpoint,
            CheckpointId(1)
        );
        let submitted = signal.submitted();
        assert_eq!(
            submitted
                .iter()
                .map(|(_, k)| k.preparation.0)
                .collect::<Vec<_>>(),
            [1, 2, 2, 3]
        );
        assert_eq!(
            submitted.iter().map(|(op, _)| op.0).collect::<Vec<_>>(),
            [1, 2, 3, 4]
        );
        assert_eq!(external.visible(), 3);
    }
}

#[test]
fn flink_retry_exhaustion_stops_and_retains_obligations_instead_of_dropping_checkpoint() {
    for external in External::models() {
        for attempts in [1, 2] {
            let a = actor(10);
            let m = external.prepare(a.owner, attempts.into(), attempts.into());
            let mut store = Store::default();
            let (mut d, signal) = driver(
                &external,
                a,
                Bounds {
                    attempts,
                    ..bounds()
                },
            );
            accepted(
                &mut d,
                published(
                    a,
                    store.publish(publication(a.owner, attempts.into(), None, vec![m])),
                ),
            );
            signal.outcomes(std::iter::repeat_n(
                ResolutionClass::Retryable,
                attempts as usize,
            ));
            for n in 1..=attempts {
                let op = start(&mut d, &signal);
                assert!(signal.complete(a, op));
                if n < attempts {
                    let r = retry(&mut d);
                    d.next_attempt(&r).unwrap();
                } else {
                    assert!(matches!(
                        poll(&mut d).unwrap_ready().unwrap_err(),
                        Failure::RetryExhausted(_)
                    ));
                }
            }
            assert_eq!(d.pending().count(), 1);
            assert!(poll(&mut d).is_pending());
            assert_eq!(signal.submitted().len(), attempts as usize);
            assert!(matches!(
                d.admit(published(
                    a,
                    store.publish(publication(a.owner, 8, Some(attempts.into()), vec![]))
                )),
                Admission::Refused {
                    reason: Refusal::NotReady,
                    ..
                }
            ));
            d.request_cancel(CancelReason::Requested);
            assert!(
                d.poll_closed(&mut Context::from_waker(std::task::Waker::noop()))
                    .is_ready()
            );
            assert!(matches!(d.failure(), Some(Failure::RetryExhausted(_))));
            let (_, outstanding) = d.into_parts();
            assert_eq!(outstanding.commits.len(), 1);
        }
    }
}

#[test]
fn bounded_admission_counts_unread_completions_and_returns_unchanged_busy_input() {
    for external in External::models() {
        let a = actor(10);
        let mut store = Store::default();
        let m0 = external.prepare(a.owner, 0, 1);
        let m1 = external.prepare(a.owner, 1, 2);
        let p0 = publication(a.owner, 0, None, vec![m0]);
        let p1 = publication(a.owner, 1, Some(0), vec![m1]);
        let (mut d, signal) = driver(
            &external,
            a,
            Bounds {
                materials: 1,
                ..bounds()
            },
        );
        accepted(&mut d, published(a, store.publish(p0)));
        let op = start(&mut d, &signal);
        assert!(signal.complete(a, op)); // result exists but its ownership was not handed off
        let input = published(a, store.publish(p1.clone()));
        let original_payload = first_payload(&input);
        let Admission::Busy(input) = d.admit(input) else {
            panic!("unread completion released capacity")
        };
        assert_eq!(first_payload(&input), original_payload);
        let Materials::Published { publication, .. } = &input.materials else {
            unreachable!()
        };
        assert_eq!(publication.encode(), p1.encode());
        assert_eq!(d.pending().count(), 1);
        assert!(matches!(poll(&mut d), Poll::Ready(Ok(Event::Completed(_)))));
        accepted(&mut d, input);
        assert_eq!(signal.submitted().len(), 1);
    }
}

#[test]
fn serialized_byte_and_count_bounds_refuse_before_copy_or_external_submission() {
    for external in External::models() {
        let a = actor(10);
        let m = external.prepare(a.owner, 0, 1);
        let p = publication(a.owner, 0, None, vec![m]);
        let mut store = Store::default();
        let (mut too_small, signal) = driver(
            &external,
            a,
            Bounds {
                bytes: p.encoded_len() - 1,
                ..bounds()
            },
        );
        let input = published(a, store.publish(p.clone()));
        let original_payload = first_payload(&input);
        let (returned, reason) = refused(too_small.admit(input));
        assert_eq!(first_payload(&returned), original_payload);
        assert_eq!(reason, Refusal::Invalid(Invalid::Bounds));
        let Materials::Published { publication, .. } = returned.materials else {
            unreachable!()
        };
        assert_eq!(publication.encode(), p.encode());
        assert!(signal.submitted().is_empty());
        let (mut exact, signal) = driver(
            &external,
            a,
            Bounds {
                bytes: p.encoded_len(),
                ..bounds()
            },
        );
        accepted(&mut exact, published(a, store.publish(p)));
        // Each input fits, but accumulated retained bytes eventually backpressure.
        let mut busy = false;
        for cp in 1..10 {
            let m = external.prepare(a.owner, cp, (cp + 1) as u64);
            let batch = published(
                a,
                store.publish(support::publication(a.owner, cp, Some(cp - 1), vec![m])),
            );
            match exact.admit(batch) {
                Admission::Accepted => {}
                Admission::Busy(_) => {
                    busy = true;
                    break;
                }
                other => panic!("{other:?}"),
            }
        }
        assert!(busy);
        assert!(signal.submitted().is_empty());
        let recovered = store.recover(actor(11).owner);
        let (mut small_count, _) = driver(
            &external,
            actor(11),
            Bounds {
                materials: 1,
                ..bounds()
            },
        );
        assert_eq!(
            refused(small_count.admit(recovery(actor(11), recovered))).1,
            Refusal::Invalid(Invalid::Bounds)
        );
        assert_eq!(external.visible(), 0);
    }
}

#[test]
fn whole_decision_validation_routes_only_actor_material_and_admission_wakes_idle_driver() {
    for external in External::models() {
        let a = actor(10);
        let own = external.prepare(a.owner, 0, 1);
        let mut other_identity = identity(a.owner, 0, Some(2));
        other_identity.component = ComponentId(99);
        other_identity.binding = Fingerprint::of(b"other component binding");
        let other =
            Committable::new(other_identity.clone(), Payload::Inline(vec![9]), limits()).unwrap();
        let own_state = WriterRecovery::prepared(
            identity(a.owner, 0, None),
            Payload::Inline(vec![]),
            std::slice::from_ref(&own),
            limits(),
        )
        .unwrap();
        other_identity.preparation = None;
        let other_state = WriterRecovery::prepared(
            other_identity,
            Payload::Inline(vec![]),
            std::slice::from_ref(&other),
            limits(),
        )
        .unwrap();
        let publication = Publication::new(
            a.owner,
            CheckpointId(0),
            None,
            vec![
                ParticipantRecord::Writer(own_state),
                ParticipantRecord::Writer(other_state),
            ],
            vec![own.clone(), other],
            manifest_limits(),
        )
        .unwrap();
        let mut store = Store::default();
        let (mut d, signal) = driver(&external, a, bounds());
        let probe = Arc::new(Probe::default());
        let waker = probe.waker();
        assert!(d.poll_event(&mut Context::from_waker(&waker)).is_pending());
        let mut bad = published(a, store.publish(publication.clone()));
        // A bad OTHER component's authorization still rejects the whole decision.
        if let Materials::Published { authorizations, .. } = &mut bad.materials {
            authorizations[1] = authorizations[0].clone();
        }
        assert_eq!(refused(d.admit(bad)).1, Refusal::Invalid(Invalid::Identity));
        assert_eq!(probe.count(), 0);
        accepted(&mut d, published(a, store.publish(publication)));
        assert_eq!(probe.count(), 1);
        assert_eq!(d.pending().count(), 1);
        assert_eq!(complete(&mut d, &signal, a).commit.material, own);
        assert_eq!(signal.submitted().len(), 1);
        // Routing this actor did not acknowledge either component's durable work.
        assert_eq!(store.recover(a.owner).commits.len(), 2);
    }
}

#[test]
fn busy_and_diagnosed_refusal_preserve_obligations_without_busy_spin() {
    for external in External::models() {
        let a = actor(10);
        let m = external.prepare(a.owner, 0, 1);
        let mut store = Store::default();
        let (mut d, signal) = driver(&external, a, bounds());
        accepted(
            &mut d,
            published(a, store.publish(publication(a.owner, 0, None, vec![m]))),
        );
        signal.busy(true);
        let r = retry(&mut d);
        assert!(signal.submitted().is_empty());
        assert!(poll(&mut d).is_pending());
        signal.busy(false);
        d.next_attempt(&r).unwrap();
        let diagnostic = Diagnostic::new(
            ComponentType(4),
            Operation::Commit,
            FailureCause::Permission,
            "refusal with Retryable-looking text",
        )
        .unwrap();
        let reason = Refusal::Unsupported.with_diagnostic(diagnostic);
        signal.refuse(reason.clone());
        assert_eq!(
            poll(&mut d).unwrap_ready().unwrap_err(),
            Failure::Refused(reason)
        );
        assert_eq!(d.pending().count(), 1);
        assert_eq!(external.visible(), 0);
    }
}

#[test]
fn real_wake_registration_and_full_actor_callback_scope_are_independent_of_close() {
    for external in External::models() {
        let a = actor(10);
        let other = ActorId {
            instance: a.instance + 1,
            ..a
        };
        let m = external.prepare(a.owner, 0, 1);
        let mut store = Store::default();
        let (mut d, signal) = driver(&external, a, bounds());
        let (mut unrelated, _) = driver(&external, other, bounds());
        accepted(
            &mut d,
            published(a, store.publish(publication(a.owner, 0, None, vec![m]))),
        );
        let notice_probe = Arc::new(Probe::default());
        let notice_waker = notice_probe.waker();
        let close_probe = Arc::new(Probe::default());
        let close_waker = close_probe.waker();
        let unrelated_probe = Arc::new(Probe::default());
        let unrelated_waker = unrelated_probe.waker();
        assert!(
            d.poll_event(&mut Context::from_waker(&notice_waker))
                .is_pending()
        );
        let operation = signal.operation();
        d.request_cancel(CancelReason::Requested);
        let before = notice_probe.count();
        assert!(
            d.poll_event(&mut Context::from_waker(&notice_waker))
                .is_pending()
        );
        assert!(
            d.poll_closed(&mut Context::from_waker(&close_waker))
                .is_pending()
        );
        assert!(
            unrelated
                .poll_event(&mut Context::from_waker(&unrelated_waker))
                .is_pending()
        );
        for bad in [
            other,
            ActorId {
                role: ActorRole::Writer,
                ..a
            },
            actor(11),
            ActorId {
                component: ComponentId(9),
                ..a
            },
        ] {
            assert!(!signal.complete(bad, operation));
        }
        assert!(!signal.complete(a, OperationId(operation.0 + 1)));
        assert_eq!(signal.resources(), 1);
        assert_eq!(notice_probe.count(), before);
        assert!(signal.complete(a, operation));
        assert!(notice_probe.count() > before);
        assert_eq!(close_probe.count(), 1);
        assert_eq!(unrelated_probe.count(), 0);
        let report = d
            .poll_closed(&mut Context::from_waker(&close_waker))
            .unwrap_ready()
            .unwrap();
        assert_eq!(report.outstanding_resources, 0);
        assert!(matches!(poll(&mut d), Poll::Ready(Ok(Event::Completed(_))))); // readable after Closed
        assert_eq!(
            d.poll_closed(&mut Context::from_waker(&close_waker))
                .unwrap_ready()
                .unwrap(),
            report
        );
    }
}

#[test]
fn cancellation_finish_and_drop_never_dispatch_or_abandon_queued_obligations() {
    for external in External::models() {
        let a = actor(10);
        let m = external.prepare(a.owner, 0, 1);
        let mut store = Store::default();
        let p = publication(a.owner, 0, None, vec![m]);
        for finish in [true, false] {
            let (mut d, signal) = driver(&external, a, bounds());
            accepted(&mut d, published(a, store.publish(p.clone())));
            if finish {
                let Submit::Accepted(operation) = d.finish(a) else {
                    panic!("finish refused")
                };
                assert!(
                    matches!(poll(&mut d), Poll::Ready(Ok(Event::Finished(op))) if op == operation)
                );
            } else {
                d.request_cancel(CancelReason::Requested);
                assert!(poll(&mut d).is_pending());
            }
            assert!(signal.submitted().is_empty());
            assert_eq!(external.visible(), 0);
            let (_, remaining) = d.into_parts();
            assert_eq!(remaining.commits.len(), 1);
        }
        let (mut d, signal) = driver(&external, a, bounds());
        accepted(&mut d, published(a, store.publish(p)));
        let operation = start(&mut d, &signal);
        drop(d);
        assert!(signal.dropped());
        assert_eq!(signal.resources(), 1);
        assert_eq!(external.visible(), 0); // Drop didn't resolve the native request
        assert!(signal.complete(a, operation));
        assert_eq!(signal.resources(), 0);
        assert_eq!(external.visible(), 1); // previously authorized work can finish
        let fresh = actor(11);
        let (mut d, signal) = driver(&external, fresh, bounds());
        accepted(&mut d, recovery(fresh, store.recover(fresh.owner)));
        assert!(complete(&mut d, &signal, fresh).already_committed);
    }
}

#[test]
fn finish_during_resolution_does_not_retire_the_older_outstanding_ticket() {
    for external in External::models() {
        let a = actor(10);
        let materials = vec![
            external.prepare(a.owner, 0, 1),
            external.prepare(a.owner, 0, 2),
        ];
        let mut store = Store::default();
        let (mut d, signal) = driver(&external, a, bounds());
        accepted(
            &mut d,
            published(a, store.publish(publication(a.owner, 0, None, materials))),
        );
        let resolution = start(&mut d, &signal);
        let Submit::Accepted(finish) = d.finish(a) else {
            panic!("finish refused")
        };
        assert!(finish > resolution);
        assert!(matches!(poll(&mut d), Poll::Ready(Ok(Event::Finished(op))) if op == finish));
        assert!(
            d.poll_closed(&mut Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        assert_eq!(signal.resources(), 1);
        assert!(signal.complete(a, resolution));
        let report = d
            .poll_closed(&mut Context::from_waker(std::task::Waker::noop()))
            .unwrap_ready()
            .unwrap();
        assert_eq!(report.completed_operations, 2); // resolution plus accepted Finish
        let Poll::Ready(Ok(Event::Completed(completion))) = poll(&mut d) else {
            panic!("lost older resolution")
        };
        assert_eq!(completion.operation, resolution);
        assert_eq!(signal.submitted().len(), 1);
        let (_, remaining) = d.into_parts();
        assert_eq!(remaining.resolution, None);
        assert_eq!(remaining.finish, None);
        assert_eq!(remaining.commits.len(), 1); // never implicitly dispatch the next item
    }
}

#[test]
fn diagnosed_in_doubt_fatal_and_attempt_failure_gate_admission_but_not_join() {
    for external in External::models() {
        for (cp, class) in [(0, ResolutionClass::InDoubt), (1, ResolutionClass::Fatal)] {
            let a = actor(10);
            let m = external.prepare(a.owner, cp, (cp + 1) as u64);
            let mut store = Store::default();
            let (mut d, signal) = driver(&external, a, bounds());
            accepted(
                &mut d,
                published(a, store.publish(publication(a.owner, cp, None, vec![m]))),
            );
            signal.outcomes([class]);
            let op = start(&mut d, &signal);
            assert!(signal.complete(a, op));
            // The participant's fatal latch gates admission before notice delivery.
            assert_eq!(
                refused(d.admit(published(
                    a,
                    store.publish(publication(a.owner, 9, Some(cp), vec![]))
                )))
                .1,
                Refusal::NotReady
            );
            let error = poll(&mut d).unwrap_ready().unwrap_err();
            assert!(matches!(&error, Failure::Resolution(actual, _) if *actual == class));
            assert_eq!(d.pending().count(), 1);
            assert!(matches!(d.finish(a), Submit::Accepted(_))); // cleanup independent of failure
            assert!(
                d.poll_closed(&mut Context::from_waker(std::task::Waker::noop()))
                    .unwrap_ready()
                    .is_ok()
            );
            assert_eq!(d.failure(), Some(&error));
            let (_, remaining) = d.into_parts();
            assert_eq!(remaining.commits.len(), 1);
            assert!(remaining.finish.is_some());
        }
        let a = actor(10);
        let (mut d, signal) = driver(&external, a, bounds());
        let report = d
            .poll_closed(&mut Context::from_waker(std::task::Waker::noop()))
            .unwrap_ready()
            .unwrap();
        signal.notice(Ok(Notice::Ready));
        assert!(matches!(poll(&mut d), Poll::Ready(Ok(Event::Ready)))); // cannot reopen Closed
        let diagnostic = Diagnostic::new(
            ComponentType(4),
            Operation::Commit,
            FailureCause::Internal,
            "Retryable is only diagnostic text",
        )
        .unwrap();
        let failure = AttemptFailure::PossibleEffects.with_diagnostic(diagnostic);
        signal.notice(Err(failure.clone()));
        assert_eq!(
            poll(&mut d).unwrap_ready().unwrap_err(),
            Failure::Participant(failure)
        );
        assert_eq!(
            d.poll_closed(&mut Context::from_waker(std::task::Waker::noop()))
                .unwrap_ready()
                .unwrap(),
            report
        );
    }
}

#[test]
fn unexpected_notices_cannot_complete_another_operation_or_material() {
    for external in External::models() {
        let a = actor(10);
        let m = external.prepare(a.owner, 0, 1);
        let mut store = Store::default();
        let p = publication(a.owner, 0, None, vec![m.clone()]);
        for variant in 0..4 {
            let (mut d, signal) = driver(&external, a, bounds());
            accepted(&mut d, published(a, store.publish(p.clone())));
            let op = start(&mut d, &signal);
            signal.notice(Ok(Notice::Ready));
            assert!(matches!(poll(&mut d), Poll::Ready(Ok(Event::Ready))));
            let mut bad_key = m.key();
            bad_key.digest = Fingerprint::of(b"wrong callback material");
            let bad = match variant {
                0 => Notice::Resolved {
                    operation: OperationId(op.0 + 1),
                    key: m.key(),
                    resolution: CommitResolution::Committed,
                },
                1 => Notice::Resolved {
                    operation: op,
                    key: bad_key,
                    resolution: CommitResolution::AlreadyCommitted,
                },
                2 => Notice::Controlled(op),
                _ => Notice::Written(op),
            };
            signal.notice(Ok(bad));
            assert_eq!(poll(&mut d).unwrap_ready().unwrap_err(), Failure::Protocol);
            assert_eq!(d.pending().count(), 1);
            assert_eq!(signal.resources(), 1);
            assert!(signal.complete(a, op));
            let (_, remaining) = d.into_parts();
            assert_eq!(remaining.resolution, Some(op));
            assert_eq!(remaining.commits[0].material, m);
        }
    }
}

#[test]
fn review_m1_busy_predecessor_cannot_be_overtaken_by_empty_publication() {
    for external in External::models() {
        let a = actor(10);
        let mut store = Store::default();
        let m0 = external.prepare(a.owner, 0, 1);
        let m1 = external.prepare(a.owner, 1, 2);
        let (mut d, signal) = driver(
            &external,
            a,
            Bounds {
                materials: 1,
                ..bounds()
            },
        );
        accepted(
            &mut d,
            published(a, store.publish(publication(a.owner, 0, None, vec![m0]))),
        );
        let waiting = published(a, store.publish(publication(a.owner, 1, Some(0), vec![m1])));
        let original = first_payload(&waiting);
        let Admission::Busy(waiting) = d.admit(waiting) else {
            panic!("expected pressure on cp1")
        };
        let later = d.admit(published(
            a,
            store.publish(publication(a.owner, 2, Some(1), vec![])),
        ));
        complete(&mut d, &signal, a);
        assert_eq!(first_payload(&waiting), original);
        let waiting_result = d.admit(waiting);
        assert!(
            matches!(waiting_result, Admission::Accepted),
            "Busy cp1 became impossible after cp2 {later:?}: {waiting_result:?}"
        );
        let later = match later {
            Admission::Busy(input) | Admission::Refused { input, .. } => input,
            Admission::Accepted => panic!("cp2 overtook its unadmitted predecessor"),
        };
        assert_eq!(
            complete(&mut d, &signal, a)
                .commit
                .material
                .identity()
                .checkpoint,
            CheckpointId(1)
        );
        accepted(&mut d, later);
        assert_eq!(
            signal
                .submitted()
                .iter()
                .map(|(_, k)| k.checkpoint.0)
                .collect::<Vec<_>>(),
            [0, 1]
        );
    }
}

#[test]
fn review_m1_later_nonempty_publication_cannot_dispatch_before_missing_predecessor() {
    for external in External::models() {
        let a = actor(10);
        let mut store = Store::default();
        let m0 = external.prepare(a.owner, 0, 1);
        let m4 = external.prepare(a.owner, 4, 2);
        let m9 = external.prepare(a.owner, 9, 3);
        let (mut d, signal) = driver(
            &external,
            a,
            Bounds {
                materials: 1,
                ..bounds()
            },
        );
        accepted(
            &mut d,
            published(a, store.publish(publication(a.owner, 0, None, vec![m0]))),
        );
        let Admission::Busy(waiting) = d.admit(published(
            a,
            store.publish(publication(a.owner, 4, Some(0), vec![m4])),
        )) else {
            panic!("expected pressure on cp4")
        };
        complete(&mut d, &signal, a); // capacity is now free, cp4 is still caller-owned
        let later = d.admit(published(
            a,
            store.publish(publication(a.owner, 9, Some(4), vec![m9])),
        ));
        let later = match later {
            Admission::Busy(input) | Admission::Refused { input, .. } => input,
            Admission::Accepted => {
                panic!("nonempty cp9 was accepted before its missing cp4 predecessor")
            }
        };
        assert!(poll(&mut d).is_pending());
        assert_eq!(signal.submitted().len(), 1);
        accepted(&mut d, waiting);
        assert_eq!(
            complete(&mut d, &signal, a)
                .commit
                .material
                .identity()
                .checkpoint,
            CheckpointId(4)
        );
        accepted(&mut d, later);
        assert_eq!(
            complete(&mut d, &signal, a)
                .commit
                .material
                .identity()
                .checkpoint,
            CheckpointId(9)
        );
        assert_eq!(
            signal
                .submitted()
                .iter()
                .map(|(_, k)| k.checkpoint.0)
                .collect::<Vec<_>>(),
            [0, 4, 9]
        );
    }
}

#[test]
fn review_m1_historical_predecessor_requires_recovered_baseline_on_new_driver() {
    for external in External::models() {
        let old = actor(10);
        let fresh = actor(11);
        let mut store = Store::default();
        let historical = external.prepare(old.owner, 0, 1);
        store.publish(publication(old.owner, 0, None, vec![historical]));
        let recovered = store.recover(fresh.owner);
        let later_material = external.prepare(fresh.owner, 7, 2);
        let later = published(
            fresh,
            store.publish(publication(fresh.owner, 7, Some(0), vec![later_material])),
        );
        let (mut d, signal) = driver(&external, fresh, bounds());
        let (later, _) = match d.admit(later) {
            Admission::Refused { input, reason } => (input, reason),
            result => {
                panic!("new driver skipped the historical predecessor without Recover: {result:?}")
            }
        };
        assert!(signal.submitted().is_empty());
        accepted(&mut d, recovery(fresh, recovered));
        accepted(&mut d, later);
        assert_eq!(
            complete(&mut d, &signal, fresh)
                .commit
                .material
                .identity()
                .checkpoint,
            CheckpointId(0)
        );
        assert_eq!(
            complete(&mut d, &signal, fresh)
                .commit
                .material
                .identity()
                .checkpoint,
            CheckpointId(7)
        );
    }
}

#[test]
fn review_m2_stale_empty_published_cannot_advance_current_owner_lineage() {
    for external in External::models() {
        let old = actor(10);
        let fresh = actor(11);
        let mut store = Store::default();
        let historical = publication(old.owner, 7, None, vec![]);
        let stale = published(fresh, store.publish(historical.clone()));
        let (mut d, signal) = driver(&external, fresh, bounds());
        let (returned, reason) = match d.admit(stale) {
            Admission::Refused { input, reason } => (input, reason),
            result => panic!(
                "empty stale-owner publication advanced the current actor's lineage: {result:?}"
            ),
        };
        assert_eq!(reason, Refusal::Invalid(Invalid::Identity));
        let Materials::Published {
            publication: returned,
            ..
        } = returned.materials
        else {
            unreachable!()
        };
        assert_eq!(returned, historical);
        accepted(
            &mut d,
            published(
                fresh,
                store.publish(publication(fresh.owner, 7, None, vec![])),
            ),
        );
        assert!(signal.submitted().is_empty());
        // An actual current Recover supplies a historical empty selected baseline.
        let (mut recovered_driver, _) = driver(&external, fresh, bounds());
        let mut historical_store = Store::default();
        historical_store.publish(historical);
        accepted(
            &mut recovered_driver,
            recovery(fresh, historical_store.recover(fresh.owner)),
        );
        accepted(
            &mut recovered_driver,
            published(
                fresh,
                historical_store.publish(publication(fresh.owner, 8, Some(7), vec![])),
            ),
        );
    }
}

#[test]
fn review_m2_current_authorization_accepts_historical_capture_owner() {
    struct ResolveReceipt {
        owner: Owner,
        publication: Publication,
    }
    impl CheckpointStore for ResolveReceipt {
        fn submit(&mut self, request: StoreRequest) -> Result<(), (StoreRequest, StoreFailure)> {
            assert!(
                matches!(request, StoreRequest::Resolve { owner, checkpoint } if owner == self.owner && checkpoint == self.publication.checkpoint())
            );
            Ok(())
        }
        fn poll_result(&mut self, _: &mut Context<'_>) -> Poll<Result<StoreReceipt, StoreFailure>> {
            Poll::Ready(Ok(StoreReceipt::Published {
                owner: self.owner,
                publication: self.publication.clone(),
            }))
        }
    }
    for external in External::models() {
        let old = actor(10);
        let fresh = actor(11);
        let material = external.prepare(old.owner, 0, 1);
        let publication = publication(old.owner, 0, None, vec![material]);
        let mut decisions = Decisions::new(ResolveReceipt {
            owner: fresh.owner,
            publication,
        });
        decisions
            .submit(StoreRequest::Resolve {
                owner: fresh.owner,
                checkpoint: CheckpointId(0),
            })
            .unwrap();
        let decision = decisions
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
            .unwrap_ready()
            .unwrap();
        let Decision::Published {
            publication,
            authorizations,
            ..
        } = &decision
        else {
            unreachable!()
        };
        assert_eq!(publication.owner(), old.owner);
        assert_eq!(authorizations[0].owner(), fresh.owner);
        let (mut d, signal) = driver(&external, fresh, bounds());
        accepted(&mut d, published(fresh, decision));
        let completed = complete(&mut d, &signal, fresh);
        assert_eq!(completed.actor, fresh);
        assert_eq!(
            completed.commit.material.identity().captured_by,
            old.owner.attempt
        );
    }
}

fn review_resolution_diagnostic_case(class: ResolutionClass) {
    for external in External::models() {
        for diagnosed in [true, false] {
            let cp = u128::from(!diagnosed);
            let a = actor(10);
            let m = external.prepare(a.owner, cp, (cp + 1) as u64);
            let expected = Diagnostic::new(
                ComponentType(4),
                Operation::Commit,
                FailureCause::Unavailable,
                "fixture resolution",
            )
            .unwrap();
            let mut store = Store::default();
            let (mut d, signal) = driver(
                &external,
                a,
                Bounds {
                    attempts: 1,
                    ..bounds()
                },
            );
            accepted(
                &mut d,
                published(a, store.publish(publication(a.owner, cp, None, vec![m]))),
            );
            signal.outcomes([class]);
            let op = start(&mut d, &signal);
            if !diagnosed {
                let plain = match class {
                    ResolutionClass::InDoubt => CommitResolution::InDoubt,
                    ResolutionClass::Fatal => CommitResolution::Fatal,
                    ResolutionClass::Retryable => CommitResolution::Retryable,
                    _ => unreachable!(),
                };
                signal.notice(Ok(Notice::Resolved {
                    operation: op,
                    key: d.pending().next().unwrap().material.key(),
                    resolution: plain,
                }));
            }
            assert!(signal.complete(a, op));
            let error = poll(&mut d).unwrap_ready().unwrap_err();
            let expected_context = diagnosed.then_some(&expected);
            assert_eq!(
                error.diagnostic(),
                expected_context,
                "connector resolution context was discarded for {class:?}"
            );
            assert_eq!(d.failure().unwrap().diagnostic(), expected_context);
            match error {
                Failure::Resolution(actual, _) => assert_eq!(actual, class),
                Failure::RetryExhausted(_) => assert_eq!(class, ResolutionClass::Retryable),
                other => panic!("wrong machine failure classification: {other:?}"),
            }
            assert_eq!(d.pending().count(), 1);
            assert!(poll(&mut d).is_pending());
            assert_eq!(
                refused(d.admit(published(
                    a,
                    store.publish(publication(a.owner, cp + 5, Some(cp), vec![]))
                )))
                .1,
                Refusal::NotReady
            );
            assert!(
                d.poll_closed(&mut Context::from_waker(std::task::Waker::noop()))
                    .unwrap_ready()
                    .is_ok()
            );
        }
    }
}

#[test]
fn review_minor_m1_in_doubt_diagnostic_is_preserved() {
    review_resolution_diagnostic_case(ResolutionClass::InDoubt);
}
#[test]
fn review_minor_m1_fatal_diagnostic_is_preserved() {
    review_resolution_diagnostic_case(ResolutionClass::Fatal);
}
#[test]
fn review_minor_m1_last_retryable_diagnostic_is_preserved_at_exhaustion() {
    review_resolution_diagnostic_case(ResolutionClass::Retryable);
}

trait Ready<T> {
    fn unwrap_ready(self) -> T;
}
impl<T> Ready<T> for Poll<T> {
    fn unwrap_ready(self) -> T {
        match self {
            Poll::Ready(v) => v,
            Poll::Pending => panic!("unexpected Pending"),
        }
    }
}
