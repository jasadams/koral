// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral: async port of FutureCompletingBlockingQueueTest.java
// plus cancellation, wake-driven contention and ownership regressions.

use koral_connector_base::handover::{Handover, PutError};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Wake, Waker};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::timeout;

const DEADLINE: Duration = Duration::from_secs(10);

fn queue<T>(capacity: usize) -> Handover<T> {
    Handover::new(capacity.try_into().unwrap())
}

#[derive(Default)]
struct Probe {
    wakes: AtomicUsize,
    notified: Notify,
}

impl Wake for Probe {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        self.notified.notify_one();
    }
}

fn park<F: Future>(future: Pin<&mut F>) -> Arc<Probe> {
    let probe = Arc::new(Probe::default());
    let waker = Waker::from(probe.clone());
    assert!(future.poll(&mut Context::from_waker(&waker)).is_pending());
    assert_eq!(probe.wakes.load(Ordering::SeqCst), 0, "idle self-wake");
    probe
}

async fn after_wake<F: Future>(probe: &Probe, future: F) -> F::Output {
    timeout(DEADLINE, async {
        probe.notified.notified().await;
        future.await
    })
    .await
    .expect("operation must complete from a real wake")
}

#[tokio::test]
async fn basics_fifo_capacity_and_empty_poll() {
    let q = queue(5);
    let mut p = q.producer();
    assert_eq!(q.len(), 0);
    assert!(q.is_empty());
    assert_eq!(q.remaining_capacity(), 5);
    for i in 0..5 {
        p.put(i).await.unwrap();
    }
    assert_eq!(q.len(), 5);
    assert_eq!(q.remaining_capacity(), 0);
    for i in 0..5 {
        assert_eq!(q.poll(), Some(i));
    }
    assert_eq!(q.poll(), None);
    assert_eq!(q.poll(), None);
    assert_eq!(q.remaining_capacity(), 5);
    assert_eq!(queue::<()>(8_000).remaining_capacity(), 8_000);
}

#[tokio::test]
async fn availability_snapshots_survive_drain_and_late_subscription() {
    let q = queue(2);
    let mut p = q.producer();
    let before = q.availability();
    assert!(!before.is_ready());
    let mut waiting = Box::pin(before.wait());
    let probe = park(waiting.as_mut());
    p.put(1234).await.unwrap();
    assert!(before.is_ready());
    assert!(q.availability().is_ready());
    assert_eq!(q.poll(), Some(1234));
    assert!(!q.availability().is_ready());
    after_wake(&probe, waiting).await;
    // No first poll until after insertion AND draining: old snapshot stays ready.
    timeout(DEADLINE, before.wait()).await.unwrap();
}

#[tokio::test]
async fn explicit_notification_resets_without_idle_spin() {
    let q = queue::<()>(1);
    let before = q.availability();
    let mut waiting = Box::pin(before.wait());
    let probe = park(waiting.as_mut());
    q.notify_available();
    after_wake(&probe, waiting).await;
    assert!(before.is_ready());
    assert!(q.availability().is_ready());
    assert_eq!(q.poll(), None);
    let after = q.availability();
    assert!(!after.is_ready());
    let mut waiting = Box::pin(after.wait());
    let probe = park(waiting.as_mut());
    // Re-polling an idle future does not manufacture another notification.
    let waker = Waker::from(probe.clone());
    for _ in 0..100 {
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }
    assert_eq!(probe.wakes.load(Ordering::SeqCst), 0);
    q.notify_available();
    after_wake(&probe, waiting).await;
}

#[tokio::test]
async fn all_consumers_are_notified_but_availability_is_not_a_reservation() {
    let q = queue(1);
    let mut producer = q.producer();
    let a = q.availability();
    let b = q.availability();
    let mut first = Box::pin(a.wait());
    let mut second = Box::pin(b.wait());
    let one = park(first.as_mut());
    let two = park(second.as_mut());
    producer.put(7).await.unwrap();
    after_wake(&one, first).await;
    assert_eq!(q.poll(), Some(7));
    after_wake(&two, second).await;
    assert_eq!(q.poll(), None);
    assert!(!q.availability().is_ready());
}

#[tokio::test]
async fn targeted_wakeup_is_sticky_until_a_full_put_and_coalesces() {
    let q = queue(1);
    let mut a = q.producer();
    let mut b = q.producer();
    let control = a.control();
    assert!(control.wake_up());
    assert!(control.wake_up());
    a.put(10).await.unwrap(); // Free capacity wins; sticky flag remains.
    let mut other = Box::pin(b.put(20));
    let other_probe = park(other.as_mut());
    assert_eq!(a.put(11).await, Err(PutError::Interrupted(11)));
    assert_eq!(other_probe.wakes.load(Ordering::SeqCst), 0);
    let mut pending = Box::pin(a.put(12));
    let probe = park(pending.as_mut()); // The two earlier requests coalesced.
    control.wake_up();
    assert_eq!(
        after_wake(&probe, pending).await,
        Err(PutError::Interrupted(12))
    );
    assert_eq!(other_probe.wakes.load(Ordering::SeqCst), 0);
    assert_eq!(q.poll(), Some(10));
    after_wake(&other_probe, other).await.unwrap();
    assert_eq!(q.poll(), Some(20));
}

#[tokio::test]
async fn flink_37663_woken_putter_does_not_strand_another_putter() {
    let q = queue(1);
    let mut fill = q.producer();
    let mut a = q.producer();
    let mut b = q.producer();
    fill.put(0).await.unwrap();
    let control = a.control();
    let mut first = Box::pin(a.put(1));
    let one = park(first.as_mut());
    let mut second = Box::pin(b.put(2));
    let two = park(second.as_mut());
    control.wake_up();
    assert_eq!(after_wake(&one, first).await, Err(PutError::Interrupted(1)));
    assert_eq!(q.poll(), Some(0));
    after_wake(&two, second).await.unwrap();
    assert_eq!(q.poll(), Some(2));
}

#[tokio::test]
async fn cancelled_parked_or_signalled_putter_does_not_strand_another() {
    for cancel_after_signal in [false, true] {
        let q = queue(1);
        let mut fill = q.producer();
        let mut a = q.producer();
        let mut b = q.producer();
        fill.put(0).await.unwrap();
        let mut first = Box::pin(a.put(1));
        let one = park(first.as_mut());
        let mut second = Box::pin(b.put(2));
        let two = park(second.as_mut());
        if cancel_after_signal {
            assert_eq!(q.poll(), Some(0));
            assert!(one.wakes.load(Ordering::SeqCst) > 0);
        }
        drop(first);
        assert!(a.control().release());
        if !cancel_after_signal {
            assert_eq!(q.poll(), Some(0));
        }
        after_wake(&two, second).await.unwrap();
        assert_eq!(q.poll(), Some(2));
    }
}

#[tokio::test]
async fn release_refused_while_parked_and_after_signal_before_resume() {
    for signal_before_release in [false, true] {
        let q = queue(1);
        let mut fill = q.producer();
        let mut p = q.producer();
        let control = p.control();
        fill.put(0).await.unwrap();
        let mut pending = Box::pin(p.put(1));
        let probe = park(pending.as_mut());
        if signal_before_release {
            assert_eq!(q.poll(), Some(0));
            assert!(probe.wakes.load(Ordering::SeqCst) > 0);
        }
        control.wake_up();
        assert!(!control.release());
        assert!(control.wake_up());
        if signal_before_release {
            // Precisely upstream's signalled-before-reacquire window, without a
            // scheduler race: do not poll the woken future until after refill.
            fill.put(2).await.unwrap();
        }
        assert_eq!(
            after_wake(&probe, pending).await,
            Err(PutError::Interrupted(1))
        );
        assert!(control.release());
        assert!(!control.wake_up());
        assert_eq!(p.put(3).await, Err(PutError::Released(3)));
    }
}

#[tokio::test]
async fn release_is_targeted_idempotent_and_stale_handles_cannot_recreate_state() {
    let q = queue(1);
    let a = q.producer();
    let b = q.producer();
    let first = a.control();
    let second = b.control();
    first.wake_up();
    second.wake_up();
    assert!(first.release());
    assert!(first.release());
    assert!(!first.wake_up());
    assert!(second.wake_up());
    let mut replacement = q.producer();
    replacement.put(1).await.unwrap();
    assert!(!first.wake_up());
    let mut pending = Box::pin(replacement.put(2));
    let probe = park(pending.as_mut());
    assert_eq!(q.poll(), Some(1));
    after_wake(&probe, pending).await.unwrap();
    drop(a);
    assert!(second.wake_up());
    drop(b);
    assert!(second.release());
    assert!(!second.wake_up());
    assert!(replacement.control().wake_up());
}

#[tokio::test]
async fn producer_churn_drops_state_and_does_not_retain_history() {
    let q = queue(1);
    for value in 0..10_000 {
        let mut p = q.producer();
        let control = p.control();
        p.put(value).await.unwrap();
        control.wake_up();
        assert_eq!(
            p.put(value + 1).await,
            Err(PutError::Interrupted(value + 1))
        );
        assert_eq!(q.poll(), Some(value));
        assert!(control.wake_up());
        drop(p);
        assert!(!control.wake_up());
    }
}

#[derive(Debug)]
struct Item(Arc<AtomicUsize>);

impl Drop for Item {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn cancellation_returns_registration_and_drops_only_unqueued_owned_item() {
    let q = queue(1);
    let drops = Arc::new(AtomicUsize::new(0));
    let mut p = q.producer();
    p.put(Item(drops.clone())).await.unwrap();
    let control = p.control();
    let mut pending = Box::pin(p.put(Item(drops.clone())));
    park(pending.as_mut());
    assert!(!control.release());
    drop(pending);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(control.release());
    assert!(!control.wake_up());
    assert_eq!(q.len(), 1);
    drop(q.poll());
    assert_eq!(drops.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_producers_and_consumers_deliver_every_value_once() {
    let q = queue(5);
    let mut tasks = JoinSet::new(); // Drop aborts every remaining task on failure.
    for producer in 0..5 {
        let mut p = q.producer();
        tasks.spawn(async move {
            for value in 0..10_000 {
                p.put(producer * 10_000 + value).await.unwrap();
            }
            Vec::new()
        });
    }
    for _ in 0..5 {
        let q = q.clone();
        tasks.spawn(async move {
            let mut values = Vec::new();
            while values.len() < 10_000 {
                if let Some(value) = q.poll() {
                    values.push(value);
                } else {
                    q.availability().wait().await;
                }
            }
            values
        });
    }
    let mut values = timeout(DEADLINE, async {
        let mut all = Vec::new();
        while let Some(task) = tasks.join_next().await {
            all.extend(task.unwrap());
        }
        all
    })
    .await
    .expect("concurrent handover must finish without busy polling");
    values.sort_unstable();
    assert_eq!(values, (0..50_000).collect::<Vec<_>>());
    assert!(q.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_empty_poll_subscription_race_never_loses_a_wake() {
    let q = queue(1);
    let mut p = q.producer();
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        for value in 0..10_000 {
            p.put(value).await.unwrap();
        }
    });
    timeout(DEADLINE, async {
        for expected in 0..10_000 {
            loop {
                if let Some(actual) = q.poll() {
                    assert_eq!(actual, expected);
                    break;
                }
                q.availability().wait().await;
            }
        }
        tasks.join_next().await.unwrap().unwrap();
    })
    .await
    .expect("poll/subscribe race lost a wake");
}

#[tokio::test]
async fn producer_registration_has_no_fixed_ceiling_but_data_remains_bounded() {
    let q = queue(1);
    let mut producers: Vec<_> = (0..1_000).map(|_| q.producer()).collect();
    producers[0].put(1).await.unwrap();
    assert_eq!(q.remaining_capacity(), 0);
    let control = producers[999].control();
    let mut pending = Box::pin(producers[999].put(2));
    let probe = park(pending.as_mut());
    assert!(control.wake_up());
    assert_eq!(
        after_wake(&probe, pending).await,
        Err(PutError::Interrupted(2))
    );
    assert_eq!(q.poll(), Some(1));
    drop(producers);
    assert!(!control.wake_up());
}
