// SPDX-License-Identifier: Apache-2.0
// Koral-specific wake callback regression tests.

use super::*;
use std::future::Future;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Wake, Waker};

struct Reenter {
    queue: Handover<u32>,
    producer: Arc<ProducerState>,
    wakes: AtomicUsize,
    locked: AtomicBool,
}

impl Wake for Reenter {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        // Detect lock-held callbacks without hanging the test on a regression.
        let queue_free = self.queue.0.state.try_lock().is_ok();
        let producer_free = self.producer.lifecycle.try_lock().is_ok();
        if !queue_free || !producer_free {
            self.locked.store(true, Ordering::SeqCst);
            return;
        }
        // Actually reenter both queue and lifecycle operations, not just count.
        self.queue.availability();
        ProducerControl(Arc::downgrade(&self.producer)).release();
    }
}

#[tokio::test]
async fn consumer_callbacks_reenter_after_enqueue_and_explicit_notification() {
    for explicit in [false, true] {
        let q = Handover::new(1.try_into().unwrap(), 1.try_into().unwrap());
        let mut p = q.producer().unwrap();
        let callback = Arc::new(Reenter {
            queue: q.clone(),
            producer: p.state.clone(),
            wakes: AtomicUsize::new(0),
            locked: AtomicBool::new(false),
        });
        let availability = q.availability();
        let mut wait = Box::pin(availability.wait());
        let waker = Waker::from(callback.clone());
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        if explicit {
            q.notify_available();
        } else {
            p.put(1).await.unwrap();
        }
        assert!(callback.wakes.load(Ordering::SeqCst) > 0);
        assert!(!callback.locked.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn producer_callbacks_reenter_after_space_and_targeted_wakeup() {
    for targeted in [false, true] {
        let q = Handover::new(1.try_into().unwrap(), 1.try_into().unwrap());
        let mut p = q.producer().unwrap();
        p.put(1).await.unwrap();
        let control = p.control();
        let callback = Arc::new(Reenter {
            queue: q.clone(),
            producer: p.state.clone(),
            wakes: AtomicUsize::new(0),
            locked: AtomicBool::new(false),
        });
        let mut put = Box::pin(p.put(2));
        let waker = Waker::from(callback.clone());
        assert!(
            put.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        if targeted {
            control.wake_up();
        } else {
            assert_eq!(q.poll(), Some(1));
        }
        assert!(callback.wakes.load(Ordering::SeqCst) > 0);
        assert!(!callback.locked.load(Ordering::SeqCst));
        assert!(!control.release());
        drop(put);
        assert!(control.release());
    }
}
