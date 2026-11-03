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
// Modified for Koral from FutureCompletingBlockingQueue.java; see README.md.

//! Bounded FIFO handover with sticky availability and targeted producer wakeup.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

/// A snapshot of availability. Once completed, it stays completed even after
/// the queue drains. Obtain a new snapshot after each empty poll.
#[derive(Clone, Default)]
pub struct Availability(Arc<Available>);

#[derive(Default)]
struct Available {
    ready: AtomicBool,
    changed: Notify,
}

impl Availability {
    /// Whether data or an explicit notification has completed this snapshot.
    pub fn is_ready(&self) -> bool {
        self.0.ready.load(Ordering::Acquire)
    }

    /// Wait without polling loops or losing notification before first poll.
    pub async fn wait(&self) {
        let changed = self.0.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if !self.is_ready() {
            changed.await;
        }
    }
}

struct QueueState<T> {
    items: VecDeque<T>,
    availability: Availability,
}

struct Inner<T> {
    state: Mutex<QueueState<T>>,
    capacity: usize,
    producer_limit: usize,
    producers: Arc<Semaphore>,
    space: Notify,
}

/// A bounded queue shared by producers and reader-side consumers.
/// Bounds count elements and live producers, not bytes or graph row credit.
pub struct Handover<T>(Arc<Inner<T>>);

impl<T> Clone for Handover<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Handover<T> {
    /// Construct with explicit nonzero item and producer bounds.
    ///
    /// Panics if `max_producers` exceeds [`Semaphore::MAX_PERMITS`].
    pub fn new(capacity: NonZeroUsize, max_producers: NonZeroUsize) -> Self {
        Self(Arc::new(Inner {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                availability: Availability::default(),
            }),
            capacity: capacity.get(),
            producer_limit: max_producers.get(),
            producers: Arc::new(Semaphore::new(max_producers.get())),
            space: Notify::new(),
        }))
    }

    /// Register one non-cloneable producer, or refuse at the producer bound.
    pub fn producer(&self) -> Option<Producer<T>> {
        let permit = self.0.producers.clone().try_acquire_owned().ok()?;
        Some(Producer {
            queue: self.clone(),
            state: Arc::new(ProducerState {
                lifecycle: Mutex::new(Lifecycle {
                    permit: Some(permit),
                    active: false,
                    interrupted: false,
                }),
                changed: Notify::new(),
            }),
        })
    }

    /// Number of registered, unreleased producer states.
    pub fn producer_count(&self) -> usize {
        self.0.producer_limit - self.0.producers.available_permits()
    }

    pub fn len(&self) -> usize {
        self.0.state.lock().unwrap().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn remaining_capacity(&self) -> usize {
        self.0.capacity - self.len()
    }

    /// Snapshot completed by the next data insertion or explicit notification.
    pub fn availability(&self) -> Availability {
        self.0.state.lock().unwrap().availability.clone()
    }

    /// Complete current availability even when no item is queued. Coalesces until
    /// a poll leaves the queue empty; an empty poll resets this notification.
    pub fn notify_available(&self) {
        let available = {
            let state = self.0.state.lock().unwrap();
            state.availability.0.ready.store(true, Ordering::Release);
            state.availability.clone()
        };
        available.0.changed.notify_waiters();
    }

    /// Remove the oldest item. Empty/last-item polls reset availability.
    pub fn poll(&self) -> Option<T> {
        let item = {
            let mut state = self.0.state.lock().unwrap();
            let item = state.items.pop_front();
            if state.items.is_empty() && state.availability.is_ready() {
                state.availability = Availability::default();
            }
            item
        };
        if item.is_some() {
            // Broadcast avoids a canceled/signalled putter consuming the only
            // space wake. Live producers (and therefore waiters) are bounded.
            self.0.space.notify_waiters();
        }
        item
    }
}

struct Lifecycle {
    permit: Option<OwnedSemaphorePermit>,
    active: bool,
    interrupted: bool,
}

struct ProducerState {
    lifecycle: Mutex<Lifecycle>,
    changed: Notify,
}

/// Weak, cloneable control handle. Old handles cannot recreate released state or
/// affect a replacement producer. Release is refused throughout an active put.
#[derive(Clone)]
pub struct ProducerControl(Weak<ProducerState>);

impl ProducerControl {
    /// Interrupt the next full-queue put (or the current parked put). Multiple
    /// requests coalesce. Successful nonblocking puts leave the request sticky.
    /// Returns false after release.
    pub fn wake_up(&self) -> bool {
        let Some(state) = self.0.upgrade() else {
            return false;
        };
        {
            let mut lifecycle = state.lifecycle.lock().unwrap();
            if lifecycle.permit.is_none() {
                return false;
            }
            lifecycle.interrupted = true;
        }
        state.changed.notify_waiters();
        true
    }

    /// Permanently release an inactive producer. Idempotent. False means a put
    /// is still active, including the signalled-but-not-yet-resumed interval.
    pub fn release(&self) -> bool {
        let Some(state) = self.0.upgrade() else {
            return true;
        };
        let permit = {
            let mut lifecycle = state.lifecycle.lock().unwrap();
            if lifecycle.active {
                return false;
            }
            lifecycle.permit.take()
        };
        drop(permit);
        true
    }
}

/// One producer owns at most one pending item. Dropping it releases registration.
pub struct Producer<T> {
    queue: Handover<T>,
    state: Arc<ProducerState>,
}

/// An unsuccessful put returns the original owned item without enqueueing it.
#[derive(Debug, PartialEq, Eq)]
pub enum PutError<T> {
    Interrupted(T),
    Released(T),
}

struct ActivePut<'a>(&'a ProducerState);

impl Drop for ActivePut<'_> {
    fn drop(&mut self) {
        self.0.lifecycle.lock().unwrap().active = false;
    }
}

impl<T> Producer<T> {
    pub fn control(&self) -> ProducerControl {
        ProducerControl(Arc::downgrade(&self.state))
    }

    /// Wait for capacity and transfer the item exactly once. Dropping the future
    /// cancels the put and drops its item; use targeted wakeup to recover the item.
    /// No task, thread, timer or runtime is created here.
    pub async fn put(&mut self, item: T) -> Result<(), PutError<T>> {
        {
            let mut lifecycle = self.state.lifecycle.lock().unwrap();
            if lifecycle.permit.is_none() {
                return Err(PutError::Released(item));
            }
            lifecycle.active = true;
        }
        let _active = ActivePut(&self.state);
        loop {
            let space = self.queue.0.space.notified();
            let interrupted = self.state.changed.notified();
            tokio::pin!(space, interrupted);
            // Register before observing either condition; notifications between
            // condition inspection and await must not disappear.
            space.as_mut().enable();
            interrupted.as_mut().enable();
            {
                let mut lifecycle = self.state.lifecycle.lock().unwrap();
                let mut queue = self.queue.0.state.lock().unwrap();
                if queue.items.len() < self.queue.0.capacity {
                    queue.items.push_back(item);
                    queue.availability.0.ready.store(true, Ordering::Release);
                    let available = queue.availability.clone();
                    drop(queue);
                    drop(lifecycle);
                    available.0.changed.notify_waiters();
                    return Ok(());
                } else if lifecycle.interrupted {
                    lifecycle.interrupted = false;
                    return Err(PutError::Interrupted(item));
                }
            }
            tokio::select! {
                _ = &mut space => {},
                _ = &mut interrupted => {},
            }
        }
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        self.control().release();
    }
}

#[cfg(test)]
#[path = "handover_tests.rs"]
mod tests;
