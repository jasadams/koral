// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-core reader/util/ratelimit/{RateLimiter,
// RateLimiterStrategy,GatedRateLimiter,NoOpRateLimiter} at the module pin.

//! Source rate limiting, ported from the pinned Flink revision.
//!
//! The Guava-backed `perSecond` factory is not ported: Koral does not take the
//! Flink Guava dependency. Its readiness future is still the same
//! [`RateLimiter`] shape, so a connector/adapter can supply a clock-backed
//! implementation without changing the reader.

use super::SourceSplit;
use std::cell::RefCell;
use std::future::{Future, ready};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

/// The interface to rate limit record emission. Not thread safe, as upstream.
pub trait RateLimiter<S: SourceSplit> {
    /// Return a future completed once `number_of_events` would not exceed the
    /// rate limit. The next call must only happen after the previous future
    /// completed. Flink's no-argument `acquire()` default is this method with
    /// one event.
    fn acquire(&mut self, number_of_events: usize) -> Pin<Box<dyn Future<Output = ()>>>;

    /// Notify that the checkpoint completed. This supports limiters that gate
    /// records per checkpoint cycle.
    fn notify_checkpoint_complete(&mut self, _checkpoint_id: i64) {}

    /// Notify that a new split was added.
    fn notify_adding_split(&mut self, _split: S) {}
}

/// A factory for rate limiters, as in Flink's `RateLimiterStrategy`.
pub trait RateLimiterStrategy<S: SourceSplit> {
    fn create_rate_limiter(&self, parallelism: usize) -> Box<dyn RateLimiter<S>>;
}

struct GatedState {
    capacity_per_cycle: isize,
    capacity_left: isize,
    pending_events: isize,
    generation: u64,
    wakers: Vec<Waker>,
}

/// Flink's `GatedRateLimiter`: completes a bounded number of permits between
/// checkpoint-completion notifications.
pub struct GatedRateLimiter {
    state: Rc<RefCell<GatedState>>,
}

impl GatedRateLimiter {
    pub fn new(capacity_per_cycle: usize) -> Self {
        assert!(
            capacity_per_cycle > 0,
            "Capacity per cycle has to be a positive number."
        );
        let capacity = capacity_per_cycle as isize;
        Self {
            state: Rc::new(RefCell::new(GatedState {
                capacity_per_cycle: capacity,
                capacity_left: capacity,
                pending_events: 0,
                generation: 0,
                wakers: Vec::new(),
            })),
        }
    }
}

struct GatedPermit {
    state: Rc<RefCell<GatedState>>,
    generation: u64,
}

impl Future for GatedPermit {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.state.borrow_mut();
        if state.generation == self.generation {
            if !state
                .wakers
                .iter()
                .any(|registered| registered.will_wake(cx.waker()))
            {
                state.wakers.push(cx.waker().clone());
            }
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
}

impl<S: SourceSplit> RateLimiter<S> for GatedRateLimiter {
    fn acquire(&mut self, number_of_events: usize) -> Pin<Box<dyn Future<Output = ()>>> {
        assert!(
            number_of_events > 0,
            "Number of events has to be a positive number."
        );
        let mut state = self.state.borrow_mut();
        if state.capacity_left >= number_of_events as isize {
            state.capacity_left -= number_of_events as isize;
            Box::pin(ready(()))
        } else {
            state.pending_events += number_of_events as isize;
            Box::pin(GatedPermit {
                state: self.state.clone(),
                generation: state.generation,
            })
        }
    }

    fn notify_checkpoint_complete(&mut self, _checkpoint_id: i64) {
        let wakers = {
            let mut state = self.state.borrow_mut();
            state.capacity_left = state.capacity_per_cycle - state.pending_events;
            state.pending_events = 0;
            state.generation += 1;
            std::mem::take(&mut state.wakers)
        };
        for waker in wakers {
            waker.wake();
        }
    }
}

/// Flink's `NoOpRateLimiter`.
pub struct NoOpRateLimiter;

impl<S: SourceSplit> RateLimiter<S> for NoOpRateLimiter {
    fn acquire(&mut self, _number_of_events: usize) -> Pin<Box<dyn Future<Output = ()>>> {
        Box::pin(ready(()))
    }
}

/// Strategy for [`GatedRateLimiter`].
pub struct PerCheckpointRateLimiterStrategy {
    records_per_checkpoint: usize,
}

impl PerCheckpointRateLimiterStrategy {
    pub fn new(records_per_checkpoint: usize) -> Self {
        Self {
            records_per_checkpoint,
        }
    }
}

impl<S: SourceSplit> RateLimiterStrategy<S> for PerCheckpointRateLimiterStrategy {
    fn create_rate_limiter(&self, parallelism: usize) -> Box<dyn RateLimiter<S>> {
        assert!(parallelism > 0, "parallelism has to be a positive number.");
        let records_per_subtask = self.records_per_checkpoint / parallelism;
        assert!(
            records_per_subtask > 0,
            "recordsPerCheckpoint has to be greater or equal to parallelism. Either decrease the parallelism or increase the number of recordsPerCheckpoint."
        );
        Box::new(GatedRateLimiter::new(records_per_subtask))
    }
}

/// Strategy for [`NoOpRateLimiter`].
#[derive(Default)]
pub struct NoOpRateLimiterStrategy;

impl<S: SourceSplit> RateLimiterStrategy<S> for NoOpRateLimiterStrategy {
    fn create_rate_limiter(&self, _parallelism: usize) -> Box<dyn RateLimiter<S>> {
        Box::new(NoOpRateLimiter)
    }
}

/// Create a per-checkpoint rate limiter strategy.
pub fn per_checkpoint(records_per_checkpoint: usize) -> PerCheckpointRateLimiterStrategy {
    PerCheckpointRateLimiterStrategy::new(records_per_checkpoint)
}

/// Create a strategy that does not limit the record rate.
pub fn no_op() -> NoOpRateLimiterStrategy {
    NoOpRateLimiterStrategy
}
