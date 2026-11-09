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
// Modified for Koral from flink-runtime io/AvailabilityProvider.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `AvailabilityProvider`: something that may not be ready to produce or take more, and
//! a future that completes when it is.
//!
//! A task that finds its input or its output unavailable suspends its mailbox default action and
//! resumes it when the future completes (`StreamTask.processInput`), which is how Flink applies
//! backpressure: nothing is buffered past what the unavailable side bounds.
//!
//! How the Java maps: Java's `CompletableFuture<?>` that a callback is attached to is a Rust
//! [`Future`] that is polled with a waker; the waker is what resumes the default action. A
//! `CompletableFuture` is a plain value any thread can complete, where a Rust future is completed
//! by whatever it waits on and polled by the task thread, so the runtime's hand-rolled
//! [`CompletableFuture`](crate::concurrent::CompletableFuture) is not used for availability.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

/// Flink's `AvailabilityProvider`.
pub trait AvailabilityProvider {
    /// Flink `isAvailable`: ready now.
    fn is_available(&mut self) -> bool;

    /// Flink `getAvailableFuture`: completes when the provider is ready.
    fn get_available_future(&mut self) -> AvailabilityFuture;
}

/// A shared availability future. Clones observe the same state, and a stop can
/// force every outstanding clone to resolve, matching Flink's
/// `AvailabilityProvider.AVAILABLE`.
#[derive(Clone)]
pub struct AvailabilityFuture {
    state: Arc<Mutex<AvailabilityState>>,
}

struct AvailabilityState {
    complete: bool,
    /// The waker of the last poll that was pending: `force_complete` wakes it.
    waker: Option<std::task::Waker>,
    reader: Option<Pin<Box<dyn Future<Output = ()> + Send + 'static>>>,
}

impl AvailabilityFuture {
    /// An availability that completes when `reader` does.
    pub fn new(reader: Pin<Box<dyn Future<Output = ()> + Send + 'static>>) -> Self {
        Self {
            state: Arc::new(Mutex::new(AvailabilityState {
                complete: false,
                waker: None,
                reader: Some(reader),
            })),
        }
    }

    /// An availability that is complete: Flink's `AvailabilityProvider.AVAILABLE`.
    pub fn complete_now() -> Self {
        Self {
            state: Arc::new(Mutex::new(AvailabilityState {
                complete: true,
                waker: None,
                reader: None,
            })),
        }
    }

    /// Completes every clone at once.
    pub fn force_complete(&self) {
        let mut state = self.state.lock().expect("availability state lock");
        state.complete = true;
        state.reader = None;
        if let Some(waker) = state.waker.take() {
            waker.wake();
        }
    }
}

impl PartialEq for AvailabilityFuture {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }
}

impl Eq for AvailabilityFuture {}

impl Future for AvailabilityFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let reader = {
            let mut state = self.state.lock().expect("availability state lock");
            if state.complete {
                return Poll::Ready(());
            }
            state.reader.take()
        };
        let Some(mut reader) = reader else {
            return Poll::Pending;
        };
        let reader_ready = reader.as_mut().poll(context).is_ready();

        let mut state = self.state.lock().expect("availability state lock");
        if state.complete {
            return Poll::Ready(());
        }
        if reader_ready {
            state.complete = true;
            state.reader = None;
            Poll::Ready(())
        } else {
            state.reader = Some(reader);
            state.waker = Some(context.waker().clone());
            Poll::Pending
        }
    }
}
