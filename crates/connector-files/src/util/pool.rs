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
// Modified for Koral from flink-connector-files util/Pool.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};

/// Flink `Pool.Recycler`.
pub type Recycler<T> = Arc<dyn Fn(T) + Send + Sync>;

struct State<T> {
    entries: VecDeque<T>,
    pool_size: usize,
}

struct Shared<T> {
    state: Mutex<State<T>>,
    available: Condvar,
    capacity: usize,
}

/// Flink `Pool`: a fixed-capacity pool of reusable objects with a blocking take.
pub struct Pool<T> {
    shared: Arc<Shared<T>>,
}

impl<T: Send + 'static> Pool<T> {
    /// A pool that can hold `pool_capacity` objects.
    ///
    /// # Panics
    ///
    /// Panics for a capacity of zero, like Java's `ArrayBlockingQueue`
    /// (`IllegalArgumentException`).
    pub fn new(pool_capacity: usize) -> Self {
        assert!(pool_capacity > 0, "pool capacity must be positive");
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    entries: VecDeque::with_capacity(pool_capacity),
                    pool_size: 0,
                }),
                available: Condvar::new(),
                capacity: pool_capacity,
            }),
        }
    }

    /// `recycler`: returns an object to this pool.
    pub fn recycler(&self) -> Recycler<T> {
        let shared = Arc::clone(&self.shared);
        Arc::new(move |object| Self::add_back_to(&shared, object))
    }

    /// `add`: puts a new object into the pool.
    ///
    /// # Panics
    ///
    /// Panics when the pool already holds its capacity of objects, like Java's
    /// `IllegalStateException`.
    pub fn add(&self, object: T) {
        {
            let mut state = self.lock();
            assert!(
                state.pool_size < self.shared.capacity,
                "No space left in pool"
            );
            state.pool_size += 1;
        }
        self.add_back(object);
    }

    /// `pollEntry`: waits for an object. Unlike Java it cannot be interrupted.
    pub fn poll_entry(&self) -> T {
        let mut state = self.lock();
        loop {
            if let Some(entry) = state.entries.pop_front() {
                return entry;
            }
            state = self
                .shared
                .available
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// `tryPollEntry`.
    pub fn try_poll_entry(&self) -> Option<T> {
        self.lock().entries.pop_front()
    }

    fn add_back(&self, object: T) {
        Self::add_back_to(&self.shared, object);
    }

    /// Java's `ArrayBlockingQueue.add` throws `IllegalStateException("Queue full")` when
    /// more objects come back than the pool holds.
    fn add_back_to(shared: &Shared<T>, object: T) {
        {
            let mut state = shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            assert!(state.entries.len() < shared.capacity, "Queue full");
            state.entries.push_back(object);
        }
        shared.available.notify_one();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State<T>> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
