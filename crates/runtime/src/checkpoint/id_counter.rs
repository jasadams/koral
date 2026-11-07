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
// Modified for Koral from flink-runtime checkpoint/
// {CheckpointIDCounter,StandaloneCheckpointIDCounter}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's checkpoint id counter and the standalone implementation.

use crate::concurrent::CompletableFuture;
use crate::jobgraph::JobStatus;
use koral_connector_api::SourceError;
use std::sync::atomic::{AtomicI64, Ordering};

/// Flink's initial checkpoint id.
pub const INITIAL_CHECKPOINT_ID: i64 = 1;

/// Flink `CheckpointIDCounter`.
pub trait CheckpointIdCounter: Send + Sync {
    /// Starts the counter service. The standalone counter has no work to do.
    fn start(&self) -> Result<(), SourceError>;

    /// Flink's `shutdown(JobStatus)`. The standalone counter completes immediately.
    fn shutdown(&self, job_status: JobStatus) -> CompletableFuture<()>;

    /// Atomically increments and returns the previous value.
    fn get_and_increment(&self) -> Result<i64, SourceError>;

    /// The current value.
    fn get(&self) -> i64;

    /// Sets the current value.
    fn set_count(&self, new_count: i64) -> Result<(), SourceError>;
}

/// Flink `StandaloneCheckpointIDCounter`: a simple atomic counter.
///
/// The port keeps `AtomicI64` rather than a mutex; the Java class uses
/// `AtomicLong`.
pub struct StandaloneCheckpointIdCounter {
    checkpoint_id_counter: AtomicI64,
}

impl StandaloneCheckpointIdCounter {
    pub fn new() -> Self {
        Self {
            checkpoint_id_counter: AtomicI64::new(INITIAL_CHECKPOINT_ID),
        }
    }

    /// The last handed-out checkpoint id (`current - 1`).
    pub fn get_last(&self) -> i64 {
        self.get() - 1
    }
}

impl Default for StandaloneCheckpointIdCounter {
    fn default() -> Self {
        Self::new()
    }
}

impl CheckpointIdCounter for StandaloneCheckpointIdCounter {
    fn start(&self) -> Result<(), SourceError> {
        Ok(())
    }

    fn shutdown(&self, _job_status: JobStatus) -> CompletableFuture<()> {
        CompletableFuture::completed(())
    }

    fn get_and_increment(&self) -> Result<i64, SourceError> {
        Ok(self.checkpoint_id_counter.fetch_add(1, Ordering::SeqCst))
    }

    fn get(&self) -> i64 {
        self.checkpoint_id_counter.load(Ordering::SeqCst)
    }

    fn set_count(&self, new_count: i64) -> Result<(), SourceError> {
        self.checkpoint_id_counter
            .store(new_count, Ordering::SeqCst);
        Ok(())
    }
}
