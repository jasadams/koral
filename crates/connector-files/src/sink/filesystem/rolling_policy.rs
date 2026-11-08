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
// Modified for Koral from flink-file-sink-common streaming/api/functions/sink/filesystem/RollingPolicy.java and rollingpolicies/{CheckpointRollingPolicy,OnCheckpointRollingPolicy,DefaultRollingPolicy}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `RollingPolicy` and the rolling policies of `flink-file-sink-common`.

use super::PartFileInfo;
use koral_connector_api::config::MemorySize;
use std::io;
use std::marker::PhantomData;
use std::time::Duration;

/// Flink `RollingPolicy<IN, BucketID>`: when a bucket rolls its open part file.
///
/// Flink's interface extends `Serializable`; a Rust policy is `Send + Sync` instead.
pub trait RollingPolicy<IN, BucketId>: Send + Sync {
    /// `shouldRollOnCheckpoint`.
    fn should_roll_on_checkpoint(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
    ) -> io::Result<bool>;

    /// `shouldRollOnEvent`.
    fn should_roll_on_event(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        element: &IN,
    ) -> io::Result<bool>;

    /// `shouldRollOnProcessingTime`.
    fn should_roll_on_processing_time(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        current_time: i64,
    ) -> io::Result<bool>;
}

/// The part of Flink's abstract `CheckpointRollingPolicy` a subclass supplies: its policy
/// rolls on every checkpoint, so only the other two decisions are left. Wrap it in
/// [`RollOnEveryCheckpoint`] to get a [`RollingPolicy`].
pub trait CheckpointRollingPolicy<IN, BucketId>: Send + Sync {
    /// `shouldRollOnEvent`.
    fn should_roll_on_event(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        element: &IN,
    ) -> io::Result<bool>;

    /// `shouldRollOnProcessingTime`.
    fn should_roll_on_processing_time(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        current_time: i64,
    ) -> io::Result<bool>;
}

/// The [`RollingPolicy`] of a [`CheckpointRollingPolicy`]: `should_roll_on_checkpoint` is
/// always true. Rust has no abstract classes to extend.
#[derive(Clone, Debug)]
pub struct RollOnEveryCheckpoint<P>(pub P);

impl<IN, BucketId, P: CheckpointRollingPolicy<IN, BucketId>> RollingPolicy<IN, BucketId>
    for RollOnEveryCheckpoint<P>
{
    fn should_roll_on_checkpoint(
        &self,
        _part_file_state: &dyn PartFileInfo<BucketId>,
    ) -> io::Result<bool> {
        Ok(true)
    }

    fn should_roll_on_event(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        element: &IN,
    ) -> io::Result<bool> {
        self.0.should_roll_on_event(part_file_state, element)
    }

    fn should_roll_on_processing_time(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        current_time: i64,
    ) -> io::Result<bool> {
        self.0
            .should_roll_on_processing_time(part_file_state, current_time)
    }
}

/// Flink `OnCheckpointRollingPolicy`: rolls only on every checkpoint.
pub struct OnCheckpointRollingPolicy<IN, BucketId> {
    marker: PhantomData<fn(&IN, &BucketId)>,
}

impl<IN, BucketId> OnCheckpointRollingPolicy<IN, BucketId> {
    /// `build`.
    pub fn build() -> Self {
        Self {
            marker: PhantomData,
        }
    }
}

impl<IN, BucketId> RollingPolicy<IN, BucketId> for OnCheckpointRollingPolicy<IN, BucketId> {
    fn should_roll_on_checkpoint(
        &self,
        _part_file_state: &dyn PartFileInfo<BucketId>,
    ) -> io::Result<bool> {
        Ok(true)
    }

    fn should_roll_on_event(
        &self,
        _part_file_state: &dyn PartFileInfo<BucketId>,
        _element: &IN,
    ) -> io::Result<bool> {
        Ok(false)
    }

    fn should_roll_on_processing_time(
        &self,
        _part_file_state: &dyn PartFileInfo<BucketId>,
        _current_time: i64,
    ) -> io::Result<bool> {
        Ok(false)
    }
}

/// `OnCheckpointRollingPolicy extends CheckpointRollingPolicy`: it is also a policy that a bulk
/// format sink accepts.
impl<IN, BucketId> CheckpointRollingPolicy<IN, BucketId>
    for OnCheckpointRollingPolicy<IN, BucketId>
{
    fn should_roll_on_event(
        &self,
        _part_file_state: &dyn PartFileInfo<BucketId>,
        _element: &IN,
    ) -> io::Result<bool> {
        Ok(false)
    }

    fn should_roll_on_processing_time(
        &self,
        _part_file_state: &dyn PartFileInfo<BucketId>,
        _current_time: i64,
    ) -> io::Result<bool> {
        Ok(false)
    }
}

const DEFAULT_INACTIVITY_INTERVAL: i64 = 60 * 1000;
const DEFAULT_ROLLOVER_INTERVAL: i64 = 60 * 1000;
const DEFAULT_MAX_PART_SIZE: i64 = 1024 * 1024 * 128;

/// Flink `DefaultRollingPolicy`: rolls when the part file is larger than the part size, was
/// open longer than the rollover interval or was not written to for the inactivity interval.
pub struct DefaultRollingPolicy<IN, BucketId> {
    part_size: i64,
    rollover_interval: i64,
    inactivity_interval: i64,
    marker: PhantomData<fn(&IN, &BucketId)>,
}

impl<IN, BucketId> DefaultRollingPolicy<IN, BucketId> {
    /// The private constructor: every value must be positive, as `checkArgument` requires
    /// (a panic here, `IllegalArgumentException` in Java).
    fn new(part_size: i64, rollover_interval: i64, inactivity_interval: i64) -> Self {
        assert!(part_size > 0, "the part size must be positive");
        assert!(
            rollover_interval > 0,
            "the rollover interval must be positive"
        );
        assert!(
            inactivity_interval > 0,
            "the inactivity interval must be positive"
        );
        Self {
            part_size,
            rollover_interval,
            inactivity_interval,
            marker: PhantomData,
        }
    }

    /// `getMaxPartSize`: the part size in bytes above which a file rolls.
    pub fn get_max_part_size(&self) -> i64 {
        self.part_size
    }

    /// `getRolloverInterval`, in milliseconds.
    pub fn get_rollover_interval(&self) -> i64 {
        self.rollover_interval
    }

    /// `getInactivityInterval`, in milliseconds.
    pub fn get_inactivity_interval(&self) -> i64 {
        self.inactivity_interval
    }

    /// `builder`.
    pub fn builder() -> DefaultRollingPolicyBuilder {
        DefaultRollingPolicyBuilder {
            part_size: DEFAULT_MAX_PART_SIZE,
            rollover_interval: DEFAULT_ROLLOVER_INTERVAL,
            inactivity_interval: DEFAULT_INACTIVITY_INTERVAL,
        }
    }
}

impl<IN, BucketId> RollingPolicy<IN, BucketId> for DefaultRollingPolicy<IN, BucketId> {
    fn should_roll_on_checkpoint(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
    ) -> io::Result<bool> {
        Ok(part_file_state.get_size()? > self.part_size)
    }

    fn should_roll_on_event(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        _element: &IN,
    ) -> io::Result<bool> {
        Ok(part_file_state.get_size()? > self.part_size)
    }

    fn should_roll_on_processing_time(
        &self,
        part_file_state: &dyn PartFileInfo<BucketId>,
        current_time: i64,
    ) -> io::Result<bool> {
        Ok(
            current_time.wrapping_sub(part_file_state.get_creation_time())
                >= self.rollover_interval
                || current_time.wrapping_sub(part_file_state.get_last_update_time())
                    >= self.inactivity_interval,
        )
    }
}

/// Flink `DefaultRollingPolicy.PolicyBuilder`.
#[derive(Clone, Copy, Debug)]
pub struct DefaultRollingPolicyBuilder {
    part_size: i64,
    rollover_interval: i64,
    inactivity_interval: i64,
}

/// `Duration.toMillis`: a duration beyond the range of a `long` of milliseconds overflows
/// (`ArithmeticException` in Java).
fn to_millis(interval: Duration) -> i64 {
    i64::try_from(interval.as_millis()).expect("the duration in milliseconds overflows a long")
}

impl DefaultRollingPolicyBuilder {
    /// `withMaxPartSize(MemorySize)`.
    pub fn with_max_part_size(self, size: MemorySize) -> Self {
        Self {
            part_size: size.get_bytes(),
            ..self
        }
    }

    /// The deprecated `withMaxPartSize(long)`; the size must be positive (`checkState`).
    pub fn with_max_part_size_bytes(self, size: i64) -> Self {
        assert!(size > 0, "the part size must be positive");
        Self {
            part_size: size,
            ..self
        }
    }

    /// `withInactivityInterval(Duration)`.
    pub fn with_inactivity_interval(self, interval: Duration) -> Self {
        Self {
            inactivity_interval: to_millis(interval),
            ..self
        }
    }

    /// The deprecated `withInactivityInterval(long)`, in milliseconds; it must be positive.
    pub fn with_inactivity_interval_millis(self, interval: i64) -> Self {
        assert!(interval > 0, "the inactivity interval must be positive");
        Self {
            inactivity_interval: interval,
            ..self
        }
    }

    /// `withRolloverInterval(Duration)`.
    pub fn with_rollover_interval(self, interval: Duration) -> Self {
        Self {
            rollover_interval: to_millis(interval),
            ..self
        }
    }

    /// The deprecated `withRolloverInterval(long)`, in milliseconds; it must be positive.
    pub fn with_rollover_interval_millis(self, interval: i64) -> Self {
        assert!(interval > 0, "the rollover interval must be positive");
        Self {
            rollover_interval: interval,
            ..self
        }
    }

    /// `build`: panics for a part size or interval that is not positive.
    pub fn build<IN, BucketId>(self) -> DefaultRollingPolicy<IN, BucketId> {
        DefaultRollingPolicy::new(
            self.part_size,
            self.rollover_interval,
            self.inactivity_interval,
        )
    }
}
