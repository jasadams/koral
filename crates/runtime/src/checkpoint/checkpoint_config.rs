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
// Modified for Koral from flink-runtime streaming/api/environment/
// CheckpointConfig.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The checkpoint settings a job can configure, stored as configuration.
//!
//! Rust-forced differences and deferrals:
//!
//! - Only settings with a consumer in this crate are ported: interval, timeout,
//!   minimum pause, maximum concurrent checkpoints, tolerable failures,
//!   externalized-checkpoint retention and the checkpoint directory. The
//!   consistency mode, unaligned-checkpoint, backlog-interval, sync-phase,
//!   channel-state, approximate-local-recovery and pause-sources settings are not
//!   ported, and `configure` does not read them.
//! - A setter given an invalid argument panics, as Flink throws an uncaught
//!   `IllegalArgumentException`. `configure` reads operator-supplied
//!   configuration, so it returns the same message as an error instead.
//! - The deprecated `CheckpointingMode` accessors and the internal
//!   `CheckpointConfig(Configuration)` constructor have no port.

use crate::checkpoint::value::MINIMAL_CHECKPOINT_TIME;
use crate::options::ExternalizedCheckpointRetention;
use crate::options::checkpointing_options::{
    CHECKPOINTING_INTERVAL, CHECKPOINTING_TIMEOUT, CHECKPOINTS_DIRECTORY,
    EXTERNALIZED_CHECKPOINT_RETENTION, MAX_CONCURRENT_CHECKPOINTS, MIN_PAUSE_BETWEEN_CHECKPOINTS,
    TOLERABLE_FAILURE_NUMBER,
};
use koral_connector_api::config::{
    ConfigError, ConfigOption, Configuration, ReadableConfig, ReadableConfigOptions,
};
use std::time::Duration;

/// Flink `CheckpointConfig`.
#[derive(Clone, Debug, Default)]
pub struct CheckpointConfig {
    configuration: Configuration,
}

fn millis_to_duration(millis: i64) -> Duration {
    Duration::from_millis(u64::try_from(millis).unwrap_or(0))
}

/// Java `Duration.toMillis`, which throws `ArithmeticException` on overflow.
fn duration_to_millis(duration: Duration) -> Result<i64, ConfigError> {
    i64::try_from(duration.as_millis()).map_err(|_| ConfigError::new("long overflow"))
}

fn check_at_least_minimal(what: &str, millis: i64) -> Result<(), ConfigError> {
    if millis < MINIMAL_CHECKPOINT_TIME {
        return Err(ConfigError::new(format!(
            "Checkpoint {what} must be larger than or equal to {MINIMAL_CHECKPOINT_TIME} ms"
        )));
    }
    Ok(())
}

fn check_min_pause(millis: i64) -> Result<(), ConfigError> {
    if millis < 0 {
        return Err(ConfigError::new("Pause value must be zero or positive"));
    }
    Ok(())
}

fn check_max_concurrent(count: i32) -> Result<(), ConfigError> {
    if count < 1 {
        return Err(ConfigError::new(
            "The maximum number of concurrent attempts must be at least one.",
        ));
    }
    Ok(())
}

fn check_tolerable(count: i32) -> Result<(), ConfigError> {
    if count < 0 {
        return Err(ConfigError::new(
            "The tolerable failure checkpoint number must be non-negative.",
        ));
    }
    Ok(())
}

impl CheckpointConfig {
    pub fn new() -> Self {
        Self::default()
    }

    fn put<T: Clone>(&mut self, option: &ConfigOption<T>, value: T) {
        self.configuration
            .set(option, value)
            .expect("scalar option values are always stored");
    }

    fn read<T: Clone>(&self, option: &ConfigOption<T>) -> T {
        self.configuration
            .get(option)
            .ok()
            .flatten()
            .expect("values are stored through typed setters")
    }

    /// Flink `disableCheckpointing`.
    pub fn disable_checkpointing(&mut self) {
        self.configuration.remove_config(&CHECKPOINTING_INTERVAL);
    }

    /// Flink `isCheckpointingEnabled`.
    pub fn is_checkpointing_enabled(&self) -> bool {
        self.get_checkpoint_interval() > 0
    }

    /// Flink `getCheckpointInterval`: milliseconds, or `-1` when unset. Values enter
    /// only through the setters and `configure`, which reject a duration beyond `i64`
    /// milliseconds, so the conversion cannot overflow here.
    pub fn get_checkpoint_interval(&self) -> i64 {
        self.configuration
            .get_optional(&CHECKPOINTING_INTERVAL)
            .expect("values are stored through typed setters")
            .map_or(-1, |interval| {
                duration_to_millis(interval).expect("stored durations fit in i64 milliseconds")
            })
    }

    /// Flink `setCheckpointInterval`; panics below the minimal checkpoint time.
    pub fn set_checkpoint_interval(&mut self, checkpoint_interval: i64) {
        check_at_least_minimal("interval", checkpoint_interval).unwrap_or_else(|e| panic!("{e}"));
        self.put(
            &CHECKPOINTING_INTERVAL,
            millis_to_duration(checkpoint_interval),
        );
    }

    /// Flink `getCheckpointTimeout`, in milliseconds.
    pub fn get_checkpoint_timeout(&self) -> i64 {
        duration_to_millis(self.read(&CHECKPOINTING_TIMEOUT))
            .expect("stored durations fit in i64 milliseconds")
    }

    /// Flink `setCheckpointTimeout`; panics below the minimal checkpoint time.
    pub fn set_checkpoint_timeout(&mut self, checkpoint_timeout: i64) {
        check_at_least_minimal("timeout", checkpoint_timeout).unwrap_or_else(|e| panic!("{e}"));
        self.put(
            &CHECKPOINTING_TIMEOUT,
            millis_to_duration(checkpoint_timeout),
        );
    }

    /// Flink `getMinPauseBetweenCheckpoints`, in milliseconds.
    pub fn get_min_pause_between_checkpoints(&self) -> i64 {
        duration_to_millis(self.read(&MIN_PAUSE_BETWEEN_CHECKPOINTS))
            .expect("stored durations fit in i64 milliseconds")
    }

    /// Flink `setMinPauseBetweenCheckpoints`; panics for a negative pause.
    pub fn set_min_pause_between_checkpoints(&mut self, min_pause: i64) {
        check_min_pause(min_pause).unwrap_or_else(|e| panic!("{e}"));
        self.put(
            &MIN_PAUSE_BETWEEN_CHECKPOINTS,
            millis_to_duration(min_pause),
        );
    }

    /// Flink `getMaxConcurrentCheckpoints`.
    pub fn get_max_concurrent_checkpoints(&self) -> i32 {
        self.read(&MAX_CONCURRENT_CHECKPOINTS)
    }

    /// Flink `setMaxConcurrentCheckpoints`; panics below one.
    pub fn set_max_concurrent_checkpoints(&mut self, max_concurrent: i32) {
        check_max_concurrent(max_concurrent).unwrap_or_else(|e| panic!("{e}"));
        self.put(&MAX_CONCURRENT_CHECKPOINTS, max_concurrent);
    }

    /// Flink `getTolerableCheckpointFailureNumber`.
    pub fn get_tolerable_checkpoint_failure_number(&self) -> i32 {
        self.read(&TOLERABLE_FAILURE_NUMBER)
    }

    /// Flink `setTolerableCheckpointFailureNumber`; panics for a negative number.
    pub fn set_tolerable_checkpoint_failure_number(&mut self, tolerable: i32) {
        check_tolerable(tolerable).unwrap_or_else(|e| panic!("{e}"));
        self.put(&TOLERABLE_FAILURE_NUMBER, tolerable);
    }

    /// Flink `getExternalizedCheckpointRetention`.
    pub fn get_externalized_checkpoint_retention(&self) -> ExternalizedCheckpointRetention {
        self.read(&EXTERNALIZED_CHECKPOINT_RETENTION)
    }

    /// Flink `setExternalizedCheckpointRetention`.
    pub fn set_externalized_checkpoint_retention(
        &mut self,
        retention: ExternalizedCheckpointRetention,
    ) {
        self.put(&EXTERNALIZED_CHECKPOINT_RETENTION, retention);
    }

    /// Flink `isExternalizedCheckpointsEnabled`.
    pub fn is_externalized_checkpoints_enabled(&self) -> bool {
        self.get_externalized_checkpoint_retention()
            != ExternalizedCheckpointRetention::NoExternalizedCheckpoints
    }

    /// Flink `configure`: applies the configured values that are set, leaving the
    /// others untouched. Invalid values are errors carrying Flink's messages.
    pub fn configure(
        &mut self,
        configuration: &(impl ReadableConfig + ?Sized),
    ) -> Result<(), ConfigError> {
        if let Some(interval) = configuration.get_optional(&CHECKPOINTING_INTERVAL)? {
            let millis = duration_to_millis(interval)?;
            check_at_least_minimal("interval", millis)?;
            self.put(&CHECKPOINTING_INTERVAL, millis_to_duration(millis));
        }
        if let Some(timeout) = configuration.get_optional(&CHECKPOINTING_TIMEOUT)? {
            let millis = duration_to_millis(timeout)?;
            check_at_least_minimal("timeout", millis)?;
            self.put(&CHECKPOINTING_TIMEOUT, millis_to_duration(millis));
        }
        if let Some(count) = configuration.get_optional(&MAX_CONCURRENT_CHECKPOINTS)? {
            check_max_concurrent(count)?;
            self.put(&MAX_CONCURRENT_CHECKPOINTS, count);
        }
        if let Some(pause) = configuration.get_optional(&MIN_PAUSE_BETWEEN_CHECKPOINTS)? {
            let millis = duration_to_millis(pause)?;
            check_min_pause(millis)?;
            self.put(&MIN_PAUSE_BETWEEN_CHECKPOINTS, millis_to_duration(millis));
        }
        if let Some(count) = configuration.get_optional(&TOLERABLE_FAILURE_NUMBER)? {
            check_tolerable(count)?;
            self.put(&TOLERABLE_FAILURE_NUMBER, count);
        }
        if let Some(retention) = configuration.get_optional(&EXTERNALIZED_CHECKPOINT_RETENTION)? {
            self.put(&EXTERNALIZED_CHECKPOINT_RETENTION, retention);
        }
        if let Some(directory) = configuration.get_optional(&CHECKPOINTS_DIRECTORY)? {
            self.put(&CHECKPOINTS_DIRECTORY, directory);
        }
        Ok(())
    }

    /// Flink `toConfiguration`.
    pub fn to_configuration(&self) -> Configuration {
        self.configuration.clone()
    }
}
