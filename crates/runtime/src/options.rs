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
// Modified for Koral from flink-core configuration/{CheckpointingOptions,
// StateRecoveryOptions,ExternalizedCheckpointRetention}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The checkpointing and state-recovery configuration options that have a
//! consumer in this crate. Options without one (unaligned checkpoints, file
//! merging, local recovery, backlog intervals, consistency mode and others) are
//! not ported; see docs/flink-port.md.

use crate::checkpoint::value::{CheckpointRetentionPolicy, RecoveryClaimMode};
use koral_connector_api::config::{ConfigEnum, ConfigOption, ConfigOptions, MemorySize};
use koral_connector_api::config::{ReadableConfig, ReadableConfigOptions};
use std::sync::LazyLock;
use std::time::Duration;

/// Flink `ExternalizedCheckpointRetention`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalizedCheckpointRetention {
    DeleteOnCancellation,
    RetainOnCancellation,
    NoExternalizedCheckpoints,
}

impl ExternalizedCheckpointRetention {
    /// Flink `deleteOnCancellation`.
    pub const fn delete_on_cancellation(self) -> bool {
        matches!(self, Self::DeleteOnCancellation)
    }

    /// The retention policy the stream graph derives from this setting.
    pub const fn retention_policy(self) -> CheckpointRetentionPolicy {
        match self {
            Self::DeleteOnCancellation => CheckpointRetentionPolicy::RetainOnFailure,
            Self::RetainOnCancellation => CheckpointRetentionPolicy::RetainOnCancellation,
            Self::NoExternalizedCheckpoints => {
                CheckpointRetentionPolicy::NeverRetainAfterTermination
            }
        }
    }
}

impl ConfigEnum for ExternalizedCheckpointRetention {
    const VARIANTS: &'static [Self] = &[
        Self::DeleteOnCancellation,
        Self::RetainOnCancellation,
        Self::NoExternalizedCheckpoints,
    ];

    fn name(&self) -> &'static str {
        match self {
            Self::DeleteOnCancellation => "DELETE_ON_CANCELLATION",
            Self::RetainOnCancellation => "RETAIN_ON_CANCELLATION",
            Self::NoExternalizedCheckpoints => "NO_EXTERNALIZED_CHECKPOINTS",
        }
    }

    fn type_name() -> &'static str {
        "class org.apache.flink.configuration.ExternalizedCheckpointRetention"
    }
}

/// Java `RecoveryClaimMode` names. The deprecated `LEGACY` mode is not ported, so a
/// configured `LEGACY` value is rejected.
impl ConfigEnum for RecoveryClaimMode {
    const VARIANTS: &'static [Self] = &[Self::Claim, Self::NoClaim];

    fn name(&self) -> &'static str {
        match self {
            Self::Claim => "CLAIM",
            Self::NoClaim => "NO_CLAIM",
        }
    }

    fn type_name() -> &'static str {
        "class org.apache.flink.core.execution.RecoveryClaimMode"
    }
}

impl std::fmt::Display for RecoveryClaimMode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.name())
    }
}

/// Flink `CheckpointingOptions` (ported subset).
pub mod checkpointing_options {
    use super::*;

    pub static CHECKPOINT_STORAGE: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.storage")
            .string_type()
            .no_default_value()
            .with_deprecated_keys(["state.checkpoint-storage"])
    });

    /// Flink's `CheckpointingOptions.CREATE_CHECKPOINT_SUB_DIR`: whether the data files and
    /// metadata of checkpoints go into a sub-directory named by the job id.
    pub static CREATE_CHECKPOINT_SUB_DIR: LazyLock<ConfigOption<bool>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.create-subdir")
            .boolean_type()
            .default_value(true)
            .with_deprecated_keys(["state.checkpoints.create-subdir"])
    });

    pub static MAX_RETAINED_CHECKPOINTS: LazyLock<ConfigOption<i32>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.num-retained")
            .int_type()
            .default_value(1)
            .with_deprecated_keys(["state.checkpoints.num-retained"])
    });

    pub static SAVEPOINT_DIRECTORY: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.savepoint-dir")
            .string_type()
            .no_default_value()
            .with_deprecated_keys(["state.savepoints.dir", "savepoints.state.backend.fs.dir"])
    });

    pub static CHECKPOINTS_DIRECTORY: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.dir")
            .string_type()
            .no_default_value()
            .with_deprecated_keys(["state.checkpoints.dir", "state.backend.fs.checkpointdir"])
    });

    pub static FS_SMALL_FILE_THRESHOLD: LazyLock<ConfigOption<MemorySize>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.data-inline-threshold")
            .memory_type()
            .default_value(MemorySize::new(20 * 1024))
            .with_deprecated_keys([
                "state.storage.fs.memory-threshold",
                "state.backend.fs.memory-threshold",
            ])
    });

    pub static FS_WRITE_BUFFER_SIZE: LazyLock<ConfigOption<i32>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.write-buffer-size")
            .int_type()
            .default_value(4 * 1024)
            .with_deprecated_keys([
                "state.storage.fs.write-buffer-size",
                "state.backend.fs.write-buffer-size",
            ])
    });

    pub static CHECKPOINTING_TIMEOUT: LazyLock<ConfigOption<Duration>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.timeout")
            .duration_type()
            .default_value(Duration::from_secs(10 * 60))
    });

    pub static MAX_CONCURRENT_CHECKPOINTS: LazyLock<ConfigOption<i32>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.max-concurrent-checkpoints")
            .int_type()
            .default_value(1)
    });

    pub static MIN_PAUSE_BETWEEN_CHECKPOINTS: LazyLock<ConfigOption<Duration>> =
        LazyLock::new(|| {
            ConfigOptions::key("execution.checkpointing.min-pause")
                .duration_type()
                .default_value(Duration::ZERO)
        });

    pub static TOLERABLE_FAILURE_NUMBER: LazyLock<ConfigOption<i32>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.tolerable-failed-checkpoints")
            .int_type()
            .default_value(0)
    });

    pub static EXTERNALIZED_CHECKPOINT_RETENTION: LazyLock<
        ConfigOption<ExternalizedCheckpointRetention>,
    > = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.externalized-checkpoint-retention")
            .enum_type::<ExternalizedCheckpointRetention>()
            .default_value(ExternalizedCheckpointRetention::NoExternalizedCheckpoints)
    });

    pub static CHECKPOINTING_INTERVAL: LazyLock<ConfigOption<Duration>> = LazyLock::new(|| {
        ConfigOptions::key("execution.checkpointing.interval")
            .duration_type()
            .no_default_value()
    });

    pub static ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH: LazyLock<ConfigOption<bool>> =
        LazyLock::new(|| {
            ConfigOptions::key("execution.checkpointing.checkpoints-after-tasks-finish")
                .boolean_type()
                .default_value(true)
                .with_deprecated_keys([
                    "execution.checkpointing.checkpoints-after-tasks-finish.enabled",
                ])
        });

    /// Flink `isCheckpointingEnabled` without the batch runtime-mode branch: true
    /// when a positive interval is configured. An unparsable interval is an error,
    /// and so is an interval beyond `i64` milliseconds, where `Duration.toMillis`
    /// throws `ArithmeticException: long overflow`. The interval is operator-supplied,
    /// so this is a deliberate error where Flink's uncaught exception would be a panic.
    pub fn is_checkpointing_enabled(
        config: &(impl ReadableConfig + ?Sized),
    ) -> Result<bool, koral_connector_api::config::ConfigError> {
        let Some(interval) = config.get_optional(&CHECKPOINTING_INTERVAL)? else {
            return Ok(false);
        };
        let millis = i64::try_from(interval.as_millis())
            .map_err(|_| koral_connector_api::config::ConfigError::new("long overflow"))?;
        Ok(millis > 0)
    }
}

/// Flink `StateRecoveryOptions` (ported subset).
pub mod state_recovery_options {
    use super::*;

    pub static SAVEPOINT_PATH: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
        ConfigOptions::key("execution.state-recovery.path")
            .string_type()
            .no_default_value()
            .with_deprecated_keys(["execution.savepoint.path"])
    });

    pub static SAVEPOINT_IGNORE_UNCLAIMED_STATE: LazyLock<ConfigOption<bool>> =
        LazyLock::new(|| {
            ConfigOptions::key("execution.state-recovery.ignore-unclaimed-state")
                .boolean_type()
                .default_value(false)
                .with_deprecated_keys(["execution.savepoint.ignore-unclaimed-state"])
        });

    pub static RESTORE_MODE: LazyLock<ConfigOption<RecoveryClaimMode>> = LazyLock::new(|| {
        ConfigOptions::key("execution.state-recovery.claim-mode")
            .enum_type::<RecoveryClaimMode>()
            .default_value(RecoveryClaimMode::default())
            .with_deprecated_keys(["execution.savepoint-restore-mode"])
    });
}
