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
// Modified for Koral from flink-runtime runtime/checkpoint/
// {CheckpointType,CheckpointProperties,CheckpointRetentionPolicy,
// CheckpointException,CheckpointFailureReason}.java and
// jobgraph/tasks/CheckpointCoordinatorConfiguration.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's checkpoint value types.

use std::fmt;

/// Flink `CheckpointMetaData`, reduced to the checkpoint id and trigger
/// timestamp. The receive timestamp used for execution-delay logging is
/// deferred.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointMetaData {
    checkpoint_id: i64,
    timestamp: i64,
}

impl CheckpointMetaData {
    pub const fn new(checkpoint_id: i64, timestamp: i64) -> Self {
        Self {
            checkpoint_id,
            timestamp,
        }
    }

    /// Flink `getCheckpointId`.
    pub const fn checkpoint_id(&self) -> i64 {
        self.checkpoint_id
    }

    /// Flink `getTimestamp`.
    pub const fn timestamp(&self) -> i64 {
        self.timestamp
    }
}

/// Flink `CheckpointType.SharingFilesStrategy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SharingFilesStrategy {
    Forward,
    ForwardBackward,
    NoSharing,
}

/// Flink `CheckpointType`.
///
/// Savepoint types are deferred with savepoints; only the two checkpoint types
/// are represented.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointType {
    name: &'static str,
    sharing_files_strategy: SharingFilesStrategy,
    savepoint: bool,
}

impl CheckpointType {
    pub const CHECKPOINT: Self = Self {
        name: "Checkpoint",
        sharing_files_strategy: SharingFilesStrategy::ForwardBackward,
        savepoint: false,
    };

    pub const FULL_CHECKPOINT: Self = Self {
        name: "Full Checkpoint",
        sharing_files_strategy: SharingFilesStrategy::Forward,
        savepoint: false,
    };

    /// Savepoint execution is deferred; the marker preserves Flink's
    /// `isSavepoint` branch for the value types.
    pub const SAVEPOINT: Self = Self {
        name: "Savepoint",
        sharing_files_strategy: SharingFilesStrategy::NoSharing,
        savepoint: true,
    };

    pub const fn is_savepoint(self) -> bool {
        self.savepoint
    }

    pub const fn name(self) -> &'static str {
        self.name
    }

    pub const fn sharing_files_strategy(self) -> SharingFilesStrategy {
        self.sharing_files_strategy
    }
}

impl fmt::Display for CheckpointType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let strategy = match self.sharing_files_strategy {
            SharingFilesStrategy::Forward => "FORWARD",
            SharingFilesStrategy::ForwardBackward => "FORWARD_BACKWARD",
            SharingFilesStrategy::NoSharing => "NO_SHARING",
        };
        write!(
            formatter,
            "CheckpointType{{name='{}', sharingFilesStrategy={strategy}}}",
            self.name
        )
    }
}

/// Flink `CheckpointRetentionPolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointRetentionPolicy {
    RetainOnCancellation,
    RetainOnFailure,
    NeverRetainAfterTermination,
}

/// Flink `CheckpointProperties`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointProperties {
    forced: bool,
    checkpoint_type: CheckpointType,
    discard_subsumed: bool,
    discard_finished: bool,
    discard_cancelled: bool,
    discard_failed: bool,
    discard_suspended: bool,
    unclaimed: bool,
}

impl CheckpointProperties {
    #[allow(clippy::too_many_arguments)]
    pub const fn new(
        forced: bool,
        checkpoint_type: CheckpointType,
        discard_subsumed: bool,
        discard_finished: bool,
        discard_cancelled: bool,
        discard_failed: bool,
        discard_suspended: bool,
        unclaimed: bool,
    ) -> Self {
        Self {
            forced,
            checkpoint_type,
            discard_subsumed,
            discard_finished,
            discard_cancelled,
            discard_failed,
            discard_suspended,
            unclaimed,
        }
    }

    /// Flink's pre-configured properties for an external checkpoint under
    /// `policy`.
    pub const fn for_checkpoint(policy: CheckpointRetentionPolicy) -> Self {
        match policy {
            CheckpointRetentionPolicy::NeverRetainAfterTermination => Self::new(
                false,
                CheckpointType::CHECKPOINT,
                true,
                true,
                true,
                true,
                true,
                false,
            ),
            CheckpointRetentionPolicy::RetainOnFailure => Self::new(
                false,
                CheckpointType::CHECKPOINT,
                true,
                true,
                true,
                false,
                true,
                false,
            ),
            CheckpointRetentionPolicy::RetainOnCancellation => Self::new(
                false,
                CheckpointType::CHECKPOINT,
                true,
                true,
                false,
                false,
                false,
                false,
            ),
        }
    }

    pub const fn force_checkpoint(self) -> bool {
        self.forced
    }

    pub const fn checkpoint_type(self) -> CheckpointType {
        self.checkpoint_type
    }

    pub const fn is_unclaimed(self) -> bool {
        self.unclaimed
    }

    pub const fn discard_on_subsumed(self) -> bool {
        self.discard_subsumed
    }

    pub const fn discard_on_job_finished(self) -> bool {
        self.discard_finished
    }

    pub const fn discard_on_job_cancelled(self) -> bool {
        self.discard_cancelled
    }

    pub const fn discard_on_job_failed(self) -> bool {
        self.discard_failed
    }

    pub const fn discard_on_job_suspended(self) -> bool {
        self.discard_suspended
    }

    pub const fn is_savepoint(self) -> bool {
        self.checkpoint_type.is_savepoint()
    }

    /// Synchronous savepoints are deferred.
    pub const fn is_synchronous(self) -> bool {
        false
    }

    /// Flink's `forUnclaimedSnapshot`: the checkpoint properties
    /// `CheckpointCoordinator.restoreSavepoint` uses for the `NO_CLAIM`
    /// claim mode. `SavepointType.savepoint(...)`'s format type carries no
    /// weight here (Flink's own comment: "we do not care about the format
    /// when restoring"), so the plain `SAVEPOINT` marker is enough.
    pub const fn for_unclaimed_snapshot() -> Self {
        Self::new(
            false,
            CheckpointType::SAVEPOINT,
            false,
            false,
            false,
            false,
            false,
            true,
        )
    }
}

/// Flink `RecoveryClaimMode`. The deprecated `LEGACY` mode has no port:
/// real savepoints and `LEGACY` are out of scope (a Koral decision; see
/// docs/flink-port.md).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum RecoveryClaimMode {
    Claim,
    #[default]
    NoClaim,
}

/// Flink `SavepointRestoreSettings`. `allowNonRestoredState` and
/// `recoveryClaimMode` stay unset until given, so that
/// [`SavepointRestoreSettings::to_configuration`] writes only what was set
/// explicitly; the getters resolve the unset values to Flink's defaults
/// (`false`, `NO_CLAIM`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavepointRestoreSettings {
    restore_path: Option<String>,
    allow_non_restored_state: Option<bool>,
    recovery_claim_mode: Option<RecoveryClaimMode>,
}

impl SavepointRestoreSettings {
    /// Flink's `SavepointRestoreSettings.none()`: no restore.
    pub const fn none() -> Self {
        Self {
            restore_path: None,
            allow_non_restored_state: None,
            recovery_claim_mode: None,
        }
    }

    /// Flink's `SavepointRestoreSettings.forPath(String)`.
    pub fn for_path(restore_path: impl Into<String>) -> Self {
        Self::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
            restore_path,
            None,
            None,
        )
    }

    /// Flink's `SavepointRestoreSettings.forPath(String, boolean)`.
    pub fn for_path_with_allow_non_restored_state(
        restore_path: impl Into<String>,
        allow_non_restored_state: bool,
    ) -> Self {
        Self::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
            restore_path,
            Some(allow_non_restored_state),
            None,
        )
    }

    /// Flink's `SavepointRestoreSettings.forPath(String, Boolean, RecoveryClaimMode)`;
    /// `None` means the user did not set the value.
    pub fn for_path_with_allow_non_restored_state_and_recovery_claim_mode(
        restore_path: impl Into<String>,
        allow_non_restored_state: Option<bool>,
        recovery_claim_mode: Option<RecoveryClaimMode>,
    ) -> Self {
        Self {
            restore_path: Some(restore_path.into()),
            allow_non_restored_state,
            recovery_claim_mode,
        }
    }

    /// Flink's `restoreSavepoint`.
    pub const fn restore_savepoint(&self) -> bool {
        self.restore_path.is_some()
    }

    /// Flink's `getRestorePath`: `None` when nothing is restored.
    pub fn restore_path(&self) -> Option<&str> {
        self.restore_path.as_deref()
    }

    /// Flink's `allowNonRestoredState`.
    pub fn allow_non_restored_state(&self) -> bool {
        self.allow_non_restored_state.unwrap_or(false)
    }

    /// Flink's `getRecoveryClaimMode`.
    pub fn recovery_claim_mode(&self) -> RecoveryClaimMode {
        self.recovery_claim_mode.unwrap_or_default()
    }

    /// Flink's `toConfiguration`: writes only explicitly set values and the path.
    pub fn to_configuration(
        &self,
        configuration: &mut koral_connector_api::config::Configuration,
    ) -> Result<(), koral_connector_api::config::ConfigError> {
        use crate::options::state_recovery_options as options;
        if let Some(allow) = self.allow_non_restored_state {
            configuration.set(&options::SAVEPOINT_IGNORE_UNCLAIMED_STATE, allow)?;
        }
        if let Some(mode) = self.recovery_claim_mode {
            configuration.set(&options::RESTORE_MODE, mode)?;
        }
        if let Some(path) = &self.restore_path {
            configuration.set(&options::SAVEPOINT_PATH, path.clone())?;
        }
        Ok(())
    }

    /// Flink's `fromConfiguration`. A configured value that cannot be parsed is an
    /// error (Flink propagates the `IllegalArgumentException`).
    pub fn from_configuration(
        configuration: &(impl koral_connector_api::config::ReadableConfig + ?Sized),
    ) -> Result<Self, koral_connector_api::config::ConfigError> {
        use crate::options::state_recovery_options as options;
        use koral_connector_api::config::ReadableConfigOptions;
        let Some(path) = configuration.get(&options::SAVEPOINT_PATH)? else {
            return Ok(Self::none());
        };
        let allow = configuration.get_optional(&options::SAVEPOINT_IGNORE_UNCLAIMED_STATE)?;
        let mode = configuration.get_optional(&options::RESTORE_MODE)?;
        Ok(Self::for_path_with_allow_non_restored_state_and_recovery_claim_mode(path, allow, mode))
    }
}

impl std::fmt::Display for SavepointRestoreSettings {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.restore_path {
            Some(path) => write!(
                formatter,
                "SavepointRestoreSettings.forPath(restorePath='{path}', allowNonRestoredState={}, recoveryClaimMode={})",
                self.allow_non_restored_state(),
                self.recovery_claim_mode()
            ),
            None => formatter.write_str("SavepointRestoreSettings.none()"),
        }
    }
}

/// Flink `CheckpointFailureReason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointFailureReason {
    PeriodicSchedulerShutdown,
    TooManyCheckpointRequests,
    MinimumTimeBetweenCheckpoints,
    NotAllRequiredTasksRunning,
    IoException,
    BlockingOutputExist,
    CheckpointAsyncException,
    ChannelStateSharedStreamException,
    CheckpointExpired,
    CheckpointSubsumed,
    CheckpointDeclined,
    CheckpointDeclinedTaskNotReady,
    CheckpointDeclinedTaskClosing,
    CheckpointDeclinedSubsumed,
    CheckpointDeclinedOnCancellationBarrier,
    CheckpointDeclinedInputEndOfStream,
    CheckpointCoordinatorShutdown,
    CheckpointCoordinatorSuspend,
    JobFailoverRegion,
    TaskFailure,
    TaskCheckpointFailure,
    UnknownTaskCheckpointNotificationFailure,
    FinalizeCheckpointFailure,
    TriggerCheckpointFailure,
}

impl CheckpointFailureReason {
    /// Every reason, in upstream declaration order.
    pub const ALL: [Self; 24] = [
        Self::PeriodicSchedulerShutdown,
        Self::TooManyCheckpointRequests,
        Self::MinimumTimeBetweenCheckpoints,
        Self::NotAllRequiredTasksRunning,
        Self::IoException,
        Self::BlockingOutputExist,
        Self::CheckpointAsyncException,
        Self::ChannelStateSharedStreamException,
        Self::CheckpointExpired,
        Self::CheckpointSubsumed,
        Self::CheckpointDeclined,
        Self::CheckpointDeclinedTaskNotReady,
        Self::CheckpointDeclinedTaskClosing,
        Self::CheckpointDeclinedSubsumed,
        Self::CheckpointDeclinedOnCancellationBarrier,
        Self::CheckpointDeclinedInputEndOfStream,
        Self::CheckpointCoordinatorShutdown,
        Self::CheckpointCoordinatorSuspend,
        Self::JobFailoverRegion,
        Self::TaskFailure,
        Self::TaskCheckpointFailure,
        Self::UnknownTaskCheckpointNotificationFailure,
        Self::FinalizeCheckpointFailure,
        Self::TriggerCheckpointFailure,
    ];

    /// All reasons in upstream declaration order.
    pub const fn all() -> &'static [Self] {
        &Self::ALL
    }

    /// Flink's `message()`.
    pub const fn message(self) -> &'static str {
        match self {
            Self::PeriodicSchedulerShutdown => "Periodic checkpoint scheduler is shut down.",
            Self::TooManyCheckpointRequests => {
                "The maximum number of queued checkpoint requests exceeded"
            }
            Self::MinimumTimeBetweenCheckpoints => {
                "The minimum time between checkpoints is still pending. \
                 Checkpoint will be triggered after the minimum time."
            }
            Self::NotAllRequiredTasksRunning => "Not all required tasks are currently running.",
            Self::IoException => {
                "An Exception occurred while triggering the checkpoint. IO-problem detected."
            }
            Self::BlockingOutputExist => "Blocking output edge exists in running tasks.",
            Self::CheckpointAsyncException => "Asynchronous task checkpoint failed.",
            Self::ChannelStateSharedStreamException => {
                "The checkpoint was aborted due to exception of other subtasks sharing the \
                 ChannelState file."
            }
            Self::CheckpointExpired => "Checkpoint expired before completing.",
            Self::CheckpointSubsumed => "Checkpoint has been subsumed.",
            Self::CheckpointDeclined => "Checkpoint was declined.",
            Self::CheckpointDeclinedTaskNotReady => "Checkpoint was declined (tasks not ready)",
            Self::CheckpointDeclinedTaskClosing => "Checkpoint was declined (task is closing)",
            Self::CheckpointDeclinedSubsumed => {
                "Checkpoint was canceled because a barrier from newer checkpoint was received."
            }
            Self::CheckpointDeclinedOnCancellationBarrier => {
                "Task received cancellation from one of its inputs"
            }
            Self::CheckpointDeclinedInputEndOfStream => {
                "Checkpoint was declined because one input stream is finished"
            }
            Self::CheckpointCoordinatorShutdown => "CheckpointCoordinator shutdown.",
            Self::CheckpointCoordinatorSuspend => "Checkpoint Coordinator is suspending.",
            Self::JobFailoverRegion => "FailoverRegion is restarting.",
            Self::TaskFailure => "Task has failed.",
            Self::TaskCheckpointFailure => "Task local checkpoint failure.",
            Self::UnknownTaskCheckpointNotificationFailure => {
                "Unknown task for the checkpoint to notify."
            }
            Self::FinalizeCheckpointFailure => "Failure to finalize checkpoint.",
            Self::TriggerCheckpointFailure => "Trigger checkpoint failure.",
        }
    }

    /// Whether the failure happens before a checkpoint is passed to the tasks.
    pub const fn is_pre_flight(self) -> bool {
        matches!(
            self,
            Self::PeriodicSchedulerShutdown
                | Self::TooManyCheckpointRequests
                | Self::MinimumTimeBetweenCheckpoints
                | Self::NotAllRequiredTasksRunning
                | Self::IoException
                | Self::BlockingOutputExist
        )
    }
}

/// Flink `CheckpointException`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointException {
    reason: CheckpointFailureReason,
    message: String,
}

impl CheckpointException {
    pub fn new(reason: CheckpointFailureReason) -> Self {
        Self {
            reason,
            message: reason.message().to_owned(),
        }
    }

    /// Flink's `CheckpointException(String, CheckpointFailureReason)`; the
    /// one-argument constructor keeps the name `new`, per the overload rule.
    pub fn new_with_message(message: impl Into<String>, reason: CheckpointFailureReason) -> Self {
        Self {
            reason,
            message: format!("{} Failure reason: {}", message.into(), reason.message()),
        }
    }

    pub fn checkpoint_failure_reason(&self) -> CheckpointFailureReason {
        self.reason
    }
}

impl fmt::Display for CheckpointException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for CheckpointException {}

/// Flink's disabled periodic-checkpoint interval (`Long.MAX_VALUE`).
pub const DISABLED_CHECKPOINT_INTERVAL: i64 = i64::MAX;

/// Flink's `MINIMAL_CHECKPOINT_TIME`.
pub const MINIMAL_CHECKPOINT_TIME: i64 = 10;

const MAX_MIN_PAUSE: i64 = 365 * 24 * 60 * 60 * 1_000;

/// Flink `CheckpointCoordinatorConfiguration`.
///
/// Only the in-scope fields are present. Backlog intervals, unaligned
/// checkpoints, output recovery and directory creation are deferred with
/// those features. `enable_checkpoints_after_tasks_finish` is the
/// already-resolved flag the plan calculator takes. The
/// `execution.checkpointing.checkpoints-after-tasks-finish` option is defined in
/// `options`, but nothing in this crate reads it; the composition root supplies its
/// resolved value as this flag.
// The source of randomness is a function pointer: two configurations are equal when they hold the
// same one, which is all a configuration comparison needs.
#[allow(unpredictable_function_pointer_comparisons)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointCoordinatorConfiguration {
    checkpoint_interval: i64,
    checkpoint_timeout: i64,
    min_pause_between_checkpoints: i64,
    max_concurrent_checkpoints: i32,
    tolerable_checkpoint_failure_number: i32,
    checkpoint_retention_policy: CheckpointRetentionPolicy,
    is_exactly_once: bool,
    checkpoint_id_of_ignored_in_flight_data: i64,
    enable_checkpoints_after_tasks_finish: bool,
    random: fn(i64, i64) -> i64,
}

impl CheckpointCoordinatorConfiguration {
    /// Flink `getInitialTriggeringDelay` (without `pauseSourcesUntilFirstCheckpoint`, which is not
    /// ported): a random delay between the minimum pause and the interval, so that the jobs of
    /// one process do not checkpoint together. The source of randomness is the builder's.
    pub fn initial_triggering_delay(&self) -> i64 {
        let upper =
            self.checkpoint_interval
                .saturating_add(if self.checkpoint_interval == i64::MAX {
                    0
                } else {
                    1
                });
        if self.min_pause_between_checkpoints >= upper {
            return self.min_pause_between_checkpoints;
        }
        (self.random)(self.min_pause_between_checkpoints, upper)
    }

    pub fn builder() -> CheckpointCoordinatorConfigurationBuilder {
        CheckpointCoordinatorConfigurationBuilder::default()
    }

    pub const fn checkpoint_interval(&self) -> i64 {
        self.checkpoint_interval
    }

    pub const fn checkpoint_timeout(&self) -> i64 {
        self.checkpoint_timeout
    }

    pub const fn min_pause_between_checkpoints(&self) -> i64 {
        self.min_pause_between_checkpoints
    }

    pub const fn max_concurrent_checkpoints(&self) -> i32 {
        self.max_concurrent_checkpoints
    }

    pub const fn tolerable_checkpoint_failure_number(&self) -> i32 {
        self.tolerable_checkpoint_failure_number
    }

    pub const fn checkpoint_retention_policy(&self) -> CheckpointRetentionPolicy {
        self.checkpoint_retention_policy
    }

    pub const fn is_exactly_once(&self) -> bool {
        self.is_exactly_once
    }

    pub const fn checkpoint_id_of_ignored_in_flight_data(&self) -> i64 {
        self.checkpoint_id_of_ignored_in_flight_data
    }

    /// Flink's `isEnableCheckpointsAfterTasksFinish`.
    pub const fn is_enable_checkpoints_after_tasks_finish(&self) -> bool {
        self.enable_checkpoints_after_tasks_finish
    }

    /// Flink's `isCheckpointingEnabled`: a finite, positive interval.
    pub const fn is_checkpointing_enabled(&self) -> bool {
        self.checkpoint_interval > 0 && self.checkpoint_interval < DISABLED_CHECKPOINT_INTERVAL
    }

    /// Whether a periodic checkpoint interval is configured (not disabled).
    pub const fn is_periodic_checkpointing_configured(&self) -> bool {
        self.checkpoint_interval != DISABLED_CHECKPOINT_INTERVAL
    }
}

/// Builder for [`CheckpointCoordinatorConfiguration`], matching Flink's defaults.
#[derive(Clone, Debug)]
pub struct CheckpointCoordinatorConfigurationBuilder {
    checkpoint_interval: i64,
    checkpoint_timeout: i64,
    min_pause_between_checkpoints: i64,
    max_concurrent_checkpoints: i32,
    tolerable_checkpoint_failure_number: i32,
    checkpoint_retention_policy: CheckpointRetentionPolicy,
    is_exactly_once: bool,
    checkpoint_id_of_ignored_in_flight_data: i64,
    enable_checkpoints_after_tasks_finish: bool,
    random: fn(i64, i64) -> i64,
}

impl Default for CheckpointCoordinatorConfigurationBuilder {
    fn default() -> Self {
        Self {
            checkpoint_interval: MINIMAL_CHECKPOINT_TIME,
            checkpoint_timeout: MINIMAL_CHECKPOINT_TIME,
            min_pause_between_checkpoints: 0,
            max_concurrent_checkpoints: 1,
            tolerable_checkpoint_failure_number: 0,
            checkpoint_retention_policy: CheckpointRetentionPolicy::NeverRetainAfterTermination,
            is_exactly_once: true,
            checkpoint_id_of_ignored_in_flight_data: 0,
            enable_checkpoints_after_tasks_finish: false,
            random: system_random,
        }
    }
}

impl CheckpointCoordinatorConfigurationBuilder {
    pub fn set_checkpoint_interval(mut self, interval: i64) -> Self {
        self.checkpoint_interval = interval;
        self
    }

    pub fn set_checkpoint_timeout(mut self, timeout: i64) -> Self {
        self.checkpoint_timeout = timeout;
        self
    }

    /// The source of the initial triggering delay: a value in `[low, high)`. The default is the
    /// system's randomness (Flink's `ThreadLocalRandom.nextLong(low, high)`); a test injects a
    /// fixed one.
    pub fn set_random_source(mut self, random: fn(i64, i64) -> i64) -> Self {
        self.random = random;
        self
    }

    pub fn set_min_pause_between_checkpoints(mut self, pause: i64) -> Self {
        self.min_pause_between_checkpoints = pause;
        self
    }

    pub fn set_max_concurrent_checkpoints(mut self, concurrent: i32) -> Self {
        self.max_concurrent_checkpoints = concurrent;
        self
    }

    pub fn set_tolerable_checkpoint_failure_number(mut self, failures: i32) -> Self {
        self.tolerable_checkpoint_failure_number = failures;
        self
    }

    pub fn set_checkpoint_retention_policy(mut self, policy: CheckpointRetentionPolicy) -> Self {
        self.checkpoint_retention_policy = policy;
        self
    }

    pub fn set_exactly_once(mut self, exactly_once: bool) -> Self {
        self.is_exactly_once = exactly_once;
        self
    }

    pub fn set_checkpoint_id_of_ignored_in_flight_data(mut self, id: i64) -> Self {
        self.checkpoint_id_of_ignored_in_flight_data = id;
        self
    }

    pub fn set_enable_checkpoints_after_tasks_finish(mut self, enable: bool) -> Self {
        self.enable_checkpoints_after_tasks_finish = enable;
        self
    }

    pub fn build(self) -> CheckpointCoordinatorConfiguration {
        assert!(
            self.checkpoint_interval >= MINIMAL_CHECKPOINT_TIME
                && self.checkpoint_timeout >= MINIMAL_CHECKPOINT_TIME
                && self.min_pause_between_checkpoints >= 0
                && self.max_concurrent_checkpoints >= 1
                && self.tolerable_checkpoint_failure_number >= 0,
            "invalid checkpoint coordinator configuration"
        );
        let min_pause_between_checkpoints = self.min_pause_between_checkpoints.min(MAX_MIN_PAUSE);
        let checkpoint_interval = self.checkpoint_interval.max(min_pause_between_checkpoints);
        CheckpointCoordinatorConfiguration {
            checkpoint_interval,
            checkpoint_timeout: self.checkpoint_timeout,
            min_pause_between_checkpoints,
            max_concurrent_checkpoints: self.max_concurrent_checkpoints,
            tolerable_checkpoint_failure_number: self.tolerable_checkpoint_failure_number,
            checkpoint_retention_policy: self.checkpoint_retention_policy,
            is_exactly_once: self.is_exactly_once,
            checkpoint_id_of_ignored_in_flight_data: self.checkpoint_id_of_ignored_in_flight_data,
            enable_checkpoints_after_tasks_finish: self.enable_checkpoints_after_tasks_finish,
            random: self.random,
        }
    }
}

/// `ThreadLocalRandom.nextLong(low, high)`: a value in `[low, high)`.
fn system_random(low: i64, high: i64) -> i64 {
    use std::hash::{BuildHasher, Hasher};
    let draw = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    let span = (i128::from(high) - i128::from(low)).max(1) as u128;
    low + i64::try_from(u128::from(draw) % span).unwrap_or(0)
}
