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
// Modified for Koral from flink-runtime checkpoint value types at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use koral_runtime::checkpoint::value::DISABLED_CHECKPOINT_INTERVAL;
use koral_runtime::checkpoint::{
    CheckpointCoordinatorConfiguration, CheckpointException, CheckpointFailureReason,
    CheckpointProperties, CheckpointRetentionPolicy, CheckpointType, RecoveryClaimMode,
    SavepointRestoreSettings, SharingFilesStrategy,
};

/// Flink `CheckpointProperties.forUnclaimedSnapshot()`, field by field
/// (`CheckpointProperties.java:315-328`): not forced, a savepoint type,
/// every discard flag false, and unclaimed.
#[test]
fn unclaimed_snapshot_properties_match_the_pinned_fields() {
    let properties = CheckpointProperties::for_unclaimed_snapshot();
    assert!(!properties.force_checkpoint());
    assert!(properties.checkpoint_type().is_savepoint());
    assert!(!properties.discard_on_subsumed());
    assert!(!properties.discard_on_job_finished());
    assert!(!properties.discard_on_job_cancelled());
    assert!(!properties.discard_on_job_failed());
    assert!(!properties.discard_on_job_suspended());
    assert!(properties.is_unclaimed());
}

/// Every `SavepointRestoreSettings` constructor keeps its own arguments and
/// fills an omitted claim mode with `NO_CLAIM` (Flink's
/// `RecoveryClaimMode.DEFAULT`), never with `CLAIM`.
#[test]
fn savepoint_restore_settings_keep_their_arguments_and_default_to_no_claim() {
    let bare = SavepointRestoreSettings::for_path("file:/checkpoints/chk-1");
    assert_eq!(bare.restore_path(), Some("file:/checkpoints/chk-1"));
    assert!(!bare.allow_non_restored_state());
    assert_eq!(bare.recovery_claim_mode(), RecoveryClaimMode::NoClaim);

    let allow = SavepointRestoreSettings::for_path_with_allow_non_restored_state("file:/x", true);
    assert_eq!(allow.restore_path(), Some("file:/x"));
    assert!(allow.allow_non_restored_state());
    assert_eq!(
        allow.recovery_claim_mode(),
        RecoveryClaimMode::NoClaim,
        "the two-parameter constructor leaves the claim mode at the default"
    );

    let explicit =
        SavepointRestoreSettings::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
            "file:/y",
            Some(false),
            Some(RecoveryClaimMode::Claim),
        );
    assert_eq!(explicit.restore_path(), Some("file:/y"));
    assert!(!explicit.allow_non_restored_state());
    assert_eq!(explicit.recovery_claim_mode(), RecoveryClaimMode::Claim);
}

#[test]
fn checkpoint_properties_follow_the_retention_policy() {
    let never = CheckpointProperties::for_checkpoint(
        CheckpointRetentionPolicy::NeverRetainAfterTermination,
    );
    assert!(never.discard_on_subsumed());
    assert!(never.discard_on_job_finished());
    assert!(never.discard_on_job_cancelled());
    assert!(never.discard_on_job_failed());
    assert!(never.discard_on_job_suspended());

    let on_failure =
        CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::RetainOnFailure);
    assert!(on_failure.discard_on_job_finished());
    assert!(on_failure.discard_on_job_cancelled());
    assert!(!on_failure.discard_on_job_failed());
    assert!(on_failure.discard_on_job_suspended());

    let on_cancellation =
        CheckpointProperties::for_checkpoint(CheckpointRetentionPolicy::RetainOnCancellation);
    assert!(on_cancellation.discard_on_job_finished());
    assert!(!on_cancellation.discard_on_job_cancelled());
    assert!(!on_cancellation.discard_on_job_failed());
    assert!(!on_cancellation.discard_on_job_suspended());

    assert!(!never.force_checkpoint());
    assert!(!never.is_savepoint());
    assert!(!never.is_synchronous());
    assert!(!never.is_unclaimed());
    assert_eq!(never.checkpoint_type(), CheckpointType::CHECKPOINT);
}

#[test]
fn checkpoint_type_display_uses_upstream_names() {
    assert_eq!(
        CheckpointType::CHECKPOINT.to_string(),
        "CheckpointType{name='Checkpoint', sharingFilesStrategy=FORWARD_BACKWARD}"
    );
    assert_eq!(
        CheckpointType::FULL_CHECKPOINT.to_string(),
        "CheckpointType{name='Full Checkpoint', sharingFilesStrategy=FORWARD}"
    );
    assert_eq!(
        CheckpointType::FULL_CHECKPOINT.sharing_files_strategy(),
        SharingFilesStrategy::Forward
    );
}

#[test]
fn every_failure_reason_message_and_pre_flight_flag_matches_upstream() {
    use CheckpointFailureReason::*;
    let table: [(CheckpointFailureReason, &str, bool); 24] = [
        (
            PeriodicSchedulerShutdown,
            "Periodic checkpoint scheduler is shut down.",
            true,
        ),
        (
            TooManyCheckpointRequests,
            "The maximum number of queued checkpoint requests exceeded",
            true,
        ),
        (
            MinimumTimeBetweenCheckpoints,
            "The minimum time between checkpoints is still pending. Checkpoint will be triggered after the minimum time.",
            true,
        ),
        (
            NotAllRequiredTasksRunning,
            "Not all required tasks are currently running.",
            true,
        ),
        (
            IoException,
            "An Exception occurred while triggering the checkpoint. IO-problem detected.",
            true,
        ),
        (
            BlockingOutputExist,
            "Blocking output edge exists in running tasks.",
            true,
        ),
        (
            CheckpointAsyncException,
            "Asynchronous task checkpoint failed.",
            false,
        ),
        (
            ChannelStateSharedStreamException,
            "The checkpoint was aborted due to exception of other subtasks sharing the ChannelState file.",
            false,
        ),
        (
            CheckpointExpired,
            "Checkpoint expired before completing.",
            false,
        ),
        (CheckpointSubsumed, "Checkpoint has been subsumed.", false),
        (CheckpointDeclined, "Checkpoint was declined.", false),
        (
            CheckpointDeclinedTaskNotReady,
            "Checkpoint was declined (tasks not ready)",
            false,
        ),
        (
            CheckpointDeclinedTaskClosing,
            "Checkpoint was declined (task is closing)",
            false,
        ),
        (
            CheckpointDeclinedSubsumed,
            "Checkpoint was canceled because a barrier from newer checkpoint was received.",
            false,
        ),
        (
            CheckpointDeclinedOnCancellationBarrier,
            "Task received cancellation from one of its inputs",
            false,
        ),
        (
            CheckpointDeclinedInputEndOfStream,
            "Checkpoint was declined because one input stream is finished",
            false,
        ),
        (
            CheckpointCoordinatorShutdown,
            "CheckpointCoordinator shutdown.",
            false,
        ),
        (
            CheckpointCoordinatorSuspend,
            "Checkpoint Coordinator is suspending.",
            false,
        ),
        (JobFailoverRegion, "FailoverRegion is restarting.", false),
        (TaskFailure, "Task has failed.", false),
        (
            TaskCheckpointFailure,
            "Task local checkpoint failure.",
            false,
        ),
        (
            UnknownTaskCheckpointNotificationFailure,
            "Unknown task for the checkpoint to notify.",
            false,
        ),
        (
            FinalizeCheckpointFailure,
            "Failure to finalize checkpoint.",
            false,
        ),
        (
            TriggerCheckpointFailure,
            "Trigger checkpoint failure.",
            false,
        ),
    ];
    for (reason, message, pre_flight) in table {
        assert_eq!(reason.message(), message, "{reason:?}");
        assert_eq!(reason.is_pre_flight(), pre_flight, "{reason:?}");
    }
}

#[test]
fn checkpoint_exception_carries_the_reason_and_upstream_message() {
    let simple = CheckpointException::new(CheckpointFailureReason::CheckpointExpired);
    assert_eq!(
        simple.checkpoint_failure_reason(),
        CheckpointFailureReason::CheckpointExpired
    );
    assert_eq!(simple.to_string(), "Checkpoint expired before completing.");

    let with_context = CheckpointException::new_with_message(
        "Failed checkpoint 17.",
        CheckpointFailureReason::IoException,
    );
    assert_eq!(
        with_context.to_string(),
        "Failed checkpoint 17. Failure reason: An Exception occurred while triggering the \
         checkpoint. IO-problem detected."
    );
}

#[test]
fn checkpoint_configuration_builder_uses_upstream_defaults_and_validation() {
    let default = CheckpointCoordinatorConfiguration::builder().build();
    assert_eq!(default.checkpoint_interval(), 10);
    assert_eq!(default.checkpoint_timeout(), 10);
    assert_eq!(default.min_pause_between_checkpoints(), 0);
    assert_eq!(default.max_concurrent_checkpoints(), 1);
    assert_eq!(default.tolerable_checkpoint_failure_number(), 0);
    assert_eq!(
        default.checkpoint_retention_policy(),
        CheckpointRetentionPolicy::NeverRetainAfterTermination
    );
    assert!(default.is_exactly_once());
    assert!(default.is_checkpointing_enabled());
    assert!(default.is_periodic_checkpointing_configured());
    assert!(!default.is_enable_checkpoints_after_tasks_finish());

    let after_tasks_finish = CheckpointCoordinatorConfiguration::builder()
        .set_enable_checkpoints_after_tasks_finish(true)
        .build();
    assert!(after_tasks_finish.is_enable_checkpoints_after_tasks_finish());

    let raised = CheckpointCoordinatorConfiguration::builder()
        .set_checkpoint_interval(20)
        .set_min_pause_between_checkpoints(50)
        .build();
    assert_eq!(raised.checkpoint_interval(), 50);

    let at_least_once = CheckpointCoordinatorConfiguration::builder()
        .set_exactly_once(false)
        .build();
    assert!(!at_least_once.is_exactly_once());

    let disabled = CheckpointCoordinatorConfiguration::builder()
        .set_checkpoint_interval(DISABLED_CHECKPOINT_INTERVAL)
        .build();
    assert!(!disabled.is_checkpointing_enabled());
    assert!(!disabled.is_periodic_checkpointing_configured());

    let clamped = CheckpointCoordinatorConfiguration::builder()
        .set_min_pause_between_checkpoints(i64::MAX)
        .build();
    assert_eq!(
        clamped.min_pause_between_checkpoints(),
        365 * 24 * 60 * 60 * 1_000
    );
}

#[test]
#[should_panic(expected = "invalid checkpoint coordinator configuration")]
fn checkpoint_configuration_rejects_a_short_interval() {
    let _ = CheckpointCoordinatorConfiguration::builder()
        .set_checkpoint_interval(9)
        .build();
}

#[test]
#[should_panic(expected = "invalid checkpoint coordinator configuration")]
fn checkpoint_configuration_rejects_zero_concurrent_checkpoints() {
    let _ = CheckpointCoordinatorConfiguration::builder()
        .set_max_concurrent_checkpoints(0)
        .build();
}

#[test]
#[should_panic(expected = "invalid checkpoint coordinator configuration")]
fn checkpoint_configuration_rejects_a_negative_min_pause() {
    let _ = CheckpointCoordinatorConfiguration::builder()
        .set_min_pause_between_checkpoints(-1)
        .build();
}
