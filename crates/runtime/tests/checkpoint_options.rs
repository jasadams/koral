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
// Modified for Koral from flink-core configuration/CheckpointingOptionsTest.java,
// StateRecoveryOptions.java and CheckpointingOptions.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Mapping (CheckpointingOptionsTest):
// - testIsCheckpointingEnabled -> is_checkpointing_enabled_follows_the_interval.
//   Ported rows: empty configuration, zero, 5 seconds and 10 milliseconds. The
//   negative-interval row is skipped because Rust `Duration` is unsigned (a negative
//   configured value is rejected by the duration parser). The batch row is skipped
//   because the runtime mode is not ported; the streaming-with-interval,
//   streaming-without-interval and automatic rows reduce to the interval rows.
// - testGetCheckpointingMode, testIsUnalignedCheckpointEnabled,
//   testIsUnalignedCheckpointInterruptibleTimersEnabled,
//   testIsCheckpointingDuringRecoveryEnabled: skipped; the consistency-mode,
//   unaligned-checkpoint and checkpointing-during-recovery options have no consumer
//   in this crate and are not ported.

use koral_connector_api::config::{ConfigOption, Configuration};
use koral_runtime::checkpoint::{CheckpointRetentionPolicy, RecoveryClaimMode};
use koral_runtime::options::ExternalizedCheckpointRetention;
use koral_runtime::options::checkpointing_options as cp;
use koral_runtime::options::state_recovery_options as sr;
use std::time::Duration;

fn describe<T: Clone>(option: &ConfigOption<T>) -> (String, Option<String>, Vec<(String, bool)>) {
    (
        option.key().to_owned(),
        Configuration::new().get_value(option),
        option
            .fallback_keys()
            .iter()
            .map(|key| (key.key().to_owned(), key.is_deprecated()))
            .collect(),
    )
}

fn row<T: Clone>(option: &ConfigOption<T>, key: &str, default: Option<&str>, deprecated: &[&str]) {
    assert_eq!(
        describe(option),
        (
            key.to_owned(),
            default.map(str::to_owned),
            deprecated
                .iter()
                .map(|key| ((*key).to_owned(), true))
                .collect()
        ),
        "{key}"
    );
}

#[test]
fn keys_defaults_and_deprecated_keys() {
    row(
        &cp::CHECKPOINT_STORAGE,
        "execution.checkpointing.storage",
        None,
        &["state.checkpoint-storage"],
    );
    row(
        &cp::MAX_RETAINED_CHECKPOINTS,
        "execution.checkpointing.num-retained",
        Some("1"),
        &["state.checkpoints.num-retained"],
    );
    row(
        &cp::SAVEPOINT_DIRECTORY,
        "execution.checkpointing.savepoint-dir",
        None,
        &["state.savepoints.dir", "savepoints.state.backend.fs.dir"],
    );
    row(
        &cp::CHECKPOINTS_DIRECTORY,
        "execution.checkpointing.dir",
        None,
        &["state.checkpoints.dir", "state.backend.fs.checkpointdir"],
    );
    row(
        &cp::FS_SMALL_FILE_THRESHOLD,
        "execution.checkpointing.data-inline-threshold",
        Some("20 kb"),
        &[
            "state.storage.fs.memory-threshold",
            "state.backend.fs.memory-threshold",
        ],
    );
    row(
        &cp::FS_WRITE_BUFFER_SIZE,
        "execution.checkpointing.write-buffer-size",
        Some("4096"),
        &[
            "state.storage.fs.write-buffer-size",
            "state.backend.fs.write-buffer-size",
        ],
    );
    row(
        &cp::CHECKPOINTING_TIMEOUT,
        "execution.checkpointing.timeout",
        Some("PT10M"),
        &[],
    );
    row(
        &cp::MAX_CONCURRENT_CHECKPOINTS,
        "execution.checkpointing.max-concurrent-checkpoints",
        Some("1"),
        &[],
    );
    row(
        &cp::MIN_PAUSE_BETWEEN_CHECKPOINTS,
        "execution.checkpointing.min-pause",
        Some("PT0S"),
        &[],
    );
    row(
        &cp::TOLERABLE_FAILURE_NUMBER,
        "execution.checkpointing.tolerable-failed-checkpoints",
        Some("0"),
        &[],
    );
    row(
        &cp::EXTERNALIZED_CHECKPOINT_RETENTION,
        "execution.checkpointing.externalized-checkpoint-retention",
        Some("NO_EXTERNALIZED_CHECKPOINTS"),
        &[],
    );
    row(
        &cp::CHECKPOINTING_INTERVAL,
        "execution.checkpointing.interval",
        None,
        &[],
    );
    row(
        &cp::ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH,
        "execution.checkpointing.checkpoints-after-tasks-finish",
        Some("true"),
        &["execution.checkpointing.checkpoints-after-tasks-finish.enabled"],
    );
    row(
        &sr::SAVEPOINT_PATH,
        "execution.state-recovery.path",
        None,
        &["execution.savepoint.path"],
    );
    row(
        &sr::SAVEPOINT_IGNORE_UNCLAIMED_STATE,
        "execution.state-recovery.ignore-unclaimed-state",
        Some("false"),
        &["execution.savepoint.ignore-unclaimed-state"],
    );
    row(
        &sr::RESTORE_MODE,
        "execution.state-recovery.claim-mode",
        Some("NO_CLAIM"),
        &["execution.savepoint-restore-mode"],
    );
}

#[test]
fn deprecated_keys_are_resolved_in_declaration_order() {
    let mut configuration = Configuration::new();
    configuration.set_string("state.backend.fs.checkpointdir", "file:/b");
    assert_eq!(
        configuration.get(&cp::CHECKPOINTS_DIRECTORY).unwrap(),
        Some("file:/b".to_owned())
    );
    configuration.set_string("state.checkpoints.dir", "file:/a");
    assert_eq!(
        configuration.get(&cp::CHECKPOINTS_DIRECTORY).unwrap(),
        Some("file:/a".to_owned())
    );
    configuration.set_string("execution.checkpointing.dir", "file:/main");
    assert_eq!(
        configuration.get(&cp::CHECKPOINTS_DIRECTORY).unwrap(),
        Some("file:/main".to_owned())
    );
}

#[test]
fn is_checkpointing_enabled_follows_the_interval() {
    let enabled = |interval: Option<Duration>| {
        let mut configuration = Configuration::new();
        if let Some(interval) = interval {
            configuration
                .set(&cp::CHECKPOINTING_INTERVAL, interval)
                .unwrap();
        }
        cp::is_checkpointing_enabled(&configuration).unwrap()
    };
    assert!(!enabled(None));
    assert!(!enabled(Some(Duration::ZERO)));
    assert!(!enabled(Some(Duration::from_micros(999))));
    assert!(enabled(Some(Duration::from_millis(1))));
    assert!(enabled(Some(Duration::from_millis(10))));
    assert!(enabled(Some(Duration::from_secs(5))));

    let mut invalid = Configuration::new();
    invalid.set_string("execution.checkpointing.interval", "soon");
    assert!(
        cp::is_checkpointing_enabled(&invalid)
            .unwrap_err()
            .to_string()
            .starts_with("Could not parse value 'soon' for key 'execution.checkpointing.interval'")
    );
}

#[test]
fn file_system_options_resolve_their_deprecated_keys() {
    for (key, value) in [
        ("state.storage.fs.memory-threshold", "2kb"),
        ("state.backend.fs.memory-threshold", "2kb"),
    ] {
        let mut configuration = Configuration::new();
        configuration.set_string(key, value);
        assert_eq!(
            configuration
                .get(&cp::FS_SMALL_FILE_THRESHOLD)
                .unwrap()
                .unwrap()
                .get_bytes(),
            2048,
            "{key}"
        );
    }
    for key in [
        "state.storage.fs.write-buffer-size",
        "state.backend.fs.write-buffer-size",
    ] {
        let mut configuration = Configuration::new();
        configuration.set_string(key, "8192");
        assert_eq!(
            configuration.get(&cp::FS_WRITE_BUFFER_SIZE).unwrap(),
            Some(8192),
            "{key}"
        );
    }
    // The first declared deprecated key wins over the later one, and the current key
    // over both.
    let mut configuration = Configuration::new();
    configuration.set_string("state.backend.fs.memory-threshold", "3kb");
    configuration.set_string("state.storage.fs.memory-threshold", "2kb");
    assert_eq!(
        configuration
            .get(&cp::FS_SMALL_FILE_THRESHOLD)
            .unwrap()
            .unwrap()
            .get_bytes(),
        2048
    );
    configuration.set_string("execution.checkpointing.data-inline-threshold", "1kb");
    assert_eq!(
        configuration
            .get(&cp::FS_SMALL_FILE_THRESHOLD)
            .unwrap()
            .unwrap()
            .get_bytes(),
        1024
    );
}

#[test]
fn an_interval_beyond_long_milliseconds_overflows_like_to_millis() {
    let mut configuration = Configuration::new();
    configuration.set_string("execution.checkpointing.interval", "9223372036854775 s");
    assert!(cp::is_checkpointing_enabled(&configuration).unwrap());
    configuration.set_string("execution.checkpointing.interval", "9223372036854776 s");
    assert_eq!(
        cp::is_checkpointing_enabled(&configuration)
            .unwrap_err()
            .to_string(),
        "long overflow"
    );
}

#[test]
fn externalized_retention_maps_to_the_retention_policy() {
    for (retention, policy, name, delete) in [
        (
            ExternalizedCheckpointRetention::DeleteOnCancellation,
            CheckpointRetentionPolicy::RetainOnFailure,
            "DELETE_ON_CANCELLATION",
            true,
        ),
        (
            ExternalizedCheckpointRetention::RetainOnCancellation,
            CheckpointRetentionPolicy::RetainOnCancellation,
            "RETAIN_ON_CANCELLATION",
            false,
        ),
        (
            ExternalizedCheckpointRetention::NoExternalizedCheckpoints,
            CheckpointRetentionPolicy::NeverRetainAfterTermination,
            "NO_EXTERNALIZED_CHECKPOINTS",
            false,
        ),
    ] {
        assert_eq!(retention.retention_policy(), policy);
        assert_eq!(retention.delete_on_cancellation(), delete);
        let mut configuration = Configuration::new();
        configuration.set_string(
            "execution.checkpointing.externalized-checkpoint-retention",
            name.to_lowercase(),
        );
        assert_eq!(
            configuration
                .get(&cp::EXTERNALIZED_CHECKPOINT_RETENTION)
                .unwrap(),
            Some(retention)
        );
        configuration
            .set(&cp::EXTERNALIZED_CHECKPOINT_RETENTION, retention)
            .unwrap();
        assert_eq!(
            configuration.to_map()["execution.checkpointing.externalized-checkpoint-retention"],
            name
        );
    }
    let mut configuration = Configuration::new();
    configuration.set_string(
        "execution.checkpointing.externalized-checkpoint-retention",
        "KEEP",
    );
    assert_eq!(
        configuration
            .get(&cp::EXTERNALIZED_CHECKPOINT_RETENTION)
            .unwrap_err()
            .to_string(),
        "Could not parse value 'KEEP' for key 'execution.checkpointing.externalized-checkpoint-retention'."
    );
}

#[test]
fn recovery_claim_mode_names() {
    let mut configuration = Configuration::new();
    for (text, mode) in [
        ("CLAIM", RecoveryClaimMode::Claim),
        ("no_claim", RecoveryClaimMode::NoClaim),
    ] {
        configuration.set_string("execution.state-recovery.claim-mode", text);
        assert_eq!(configuration.get(&sr::RESTORE_MODE).unwrap(), Some(mode));
    }
    configuration
        .set(&sr::RESTORE_MODE, RecoveryClaimMode::NoClaim)
        .unwrap();
    assert_eq!(
        configuration.get_string("execution.state-recovery.claim-mode", ""),
        "NO_CLAIM"
    );
}

#[test]
fn memory_and_duration_options_parse_unit_text() {
    let mut configuration = Configuration::new();
    configuration.set_string("execution.checkpointing.data-inline-threshold", "900kb");
    configuration.set_string("execution.checkpointing.timeout", "2 min");
    assert_eq!(
        configuration
            .get(&cp::FS_SMALL_FILE_THRESHOLD)
            .unwrap()
            .unwrap()
            .get_bytes(),
        900 * 1024
    );
    assert_eq!(
        configuration.get(&cp::CHECKPOINTING_TIMEOUT).unwrap(),
        Some(Duration::from_secs(120))
    );
    configuration.set_string("execution.checkpointing.timeout", "-5 s");
    assert!(configuration.get(&cp::CHECKPOINTING_TIMEOUT).is_err());
}
