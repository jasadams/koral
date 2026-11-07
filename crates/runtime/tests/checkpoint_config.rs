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
// CheckpointConfigFromConfigurationTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d. A class named CheckpointConfigTest
// does not exist at the pinned revision.
//
// Mapping (testLoadingFromConfiguration and testNotOverridingIfNotSet, per spec row):
// - interval 10 s, timeout 12 s, max-concurrent 12, min-pause 1 s and tolerable
//   failures 12 -> spec_rows_load_from_configuration and
//   spec_rows_are_not_overridden_when_unset (one table of five rows).
// - retention RETAIN_ON_CANCELLATION -> externalized_retention_row.
// - the four checkpointing-mode rows and the two unaligned-checkpoint rows are
//   skipped: those settings have no consumer here and are not ported.

use koral_connector_api::config::Configuration;
use koral_runtime::checkpoint::checkpoint_config::CheckpointConfig;
use koral_runtime::options::ExternalizedCheckpointRetention;

struct Spec {
    file: &'static [(&'static str, &'static str)],
    set: fn(&mut CheckpointConfig, i64),
    get: fn(&CheckpointConfig) -> i64,
    value: i64,
    non_default: i64,
}

fn specs() -> Vec<Spec> {
    vec![
        Spec {
            file: &[("execution.checkpointing.interval", "10 s")],
            set: |config, v| config.set_checkpoint_interval(v),
            get: CheckpointConfig::get_checkpoint_interval,
            value: 10_000,
            non_default: 100,
        },
        Spec {
            file: &[("execution.checkpointing.timeout", "12 s")],
            set: |config, v| config.set_checkpoint_timeout(v),
            get: CheckpointConfig::get_checkpoint_timeout,
            value: 12_000,
            non_default: 100,
        },
        Spec {
            file: &[("execution.checkpointing.max-concurrent-checkpoints", "12")],
            set: |config, v| config.set_max_concurrent_checkpoints(v as i32),
            get: |config| i64::from(config.get_max_concurrent_checkpoints()),
            value: 12,
            non_default: 100,
        },
        Spec {
            file: &[("execution.checkpointing.min-pause", "1 s")],
            set: |config, v| config.set_min_pause_between_checkpoints(v),
            get: CheckpointConfig::get_min_pause_between_checkpoints,
            value: 1000,
            non_default: 100,
        },
        Spec {
            file: &[("execution.checkpointing.tolerable-failed-checkpoints", "12")],
            set: |config, v| config.set_tolerable_checkpoint_failure_number(v as i32),
            get: |config| i64::from(config.get_tolerable_checkpoint_failure_number()),
            value: 12,
            non_default: 100,
        },
    ]
}

fn configuration(entries: &[(&str, &str)]) -> Configuration {
    let mut configuration = Configuration::new();
    for (key, value) in entries {
        configuration.set_string(*key, *value);
    }
    configuration
}

#[test]
fn spec_rows_load_from_configuration() {
    for spec in specs() {
        let mut from_file = CheckpointConfig::new();
        from_file.configure(&configuration(spec.file)).unwrap();
        let mut from_setters = CheckpointConfig::new();
        (spec.set)(&mut from_setters, spec.value);
        assert_eq!(
            (spec.get)(&from_file),
            (spec.get)(&from_setters),
            "{:?}",
            spec.file
        );
        assert_eq!((spec.get)(&from_file), spec.value);
    }
}

#[test]
fn spec_rows_are_not_overridden_when_unset() {
    for spec in specs() {
        let mut config = CheckpointConfig::new();
        (spec.set)(&mut config, spec.non_default);
        config.configure(&Configuration::new()).unwrap();
        assert_eq!((spec.get)(&config), spec.non_default, "{:?}", spec.file);
    }
}

#[test]
fn externalized_retention_row() {
    let mut from_file = CheckpointConfig::new();
    from_file
        .configure(&configuration(&[(
            "execution.checkpointing.externalized-checkpoint-retention",
            "RETAIN_ON_CANCELLATION",
        )]))
        .unwrap();
    assert_eq!(
        from_file.get_externalized_checkpoint_retention(),
        ExternalizedCheckpointRetention::RetainOnCancellation
    );
    assert!(from_file.is_externalized_checkpoints_enabled());
    let mut config = CheckpointConfig::new();
    config.set_externalized_checkpoint_retention(
        ExternalizedCheckpointRetention::DeleteOnCancellation,
    );
    config.configure(&Configuration::new()).unwrap();
    assert_eq!(
        config.get_externalized_checkpoint_retention(),
        ExternalizedCheckpointRetention::DeleteOnCancellation
    );
}

#[test]
fn defaults_and_enabled_state() {
    let mut config = CheckpointConfig::new();
    assert_eq!(config.get_checkpoint_interval(), -1);
    assert!(!config.is_checkpointing_enabled());
    assert_eq!(config.get_checkpoint_timeout(), 600_000);
    assert_eq!(config.get_min_pause_between_checkpoints(), 0);
    assert_eq!(config.get_max_concurrent_checkpoints(), 1);
    assert_eq!(config.get_tolerable_checkpoint_failure_number(), 0);
    assert_eq!(
        config.get_externalized_checkpoint_retention(),
        ExternalizedCheckpointRetention::NoExternalizedCheckpoints
    );
    assert!(!config.is_externalized_checkpoints_enabled());
    config.set_checkpoint_interval(10);
    assert!(config.is_checkpointing_enabled());
    assert_eq!(
        config.to_configuration().to_map()["execution.checkpointing.interval"],
        "10 ms"
    );
    config.disable_checkpointing();
    assert_eq!(config.get_checkpoint_interval(), -1);
    assert!(config.to_configuration().to_map().is_empty());
}

#[test]
fn configure_applies_the_checkpoint_directory() {
    let mut config = CheckpointConfig::new();
    config
        .configure(&configuration(&[("state.checkpoints.dir", "file:/cp")]))
        .unwrap();
    assert_eq!(
        config.to_configuration().to_map()["execution.checkpointing.dir"],
        "file:/cp"
    );
}

fn panic_text(action: impl FnOnce() + std::panic::UnwindSafe) -> String {
    let payload = std::panic::catch_unwind(action).unwrap_err();
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}

#[test]
fn setters_panic_with_flink_messages() {
    for (action, message) in [
        (
            (|| CheckpointConfig::new().set_checkpoint_interval(9)) as fn(),
            "Checkpoint interval must be larger than or equal to 10 ms",
        ),
        (
            || CheckpointConfig::new().set_checkpoint_timeout(9),
            "Checkpoint timeout must be larger than or equal to 10 ms",
        ),
        (
            || CheckpointConfig::new().set_min_pause_between_checkpoints(-1),
            "Pause value must be zero or positive",
        ),
        (
            || CheckpointConfig::new().set_max_concurrent_checkpoints(0),
            "The maximum number of concurrent attempts must be at least one.",
        ),
        (
            || CheckpointConfig::new().set_tolerable_checkpoint_failure_number(-1),
            "The tolerable failure checkpoint number must be non-negative.",
        ),
    ] {
        assert_eq!(panic_text(action), message);
    }
    let mut config = CheckpointConfig::new();
    config.set_checkpoint_interval(10);
    config.set_checkpoint_timeout(10);
    config.set_min_pause_between_checkpoints(0);
    config.set_max_concurrent_checkpoints(1);
    config.set_tolerable_checkpoint_failure_number(0);
}

#[test]
fn configure_reports_invalid_values_without_panicking() {
    for (key, value, message) in [
        (
            "execution.checkpointing.interval",
            "9 ms",
            "Checkpoint interval must be larger than or equal to 10 ms",
        ),
        (
            "execution.checkpointing.interval",
            "5 s 3",
            "Could not parse value '5 s 3' for key 'execution.checkpointing.interval'.",
        ),
        (
            "execution.checkpointing.interval",
            "9223372036854775807 s",
            "long overflow",
        ),
        (
            "execution.checkpointing.timeout",
            "1 ms",
            "Checkpoint timeout must be larger than or equal to 10 ms",
        ),
        (
            "execution.checkpointing.max-concurrent-checkpoints",
            "0",
            "The maximum number of concurrent attempts must be at least one.",
        ),
        (
            "execution.checkpointing.max-concurrent-checkpoints",
            "many",
            "Could not parse value 'many' for key 'execution.checkpointing.max-concurrent-checkpoints'.",
        ),
        (
            "execution.checkpointing.tolerable-failed-checkpoints",
            "-1",
            "The tolerable failure checkpoint number must be non-negative.",
        ),
        (
            "execution.checkpointing.min-pause",
            "-1 s",
            "Could not parse value '-1 s' for key 'execution.checkpointing.min-pause'.",
        ),
        (
            "execution.checkpointing.externalized-checkpoint-retention",
            "forever",
            "Could not parse value 'forever' for key 'execution.checkpointing.externalized-checkpoint-retention'.",
        ),
    ] {
        let mut config = CheckpointConfig::new();
        let error = config
            .configure(&configuration(&[(key, value)]))
            .unwrap_err();
        assert_eq!(error.to_string(), message, "{key}={value}");
        assert!(config.to_configuration().to_map().is_empty());
    }
    // Boundaries accepted.
    let mut config = CheckpointConfig::new();
    config
        .configure(&configuration(&[
            ("execution.checkpointing.interval", "10 ms"),
            ("execution.checkpointing.timeout", "10 ms"),
            ("execution.checkpointing.max-concurrent-checkpoints", "1"),
            ("execution.checkpointing.min-pause", "0"),
            ("execution.checkpointing.tolerable-failed-checkpoints", "0"),
        ]))
        .unwrap();
    assert_eq!(config.get_checkpoint_interval(), 10);
}

#[test]
fn hostile_values_never_panic() {
    let alphabet: Vec<char> = "0123456789 .-+smsdh:,'\"é😀\0PT".chars().collect();
    let mut state = 0x1357_9bdf_2468_ace0u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..30_000 {
        let text: String = (0..(next() % 16))
            .map(|_| alphabet[(next() as usize) % alphabet.len()])
            .collect();
        let mut config = CheckpointConfig::new();
        let _ = config.configure(&configuration(&[
            ("execution.checkpointing.interval", &text),
            ("execution.checkpointing.timeout", &text),
            ("execution.checkpointing.min-pause", &text),
            ("execution.checkpointing.max-concurrent-checkpoints", &text),
            (
                "execution.checkpointing.tolerable-failed-checkpoints",
                &text,
            ),
            (
                "execution.checkpointing.externalized-checkpoint-retention",
                &text,
            ),
        ]));
        let _ = config.get_checkpoint_interval();
        let _ = config.get_checkpoint_timeout();
    }
}
