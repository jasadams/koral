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
// Modified for Koral from flink-runtime runtime/jobgraph/
// SavepointRestoreSettingsTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.
// Mapping: testEqualsWithDifferentRestoreMode -> equals_with_different_restore_mode;
// testToConfigurationWritesExplicitlySetValues -> to_configuration_writes_explicit_values;
// testToConfigurationSkipsNonExplicitlySetValues ->
// to_configuration_skips_unset_values; testToConfigurationWithPartialExplicitSettings
// -> to_configuration_with_partial_settings; testNoneSettingsDoNotWriteAnything ->
// none_writes_nothing; testFromConfigurationWithAllValuesSet ->
// from_configuration_with_all_values; testFromConfigurationWithNoPath ->
// from_configuration_without_path; testFromConfigurationWithOnlyPath ->
// from_configuration_with_only_path; testFromConfigurationRoundTripPreservesExplicitlySetFlags
// -> round_trip_preserves_unset_flags.

use koral_connector_api::config::Configuration;
use koral_runtime::checkpoint::{RecoveryClaimMode, SavepointRestoreSettings};
use koral_runtime::options::state_recovery_options::{
    RESTORE_MODE, SAVEPOINT_IGNORE_UNCLAIMED_STATE, SAVEPOINT_PATH,
};

fn explicit(
    path: &str,
    allow: Option<bool>,
    mode: Option<RecoveryClaimMode>,
) -> SavepointRestoreSettings {
    SavepointRestoreSettings::for_path_with_allow_non_restored_state_and_recovery_claim_mode(
        path, allow, mode,
    )
}

#[test]
fn equals_with_different_restore_mode() {
    assert_ne!(
        explicit("/tmp", Some(false), Some(RecoveryClaimMode::Claim)),
        explicit("/tmp", Some(false), Some(RecoveryClaimMode::NoClaim))
    );
    // Explicitly setting a default is different from leaving it unset.
    assert_ne!(
        explicit("/tmp", Some(false), None),
        SavepointRestoreSettings::for_path("/tmp")
    );
    assert_ne!(
        explicit("/tmp", None, Some(RecoveryClaimMode::NoClaim)),
        SavepointRestoreSettings::for_path("/tmp")
    );
}

#[test]
fn to_configuration_writes_explicit_values() {
    let settings = explicit("/tmp/savepoint", Some(true), Some(RecoveryClaimMode::Claim));
    let mut configuration = Configuration::new();
    settings.to_configuration(&mut configuration).unwrap();
    assert_eq!(
        configuration.get(&SAVEPOINT_PATH).unwrap(),
        Some("/tmp/savepoint".to_owned())
    );
    assert_eq!(
        configuration
            .get(&SAVEPOINT_IGNORE_UNCLAIMED_STATE)
            .unwrap(),
        Some(true)
    );
    assert_eq!(
        configuration.get(&RESTORE_MODE).unwrap(),
        Some(RecoveryClaimMode::Claim)
    );
    assert_eq!(
        configuration
            .to_map()
            .get("execution.state-recovery.claim-mode")
            .unwrap(),
        "CLAIM"
    );
}

#[test]
fn to_configuration_skips_unset_values() {
    let mut configuration = Configuration::new();
    SavepointRestoreSettings::for_path("/tmp/savepoint")
        .to_configuration(&mut configuration)
        .unwrap();
    assert_eq!(
        configuration.get(&SAVEPOINT_PATH).unwrap(),
        Some("/tmp/savepoint".to_owned())
    );
    assert!(!configuration.contains_key(RESTORE_MODE.key()));
    assert!(!configuration.contains_key(SAVEPOINT_IGNORE_UNCLAIMED_STATE.key()));
}

#[test]
fn to_configuration_with_partial_settings() {
    let mut configuration = Configuration::new();
    explicit("/tmp/savepoint", None, Some(RecoveryClaimMode::Claim))
        .to_configuration(&mut configuration)
        .unwrap();
    assert_eq!(
        configuration.get(&RESTORE_MODE).unwrap(),
        Some(RecoveryClaimMode::Claim)
    );
    assert!(!configuration.contains_key(SAVEPOINT_IGNORE_UNCLAIMED_STATE.key()));

    let mut allow_only = Configuration::new();
    SavepointRestoreSettings::for_path_with_allow_non_restored_state("/tmp/s", false)
        .to_configuration(&mut allow_only)
        .unwrap();
    assert_eq!(
        allow_only.get(&SAVEPOINT_IGNORE_UNCLAIMED_STATE).unwrap(),
        Some(false)
    );
    assert!(!allow_only.contains_key(RESTORE_MODE.key()));
}

#[test]
fn none_writes_nothing() {
    let mut configuration = Configuration::new();
    SavepointRestoreSettings::none()
        .to_configuration(&mut configuration)
        .unwrap();
    assert!(configuration.key_set().is_empty());
}

#[test]
fn from_configuration_with_all_values() {
    let mut configuration = Configuration::new();
    configuration
        .set(&SAVEPOINT_PATH, "/tmp/savepoint".to_owned())
        .unwrap();
    configuration
        .set(&SAVEPOINT_IGNORE_UNCLAIMED_STATE, true)
        .unwrap();
    configuration
        .set(&RESTORE_MODE, RecoveryClaimMode::Claim)
        .unwrap();
    let settings = SavepointRestoreSettings::from_configuration(&configuration).unwrap();
    assert!(settings.restore_savepoint());
    assert_eq!(settings.restore_path(), Some("/tmp/savepoint"));
    assert!(settings.allow_non_restored_state());
    assert_eq!(settings.recovery_claim_mode(), RecoveryClaimMode::Claim);
}

#[test]
fn from_configuration_without_path() {
    let mut configuration = Configuration::new();
    configuration
        .set(&RESTORE_MODE, RecoveryClaimMode::Claim)
        .unwrap();
    let settings = SavepointRestoreSettings::from_configuration(&configuration).unwrap();
    assert!(!settings.restore_savepoint());
    assert_eq!(settings, SavepointRestoreSettings::none());
}

#[test]
fn from_configuration_with_only_path() {
    let mut configuration = Configuration::new();
    configuration
        .set(&SAVEPOINT_PATH, "/tmp/savepoint".to_owned())
        .unwrap();
    let settings = SavepointRestoreSettings::from_configuration(&configuration).unwrap();
    assert!(settings.restore_savepoint());
    assert_eq!(settings.restore_path(), Some("/tmp/savepoint"));
    assert!(!settings.allow_non_restored_state());
    assert_eq!(settings.recovery_claim_mode(), RecoveryClaimMode::NoClaim);
}

#[test]
fn round_trip_preserves_unset_flags() {
    let mut configuration = Configuration::new();
    configuration
        .set(&SAVEPOINT_PATH, "/tmp/savepoint".to_owned())
        .unwrap();
    let settings = SavepointRestoreSettings::from_configuration(&configuration).unwrap();
    let mut output = Configuration::new();
    settings.to_configuration(&mut output).unwrap();
    assert_eq!(
        output.get(&SAVEPOINT_PATH).unwrap(),
        Some("/tmp/savepoint".to_owned())
    );
    assert!(!output.contains_key(RESTORE_MODE.key()));
    assert!(!output.contains_key(SAVEPOINT_IGNORE_UNCLAIMED_STATE.key()));
}

#[test]
fn deprecated_keys_and_invalid_values() {
    let mut configuration = Configuration::new();
    configuration.set_string("execution.savepoint.path", "/old");
    configuration.set_string("execution.savepoint.ignore-unclaimed-state", "TRUE");
    configuration.set_string("execution.savepoint-restore-mode", "claim");
    let settings = SavepointRestoreSettings::from_configuration(&configuration).unwrap();
    assert_eq!(
        settings,
        explicit("/old", Some(true), Some(RecoveryClaimMode::Claim))
    );

    for (key, value, message) in [
        (
            "execution.state-recovery.claim-mode",
            "LEGACY",
            "Could not parse value 'LEGACY' for key 'execution.state-recovery.claim-mode'.",
        ),
        (
            "execution.state-recovery.ignore-unclaimed-state",
            "yes",
            "Could not parse value 'yes' for key 'execution.state-recovery.ignore-unclaimed-state'.",
        ),
    ] {
        let mut bad = Configuration::new();
        bad.set_string("execution.state-recovery.path", "/p");
        bad.set_string(key, value);
        assert_eq!(
            SavepointRestoreSettings::from_configuration(&bad)
                .unwrap_err()
                .to_string(),
            message
        );
    }
}

#[test]
fn display_matches_the_java_to_string() {
    assert_eq!(
        SavepointRestoreSettings::none().to_string(),
        "SavepointRestoreSettings.none()"
    );
    assert_eq!(
        SavepointRestoreSettings::for_path("/p").to_string(),
        "SavepointRestoreSettings.forPath(restorePath='/p', allowNonRestoredState=false, recoveryClaimMode=NO_CLAIM)"
    );
    assert_eq!(
        explicit("/p", Some(true), Some(RecoveryClaimMode::Claim)).to_string(),
        "SavepointRestoreSettings.forPath(restorePath='/p', allowNonRestoredState=true, recoveryClaimMode=CLAIM)"
    );
}
