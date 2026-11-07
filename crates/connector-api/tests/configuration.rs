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
// Modified for Koral from flink-core tests ConfigOptionTest.java,
// ConfigurationTest.java, ConfigurationConversionsTest.java,
// DelegatingConfigurationTest.java, GlobalConfigurationTest.java and
// ConfigurationUtilsTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// `ConfigOptionsTest` and a standalone `FallbackKey` test class do not exist at
// the pin; ConfigOptions and FallbackKey behaviour is covered by
// ConfigOptionTest and the Configuration/ConfigurationConversions tests.
// ConfigurationUtilsTest and GlobalConfigurationTest are ported for their
// non-YAML, non-file-loading cases.
//
// Mapping:
// ConfigOptionTest:
// - testDeprecationFlagForDeprecatedKeys -> config_option_deprecation_flag_for_deprecated_keys.
// - testDeprecationFlagForFallbackKeys -> config_option_deprecation_flag_for_fallback_keys.
// - testDeprecationFlagForMixedAlternativeKeys -> config_option_mixed_alternative_keys.
// ConfigurationTest:
// - testConfigurationSerializationAndGetters -> configuration_string_map_round_trip_and_getters.
//   The binary IOReadableWritable format and byte[] values are deferred; the
//   string-map serialization and typed getters are covered.
// - testCopyConstructor -> configuration_copy_constructor.
// - testOptionWithDefault -> configuration_option_with_default.
// - testOptionWithNoDefault -> configuration_option_with_no_default.
// - testDeprecatedKeys -> configuration_deprecated_keys.
// - testFallbackKeys -> configuration_fallback_keys.
// - testFallbackAndDeprecatedKeys -> configuration_fallback_and_deprecated_keys.
// - testRemove -> configuration_remove_config.
// - testRemoveKey -> configuration_remove_key.
// - testShouldParseValidStringToEnum -> configuration_parse_valid_enum.
// - testShouldParseValidStringToEnumIgnoringCase -> configuration_parse_valid_enum_ignoring_case.
// - testThrowsExceptionIfTryingToParseInvalidStringForEnum -> configuration_invalid_enum_message.
// - testToMap -> configuration_to_map_uses_legacy_syntax (YAML strings are a recorded deviation).
// - testToFileWritableMap -> skipped: YAML escaping and file-writable output are deferred.
// - testMapNotContained -> configuration_map_not_contained.
// - testMapWithPrefix -> configuration_map_with_prefix.
// - testMapWithoutPrefix -> configuration_map_without_prefix.
// - testMapNonPrefixHasPrecedence -> configuration_map_exact_key_has_precedence.
// - testMapThatOverwritesPrefix -> configuration_map_set_removes_prefix.
// - testMapRemovePrefix -> configuration_map_remove_removes_prefix.
// - testListParserErrorDoesNotLeakSensitiveData -> configuration_list_error_hides_sensitive_value.
// - testMapParserErrorDoesNotLeakSensitiveData -> configuration_map_error_hides_sensitive_value.
// - testToStringDoesNotLeakSensitiveData -> configuration_display_hides_sensitive_value.
// - testGetWithOverrideDefault -> configuration_get_with_override_default.
// ReadableWritableConfigurationTest (testGetOptionalFromObject,
// testGetOptionalFromString, testGetDefaultValue, testGetOptionalDefaultValueOverride)
// -> readable_writable_specs, with legacy list/map strings replacing the YAML
// strings (YAML parsing is deferred).
// ConfigurationConversionsTest.testConversions -> configuration_conversions_table
// with all 77 parameter rows.
// DelegatingConfigurationTest:
// - testIfDelegatesImplementAllMethods -> skipped: Rust has no runtime reflection;
//   every public accessor is explicitly delegated and the behaviour tests cover it.
// - testDelegationConfigurationWithNullOrEmptyPrefix -> delegating_configuration_empty_prefix;
//   the null prefix case is unrepresentable in Rust.
// - testDelegationConfigurationWithPrefix -> delegating_configuration_with_prefix.
// - testDelegationConfigurationToMapConsistentWithAddAllToProperties ->
//   delegating_configuration_to_map_matches_filtered_backing (Properties are not
//   ported; the map and key views are compared directly).
// - testSetReturnsDelegatingConfiguration -> delegating_configuration_set_returns_self.
// - testGetWithOverrideDefault -> delegating_configuration_get_with_override_default.
// - testRemoveKeyOrConfig -> delegating_configuration_remove.
// GlobalConfigurationTest:
// - testConfigurationWithStandardYAML -> skipped: YAML/config-file loading is deferred.
// - testFailIfNull -> skipped: YAML/config-file loading is deferred.
// - testFailIfNotLoaded -> skipped: YAML/config-file loading is deferred.
// - testInvalidConfiguration -> skipped: YAML/config-file loading is deferred.
// - testInvalidStandardYamlFile -> skipped: YAML/config-file loading is deferred.
// - testHiddenKey -> global_configuration_hidden_key.
// - testAdditionalSensitiveKeys -> global_configuration_additional_sensitive_keys.
// ConfigurationUtilsTest:
// - testPropertiesToConfiguration -> configuration_utils_map_to_configuration
//   (Properties are not ported; the equivalent string map is used).
// - testStandardYamlSupportLegacyPattern -> configuration_utils_legacy_list_and_map.
// - testConvertConfigToWritableLinesAndFlattenYaml -> skipped: YAML/file output is deferred.
// - testConvertConfigToWritableLinesAndNoFlattenYaml -> skipped: YAML/file output is deferred.
// - testHideSensitiveValues -> configuration_utils_hide_sensitive_values.
// - testGetPrefixedKeyValuePairs -> configuration_utils_prefixed_key_value_pairs.
// - testConvertToString -> configuration_utils_convert_to_string (legacy list/map
//   syntax replaces the YAML strings).
// - testRandomTempDirectorySelection -> skipped: CoreOptions temporary-directory
//   options and random selection are outside this configuration surface.

use koral_connector_api::config::{
    ConfigEnum, ConfigOptions, Configuration, ConfigurationUtils, DelegatingConfiguration,
    GlobalConfiguration, MemorySize,
};
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq)]
enum TestEnum {
    Value1,
    Value2,
}

impl ConfigEnum for TestEnum {
    const VARIANTS: &'static [Self] = &[Self::Value1, Self::Value2];

    fn name(&self) -> &'static str {
        match self {
            Self::Value1 => "VALUE1",
            Self::Value2 => "VALUE2",
        }
    }
}

fn string_option(key: &str) -> koral_connector_api::config::ConfigOption<String> {
    ConfigOptions::key(key).string_type().no_default_value()
}

#[test]
fn config_option_deprecation_flag_for_deprecated_keys() {
    let option = ConfigOptions::key("key")
        .int_type()
        .default_value(0)
        .with_deprecated_keys(["deprecated1", "deprecated2"]);
    assert!(option.has_fallback_keys());
    assert!(option.fallback_keys().iter().all(|key| key.is_deprecated()));
}

#[test]
fn config_option_deprecation_flag_for_fallback_keys() {
    let option = ConfigOptions::key("key")
        .int_type()
        .default_value(0)
        .with_fallback_keys(["fallback1", "fallback2"]);
    assert!(option.has_fallback_keys());
    assert!(
        option
            .fallback_keys()
            .iter()
            .all(|key| !key.is_deprecated())
    );
}

#[test]
fn config_option_mixed_alternative_keys() {
    let option = ConfigOptions::key("key")
        .int_type()
        .default_value(0)
        .with_deprecated_keys(["deprecated1", "deprecated2"])
        .with_fallback_keys(["fallback1", "fallback2"]);
    let fallback: Vec<String> = option
        .fallback_keys()
        .iter()
        .filter(|key| !key.is_deprecated())
        .map(|key| key.key().to_owned())
        .collect();
    let deprecated: Vec<String> = option
        .fallback_keys()
        .iter()
        .filter(|key| key.is_deprecated())
        .map(|key| key.key().to_owned())
        .collect();
    assert_eq!(fallback.len(), 2);
    assert_eq!(deprecated.len(), 2);
    assert_eq!(
        fallback.into_iter().collect::<HashSet<_>>(),
        HashSet::from(["fallback1".to_owned(), "fallback2".to_owned()])
    );
    assert_eq!(
        deprecated.into_iter().collect::<HashSet<_>>(),
        HashSet::from(["deprecated1".to_owned(), "deprecated2".to_owned()])
    );
}

#[test]
fn configuration_copy_constructor() {
    let mut first = Configuration::new();
    first.set_string("theKey", "value");
    let mut second = first.clone();
    second.set_string("theKey", "another value");
    assert_eq!(first.get_string("theKey", ""), "value");
}

#[test]
fn configuration_option_with_default() {
    let mut configuration = Configuration::new();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("int-key"), 11)
        .unwrap();
    configuration.set_string("string-key", "abc");

    let present_string = ConfigOptions::key("string-key")
        .string_type()
        .default_value("my-beautiful-default".to_owned());
    let present_int = ConfigOptions::key("int-key").int_type().default_value(87);
    assert_eq!(
        configuration.get(&present_string).unwrap(),
        Some("abc".to_owned())
    );
    assert_eq!(
        configuration.get_value(&present_string),
        Some("abc".to_owned())
    );
    assert_eq!(configuration.get(&present_int).unwrap(), Some(11));
    assert_eq!(configuration.get_value(&present_int), Some("11".to_owned()));

    let string_default = ConfigOptions::key("test")
        .string_type()
        .default_value("my-beautiful-default".to_owned());
    let int_default = ConfigOptions::key("test2").int_type().default_value(87);
    assert_eq!(
        configuration.get_value(&string_default),
        Some("my-beautiful-default".to_owned())
    );
    assert_eq!(
        configuration.get(&string_default).unwrap(),
        Some("my-beautiful-default".to_owned())
    );
    assert_eq!(
        configuration
            .get_with_override_default(&string_default, "override".to_owned())
            .unwrap(),
        "override"
    );
    assert_eq!(configuration.get(&int_default).unwrap(), Some(87));
    assert_eq!(configuration.get_value(&int_default), Some("87".to_owned()));
}

#[test]
fn configuration_option_with_no_default() {
    let mut configuration = Configuration::new();
    configuration.set_string("string-key", "abc");
    let present = string_option("string-key");
    assert_eq!(configuration.get(&present).unwrap(), Some("abc".to_owned()));
    assert_eq!(configuration.get_value(&present), Some("abc".to_owned()));

    let missing = string_option("test");
    assert_eq!(configuration.get_value(&missing), None);
    assert_eq!(configuration.get(&missing).unwrap(), None);
    assert_eq!(
        configuration
            .get_with_override_default(&missing, "override".to_owned())
            .unwrap(),
        "override"
    );
}

#[test]
fn configuration_deprecated_keys() {
    let mut configuration = Configuration::new();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("the-key"), 11)
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("old-key"), 12)
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("older-key"), 13)
        .unwrap();

    let matches_first = ConfigOptions::key("the-key")
        .int_type()
        .default_value(-1)
        .with_deprecated_keys(["old-key", "older-key"]);
    let matches_second = ConfigOptions::key("does-not-exist")
        .int_type()
        .default_value(-1)
        .with_deprecated_keys(["old-key", "older-key"]);
    let matches_third = ConfigOptions::key("does-not-exist")
        .int_type()
        .default_value(-1)
        .with_deprecated_keys(["foo", "older-key"]);
    let not_contained = ConfigOptions::key("does-not-exist")
        .int_type()
        .default_value(-1)
        .with_deprecated_keys(["not-there", "also-not-there"]);

    assert_eq!(configuration.get(&matches_first).unwrap(), Some(11));
    assert_eq!(configuration.get(&matches_second).unwrap(), Some(12));
    assert_eq!(configuration.get(&matches_third).unwrap(), Some(13));
    assert_eq!(configuration.get(&not_contained).unwrap(), Some(-1));
}

#[test]
fn configuration_fallback_keys() {
    let mut configuration = Configuration::new();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("the-key"), 11)
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("old-key"), 12)
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("older-key"), 13)
        .unwrap();

    let matches_first = ConfigOptions::key("the-key")
        .int_type()
        .default_value(-1)
        .with_fallback_keys(["old-key", "older-key"]);
    let matches_second = ConfigOptions::key("does-not-exist")
        .int_type()
        .default_value(-1)
        .with_fallback_keys(["old-key", "older-key"]);
    let matches_third = ConfigOptions::key("does-not-exist")
        .int_type()
        .default_value(-1)
        .with_fallback_keys(["foo", "older-key"]);
    let not_contained = ConfigOptions::key("does-not-exist")
        .int_type()
        .default_value(-1)
        .with_fallback_keys(["not-there", "also-not-there"]);

    assert_eq!(configuration.get(&matches_first).unwrap(), Some(11));
    assert_eq!(configuration.get(&matches_second).unwrap(), Some(12));
    assert_eq!(configuration.get(&matches_third).unwrap(), Some(13));
    assert_eq!(configuration.get(&not_contained).unwrap(), Some(-1));
}

#[test]
fn configuration_fallback_and_deprecated_keys() {
    let fallback = ConfigOptions::key("fallback").int_type().default_value(-1);
    let deprecated = ConfigOptions::key("deprecated")
        .int_type()
        .default_value(-1);
    let main = ConfigOptions::key("main")
        .int_type()
        .default_value(-1)
        .with_fallback_keys([fallback.key()])
        .with_deprecated_keys([deprecated.key()]);

    let mut fallback_configuration = Configuration::new();
    fallback_configuration.set(&fallback, 1).unwrap();
    assert_eq!(fallback_configuration.get(&main).unwrap(), Some(1));

    let mut deprecated_configuration = Configuration::new();
    deprecated_configuration.set(&deprecated, 2).unwrap();
    assert_eq!(deprecated_configuration.get(&main).unwrap(), Some(2));

    let reversed = ConfigOptions::key("main")
        .int_type()
        .default_value(-1)
        .with_deprecated_keys([deprecated.key()])
        .with_fallback_keys([fallback.key()]);
    let mut both = Configuration::new();
    both.set(&fallback, 1).unwrap();
    both.set(&deprecated, 2).unwrap();
    assert_eq!(both.get(&main).unwrap(), Some(1));
    assert_eq!(both.get(&reversed).unwrap(), Some(1));
}

#[test]
fn configuration_remove_config() {
    let mut configuration = Configuration::new();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("a"), 1)
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("b"), 2)
        .unwrap();

    let valid = ConfigOptions::key("a").int_type().default_value(-1);
    let deprecated = ConfigOptions::key("c")
        .int_type()
        .default_value(-1)
        .with_deprecated_keys(["d", "b"]);
    let unexisted = ConfigOptions::key("e")
        .int_type()
        .default_value(-1)
        .with_deprecated_keys(["f", "g", "j"]);

    assert_eq!(configuration.key_set().len(), 2);
    assert!(configuration.remove_config(&valid));
    assert_eq!(configuration.key_set().len(), 1);
    assert!(configuration.remove_config(&deprecated));
    assert_eq!(configuration.key_set().len(), 0);
    assert!(!configuration.remove_config(&unexisted));
}

#[test]
fn configuration_remove_key() {
    let mut configuration = Configuration::new();
    let key1 = "a.b";
    let key2 = "c.d";
    configuration
        .set(&ConfigurationUtils::get_int_config_option(key1), 42)
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_int_config_option(key2), 44)
        .unwrap();
    let f1_option = ConfigurationUtils::get_int_config_option(format!("{key2}.f1"));
    configuration.set(&f1_option, 44).unwrap();
    let f2_option = ConfigurationUtils::get_int_config_option(format!("{key2}.f2"));
    configuration.set(&f2_option, 44).unwrap();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("e.f"), 1337)
        .unwrap();

    assert!(!configuration.remove_key("not-existing-key"));
    assert!(configuration.remove_key(key1));
    assert!(!configuration.contains_key(key1));
    assert!(configuration.remove_key(key2));
    assert_eq!(configuration.key_set(), HashSet::from(["e.f".to_owned()]));
}

#[test]
fn configuration_parse_valid_enum() {
    let mut configuration = Configuration::new();
    configuration.set_string("test-string-key", TestEnum::Value1.name());
    let option = string_option("test-string-key");
    assert_eq!(
        configuration.get_enum::<TestEnum>(&option).unwrap(),
        TestEnum::Value1
    );
}

#[test]
fn configuration_parse_valid_enum_ignoring_case() {
    let mut configuration = Configuration::new();
    configuration.set_string("test-string-key", "value1");
    let option = string_option("test-string-key");
    assert_eq!(
        configuration.get_enum::<TestEnum>(&option).unwrap(),
        TestEnum::Value1
    );
}

#[test]
fn configuration_invalid_enum_message() {
    let mut configuration = Configuration::new();
    configuration.set_string("test-string-key", "InvalidValueForTestEnum");
    let option = string_option("test-string-key");
    assert_eq!(
        configuration
            .get_enum::<TestEnum>(&option)
            .unwrap_err()
            .to_string(),
        "Value for config option test-string-key must be one of [VALUE1, VALUE2] (was InvalidValueForTestEnum)"
    );
}

#[test]
fn configuration_to_map_uses_legacy_syntax() {
    let mut configuration = Configuration::new();
    let list_option = ConfigOptions::key("test-list-key")
        .string_type()
        .as_list()
        .no_default_value();
    configuration
        .set(
            &list_option,
            vec![
                "value1".to_owned(),
                "value2".to_owned(),
                "value3".to_owned(),
            ],
        )
        .unwrap();
    let map_option = ConfigOptions::key("test-map-key")
        .map_type()
        .no_default_value();
    configuration
        .set(
            &map_option,
            HashMap::from([
                ("key1".to_owned(), "value1".to_owned()),
                ("key2".to_owned(), "value2".to_owned()),
            ]),
        )
        .unwrap();
    let duration_option = ConfigOptions::key("test-duration-key")
        .duration_type()
        .no_default_value();
    configuration
        .set(&duration_option, Duration::from_millis(3000))
        .unwrap();

    let map = configuration.to_map();
    assert_eq!(map.get("test-list-key").unwrap(), "value1;value2;value3");
    assert_eq!(map.get("test-map-key").unwrap(), "key1:value1,key2:value2");
    assert_eq!(map.get("test-duration-key").unwrap(), "3 s");
}

#[test]
fn configuration_string_map_golden_and_round_trip() {
    let mut configuration = Configuration::new();
    configuration.set_string("plain", "*");
    configuration
        .set(&ConfigurationUtils::get_int_config_option("number"), 1)
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_boolean_config_option("flag"), true)
        .unwrap();
    let list = ConfigOptions::key("list")
        .string_type()
        .as_list()
        .no_default_value();
    configuration
        .set(&list, vec!["a;b".to_owned(), "c".to_owned()])
        .unwrap();
    let map = ConfigOptions::key("map").map_type().no_default_value();
    configuration
        .set(
            &map,
            HashMap::from([
                ("key".to_owned(), "value".to_owned()),
                ("10".to_owned(), "20".to_owned()),
            ]),
        )
        .unwrap();

    let strings = configuration.to_map();
    assert_eq!(strings.get("plain").unwrap(), "*");
    assert_eq!(strings.get("number").unwrap(), "1");
    assert_eq!(strings.get("flag").unwrap(), "true");
    assert_eq!(strings.get("list").unwrap(), "'a;b';c");
    assert_eq!(strings.get("map").unwrap(), "10:20,key:value");

    let restored = Configuration::from_map(strings);
    assert_eq!(restored.to_map(), configuration.to_map());
    assert_eq!(
        restored.get(&list).unwrap(),
        Some(vec!["a;b".to_owned(), "c".to_owned()])
    );
    assert_eq!(
        restored.get(&map).unwrap(),
        Some(configuration.get(&map).unwrap().unwrap())
    );
}

#[test]
#[allow(clippy::approx_constant)]
fn configuration_string_map_round_trip_and_getters() {
    let mut original = Configuration::new();
    original.set_string("mykey", "myvalue");
    original
        .set(&ConfigurationUtils::get_int_config_option("mynumber"), 100)
        .unwrap();
    original
        .set(
            &ConfigurationUtils::get_long_config_option("longvalue"),
            478_236_947_162_389_746,
        )
        .unwrap();
    original
        .set(
            &ConfigurationUtils::get_float_config_option("PI"),
            3.1415926_f32,
        )
        .unwrap();
    original
        .set(
            &ConfigurationUtils::get_double_config_option("E"),
            std::f64::consts::E,
        )
        .unwrap();
    original
        .set(
            &ConfigurationUtils::get_boolean_config_option("shouldbetrue"),
            true,
        )
        .unwrap();

    let copy = Configuration::from_map(original.to_map());
    assert_eq!(copy.get_string("mykey", "null"), "myvalue");
    assert_eq!(
        copy.get_with_override_default(&ConfigurationUtils::get_int_config_option("mynumber"), 0)
            .unwrap(),
        100
    );
    assert_eq!(
        copy.get_with_override_default(&ConfigurationUtils::get_long_config_option("longvalue"), 0)
            .unwrap(),
        478_236_947_162_389_746
    );
    assert_eq!(
        copy.get_with_override_default(&ConfigurationUtils::get_float_config_option("PI"), 0.0)
            .unwrap(),
        3.1415926_f32
    );
    assert_eq!(
        copy.get_with_override_default(&ConfigurationUtils::get_double_config_option("E"), 0.0)
            .unwrap(),
        std::f64::consts::E
    );
    assert!(
        copy.get_with_override_default(
            &ConfigurationUtils::get_boolean_config_option("shouldbetrue"),
            false
        )
        .unwrap()
    );
    assert_eq!(copy, original);
    assert_eq!(copy.key_set(), original.key_set());
    let mut original_hash = DefaultHasher::new();
    original.hash(&mut original_hash);
    let mut copy_hash = DefaultHasher::new();
    copy.hash(&mut copy_hash);
    assert_eq!(original_hash.finish(), copy_hash.finish());
}

#[test]
fn configuration_map_not_contained() {
    let configuration = Configuration::new();
    let option = ConfigOptions::key("test-map-key")
        .map_type()
        .no_default_value();
    assert_eq!(configuration.get_optional(&option).unwrap(), None);
    assert!(!configuration.contains(&option));
}

#[test]
fn configuration_map_with_prefix() {
    let mut configuration = Configuration::new();
    configuration.set_string("test-map-key.prop1", "value1");
    configuration
        .set(
            &ConfigurationUtils::get_int_config_option("test-map-key.prop2"),
            12,
        )
        .unwrap();
    let option = ConfigOptions::key("test-map-key")
        .map_type()
        .no_default_value();
    assert_eq!(
        configuration.get(&option).unwrap(),
        Some(HashMap::from([
            ("prop1".to_owned(), "value1".to_owned()),
            ("prop2".to_owned(), "12".to_owned()),
        ]))
    );
    assert!(configuration.contains(&option));
}

#[test]
fn configuration_map_without_prefix() {
    let mut configuration = Configuration::new();
    let expected = HashMap::from([
        ("prop1".to_owned(), "value1".to_owned()),
        ("prop2".to_owned(), "12".to_owned()),
    ]);
    let option = ConfigOptions::key("test-map-key")
        .map_type()
        .no_default_value();
    configuration.set(&option, expected.clone()).unwrap();
    assert_eq!(configuration.get(&option).unwrap(), Some(expected));
    assert!(configuration.contains(&option));
}

#[test]
fn configuration_map_exact_key_has_precedence() {
    let mut configuration = Configuration::new();
    let expected = HashMap::from([
        ("prop1".to_owned(), "value1".to_owned()),
        ("prop2".to_owned(), "12".to_owned()),
    ]);
    let option = ConfigOptions::key("test-map-key")
        .map_type()
        .no_default_value();
    configuration.set(&option, expected.clone()).unwrap();
    configuration.set_string("test-map-key.prop1", "value1");
    assert_eq!(configuration.get(&option).unwrap(), Some(expected));
    assert!(configuration.contains(&option));
    assert!(configuration.contains_key("test-map-key.prop1"));
}

#[test]
fn configuration_map_set_removes_prefix() {
    let mut configuration = Configuration::new();
    configuration.set_string("test-map-key.prop1", "value1");
    let option = ConfigOptions::key("test-map-key")
        .map_type()
        .no_default_value();
    configuration
        .set(
            &option,
            HashMap::from([
                ("prop1".to_owned(), "value1".to_owned()),
                ("prop2".to_owned(), "12".to_owned()),
            ]),
        )
        .unwrap();
    assert!(configuration.contains(&option));
    assert!(!configuration.contains_key("test-map-key.prop1"));
}

#[test]
fn configuration_map_remove_removes_prefix() {
    let mut configuration = Configuration::new();
    configuration.set_string("test-map-key.prop1", "value1");
    let option = ConfigOptions::key("test-map-key")
        .map_type()
        .no_default_value();
    configuration.remove_config(&option);
    assert!(!configuration.contains(&option));
    assert!(!configuration.contains_key("test-map-key.prop1"));
    assert!(!configuration.contains_key("test-map-key.prop2"));
}

#[test]
fn configuration_list_error_hides_sensitive_value() {
    let secret = ConfigOptions::key("secret")
        .string_type()
        .as_list()
        .no_default_value();
    assert!(GlobalConfiguration::is_sensitive(secret.key(), &[]));
    let mut configuration = Configuration::new();
    configuration.set_string("secret", "'secret_value");
    let error = configuration.get(&secret).unwrap_err();
    assert_eq!(error.to_string(), "Could not parse value for key 'secret'.");
    assert!(!error.to_string().contains("secret_value"));
}

#[test]
fn configuration_map_error_hides_sensitive_value() {
    let secret = ConfigOptions::key("secret").map_type().no_default_value();
    assert!(GlobalConfiguration::is_sensitive(secret.key(), &[]));
    let mut configuration = Configuration::new();
    configuration.set_string("secret", "secret_value");
    let error = configuration.get(&secret).unwrap_err();
    assert_eq!(error.to_string(), "Could not parse value for key 'secret'.");
    assert!(!error.to_string().contains("secret_value"));
}

#[test]
fn configuration_display_hides_sensitive_value() {
    let secret = ConfigOptions::key("secret").map_type().no_default_value();
    assert!(GlobalConfiguration::is_sensitive(secret.key(), &[]));
    let mut configuration = Configuration::new();
    configuration.set_string("secret", "secret_value");
    assert!(!configuration.to_string().contains("secret_value"));
    assert!(
        configuration
            .to_string()
            .contains(GlobalConfiguration::HIDDEN_CONTENT)
    );
}

#[test]
fn configuration_get_with_override_default() {
    let mut configuration = Configuration::new();
    let integer_without_default = ConfigOptions::key("integer.key0")
        .int_type()
        .no_default_value();
    assert_eq!(
        configuration
            .get_with_override_default(&integer_without_default, 2)
            .unwrap(),
        2
    );
    configuration.set(&integer_without_default, 3).unwrap();
    assert_eq!(
        configuration
            .get_with_override_default(&integer_without_default, 2)
            .unwrap(),
        3
    );

    let integer_with_default = ConfigOptions::key("integer.key1")
        .int_type()
        .default_value(4);
    assert_eq!(
        configuration
            .get_with_override_default(&integer_with_default, 5)
            .unwrap(),
        5
    );
    configuration.set(&integer_with_default, 6).unwrap();
    assert_eq!(
        configuration
            .get_with_override_default(&integer_with_default, 5)
            .unwrap(),
        6
    );

    let string_without_default = ConfigOptions::key("string.key0")
        .string_type()
        .no_default_value();
    assert_eq!(
        configuration
            .get_with_override_default(&string_without_default, "a".to_owned())
            .unwrap(),
        "a"
    );
    configuration
        .set(&string_without_default, "b".to_owned())
        .unwrap();
    assert_eq!(
        configuration
            .get_with_override_default(&string_without_default, "a".to_owned())
            .unwrap(),
        "b"
    );

    let string_with_default = ConfigOptions::key("string.key1")
        .string_type()
        .default_value("c".to_owned());
    assert_eq!(
        configuration
            .get_with_override_default(&string_with_default, "d".to_owned())
            .unwrap(),
        "d"
    );
    configuration
        .set(&string_with_default, "e".to_owned())
        .unwrap();
    assert_eq!(
        configuration
            .get_with_override_default(&string_with_default, "d".to_owned())
            .unwrap(),
        "e"
    );
}

#[test]
fn delegating_configuration_empty_prefix() {
    let mut backing = Configuration::new();
    backing.set_string("test-key", "value");
    let delegating = DelegatingConfiguration::new(backing.clone(), "");
    assert_eq!(backing.key_set(), delegating.key_set());
}

#[test]
fn delegating_configuration_with_prefix() {
    let prefix = "pref-";
    let mut backing = Configuration::new();
    backing.set_string(format!("{prefix}key"), "value");
    let delegating = DelegatingConfiguration::new(backing, prefix);
    assert_eq!(delegating.key_set(), HashSet::from(["key".to_owned()]));

    let mut other_backing = Configuration::new();
    other_backing.set_string("test-key", "value");
    let delegating = DelegatingConfiguration::new(other_backing, prefix);
    assert!(delegating.key_set().is_empty());
}

#[test]
fn delegating_configuration_to_map_matches_filtered_backing() {
    let mut configuration = Configuration::new();
    configuration.set_string("k0", "v0");
    configuration.set_string("prefix.k1", "v1");
    configuration.set_string("prefix.prefix.k2", "v2");
    configuration.set_string("k3.prefix.prefix.k3", "v3");
    let delegating = DelegatingConfiguration::new(configuration, "prefix.");
    assert_eq!(
        delegating.to_map(),
        HashMap::from([
            ("k1".to_owned(), "v1".to_owned()),
            ("prefix.k2".to_owned(), "v2".to_owned()),
        ])
    );
}

#[test]
fn delegating_configuration_set_returns_self() {
    let configuration = Configuration::new();
    let mut delegating = DelegatingConfiguration::new(configuration, "prefix.");
    let option = ConfigOptions::key("default.parallelism")
        .int_type()
        .default_value(1);
    let pointer_before = &mut delegating as *mut DelegatingConfiguration;
    let pointer_after = delegating.set(&option, 1).unwrap() as *mut DelegatingConfiguration;
    assert_eq!(pointer_before, pointer_after);
}

#[test]
fn delegating_configuration_get_with_override_default() {
    let mut original = Configuration::new();

    let integer = ConfigOptions::key("integer.key")
        .int_type()
        .no_default_value();
    original.set(&integer, 1).unwrap();
    let mut delegating = DelegatingConfiguration::new(original.clone(), "prefix.");
    assert_eq!(
        delegating.get_with_override_default(&integer, 2).unwrap(),
        2
    );
    delegating.set(&integer, 3).unwrap();
    assert_eq!(
        delegating.get_with_override_default(&integer, 2).unwrap(),
        3
    );

    let float = ConfigOptions::key("float.key")
        .float_type()
        .no_default_value();
    original.set(&float, 4.0).unwrap();
    delegating = DelegatingConfiguration::new(original.clone(), "prefix.");
    assert_eq!(
        delegating.get_with_override_default(&float, 5.0).unwrap(),
        5.0
    );
    delegating.set(&float, 6.0).unwrap();
    assert_eq!(
        delegating.get_with_override_default(&float, 5.0).unwrap(),
        6.0
    );

    let double = ConfigOptions::key("double.key")
        .double_type()
        .no_default_value();
    original.set(&double, 7.0).unwrap();
    delegating = DelegatingConfiguration::new(original.clone(), "prefix.");
    assert_eq!(
        delegating.get_with_override_default(&double, 8.0).unwrap(),
        8.0
    );
    delegating.set(&double, 9.0).unwrap();
    assert_eq!(
        delegating.get_with_override_default(&double, 8.0).unwrap(),
        9.0
    );

    let long = ConfigOptions::key("long.key")
        .long_type()
        .no_default_value();
    original.set(&long, 10).unwrap();
    delegating = DelegatingConfiguration::new(original.clone(), "prefix.");
    assert_eq!(delegating.get_with_override_default(&long, 11).unwrap(), 11);
    delegating.set(&long, 12).unwrap();
    assert_eq!(delegating.get_with_override_default(&long, 11).unwrap(), 12);

    let boolean = ConfigOptions::key("boolean.key")
        .boolean_type()
        .no_default_value();
    original.set(&boolean, false).unwrap();
    delegating = DelegatingConfiguration::new(original.clone(), "prefix.");
    assert!(
        delegating
            .get_with_override_default(&boolean, true)
            .unwrap()
    );
    delegating.set(&boolean, false).unwrap();
    assert!(
        !delegating
            .get_with_override_default(&boolean, true)
            .unwrap()
    );
}

#[test]
fn delegating_configuration_remove() {
    let original = Configuration::new();
    let mut delegating = DelegatingConfiguration::new(original, "prefix.");
    let option = ConfigOptions::key("integer.key")
        .int_type()
        .no_default_value();

    delegating.set(&option, 0).unwrap();
    assert_eq!(delegating.get(&option).unwrap(), Some(0));
    assert!(delegating.remove_config(&option));
    assert_eq!(delegating.get_optional(&option).unwrap(), None);

    delegating.set(&option, 0).unwrap();
    assert_eq!(
        delegating.get_with_override_default(&option, -1).unwrap(),
        0
    );
    assert!(delegating.remove_key(option.key()));
    assert_eq!(delegating.get_optional(&option).unwrap(), None);
}

#[test]
fn global_configuration_hidden_key() {
    for key in [
        "password123",
        "123pasSword",
        "PasSword",
        "Secret",
        "polaris.client-secret",
        "client-secret",
        "service-key-json",
        "auth.basic.password",
        "auth.basic.token",
        "avro-confluent.basic-auth.user-info",
        "key.avro-confluent.basic-auth.user-info",
        "value.avro-confluent.basic-auth.user-info",
        "kafka.jaas.config",
        "properties.ssl.truststore.password",
        "properties.ssl.keystore.password",
        "fs.azure.account.key.storageaccount123456.core.windows.net",
        "metrics.reporter.dghttp.apikey",
        "s3.access-key",
        "fs.s3a.access.key",
        "s3.access.key",
        "fs.oss.accessKeyId",
        "fs.oss.accesskey",
    ] {
        assert!(
            GlobalConfiguration::is_sensitive(key, &[]),
            "expected sensitive key {key}"
        );
    }
    assert!(!GlobalConfiguration::is_sensitive("Hello", &[]));
}

#[test]
fn global_configuration_additional_sensitive_keys() {
    let additional = vec![
        "my.custom.credential".to_owned(),
        "VENDOR_TOKEN_ID".to_owned(),
    ];
    assert!(GlobalConfiguration::is_sensitive(
        "my.custom.credential",
        &additional
    ));
    assert!(GlobalConfiguration::is_sensitive(
        "prefix.my.custom.credential.suffix",
        &additional
    ));
    assert!(GlobalConfiguration::is_sensitive(
        "vendor_token_id",
        &additional
    ));
    assert!(GlobalConfiguration::is_sensitive("password", &[]));
    assert!(!GlobalConfiguration::is_sensitive(
        "unrelated.key",
        &additional
    ));
}

#[test]
fn configuration_utils_map_to_configuration() {
    let map: HashMap<String, String> = (0..10)
        .map(|index| (format!("key{index}"), format!("value{index}")))
        .collect();
    let configuration = ConfigurationUtils::create_configuration(map.clone());
    for (key, value) in &map {
        assert_eq!(configuration.get_string(key, ""), *value);
    }
    assert_eq!(configuration.to_map().len(), map.len());
}

#[test]
fn configuration_utils_legacy_list_and_map() {
    let mut configuration = Configuration::new();
    configuration.set_string("listKey", "a;b;c");
    configuration.set_string("mapKey", "k1:v1,k2:v2");
    assert_eq!(
        configuration
            .get(
                &ConfigOptions::key("listKey")
                    .string_type()
                    .as_list()
                    .no_default_value()
            )
            .unwrap(),
        Some(vec!["a".to_owned(), "b".to_owned(), "c".to_owned()])
    );
    assert_eq!(
        configuration
            .get(&ConfigOptions::key("mapKey").map_type().no_default_value())
            .unwrap(),
        Some(HashMap::from([
            ("k1".to_owned(), "v1".to_owned()),
            ("k2".to_owned(), "v2".to_owned()),
        ]))
    );
}

#[test]
fn configuration_utils_hide_sensitive_values() {
    let key_value_pairs = HashMap::from([
        ("foobar".to_owned(), "barfoo".to_owned()),
        ("secret.key".to_owned(), "12345".to_owned()),
        ("my.password".to_owned(), "12345".to_owned()),
    ]);
    let hidden = ConfigurationUtils::hide_sensitive_values(key_value_pairs, Vec::new());
    assert_eq!(hidden.get("foobar").unwrap(), "barfoo");
    assert_eq!(
        hidden.get("secret.key").unwrap(),
        GlobalConfiguration::HIDDEN_CONTENT
    );
    assert_eq!(
        hidden.get("my.password").unwrap(),
        GlobalConfiguration::HIDDEN_CONTENT
    );
}

#[test]
fn configuration_utils_prefixed_key_value_pairs() {
    let mut configuration = Configuration::new();
    configuration.set_string("test.prefix.k1", "v1");
    configuration.set_string("test.prefix.k2", "v2");
    assert_eq!(
        ConfigurationUtils::get_prefixed_key_value_pairs("test.prefix.", &configuration),
        HashMap::from([
            ("k1".to_owned(), "v1".to_owned()),
            ("k2".to_owned(), "v2".to_owned()),
        ])
    );
}

#[test]
fn configuration_utils_convert_to_string() {
    assert_eq!(
        ConfigurationUtils::convert_to_string("Simple String"),
        "Simple String"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&Duration::ZERO),
        "0 ms"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&Duration::from_millis(123)),
        "123 ms"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&Duration::from_millis(1_234_000)),
        "1234 s"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&Duration::from_secs(25 * 3_600)),
        "25 h"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&vec![
            "Test;String".to_owned(),
            "0 ms".to_owned(),
            "42".to_owned(),
        ]),
        "'Test;String';0 ms;42"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&HashMap::from([
            ("key".to_owned(), "value".to_owned()),
            ("10".to_owned(), "20".to_owned()),
        ])),
        "10:20,key:value"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&MemorySize::new(1024)),
        "1 kb"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&f32::from_bits(1_234_180_730)),
        "1180495.2"
    );
    assert_eq!(
        ConfigurationUtils::convert_to_string(&f32::MAX),
        "3.4028235E38"
    );
}

#[derive(Clone, Copy)]
enum Accessor {
    Int(&'static str),
    Long(&'static str),
    Float(&'static str),
    Double(&'static str),
    Boolean(&'static str),
    String(&'static str),
    Bytes(&'static str),
}

enum Expected {
    Int(i32),
    Long(i64),
    Float(f32),
    FloatClose(f32, f32),
    Double(f64),
    Bool(bool),
    String(&'static str),
    StringPrefix(&'static str),
    Error(&'static str),
}

#[test]
#[allow(clippy::approx_constant)]
fn configuration_conversions_table() {
    let mut configuration = Configuration::new();
    configuration
        .set(&ConfigurationUtils::get_int_config_option("int"), 5)
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_long_config_option("long"), 15)
        .unwrap();
    configuration
        .set(
            &ConfigurationUtils::get_long_config_option("too_long"),
            i64::from(i32::MAX) + 10,
        )
        .unwrap();
    configuration
        .set(
            &ConfigurationUtils::get_float_config_option("float"),
            2.1456775_f32,
        )
        .unwrap();
    configuration
        .set(
            &ConfigurationUtils::get_double_config_option("double"),
            std::f64::consts::PI,
        )
        .unwrap();
    configuration
        .set(
            &ConfigurationUtils::get_double_config_option("negative_double"),
            -1.0,
        )
        .unwrap();
    configuration
        .set(&ConfigurationUtils::get_double_config_option("zero"), 0.0)
        .unwrap();
    configuration
        .set(
            &ConfigurationUtils::get_double_config_option("too_long_double"),
            f64::MAX,
        )
        .unwrap();
    configuration.set_string("string", "42");
    configuration.set_string("non_convertible_string", "bcdefg&&");
    configuration
        .set(
            &ConfigurationUtils::get_boolean_config_option("boolean"),
            true,
        )
        .unwrap();

    let cases: &[(Accessor, Expected)] = &[
        (Accessor::Int("int"), Expected::Int(5)),
        (Accessor::Long("int"), Expected::Long(5)),
        (Accessor::Float("int"), Expected::Float(5.0)),
        (Accessor::Double("int"), Expected::Double(5.0)),
        (
            Accessor::Boolean("int"),
            Expected::Error("Could not parse value '5' for key 'int'."),
        ),
        (Accessor::String("int"), Expected::String("5")),
        (
            Accessor::Bytes("int"),
            Expected::Error("Configuration cannot evaluate value 5 as a byte[] value"),
        ),
        (Accessor::Int("long"), Expected::Int(15)),
        (Accessor::Long("long"), Expected::Long(15)),
        (Accessor::Float("long"), Expected::Float(15.0)),
        (Accessor::Double("long"), Expected::Double(15.0)),
        (
            Accessor::Boolean("long"),
            Expected::Error("Could not parse value '15' for key 'long'."),
        ),
        (Accessor::String("long"), Expected::String("15")),
        (
            Accessor::Bytes("long"),
            Expected::Error("Configuration cannot evaluate value 15 as a byte[] value"),
        ),
        (
            Accessor::Int("too_long"),
            Expected::Error("Could not parse value '2147483657' for key 'too_long'."),
        ),
        (Accessor::Long("too_long"), Expected::Long(2_147_483_657)),
        (
            Accessor::Float("too_long"),
            Expected::Float(2_147_483_657.0),
        ),
        (
            Accessor::Double("too_long"),
            Expected::Double(2_147_483_657.0),
        ),
        (
            Accessor::Boolean("too_long"),
            Expected::Error("Could not parse value '2147483657' for key 'too_long'."),
        ),
        (Accessor::String("too_long"), Expected::String("2147483657")),
        (
            Accessor::Bytes("too_long"),
            Expected::Error("Configuration cannot evaluate value 2147483657 as a byte[] value"),
        ),
        (
            Accessor::Int("float"),
            Expected::Error("Could not parse value '2.1456776' for key 'float'."),
        ),
        (
            Accessor::Long("float"),
            Expected::Error("Could not parse value '2.1456776' for key 'float'."),
        ),
        (Accessor::Float("float"), Expected::Float(2.1456775)),
        (
            Accessor::Double("float"),
            Expected::FloatClose(2.1456775, 0.0000001),
        ),
        (
            Accessor::Boolean("float"),
            Expected::Error("Could not parse value '2.1456776' for key 'float'."),
        ),
        (
            Accessor::String("float"),
            Expected::StringPrefix("2.145677"),
        ),
        (
            Accessor::Bytes("float"),
            Expected::Error("Configuration cannot evaluate value 2.1456776 as a byte[] value"),
        ),
        (
            Accessor::Int("double"),
            Expected::Error("Could not parse value '3.141592653589793' for key 'double'."),
        ),
        (
            Accessor::Long("double"),
            Expected::Error("Could not parse value '3.141592653589793' for key 'double'."),
        ),
        (
            Accessor::Float("double"),
            Expected::FloatClose(3.141592, 0.000001),
        ),
        (
            Accessor::Double("double"),
            Expected::Double(std::f64::consts::PI),
        ),
        (
            Accessor::Boolean("double"),
            Expected::Error("Could not parse value '3.141592653589793' for key 'double'."),
        ),
        (
            Accessor::String("double"),
            Expected::StringPrefix("3.141592"),
        ),
        (
            Accessor::Bytes("double"),
            Expected::Error(
                "Configuration cannot evaluate value 3.141592653589793 as a byte[] value",
            ),
        ),
        (
            Accessor::Int("negative_double"),
            Expected::Error("Could not parse value '-1.0' for key 'negative_double'."),
        ),
        (
            Accessor::Long("negative_double"),
            Expected::Error("Could not parse value '-1.0' for key 'negative_double'."),
        ),
        (
            Accessor::Float("negative_double"),
            Expected::FloatClose(-1.0, 0.000001),
        ),
        (Accessor::Double("negative_double"), Expected::Double(-1.0)),
        (
            Accessor::Boolean("negative_double"),
            Expected::Error("Could not parse value '-1.0' for key 'negative_double'."),
        ),
        (
            Accessor::String("negative_double"),
            Expected::StringPrefix("-1.0"),
        ),
        (
            Accessor::Bytes("negative_double"),
            Expected::Error("Configuration cannot evaluate value -1.0 as a byte[] value"),
        ),
        (
            Accessor::Int("zero"),
            Expected::Error("Could not parse value '0.0' for key 'zero'."),
        ),
        (
            Accessor::Long("zero"),
            Expected::Error("Could not parse value '0.0' for key 'zero'."),
        ),
        (Accessor::Float("zero"), Expected::FloatClose(0.0, 0.000001)),
        (Accessor::Double("zero"), Expected::Double(0.0)),
        (
            Accessor::Boolean("zero"),
            Expected::Error("Could not parse value '0.0' for key 'zero'."),
        ),
        (Accessor::String("zero"), Expected::StringPrefix("0")),
        (
            Accessor::Bytes("zero"),
            Expected::Error("Configuration cannot evaluate value 0.0 as a byte[] value"),
        ),
        (
            Accessor::Int("too_long_double"),
            Expected::Error(
                "Could not parse value '1.7976931348623157E308' for key 'too_long_double'.",
            ),
        ),
        (
            Accessor::Long("too_long_double"),
            Expected::Error(
                "Could not parse value '1.7976931348623157E308' for key 'too_long_double'.",
            ),
        ),
        (
            Accessor::Float("too_long_double"),
            Expected::Error(
                "Could not parse value '1.7976931348623157E308' for key 'too_long_double'.",
            ),
        ),
        (
            Accessor::Double("too_long_double"),
            Expected::Double(f64::MAX),
        ),
        (
            Accessor::Boolean("too_long_double"),
            Expected::Error(
                "Could not parse value '1.7976931348623157E308' for key 'too_long_double'.",
            ),
        ),
        (
            Accessor::String("too_long_double"),
            Expected::String("1.7976931348623157E308"),
        ),
        (
            Accessor::Bytes("too_long_double"),
            Expected::Error(
                "Configuration cannot evaluate value 1.7976931348623157E308 as a byte[] value",
            ),
        ),
        (Accessor::Int("string"), Expected::Int(42)),
        (Accessor::Long("string"), Expected::Long(42)),
        (Accessor::Float("string"), Expected::Float(42.0)),
        (Accessor::Double("string"), Expected::Double(42.0)),
        (
            Accessor::Boolean("string"),
            Expected::Error("Could not parse value '42' for key 'string'."),
        ),
        (Accessor::String("string"), Expected::String("42")),
        (
            Accessor::Bytes("string"),
            Expected::Error("Configuration cannot evaluate value 42 as a byte[] value"),
        ),
        (
            Accessor::Int("non_convertible_string"),
            Expected::Error("Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        ),
        (
            Accessor::Long("non_convertible_string"),
            Expected::Error("Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        ),
        (
            Accessor::Float("non_convertible_string"),
            Expected::Error("Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        ),
        (
            Accessor::Double("non_convertible_string"),
            Expected::Error("Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        ),
        (
            Accessor::Boolean("non_convertible_string"),
            Expected::Error("Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        ),
        (
            Accessor::String("non_convertible_string"),
            Expected::String("bcdefg&&"),
        ),
        (
            Accessor::Bytes("non_convertible_string"),
            Expected::Error("Configuration cannot evaluate value bcdefg&& as a byte[] value"),
        ),
        (
            Accessor::Int("boolean"),
            Expected::Error("Could not parse value 'true' for key 'boolean'."),
        ),
        (
            Accessor::Long("boolean"),
            Expected::Error("Could not parse value 'true' for key 'boolean'."),
        ),
        (
            Accessor::Float("boolean"),
            Expected::Error("Could not parse value 'true' for key 'boolean'."),
        ),
        (
            Accessor::Double("boolean"),
            Expected::Error("Could not parse value 'true' for key 'boolean'."),
        ),
        (Accessor::Boolean("boolean"), Expected::Bool(true)),
        (Accessor::String("boolean"), Expected::String("true")),
        (
            Accessor::Bytes("boolean"),
            Expected::Error("Configuration cannot evaluate value true as a byte[] value"),
        ),
    ];

    assert_eq!(cases.len(), 77);
    for (accessor, expected) in cases {
        match (accessor, expected) {
            (Accessor::Int(key), Expected::Int(value)) => {
                assert_eq!(
                    configuration
                        .get(&ConfigurationUtils::get_int_config_option(*key))
                        .unwrap(),
                    Some(*value)
                );
            }
            (Accessor::Long(key), Expected::Long(value)) => {
                assert_eq!(
                    configuration
                        .get(&ConfigurationUtils::get_long_config_option(*key))
                        .unwrap(),
                    Some(*value)
                );
            }
            (Accessor::Float(key), Expected::Float(value)) => {
                assert_eq!(
                    configuration
                        .get(&ConfigurationUtils::get_float_config_option(*key))
                        .unwrap(),
                    Some(*value)
                );
            }
            (Accessor::Float(key), Expected::FloatClose(value, tolerance)) => {
                let actual = configuration
                    .get(&ConfigurationUtils::get_float_config_option(*key))
                    .unwrap()
                    .unwrap();
                assert!(
                    (actual - value).abs() <= *tolerance,
                    "float conversion for {key}: expected close to {value}, got {actual}"
                );
            }
            (Accessor::Double(key), Expected::Double(value)) => {
                assert_eq!(
                    configuration
                        .get(&ConfigurationUtils::get_double_config_option(*key))
                        .unwrap(),
                    Some(*value)
                );
            }
            (Accessor::Double(key), Expected::FloatClose(value, tolerance)) => {
                let actual = configuration
                    .get(&ConfigurationUtils::get_double_config_option(*key))
                    .unwrap()
                    .unwrap();
                assert!(
                    (actual - f64::from(*value)).abs() <= f64::from(*tolerance),
                    "double conversion for {key}: expected close to {value}, got {actual}"
                );
            }
            (Accessor::Boolean(key), Expected::Bool(value)) => {
                assert_eq!(
                    configuration
                        .get(&ConfigurationUtils::get_boolean_config_option(*key))
                        .unwrap(),
                    Some(*value)
                );
            }
            (Accessor::String(key), Expected::String(value)) => {
                assert_eq!(configuration.get_string(key, "0"), *value);
            }
            (Accessor::String(key), Expected::StringPrefix(prefix)) => {
                assert!(configuration.get_string(key, "0").starts_with(prefix));
            }
            (Accessor::Bytes(key), Expected::Error(message)) => {
                let error = configuration.get_bytes(key, &[]).unwrap_err();
                assert_eq!(error.to_string(), *message);
            }
            (accessor, Expected::Error(message)) => {
                let key = match accessor {
                    Accessor::Int(key)
                    | Accessor::Long(key)
                    | Accessor::Float(key)
                    | Accessor::Double(key)
                    | Accessor::Boolean(key) => *key,
                    Accessor::String(_) | Accessor::Bytes(_) => unreachable!(),
                };
                let error = match accessor {
                    Accessor::Int(_) => configuration
                        .get(&ConfigurationUtils::get_int_config_option(key))
                        .unwrap_err(),
                    Accessor::Long(_) => configuration
                        .get(&ConfigurationUtils::get_long_config_option(key))
                        .unwrap_err(),
                    Accessor::Float(_) => configuration
                        .get(&ConfigurationUtils::get_float_config_option(key))
                        .unwrap_err(),
                    Accessor::Double(_) => configuration
                        .get(&ConfigurationUtils::get_double_config_option(key))
                        .unwrap_err(),
                    Accessor::Boolean(_) => configuration
                        .get(&ConfigurationUtils::get_boolean_config_option(key))
                        .unwrap_err(),
                    Accessor::String(_) | Accessor::Bytes(_) => unreachable!(),
                };
                assert_eq!(error.to_string(), *message);
            }
            _ => panic!(
                "mismatched conversion case for {:?}",
                accessor_key(accessor)
            ),
        }
    }
}

fn accessor_key(accessor: &Accessor) -> &'static str {
    match accessor {
        Accessor::Int(key)
        | Accessor::Long(key)
        | Accessor::Float(key)
        | Accessor::Double(key)
        | Accessor::Boolean(key)
        | Accessor::String(key)
        | Accessor::Bytes(key) => key,
    }
}

#[test]
fn configuration_java_number_parsing() {
    let double_option = ConfigOptions::key("value").double_type().no_default_value();
    let float_option = ConfigOptions::key("value").float_type().no_default_value();

    let mut configuration = Configuration::new();
    for (text, expected) in [
        ("Infinity", f64::INFINITY),
        ("+Infinity", f64::INFINITY),
        ("-Infinity", f64::NEG_INFINITY),
        ("+5", 5.0),
        (" 5 ", 5.0),
        ("5f", 5.0),
        ("1e400", f64::INFINITY),
    ] {
        configuration.set_string("value", text);
        assert_eq!(
            configuration.get(&double_option).unwrap(),
            Some(expected),
            "double parsing for {text:?}"
        );
        assert_eq!(
            configuration.get(&float_option).unwrap(),
            Some(expected as f32),
            "float parsing for {text:?}"
        );
    }

    for text in ["NaN", "+NaN", "-NaN"] {
        configuration.set_string("value", text);
        assert!(configuration.get(&double_option).unwrap().unwrap().is_nan());
        assert!(configuration.get(&float_option).unwrap().unwrap().is_nan());
    }

    for text in ["inf", "infinity", "NaNf", "Infinityf", "0x1.0p0"] {
        configuration.set_string("value", text);
        assert!(
            configuration.get(&double_option).is_err(),
            "expected invalid double {text:?}"
        );
        assert!(
            configuration.get(&float_option).is_err(),
            "expected invalid float {text:?}"
        );
    }
}

#[test]
fn hostile_configuration_inputs_do_not_panic() {
    const ALPHABET: &[char] = &[
        '0', '1', '9', 'a', 'b', 'c', 'A', 'Z', '.', ':', ',', ';', '\'', '"', ' ', '\t', '\u{a0}',
        '\u{2003}', '\0', '\u{001c}', 'é', 'µ', '😀', '-', '+', '=', '[', ']', '{', '}', '\\',
        '\u{007f}', '\n',
    ];
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for iteration in 0..30_000 {
        let length = (next() % 40) as usize;
        let text: String = (0..length)
            .map(|_| ALPHABET[(next() as usize) % ALPHABET.len()])
            .collect();
        let key: String = (0..((next() % 12) as usize))
            .map(|_| ALPHABET[(next() as usize) % ALPHABET.len()])
            .collect();
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let mut configuration = Configuration::new();
            configuration.set_string(&key, &text);
            let _ = configuration.get_string(&key, "");
            let _ = configuration.get_string("missing", "default");
            let _ = configuration.contains_key(&key);
            let _ = configuration.to_map();
            let _ = configuration.to_string();
            let _ = configuration.get_bytes(&key, &[]);
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .string_type()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .int_type()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .long_type()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .float_type()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .double_type()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .boolean_type()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .duration_type()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .memory_type()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .string_type()
                    .as_list()
                    .no_default_value(),
            );
            let _ = configuration.get(
                &ConfigOptions::key(key.clone())
                    .map_type()
                    .no_default_value(),
            );
            let _ = configuration.get_enum::<TestEnum>(&string_option(&key));
            let _ = GlobalConfiguration::is_sensitive(&key, &[]);
            let _ = ConfigurationUtils::parse_string_to_map(&text);
            let _ = ConfigurationUtils::parse_map_to_string(&HashMap::from([(
                key.clone(),
                text.clone(),
            )]));
            let mut delegating = DelegatingConfiguration::new(configuration, "prefix.");
            delegating.set_string(&key, &text);
            let _ = delegating.to_map();
            let _ = delegating.to_string();
            let _ = delegating.get_string(&key, "");
            let _ = delegating.remove_key(&key);
        }));
        assert!(
            outcome.is_ok(),
            "panic on iteration {iteration} with key {key:?} and value {text:?}"
        );
    }
}

fn check_spec<T: Clone + PartialEq + std::fmt::Debug + 'static>(
    option: koral_connector_api::config::ConfigOption<T>,
    value: T,
    string_value: &str,
    default_override: T,
) {
    let mut from_object = Configuration::new();
    from_object.set(&option, value.clone()).unwrap();
    assert_eq!(
        from_object.get_optional(&option).unwrap(),
        Some(value.clone())
    );

    let mut from_string = Configuration::new();
    from_string.set_string(option.key(), string_value);
    assert_eq!(from_string.get_optional(&option).unwrap(), Some(value));

    let empty = Configuration::new();
    assert_eq!(empty.get(&option).unwrap(), option.default_value().cloned());
    assert_eq!(
        empty
            .get_optional(&option)
            .unwrap()
            .unwrap_or(default_override.clone()),
        default_override
    );
}

#[test]
fn readable_writable_specs() {
    check_spec(
        ConfigOptions::key("int").int_type().default_value(-1),
        12345,
        "12345",
        5,
    );
    check_spec(
        ConfigOptions::key("long").long_type().default_value(-1),
        12345,
        "12345",
        5,
    );
    check_spec(
        ConfigOptions::key("float").float_type().default_value(0.01),
        0.003,
        "0.003",
        1.23,
    );
    check_spec(
        ConfigOptions::key("double")
            .double_type()
            .default_value(0.01),
        0.003,
        "0.003",
        1.23,
    );
    check_spec(
        ConfigOptions::key("boolean")
            .boolean_type()
            .default_value(false),
        true,
        "true",
        true,
    );
    check_spec(
        ConfigOptions::key("list<int>")
            .int_type()
            .as_list()
            .default_values([-1, 2, 3]),
        vec![1, 2, 3, 4, 5],
        "1;2;3;4;5",
        vec![1, 2],
    );
    check_spec(
        ConfigOptions::key("list<string>")
            .string_type()
            .as_list()
            .default_values(["A".to_owned(), "B".to_owned(), "C".to_owned()]),
        vec!["A;B".to_owned(), "C".to_owned()],
        "'A;B';C",
        vec!["C".to_owned()],
    );
    check_spec(
        ConfigOptions::key("interval")
            .duration_type()
            .default_value(Duration::from_secs(3 * 3600)),
        Duration::from_secs(180),
        "3 min",
        Duration::from_secs(1),
    );
    check_spec(
        ConfigOptions::key("memory")
            .memory_type()
            .default_value(MemorySize::new(1024)),
        MemorySize::new(1024 * 1024 * 1024),
        "1g",
        MemorySize::new(2048),
    );
    check_spec(
        ConfigOptions::key("properties")
            .map_type()
            .default_value(HashMap::from([("prop1".to_owned(), "value1".to_owned())])),
        HashMap::from([
            ("key1".to_owned(), "value1".to_owned()),
            ("key2".to_owned(), "value2".to_owned()),
        ]),
        "key1:value1,key2:value2",
        HashMap::new(),
    );
    check_spec(
        ConfigOptions::key("list<properties>")
            .map_type()
            .as_list()
            .default_values([HashMap::from([("prop1".to_owned(), "value1".to_owned())])]),
        vec![
            HashMap::from([
                ("key1".to_owned(), "value1".to_owned()),
                ("key2".to_owned(), "value2".to_owned()),
            ]),
            HashMap::from([("key3".to_owned(), "value3".to_owned())]),
        ],
        "key1:value1,key2:value2;key3:value3",
        Vec::new(),
    );
}

#[test]
fn float_formatting_follows_jdk_19_digits() {
    // Float and double text uses the shortest round-trip digits of JDK 19+. These
    // values print differently on earlier JDKs (for example 9.9999999E14 for 1e15f);
    // the difference is a deliberate deviation and the tests below pin that choice.
    assert_eq!(ConfigurationUtils::convert_to_string(&1e15_f32), "1.0E15");
    assert_eq!(ConfigurationUtils::convert_to_string(&1e16_f32), "1.0E16");
    assert_eq!(ConfigurationUtils::convert_to_string(&1e23_f64), "1.0E23");
    assert_eq!(ConfigurationUtils::convert_to_string(&2e23_f64), "2.0E23");
}

#[test]
fn duplicate_map_keys_are_rejected() {
    assert_eq!(
        ConfigurationUtils::parse_string_to_map("a:1,a:2")
            .unwrap_err()
            .to_string(),
        "Duplicate key a (attempted merging values 1 and 2)"
    );
    let mut configuration = Configuration::new();
    configuration.set_string("m", "a:1,a:2");
    let option = ConfigOptions::key("m").map_type().no_default_value();
    assert_eq!(
        configuration.get(&option).unwrap_err().to_string(),
        "Could not parse value 'a:1,a:2' for key 'm'."
    );
}

#[test]
fn map_round_trips_or_is_rejected() {
    let option = ConfigOptions::key("m").map_type().no_default_value();
    let representable: &[(&str, &str, &str)] = &[
        ("a", "", "a:''"),
        ("a", " v ", "a:' v '"),
        ("a", "b:c", "a:'b:c'"),
        ("a", "'x'", "a:'''x'''"),
        ("a", "x\"y", "a:'x\"y'"),
        ("a'b", "v", "a'b:v"),
        ("a", "é😀", "a:é😀"),
        ("a", "\t", "a:'\t'"),
        ("a", "p;q", "a:p;q"),
    ];
    for (key, value, serialized) in representable {
        let map = HashMap::from([((*key).to_owned(), (*value).to_owned())]);
        let mut configuration = Configuration::new();
        configuration.set(&option, map.clone()).unwrap();
        assert_eq!(configuration.to_map().get("m").unwrap(), serialized);
        assert_eq!(configuration.get(&option).unwrap(), Some(map));
    }
    for (key, value) in [
        ("a", "1,a:2"),
        ("", "v"),
        (" k", "v"),
        ("k ", "v"),
        ("a,b", "v"),
        ("a:b", "v"),
        ("'k", "v"),
        ("a", "b,c"),
    ] {
        let mut configuration = Configuration::new();
        configuration.set_string("m", "before:1");
        let error = configuration
            .set(&option, HashMap::from([(key.to_owned(), value.to_owned())]))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Cannot store value for key 'm'. The map cannot be represented in the legacy map syntax."
        );
        assert_eq!(configuration.get_string("m", ""), "before:1");
    }
}

#[test]
fn list_round_trips_hostile_elements() {
    let option = ConfigOptions::key("l")
        .string_type()
        .as_list()
        .no_default_value();
    let lists: Vec<Vec<&str>> = vec![
        vec![],
        vec![""],
        vec!["a", ""],
        vec!["", ""],
        vec![" a "],
        vec!["'q'", "\"d\"", "a;b"],
        vec!["\u{2003}a", "a\u{2003}"],
        vec!["\0a", "a\0", "\n"],
        vec!["é", "😀", "\u{a0}x"],
    ];
    for list in lists {
        let values: Vec<String> = list.iter().map(|value| (*value).to_owned()).collect();
        let mut configuration = Configuration::new();
        configuration.set(&option, values.clone()).unwrap();
        assert_eq!(configuration.get(&option).unwrap(), Some(values));
    }
    let mut configuration = Configuration::new();
    configuration.set(&option, vec![String::new()]).unwrap();
    assert_eq!(configuration.to_map().get("l").unwrap(), "''");
    configuration.set(&option, Vec::new()).unwrap();
    assert_eq!(configuration.to_map().get("l").unwrap(), "");
}

#[test]
fn collection_round_trip_property() {
    const ALPHABET: &[char] = &[
        'a', 'b', ' ', ',', ':', ';', '\'', '"', '\t', '\0', '\u{a0}', '\u{2003}', 'é', '😀', '=',
        '-',
    ];
    let mut state = 0x1234_5678_9abc_def1u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let list_option = ConfigOptions::key("l")
        .string_type()
        .as_list()
        .no_default_value();
    let map_option = ConfigOptions::key("m").map_type().no_default_value();
    let mut stored_maps = 0;
    for _ in 0..4_000 {
        let mut text = |max: u64| -> String {
            (0..(next() % max))
                .map(|_| ALPHABET[(next() as usize) % ALPHABET.len()])
                .collect()
        };
        let list: Vec<String> = (0..3).map(|_| text(6)).collect();
        let mut map = HashMap::new();
        for _ in 0..2 {
            map.insert(text(4), text(5));
        }
        let mut configuration = Configuration::new();
        if configuration.set(&list_option, list.clone()).is_ok() {
            assert_eq!(configuration.get(&list_option).unwrap(), Some(list));
        }
        let mut configuration = Configuration::new();
        if configuration.set(&map_option, map.clone()).is_ok() {
            stored_maps += 1;
            assert_eq!(
                configuration.get(&map_option).unwrap(),
                Some(map),
                "map did not round trip"
            );
        }
    }
    assert!(stored_maps > 20);
}

#[test]
fn delegating_sensitive_prefix_hides_value() {
    let mut backing = Configuration::new();
    backing.set_string("secret.value", "bad");
    let delegating = DelegatingConfiguration::new(backing, "secret.");
    let int_option = ConfigOptions::key("value").int_type().no_default_value();
    let error = delegating.get(&int_option).unwrap_err();
    assert_eq!(
        error.to_string(),
        "Could not parse value for key 'secret.value'."
    );
    assert!(!format!("{delegating:?}{delegating}{error:?}").contains("bad"));

    let mut plain = Configuration::new();
    plain.set_string("p.mode", "zzz");
    let delegating = DelegatingConfiguration::new(plain, "p.");
    assert_eq!(
        delegating
            .get_enum::<TestEnum>(&string_option("mode"))
            .unwrap_err()
            .to_string(),
        "Value for config option p.mode must be one of [VALUE1, VALUE2] (was zzz)"
    );
    assert_eq!(
        delegating
            .get(&ConfigOptions::key("mode").int_type().no_default_value())
            .unwrap_err()
            .to_string(),
        "Could not parse value 'zzz' for key 'p.mode'."
    );
}

#[test]
fn delegating_fallback_keys_are_prefixed() {
    let mut backing = Configuration::new();
    backing.set_string("p.old", "7");
    let mut delegating = DelegatingConfiguration::new(backing, "p.");
    let option = ConfigOptions::key("new")
        .int_type()
        .default_value(-1)
        .with_fallback_keys(["old"]);
    assert_eq!(delegating.get(&option).unwrap(), Some(7));
    assert!(delegating.contains(&option));
    assert!(delegating.remove_config(&option));
    assert!(!delegating.contains_key("old"));
    assert_eq!(delegating.get(&option).unwrap(), Some(-1));
}

#[test]
fn get_value_uses_java_to_string_text() {
    let duration = ConfigOptions::key("d")
        .duration_type()
        .default_value(Duration::from_secs(3 * 3600));
    let list = ConfigOptions::key("l")
        .string_type()
        .as_list()
        .default_values(["a".to_owned(), "b".to_owned()]);
    let map = ConfigOptions::key("m")
        .map_type()
        .default_value(HashMap::from([("k".to_owned(), "v".to_owned())]));
    let mut configuration = Configuration::new();
    assert_eq!(configuration.get_value(&duration).unwrap(), "PT3H");
    assert_eq!(configuration.get_value(&list).unwrap(), "[a, b]");
    assert_eq!(configuration.get_value(&map).unwrap(), "{k=v}");

    for (value, expected) in [
        (Duration::from_millis(3 * 60_000 + 1500), "PT3M1.5S"),
        (Duration::from_secs(120), "PT2M"),
        (Duration::ZERO, "PT0S"),
        (Duration::from_secs(3), "PT3S"),
    ] {
        configuration.set(&duration, value).unwrap();
        assert_eq!(configuration.get_value(&duration).unwrap(), expected);
    }
    configuration
        .set(&list, vec!["x;y".to_owned(), "z".to_owned()])
        .unwrap();
    assert_eq!(configuration.get_value(&list).unwrap(), "[x;y, z]");

    let mut prefix_map = Configuration::new();
    prefix_map.set_string("m.k1", "v1");
    prefix_map.set_string("m.k2", "v2");
    assert_eq!(prefix_map.get_value(&map).unwrap(), "{k1=v1, k2=v2}");

    let int_duration = ConfigOptions::key("d").int_type().no_default_value();
    assert_eq!(
        configuration.get(&int_duration).unwrap_err().to_string(),
        "Could not parse value 'PT3S' for key 'd'."
    );
    let int_list = ConfigOptions::key("l").int_type().no_default_value();
    assert_eq!(
        configuration.get(&int_list).unwrap_err().to_string(),
        "Could not parse value '[x;y, z]' for key 'l'."
    );
    assert_eq!(
        configuration.get_bytes("d", &[]).unwrap_err().to_string(),
        "Configuration cannot evaluate value PT3S as a byte[] value"
    );
}

#[test]
fn debug_output_redacts_sensitive_values() {
    let mut configuration = Configuration::new();
    configuration.set_string("password", "s3cr3t");
    configuration.set_string("plain", "visible");
    let debug = format!("{configuration:?}");
    assert!(!debug.contains("s3cr3t"));
    assert!(debug.contains("visible"));
    let delegating = DelegatingConfiguration::new(configuration.clone(), "password.");
    assert!(!format!("{delegating:?}").contains("s3cr3t"));
    let value =
        koral_connector_api::config::ReadableConfig::raw_value(&configuration, "password", false);
    assert!(!format!("{value:?}").contains("s3cr3t"));
}

#[test]
fn additional_sensitive_keys_come_from_the_configuration() {
    let mut configuration = Configuration::new();
    configuration.set_string("security.redaction.additional-keys", "my.key;other");
    configuration.set_string("my.key.x", "bad");
    let option = ConfigOptions::key("my.key.x").int_type().no_default_value();
    assert_eq!(
        configuration.get(&option).unwrap_err().to_string(),
        "Could not parse value for key 'my.key.x'."
    );
    assert!(configuration.to_string().contains("my.key.x=******"));

    let mut without = Configuration::new();
    without.set_string("my.key.x", "bad");
    assert_eq!(
        without.get(&option).unwrap_err().to_string(),
        "Could not parse value 'bad' for key 'my.key.x'."
    );
}

/// Flink's `toString` and the failure message of a failing `get` both read
/// `security.redaction.additional-keys` through `get`, which fails for a malformed
/// value (Flink's recursion ends in a stack overflow; this port returns the parse
/// error) instead of redacting with no additional keys. `Debug` has no Flink
/// counterpart and keeps redacting with the built-in keys.
#[test]
fn a_malformed_additional_keys_value_fails_the_display_and_the_failure_message() {
    let mut malformed = Configuration::new();
    malformed.set_string("security.redaction.additional-keys", "'unclosed");
    malformed.set_string("password", "s3cr3t");
    let expected =
        "Could not parse value ''unclosed' for key 'security.redaction.additional-keys'.";

    assert_eq!(
        malformed.to_display_string().unwrap_err().to_string(),
        expected
    );
    assert!(
        std::panic::catch_unwind(|| malformed.to_string()).is_err(),
        "Display fails where Flink's toString throws"
    );
    assert!(!format!("{malformed:?}").contains("s3cr3t"));

    malformed.set_string("my.key.x", "bad");
    let option = ConfigOptions::key("my.key.x").int_type().no_default_value();
    assert_eq!(malformed.get(&option).unwrap_err().to_string(), expected);

    // Flink reads the additional keys only inside the failure handler, so a get that
    // succeeds is unaffected by a malformed value.
    malformed.set_string("my.key.y", "5");
    let good = ConfigOptions::key("my.key.y").int_type().no_default_value();
    assert_eq!(malformed.get(&good).unwrap(), Some(5));
    let missing = ConfigOptions::key("my.key.absent")
        .int_type()
        .no_default_value();
    assert_eq!(malformed.get(&missing).unwrap(), None);

    let mut valid = Configuration::new();
    valid.set_string("password", "s3cr3t");
    assert!(!valid.to_display_string().unwrap().contains("s3cr3t"));
}

/// Flink's `Configuration.equals` compares only the receiver's entries against the
/// other configuration, so a configuration equals any superset of itself; the reverse
/// is not equal. `==` is symmetric, as Rust's `Eq` requires, and compares both key sets.
#[test]
fn equals_compares_only_the_receivers_entries_like_flink() {
    let mut small = Configuration::new();
    small.set_string("a", "1");
    let mut large = small.clone();
    large.set_string("b", "2");

    assert!(small.equals(&large), "a subset equals its superset");
    assert!(
        !large.equals(&small),
        "a superset does not equal its subset"
    );
    assert!(small.equals(&small.clone()));
    assert!(Configuration::new().equals(&large));

    let mut other_value = Configuration::new();
    other_value.set_string("a", "9");
    assert!(!small.equals(&other_value));

    assert_ne!(
        small, large,
        "the symmetric operator compares both key sets"
    );
    assert_eq!(small, small.clone());
}

#[test]
fn list_parsing_trims_unquoted_elements() {
    let mut configuration = Configuration::new();
    configuration.set_string("l", " a ; b ");
    let option = ConfigOptions::key("l")
        .string_type()
        .as_list()
        .no_default_value();
    assert_eq!(
        configuration.get(&option).unwrap(),
        Some(vec!["a".to_owned(), "b".to_owned()])
    );
    configuration.set_string("l", "' a ';b");
    assert_eq!(
        configuration.get(&option).unwrap(),
        Some(vec![" a ".to_owned(), "b".to_owned()])
    );
}

#[test]
fn get_enum_without_value_reports_null() {
    let configuration = Configuration::new();
    assert_eq!(
        configuration
            .get_enum::<TestEnum>(&string_option("k"))
            .unwrap_err()
            .to_string(),
        "Value for config option k must be one of [VALUE1, VALUE2] (was null)"
    );
}

#[test]
fn remove_config_prefers_prefix_keys_over_the_exact_key() {
    let option = ConfigOptions::key("m").map_type().no_default_value();
    let mut configuration = Configuration::new();
    configuration.set_string("m", "a:1");
    configuration.set_string("m.a", "1");
    assert!(configuration.remove_config(&option));
    assert!(configuration.contains_key("m"));
    assert!(!configuration.contains_key("m.a"));
    assert!(configuration.remove_config(&option));
    assert!(!configuration.contains_key("m"));
}

#[test]
fn double_to_float_conversion_bounds() {
    let double_option = ConfigurationUtils::get_double_config_option("d");
    let float_option = ConfigurationUtils::get_float_config_option("d");
    let smallest = f64::from(f32::from_bits(1));
    let mut configuration = Configuration::new();
    for (value, ok) in [
        (f64::NAN, false),
        (1e-50, false),
        (smallest / 2.0, false),
        (smallest, true),
        (-smallest, true),
        (-0.0, true),
    ] {
        configuration.set(&double_option, value).unwrap();
        let result = configuration.get(&float_option);
        assert_eq!(result.is_ok(), ok, "double {value:e}");
    }
    configuration.set(&double_option, -0.0).unwrap();
    assert_eq!(configuration.get_string("d", ""), "-0.0");
    let negative_zero = configuration.get(&float_option).unwrap().unwrap();
    assert!(negative_zero == 0.0 && negative_zero.is_sign_negative());
}

#[test]
fn java_trim_applies_to_floating_point_values() {
    let option = ConfigurationUtils::get_double_config_option("d");
    let mut configuration = Configuration::new();
    configuration.set_string("d", "\0 5\u{1}");
    assert_eq!(configuration.get(&option).unwrap(), Some(5.0));
    configuration.set_string("d", "5\u{a0}");
    assert!(configuration.get(&option).is_err());
}

#[test]
fn list_of_maps_round_trips_or_is_rejected() {
    const ALPHABET: &[char] = &[
        'a', 'b', ' ', ',', ':', ';', '\'', '"', '\t', '\0', '\u{a0}', '\u{85}', '\u{2003}', 'é',
        '😀', '=',
    ];
    let option = ConfigOptions::key("lm")
        .map_type()
        .as_list()
        .no_default_value();
    let rejected = |key: &str, value: &str| {
        let mut configuration = Configuration::new();
        let list = vec![HashMap::from([(key.to_owned(), value.to_owned())])];
        let error = configuration.set(&option, list).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Cannot store value for key 'lm'. The map cannot be represented in the legacy map syntax."
        );
        assert!(!configuration.contains(&option));
    };
    rejected(" a", "v");
    rejected("", "v");
    rejected("a", "b,c");
    let mut state = 0x0fed_cba9_8765_4321u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let (mut stored, mut refused) = (0, 0);
    for _ in 0..20_000 {
        let mut text = |max: u64| -> String {
            (0..(next() % max))
                .map(|_| ALPHABET[(next() as usize) % ALPHABET.len()])
                .collect()
        };
        let mut list = Vec::new();
        for _ in 0..(1 + text(3).len() % 2) {
            let mut map = HashMap::new();
            map.insert(text(4), text(5));
            list.push(map);
        }
        let mut configuration = Configuration::new();
        match configuration.set(&option, list.clone()) {
            Ok(_) => {
                stored += 1;
                assert_eq!(configuration.get(&option).unwrap(), Some(list));
            }
            Err(_) => {
                refused += 1;
                assert!(!configuration.contains(&option));
            }
        }
    }
    assert!(stored > 100 && refused > 100);
}

#[test]
fn display_shows_java_text_for_set_values() {
    let mut configuration = Configuration::new();
    let map = ConfigOptions::key("m").map_type().no_default_value();
    configuration
        .set(&map, HashMap::from([("k".to_owned(), "v".to_owned())]))
        .unwrap();
    let duration = ConfigOptions::key("d").duration_type().no_default_value();
    configuration
        .set(&duration, Duration::from_secs(180))
        .unwrap();
    assert_eq!(configuration.to_string(), "{d=PT3M, m={k=v}}");
}

#[test]
fn parse_map_to_string_is_checked() {
    assert_eq!(
        ConfigurationUtils::parse_map_to_string(&HashMap::from([(
            "a".to_owned(),
            "b:c".to_owned()
        )]))
        .unwrap(),
        "a:'b:c'"
    );
    assert_eq!(
        ConfigurationUtils::parse_map_to_string(&HashMap::from([(
            "a".to_owned(),
            "b,c".to_owned()
        )]))
        .unwrap_err()
        .to_string(),
        "The map cannot be represented in the legacy map syntax."
    );
}

/// Flink `ConfigOption.canBePrefixMap`: only a map option that is not a list.
#[test]
fn only_a_plain_map_option_can_be_a_prefix_map() {
    use koral_connector_api::config::ConfigOptions;
    assert!(
        ConfigOptions::key("m")
            .map_type()
            .no_default_value()
            .can_be_prefix_map()
    );
    assert!(
        !ConfigOptions::key("l")
            .map_type()
            .as_list()
            .no_default_value()
            .can_be_prefix_map()
    );
    assert!(
        !ConfigOptions::key("s")
            .string_type()
            .no_default_value()
            .can_be_prefix_map()
    );
    assert!(
        !ConfigOptions::key("sl")
            .string_type()
            .as_list()
            .no_default_value()
            .can_be_prefix_map()
    );
    assert!(
        !ConfigOptions::key("i")
            .int_type()
            .default_value(1)
            .can_be_prefix_map()
    );
}
