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
// Modified for Koral from flink-core util/TernaryBooleanTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
// Mapping: testWithDefault -> with_default; testResolveUndefined ->
// resolve_undefined; testToBoolean -> to_boolean; testFromBoolean ->
// from_boolean; testFromBoxedBoolean -> from_boxed_boolean. The merge helper and
// the Display names have their own tests.

use koral_connector_api::config::{ConfigOptions, Configuration};
use koral_runtime::util::TernaryBoolean::{self, False, True, Undefined};

#[test]
fn with_default() {
    assert!(True.get_or_default(true));
    assert!(True.get_or_default(false));
    assert!(!False.get_or_default(true));
    assert!(!False.get_or_default(false));
    assert!(Undefined.get_or_default(true));
    assert!(!Undefined.get_or_default(false));
}

#[test]
fn resolve_undefined() {
    assert_eq!(True.resolve_undefined(true), True);
    assert_eq!(True.resolve_undefined(false), True);
    assert_eq!(False.resolve_undefined(true), False);
    assert_eq!(False.resolve_undefined(false), False);
    assert_eq!(Undefined.resolve_undefined(true), True);
    assert_eq!(Undefined.resolve_undefined(false), False);
}

#[test]
fn to_boolean() {
    assert_eq!(True.as_boolean(), Some(true));
    assert_eq!(False.as_boolean(), Some(false));
    assert_eq!(Undefined.as_boolean(), None);
}

#[test]
fn from_boolean() {
    assert_eq!(TernaryBoolean::from_boolean(true), True);
    assert_eq!(TernaryBoolean::from_boolean(false), False);
}

#[test]
fn from_boxed_boolean() {
    assert_eq!(TernaryBoolean::from_boxed_boolean(Some(true)), True);
    assert_eq!(TernaryBoolean::from_boxed_boolean(Some(false)), False);
    assert_eq!(TernaryBoolean::from_boxed_boolean(None), Undefined);
}

#[test]
fn display_uses_the_java_constant_names() {
    assert_eq!(
        [True, False, Undefined].map(|value| value.to_string()),
        ["TRUE", "FALSE", "UNDEFINED"]
    );
}

#[test]
fn merge_with_config_prefers_the_original_value() {
    let option = ConfigOptions::key("switch")
        .boolean_type()
        .no_default_value();
    let mut config = Configuration::new();
    assert_eq!(
        TernaryBoolean::merge_with_config(Undefined, &option, &config).unwrap(),
        Undefined
    );
    config.set(&option, true).unwrap();
    assert_eq!(
        TernaryBoolean::merge_with_config(Undefined, &option, &config).unwrap(),
        True
    );
    assert_eq!(
        TernaryBoolean::merge_with_config(False, &option, &config).unwrap(),
        False
    );
    assert_eq!(
        TernaryBoolean::merge_with_config(True, &option, &config).unwrap(),
        True
    );
    config.set_string("switch", "maybe");
    assert_eq!(
        TernaryBoolean::merge_with_config(True, &option, &config).unwrap(),
        True
    );
    assert_eq!(
        TernaryBoolean::merge_with_config(Undefined, &option, &config)
            .unwrap_err()
            .to_string(),
        "Could not parse value 'maybe' for key 'switch'."
    );
}
