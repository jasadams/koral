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
// Modified for Koral from flink-table-common table/catalog/ObjectIdentifierTest.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
// Mapping: testAnonymousIdentifier -> anonymous_identifier. The `toObjectPath` half of
// that test is skipped: `ObjectPath` belongs to the catalog API and is not ported.

use koral_table_factory::ObjectIdentifier;
use koral_table_factory::identifier::{UNKNOWN, escape_identifier};

#[test]
fn anonymous_identifier() {
    let identifier = ObjectIdentifier::of_anonymous("my_anonymous_table");
    assert_eq!(identifier.catalog_name(), UNKNOWN);
    assert_eq!(identifier.database_name(), UNKNOWN);
    assert_eq!(identifier.to_list(), ["my_anonymous_table"]);
    assert_eq!(identifier.as_summary_string(), "my_anonymous_table");
    assert_eq!(identifier.to_string(), "my_anonymous_table");
    assert_eq!(
        identifier.as_serializable_string().unwrap_err().to_string(),
        "This ObjectIdentifier instance refers to an anonymous object, hence it cannot be converted to ObjectPath and cannot be serialized."
    );
}

#[test]
fn named_identifier_formats() {
    let identifier = ObjectIdentifier::of("default_catalog", "default_database", "t1");
    assert_eq!(identifier.catalog_name(), "default_catalog");
    assert_eq!(identifier.database_name(), "default_database");
    assert_eq!(identifier.object_name(), "t1");
    assert_eq!(
        identifier.to_list(),
        ["default_catalog", "default_database", "t1"]
    );
    assert_eq!(
        identifier.as_summary_string(),
        "default_catalog.default_database.t1"
    );
    assert_eq!(
        identifier.as_serializable_string().unwrap(),
        "`default_catalog`.`default_database`.`t1`"
    );
    assert_eq!(
        identifier.to_string(),
        "`default_catalog`.`default_database`.`t1`"
    );
}

#[test]
fn names_are_escaped_by_doubling_backticks() {
    let identifier = ObjectIdentifier::of("c`a", "d.b", "o`");
    assert_eq!(
        identifier.as_serializable_string().unwrap(),
        "`c``a`.`d.b`.`o```"
    );
    assert_eq!(identifier.as_summary_string(), "c`a.d.b.o`");
    assert_eq!(escape_identifier(""), "``");
    assert_eq!(escape_identifier("é😀"), "`é😀`");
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
fn a_catalog_or_database_named_unknown_is_rejected() {
    for (catalog, database) in [(UNKNOWN, "d"), ("c", UNKNOWN), (UNKNOWN, UNKNOWN)] {
        assert_eq!(
            panic_text(|| {
                ObjectIdentifier::of(catalog, database, "o");
            }),
            "Catalog or database cannot be named '<UNKNOWN>'"
        );
    }
    // The object name may be anything, including the placeholder.
    assert_eq!(
        ObjectIdentifier::of("c", "d", UNKNOWN).object_name(),
        UNKNOWN
    );
    assert_eq!(
        ObjectIdentifier::of("<UNKNOWN", "d", "o").catalog_name(),
        "<UNKNOWN"
    );
}

#[test]
fn equality_and_hashing_follow_the_three_names() {
    use std::collections::HashSet;
    let a = ObjectIdentifier::of("c", "d", "o");
    assert_eq!(a, ObjectIdentifier::of("c", "d", "o"));
    assert_ne!(a, ObjectIdentifier::of("x", "d", "o"));
    assert_ne!(a, ObjectIdentifier::of("c", "x", "o"));
    assert_ne!(a, ObjectIdentifier::of("c", "d", "x"));
    assert_ne!(ObjectIdentifier::of_anonymous("o"), a);
    assert_eq!(
        ObjectIdentifier::of_anonymous("o"),
        ObjectIdentifier::of_anonymous("o")
    );
    let set: HashSet<_> = [a.clone(), a, ObjectIdentifier::of_anonymous("o")]
        .into_iter()
        .collect();
    assert_eq!(set.len(), 2);
}

/// Splits a serializable string back into names: every name is wrapped in backticks
/// with inner backticks doubled, and names are joined with a dot. This inverse exists
/// only in the test; the escaping must be uniquely decodable for any name.
fn unescape_path(text: &str) -> Option<Vec<String>> {
    let chars: Vec<char> = text.chars().collect();
    let mut names = Vec::new();
    let mut i = 0;
    loop {
        if chars.get(i) != Some(&'`') {
            return None;
        }
        i += 1;
        let mut name = String::new();
        loop {
            match chars.get(i)? {
                '`' if chars.get(i + 1) == Some(&'`') => {
                    name.push('`');
                    i += 2;
                }
                '`' => {
                    i += 1;
                    break;
                }
                other => {
                    name.push(*other);
                    i += 1;
                }
            }
        }
        names.push(name);
        match chars.get(i) {
            None => return Some(names),
            Some('.') => i += 1,
            Some(_) => return None,
        }
    }
}

#[test]
fn serializable_strings_round_trip_for_random_names() {
    let alphabet: Vec<char> = "ab`.\\ \"'é😀_-%\u{0}\n,*\r".chars().collect();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let name = |next: &mut dyn FnMut() -> u64| -> String {
        (0..(next() % 8))
            .map(|_| alphabet[(next() as usize) % alphabet.len()])
            .collect()
    };
    for _ in 0..20_000 {
        let names = [name(&mut next), name(&mut next), name(&mut next)];
        if names[0] == UNKNOWN || names[1] == UNKNOWN {
            continue;
        }
        let identifier = ObjectIdentifier::of(names[0].clone(), names[1].clone(), names[2].clone());
        let text = identifier.as_serializable_string().unwrap();
        assert_eq!(unescape_path(&text), Some(names.to_vec()), "{text:?}");
        assert_eq!(identifier.to_string(), text);
    }
}

#[test]
fn long_and_hostile_names_round_trip_with_bounded_growth() {
    let long_names = [
        "`".repeat(100_000),
        ",".repeat(100_000),
        "*".repeat(100_000),
        ".".repeat(100_000),
        "é😀".repeat(50_000),
        "\0".repeat(10_000),
    ];
    for name in long_names {
        let identifier = ObjectIdentifier::of("c", "d", name.clone());
        let text = identifier.as_serializable_string().unwrap();
        assert!(text.len() <= 2 * name.len() + 20);
        assert_eq!(
            unescape_path(&text),
            Some(vec!["c".to_owned(), "d".to_owned(), name])
        );
    }
    for name in ["", ",", "*", "a,b", "\u{0}", "\r\n", "<UNKNOWN", "`", "``"] {
        let identifier = ObjectIdentifier::of(name, name, name);
        let text = identifier.as_serializable_string().unwrap_or_default();
        if name != UNKNOWN {
            let expected = vec![name.to_owned(); 3];
            assert_eq!(unescape_path(&text), Some(expected), "{name:?}");
        }
    }
}
