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
// Modified for Koral from flink-table-common
// table/connector/ChangelogModeTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.
// Mapping: testToString (five parameter rows) -> to_string_matches_flink_rows. The
// remaining tests pin the builder, accessors and equality, with expectations taken
// from a run of the pinned Java.

use koral_connector_api::RowKind;
use koral_table_factory::ChangelogMode;

fn build(kinds: &[RowKind], key_only_deletes: bool) -> ChangelogMode {
    let mut builder = ChangelogMode::new_builder();
    for kind in kinds {
        builder = builder.add_contained_kind(*kind);
    }
    builder.key_only_deletes(key_only_deletes).build()
}

#[test]
fn to_string_matches_flink_rows() {
    for (mode, expected) in [
        (ChangelogMode::upsert(), "[INSERT, UPDATE_AFTER, ~DELETE]"),
        (
            ChangelogMode::upsert_with_key_only_deletes(false),
            "[INSERT, UPDATE_AFTER, DELETE]",
        ),
        (ChangelogMode::insert_only(), "[INSERT]"),
        (
            ChangelogMode::all(),
            "[INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE]",
        ),
        (
            build(
                &[
                    RowKind::Insert,
                    RowKind::UpdateBefore,
                    RowKind::UpdateAfter,
                    RowKind::Delete,
                ],
                true,
            ),
            "[INSERT, UPDATE_BEFORE, UPDATE_AFTER, ~DELETE]",
        ),
    ] {
        assert_eq!(mode.to_string(), expected);
    }
}

/// Every non-empty set of kinds with both key-only-delete flags, as the pinned Java
/// prints it.
#[test]
fn every_builder_combination_prints_like_flink() {
    let cases: &[(&[RowKind], bool, &str)] = &[
        (&[RowKind::Insert], false, "[INSERT]"),
        (&[RowKind::Insert], true, "[INSERT]"),
        (&[RowKind::UpdateBefore], false, "[UPDATE_BEFORE]"),
        (&[RowKind::UpdateBefore], true, "[UPDATE_BEFORE]"),
        (
            &[RowKind::Insert, RowKind::UpdateBefore],
            false,
            "[INSERT, UPDATE_BEFORE]",
        ),
        (
            &[RowKind::Insert, RowKind::UpdateBefore],
            true,
            "[INSERT, UPDATE_BEFORE]",
        ),
        (&[RowKind::UpdateAfter], false, "[UPDATE_AFTER]"),
        (&[RowKind::UpdateAfter], true, "[UPDATE_AFTER]"),
        (
            &[RowKind::Insert, RowKind::UpdateAfter],
            false,
            "[INSERT, UPDATE_AFTER]",
        ),
        (
            &[RowKind::Insert, RowKind::UpdateAfter],
            true,
            "[INSERT, UPDATE_AFTER]",
        ),
        (
            &[RowKind::UpdateBefore, RowKind::UpdateAfter],
            false,
            "[UPDATE_BEFORE, UPDATE_AFTER]",
        ),
        (
            &[RowKind::UpdateBefore, RowKind::UpdateAfter],
            true,
            "[UPDATE_BEFORE, UPDATE_AFTER]",
        ),
        (
            &[RowKind::Insert, RowKind::UpdateBefore, RowKind::UpdateAfter],
            false,
            "[INSERT, UPDATE_BEFORE, UPDATE_AFTER]",
        ),
        (
            &[RowKind::Insert, RowKind::UpdateBefore, RowKind::UpdateAfter],
            true,
            "[INSERT, UPDATE_BEFORE, UPDATE_AFTER]",
        ),
        (&[RowKind::Delete], false, "[DELETE]"),
        (&[RowKind::Delete], true, "[~DELETE]"),
        (
            &[RowKind::Insert, RowKind::Delete],
            false,
            "[INSERT, DELETE]",
        ),
        (
            &[RowKind::Insert, RowKind::Delete],
            true,
            "[INSERT, ~DELETE]",
        ),
        (
            &[RowKind::UpdateBefore, RowKind::Delete],
            false,
            "[UPDATE_BEFORE, DELETE]",
        ),
        (
            &[RowKind::UpdateBefore, RowKind::Delete],
            true,
            "[UPDATE_BEFORE, ~DELETE]",
        ),
        (
            &[RowKind::Insert, RowKind::UpdateBefore, RowKind::Delete],
            false,
            "[INSERT, UPDATE_BEFORE, DELETE]",
        ),
        (
            &[RowKind::Insert, RowKind::UpdateBefore, RowKind::Delete],
            true,
            "[INSERT, UPDATE_BEFORE, ~DELETE]",
        ),
        (
            &[RowKind::UpdateAfter, RowKind::Delete],
            false,
            "[UPDATE_AFTER, DELETE]",
        ),
        (
            &[RowKind::UpdateAfter, RowKind::Delete],
            true,
            "[UPDATE_AFTER, ~DELETE]",
        ),
        (
            &[RowKind::Insert, RowKind::UpdateAfter, RowKind::Delete],
            false,
            "[INSERT, UPDATE_AFTER, DELETE]",
        ),
        (
            &[RowKind::Insert, RowKind::UpdateAfter, RowKind::Delete],
            true,
            "[INSERT, UPDATE_AFTER, ~DELETE]",
        ),
        (
            &[RowKind::UpdateBefore, RowKind::UpdateAfter, RowKind::Delete],
            false,
            "[UPDATE_BEFORE, UPDATE_AFTER, DELETE]",
        ),
        (
            &[RowKind::UpdateBefore, RowKind::UpdateAfter, RowKind::Delete],
            true,
            "[UPDATE_BEFORE, UPDATE_AFTER, ~DELETE]",
        ),
        (
            &[
                RowKind::Insert,
                RowKind::UpdateBefore,
                RowKind::UpdateAfter,
                RowKind::Delete,
            ],
            false,
            "[INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE]",
        ),
        (
            &[
                RowKind::Insert,
                RowKind::UpdateBefore,
                RowKind::UpdateAfter,
                RowKind::Delete,
            ],
            true,
            "[INSERT, UPDATE_BEFORE, UPDATE_AFTER, ~DELETE]",
        ),
    ];
    assert_eq!(cases.len(), 30);
    for (kinds, key_only, expected) in cases {
        let mode = build(kinds, *key_only);
        assert_eq!(mode.to_string(), *expected);
        assert_eq!(mode.key_only_deletes(), *key_only);
        assert_eq!(mode.contained_kinds().len(), kinds.len());
    }
}

#[test]
fn the_empty_mode_is_rejected_with_flinks_message() {
    for flag in [false, true] {
        let payload = std::panic::catch_unwind(|| build(&[], flag)).unwrap_err();
        let text = payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap();
        assert_eq!(
            text,
            "At least one kind of row should be contained in a changelog."
        );
    }
}

#[test]
fn the_named_modes_equal_their_builder_forms() {
    assert_eq!(
        ChangelogMode::upsert(),
        ChangelogMode::upsert_with_key_only_deletes(true)
    );
    assert_ne!(
        ChangelogMode::upsert(),
        ChangelogMode::upsert_with_key_only_deletes(false)
    );
    assert_eq!(
        ChangelogMode::insert_only(),
        build(&[RowKind::Insert], false)
    );
    assert_ne!(
        ChangelogMode::insert_only(),
        build(&[RowKind::Insert], true)
    );
    assert_eq!(
        ChangelogMode::all(),
        build(
            &[
                RowKind::Delete,
                RowKind::UpdateAfter,
                RowKind::UpdateBefore,
                RowKind::Insert
            ],
            false
        )
    );
}

#[test]
fn contains_and_contains_only() {
    let upsert = ChangelogMode::upsert();
    assert!(upsert.contains(RowKind::Insert));
    assert!(!upsert.contains(RowKind::UpdateBefore));
    assert!(!upsert.contains_only(RowKind::Insert));
    assert!(ChangelogMode::insert_only().contains_only(RowKind::Insert));
    assert!(!ChangelogMode::insert_only().contains_only(RowKind::Delete));
    assert!(upsert.key_only_deletes());
    assert!(!ChangelogMode::all().key_only_deletes());
    assert!(!ChangelogMode::insert_only().key_only_deletes());
    assert!(!ChangelogMode::upsert_with_key_only_deletes(false).key_only_deletes());
}

#[test]
fn a_repeated_kind_is_one_kind() {
    let mode = build(&[RowKind::Insert, RowKind::Insert], false);
    assert_eq!(mode, ChangelogMode::insert_only());
    assert_eq!(mode.to_string(), "[INSERT]");
}
