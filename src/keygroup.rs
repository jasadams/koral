//! Key groups, which place keyed state on instances: a key belongs to one of
//! [`MAX_KEY_GROUPS`] fixed groups, and a stage running `p` instances gives each a
//! contiguous range of groups, as Flink does. The group count is fixed, so a job may
//! restart with another `p` and every key's group stays the same.
//!
//! The group of a key is `xxh3_64(state::encode(key values)) % MAX_KEY_GROUPS`, using
//! Koral's own value encoding (NULL is a value like any other). The group-to-instance
//! formulas are Flink's: `KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup` and
//! `computeKeyGroupRangeForOperatorIndex`.

use crate::state;
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::common::ScalarValue;
use std::ops::RangeInclusive;

/// Flink's upper bound for its maximum parallelism. Koral keeps no per-group snapshot
/// metadata, so a large fixed count costs nothing, and it caps `--cores`.
pub const MAX_KEY_GROUPS: usize = 32_768;

/// The key group of a key given as its values.
pub fn key_group(values: &[ScalarValue]) -> Result<usize> {
    Ok(key_group_of_encoded(&state::encode(values)?))
}

/// The key group of each row of key columns (one array per key column, equal lengths).
pub fn key_groups(columns: &[ArrayRef]) -> Result<Vec<usize>> {
    let rows = columns.first().map_or(0, |c| c.len());
    let mut encoded = Vec::new();
    (0..rows)
        .map(|row| {
            encoded.clear();
            for column in columns {
                state::encode_row(&mut encoded, column.as_ref(), row)?;
            }
            Ok(key_group_of_encoded(&encoded))
        })
        .collect()
}

/// The key group of a key already encoded by [`state::encode`].
pub fn key_group_of_encoded(encoded: &[u8]) -> usize {
    (xxhash_rust::xxh3::xxh3_64(encoded) % MAX_KEY_GROUPS as u64) as usize
}

/// The instance (of `parallelism`) that owns key group `group`.
pub fn owner(group: usize, parallelism: usize) -> usize {
    assert!(group < MAX_KEY_GROUPS, "key group {group} is out of range");
    assert!(
        (1..=MAX_KEY_GROUPS).contains(&parallelism),
        "parallelism {parallelism} is out of range"
    );
    group * parallelism / MAX_KEY_GROUPS
}

/// Whether an instance that owns `groups` owns only some of the key groups, so that its
/// rows were sent to it by their keys.
pub fn owns_part(groups: &RangeInclusive<usize>) -> bool {
    *groups != (0..=MAX_KEY_GROUPS - 1)
}

/// The key groups instance `index` (of `parallelism`) owns, first to last.
pub fn range(index: usize, parallelism: usize) -> RangeInclusive<usize> {
    assert!(
        (1..=MAX_KEY_GROUPS).contains(&parallelism),
        "parallelism {parallelism} is out of range"
    );
    assert!(index < parallelism, "instance {index} of {parallelism} does not exist");
    let start = (index * MAX_KEY_GROUPS).div_ceil(parallelism);
    let end = ((index + 1) * MAX_KEY_GROUPS - 1) / parallelism;
    start..=end
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// Flink's `computeKeyGroupRangeForOperatorIndex`, written out as Flink writes it.
    fn flink_range(max: usize, p: usize, index: usize) -> (usize, usize) {
        ((index * max).div_ceil(p), ((index + 1) * max - 1) / p)
    }

    #[test]
    fn ranges_follow_flink_s_formula_and_tile_every_group_once() {
        for p in [1, 3, 10, MAX_KEY_GROUPS] {
            let mut next = 0;
            for index in 0..p {
                let r = range(index, p);
                let (start, end) = flink_range(MAX_KEY_GROUPS, p, index);
                assert_eq!((*r.start(), *r.end()), (start, end), "p = {p}, instance {index}");
                assert_eq!(*r.start(), next, "p = {p}: ranges are contiguous");
                next = r.end() + 1;
            }
            assert_eq!(next, MAX_KEY_GROUPS, "p = {p}: every group is owned");
        }
    }

    #[test]
    fn a_group_is_owned_by_the_instance_whose_range_holds_it() {
        for p in [1, 3, 10, MAX_KEY_GROUPS] {
            for group in 0..MAX_KEY_GROUPS {
                let index = owner(group, p);
                assert!(index < p);
                assert!(
                    range(index, p).contains(&group),
                    "p = {p}, group {group}, owner {index}"
                );
            }
        }
    }

    #[test]
    fn ranges_have_the_sizes_flink_gives_them() {
        // p = 1: one instance has all of them.
        assert_eq!(range(0, 1), 0..=32_767);
        // p = 3: 32,768 = 3 * 10,922 + 2.
        assert_eq!(range(0, 3), 0..=10_922);
        assert_eq!(range(1, 3), 10_923..=21_845);
        assert_eq!(range(2, 3), 21_846..=32_767);
        // p = 10: eight ranges of 3,277 and two of 3,276 by Flink's rounding.
        let sizes: Vec<usize> = (0..10).map(|i| range(i, 10).count()).collect();
        assert_eq!(sizes.iter().sum::<usize>(), MAX_KEY_GROUPS);
        assert_eq!(sizes.iter().filter(|&&s| s == 3_277).count(), 8);
        assert_eq!(sizes.iter().filter(|&&s| s == 3_276).count(), 2);
        assert_eq!(range(0, 10), 0..=3_276);
        assert_eq!(range(1, 10), 3_277..=6_553);
        assert_eq!(range(9, 10), 29_492..=32_767);
        // p = 32,768: one group each.
        assert_eq!(range(0, MAX_KEY_GROUPS), 0..=0);
        assert_eq!(range(32_767, MAX_KEY_GROUPS), 32_767..=32_767);
        assert_eq!(owner(12_345, MAX_KEY_GROUPS), 12_345);
    }

    #[test]
    fn a_key_s_group_is_xxh3_of_its_encoding_and_never_changes() {
        let key = [ScalarValue::Utf8(Some("tenant-1".into())), ScalarValue::Int64(Some(42))];
        let encoded = state::encode(&key).unwrap();
        assert_eq!(
            key_group(&key).unwrap(),
            (xxhash_rust::xxh3::xxh3_64(&encoded) % 32_768) as usize
        );
        // Stored state is placed by this function, so its values are fixed.
        assert_eq!(key_group(&[ScalarValue::Utf8(Some("a".into()))]).unwrap(), GROUP_OF_A);
        assert_eq!(key_group(&[ScalarValue::Int64(Some(0))]).unwrap(), GROUP_OF_ZERO);
        assert_eq!(key_group(&[ScalarValue::Utf8(None)]).unwrap(), GROUP_OF_NULL);
        // NULL is a value, and differs from the empty string and from NULL of another position.
        assert_ne!(
            key_group(&[ScalarValue::Utf8(None)]).unwrap(),
            key_group(&[ScalarValue::Utf8(Some(String::new()))]).unwrap()
        );
        assert!(key_group(&[ScalarValue::Utf8(None), ScalarValue::Int64(Some(1))]).unwrap() < MAX_KEY_GROUPS);
    }

    #[test]
    fn groups_of_columns_equal_the_groups_of_their_values() {
        use datafusion::arrow::array::{BooleanArray, Float64Array, Int32Array, Int64Array, StringArray};
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![Some("a"), None, Some("")])),
            Arc::new(Int64Array::from(vec![Some(1), Some(-2), None])),
            Arc::new(Int32Array::from(vec![Some(7), None, Some(9)])),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(-0.0)])),
        ];
        let groups = key_groups(&columns).unwrap();
        for (row, group) in groups.iter().enumerate() {
            let values: Vec<ScalarValue> = columns
                .iter()
                .map(|c| ScalarValue::try_from_array(c, row).unwrap())
                .collect();
            assert_eq!(*group, key_group(&values).unwrap(), "row {row}");
        }
    }

    const GROUP_OF_A: usize = 7_274;
    const GROUP_OF_ZERO: usize = 14_749;
    const GROUP_OF_NULL: usize = 27_867;
}
