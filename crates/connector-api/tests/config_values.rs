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
// Modified for Koral from flink-core tests TimeUtilsTest.java,
// TimeUtilsPrettyPrintingTest.java, MemorySizeTest.java and
// MemorySizePrettyPrintingTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Mapping:
// TimeUtilsTest:
// - testParseDurationNanos -> time_parse_duration_nanos.
// - testParseDurationMicros -> time_parse_duration_micros.
// - testParseDurationMillis -> time_parse_duration_millis.
// - testParseDurationSeconds/testParseDurationMinutes/testParseDurationHours/
//   testParseDurationDays -> time_parse_duration_seconds_minutes_hours_days.
// - testParseDurationUpperCase/testParseDurationTrim ->
//   time_parse_duration_upper_case_and_trim.
// - testParseDurationISO8601 -> time_parse_duration_iso8601.
// - testParseDurationInvalid: the null case is skipped because Rust strings have
//   no null; the remaining inputs are in
//   time_parse_duration_invalid_without_null plus the exact-message tests.
// - testParseDurationNumberOverflow -> time_parse_duration_overflow_message.
// - testGetStringInMillis -> time_get_string_in_millis.
// TimeUtilsPrettyPrintingTest.testFormatting ->
// time_format_with_highest_unit_matches_pinned_test; the negative
// `Duration.ofMillis(-1)` row is skipped because Rust `Duration` is unsigned.
// MemorySizeTest:
// - testUnitConversion -> memory_unit_conversion.
// - testInvalid: the negative constructor argument is covered by
//   memory_unit_conversion; Rust has no null.
// - testStandardUtils -> memory_standard_utils (clone/hash/display equality; no
//   Java serialization).
// - testParseBytes/testParseKibiBytes/testParseMebiBytes/testParseGibiBytes/
//   testParseTebiBytes -> memory_parse_bytes_kibi_mebi_gibi_tebi.
// - testUpperCase/testTrimBeforeParse/testParseWithDefaultUnit ->
//   memory_upper_case_trim_and_default_unit.
// - testParseInvalid: the null case is skipped; the rest are in
//   memory_invalid_and_message_contract.
// - testParseNumberOverflow/testParseNumberTimeUnitOverflow ->
//   memory_invalid_and_message_contract.
// - testDivideByLong/testDivideByNegativeLong -> memory_arithmetic_matches_flink.
// - testToHumanReadableString -> memory_to_human_readable.
// MemorySizePrettyPrintingTest.testFormatting -> memory_display_matches_flink.
// StructuredOptionsSplitterTest.testParse and
// StructuredOptionsSplitterEscapeTest.testEscapeWithSingleQuote are unit tests
// in `src/config/splitter.rs`.

use koral_connector_api::config::{MemorySize, MemoryUnit, TimeUtils};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

fn panic_message<F: FnOnce() -> R, R: std::fmt::Debug>(operation: F) -> String {
    let payload = catch_unwind(AssertUnwindSafe(operation)).expect_err("expected a panic");
    payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_default()
}

#[test]
fn time_parse_duration_nanos() {
    assert_eq!(
        TimeUtils::parse_duration("424562ns")
            .unwrap()
            .subsec_nanos(),
        424562
    );
    for text in [
        "424562nano",
        "424562nanos",
        "424562nanosecond",
        "424562nanoseconds",
        "424562 ns",
    ] {
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap().subsec_nanos(),
            424562
        );
    }
    assert_eq!(
        TimeUtils::parse_duration("9223372036854775807000001 ns").unwrap(),
        Duration::from_millis(9_223_372_036_854_775_807)
            .checked_add(Duration::from_nanos(1))
            .unwrap()
    );
}

#[test]
fn time_parse_duration_micros() {
    for text in [
        "565731µs",
        "565731micro",
        "565731micros",
        "565731microsecond",
        "565731microseconds",
        "565731 µs",
    ] {
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap().subsec_nanos(),
            565_731_000
        );
    }
}

#[test]
fn time_parse_duration_millis() {
    for text in [
        "1234",
        "1234ms",
        "1234milli",
        "1234millis",
        "1234millisecond",
        "1234milliseconds",
        "1234 ms",
    ] {
        assert_eq!(TimeUtils::parse_duration(text).unwrap().as_millis(), 1234);
    }
}

#[test]
fn time_parse_duration_seconds_minutes_hours_days() {
    for text in [
        "667766s",
        "667766sec",
        "667766secs",
        "667766second",
        "667766seconds",
        "667766 s",
    ] {
        assert_eq!(TimeUtils::parse_duration(text).unwrap().as_secs(), 667_766);
    }
    for text in [
        "7657623m",
        "7657623min",
        "7657623minute",
        "7657623minutes",
        "7657623 min",
    ] {
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap().as_secs(),
            7_657_623 * 60
        );
    }
    for text in ["987654h", "987654hour", "987654hours", "987654 h"] {
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap().as_secs(),
            987_654 * 3_600
        );
    }
    for text in ["987654d", "987654day", "987654days", "987654 d"] {
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap().as_secs(),
            987_654 * 86_400
        );
    }
}

#[test]
fn time_parse_duration_upper_case_and_trim() {
    assert_eq!(TimeUtils::parse_duration("1 NS").unwrap().as_nanos(), 1);
    assert_eq!(
        TimeUtils::parse_duration("1 MICRO").unwrap().as_nanos(),
        1_000
    );
    assert_eq!(TimeUtils::parse_duration("1 MS").unwrap().as_millis(), 1);
    assert_eq!(TimeUtils::parse_duration("1 S").unwrap().as_secs(), 1);
    assert_eq!(TimeUtils::parse_duration("1 MIN").unwrap().as_secs(), 60);
    assert_eq!(TimeUtils::parse_duration("1 H").unwrap().as_secs(), 3_600);
    assert_eq!(TimeUtils::parse_duration("1 D").unwrap().as_secs(), 86_400);
    assert_eq!(
        TimeUtils::parse_duration("      155      ")
            .unwrap()
            .as_millis(),
        155
    );
    assert_eq!(
        TimeUtils::parse_duration("      155      ms   ")
            .unwrap()
            .as_millis(),
        155
    );
    // Java `String.trim` removes code points <= U+0020, including NUL and the
    // U+001C..U+001F separators, but keeps non-breaking spaces and EM SPACE.
    assert_eq!(TimeUtils::parse_duration("1\0s").unwrap().as_secs(), 1);
    assert_eq!(
        TimeUtils::parse_duration("1\u{001c}s").unwrap().as_secs(),
        1
    );
    assert!(TimeUtils::parse_duration("1\u{a0}s").is_err());
    assert!(TimeUtils::parse_duration("1\u{2003}s").is_err());
}

#[test]
fn time_parse_duration_iso8601() {
    assert_eq!(
        TimeUtils::parse_duration("PT20.345S").unwrap().as_millis(),
        20_345
    );
    assert_eq!(TimeUtils::parse_duration("PT15M").unwrap().as_secs(), 900);
    assert_eq!(
        TimeUtils::parse_duration("PT10H").unwrap().as_secs(),
        36_000
    );
    assert_eq!(
        TimeUtils::parse_duration("P2DT3H4M").unwrap().as_secs(),
        183_840
    );
}

#[test]
fn time_parse_duration_iso8601_accepted() {
    for (text, expected) in [
        ("PT1H", Duration::from_secs(3_600)),
        ("P1D", Duration::from_secs(86_400)),
        ("P1Dt", Duration::from_secs(86_400)),
        ("p35dt", Duration::from_secs(35 * 86_400)),
        ("P1Dt1H", Duration::from_secs(90_000)),
        ("P1DT1H", Duration::from_secs(90_000)),
        ("PT1M", Duration::from_secs(60)),
        ("PT1S", Duration::from_secs(1)),
        ("PT1.5S", Duration::from_millis(1_500)),
        ("PT1,5S", Duration::from_millis(1_500)),
        ("PT1.S", Duration::from_secs(1)),
        ("+PT1S", Duration::from_secs(1)),
        ("pt1s", Duration::from_secs(1)),
        ("P1d", Duration::from_secs(86_400)),
        ("PT1H2M3S", Duration::from_secs(3_723)),
        ("PT1H3S", Duration::from_secs(3_603)),
        ("PT1H2M3.5S", Duration::from_millis(3_723_500)),
        ("P1DT1H2M3S", Duration::from_secs(90_123)),
        ("PT1H-30M", Duration::from_secs(1_800)),
        ("P1DT-1H", Duration::from_secs(82_800)),
        ("-PT-2H", Duration::from_secs(7_200)),
        ("P0D", Duration::ZERO),
        ("-PT0S", Duration::ZERO),
        ("-P0D", Duration::ZERO),
        ("P1DT-24H", Duration::ZERO),
        ("P-1DT24H", Duration::ZERO),
        ("PT0.000000001S", Duration::from_nanos(1)),
        ("PT1.000000000S", Duration::from_secs(1)),
        (
            "PT9223372036854775807.999999999S",
            Duration::new(i64::MAX as u64, 999_999_999),
        ),
    ] {
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap(),
            expected,
            "unexpected result for {text:?}"
        );
    }
}

#[test]
fn time_parse_duration_iso8601_rejected() {
    for text in [
        "P2H",
        "P2S",
        "P2M",
        "P2DT",
        "P1DT",
        "Pt",
        "P",
        "PT",
        "PT1M2H",
        "PT1H1H",
        "P1D2D",
        "PT1H2M3S4S",
        "PT1.5H",
        "PT1.5M",
        "PT1,5H",
        "P1DT1.5H",
        "PT1.1234567891S",
        "PT1.1234567890S",
        "P1Y",
        "P1W",
        "PT1.5",
        "PT.5S",
        "P1D1H",
        "PT1S-1S",
        "PT-1S+1S",
        "P1D T1H",
        "PT 1S",
    ] {
        let expected = format!(
            "text does not start with a number, and is not a valid ISO-8601 duration format: {text}"
        );
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap_err().to_string(),
            expected,
            "unexpected error for {text:?}"
        );
    }
}

#[test]
fn time_parse_duration_negative_iso() {
    for text in [
        "-PT1S", "PT-1S", "-P1D", "P-1D", "-PT6H3M", "-PT0.5S", "PT-0.5S", "P1DT-25H", "PT-1H",
    ] {
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap_err().to_string(),
            "negative duration is not supported",
            "unexpected error for {text:?}"
        );
    }
}

#[test]
fn time_parse_duration_iso_multibyte_suffix_returns_error() {
    for text in [
        "P1é",
        "PT1é",
        "P75µD",
        "P1😀",
        "P1\u{a0}",
        "P1\u{2003}",
        "PT1\u{00b5}S",
    ] {
        let expected = format!(
            "text does not start with a number, and is not a valid ISO-8601 duration format: {text}"
        );
        assert_eq!(
            TimeUtils::parse_duration(text).unwrap_err().to_string(),
            expected,
            "unexpected error for {text:?}"
        );
    }
}

#[test]
fn time_parse_duration_invalid_without_null() {
    assert_eq!(
        TimeUtils::parse_duration("").unwrap_err().to_string(),
        "argument is an empty- or whitespace-only string"
    );
    assert_eq!(
        TimeUtils::parse_duration("     ").unwrap_err().to_string(),
        "argument is an empty- or whitespace-only string"
    );
    for text in [
        "foobar or fubar or foo bazz",
        "16 gjah",
        "16 16 17 18 ms",
        "-100 ms",
    ] {
        assert!(
            TimeUtils::parse_duration(text).is_err(),
            "expected invalid duration {text:?}"
        );
    }
}

#[test]
fn time_parse_duration_unit_message() {
    let units = "DAYS: (d | day | days), HOURS: (h | hour | hours), MINUTES: (min | m | minute | minutes), SECONDS: (s | sec | secs | second | seconds), MILLISECONDS: (ms | milli | millis | millisecond | milliseconds), MICROSECONDS: (µs | micro | micros | microsecond | microseconds), NANOSECONDS: (ns | nano | nanos | nanosecond | nanoseconds)";
    assert_eq!(
        TimeUtils::parse_duration("1 gjah").unwrap_err().to_string(),
        format!(
            "Time interval unit label 'gjah' does not match any of the recognized units: {units}"
        )
    );
    assert_eq!(
        TimeUtils::parse_duration("100000000000000000000000000000000000000000 gjah")
            .unwrap_err()
            .to_string(),
        format!(
            "Time interval unit label 'gjah' does not match any of the recognized units: {units}"
        )
    );
}

#[test]
fn time_parse_duration_overflow_message() {
    let number = "10000000000000000000000000000000000000000";
    assert_eq!(
        TimeUtils::parse_duration(&format!("{number} ms"))
            .unwrap_err()
            .to_string(),
        format!("The value '{number}' cannot be represented as Duration (numeric overflow).")
    );
    assert_eq!(
        TimeUtils::parse_duration("9223372036854775808 s")
            .unwrap_err()
            .to_string(),
        "The value '9223372036854775808' cannot be represented as Duration (numeric overflow)."
    );
}

#[test]
fn time_format_with_highest_unit_matches_pinned_test() {
    for (duration, expected) in [
        (Duration::from_secs(210), "210 s"),
        (Duration::from_nanos(100), "100 ns"),
        (Duration::from_secs(120), "2 min"),
        (Duration::from_millis(200), "200 ms"),
        (Duration::from_secs(3_603), "3603 s"),
        (Duration::ZERO, "0 ms"),
        (Duration::from_secs(60), "1 min"),
        (Duration::from_secs(23 * 3_600), "23 h"),
        (Duration::from_secs(86_400), "1 d"),
        (Duration::from_secs(24 * 3_600), "1 d"),
        (
            Duration::from_millis(i64::MAX as u64),
            "9223372036854775807 ms",
        ),
        (
            Duration::from_millis(i64::MAX as u64) + Duration::from_nanos(1),
            "9223372036854775807000001 ns",
        ),
    ] {
        assert_eq!(
            TimeUtils::format_with_highest_unit(duration),
            expected,
            "unexpected formatting for {duration:?}"
        );
    }
}

#[test]
fn time_get_string_in_millis() {
    assert_eq!(
        TimeUtils::get_string_in_millis(Duration::from_millis(4567)),
        "4567ms"
    );
    assert_eq!(
        TimeUtils::get_string_in_millis(Duration::from_secs(4567)),
        "4567000ms"
    );
    assert_eq!(
        TimeUtils::get_string_in_millis(Duration::from_micros(4567)),
        "4ms"
    );
    assert_eq!(
        panic_message(|| {
            TimeUtils::get_string_in_millis(Duration::from_secs((i64::MAX / 1_000) as u64 + 1))
        }),
        "long overflow"
    );
}

#[test]
fn memory_unit_conversion() {
    let zero = MemorySize::ZERO;
    assert_eq!(
        (
            zero.get_bytes(),
            zero.get_kibi_bytes(),
            zero.get_mebi_bytes(),
            zero.get_gibi_bytes(),
            zero.get_tebi_bytes()
        ),
        (0, 0, 0, 0, 0)
    );
    let bytes = MemorySize::new(955);
    assert_eq!(
        (
            bytes.get_bytes(),
            bytes.get_kibi_bytes(),
            bytes.get_mebi_bytes(),
            bytes.get_gibi_bytes(),
            bytes.get_tebi_bytes()
        ),
        (955, 0, 0, 0, 0)
    );
    let kilos = MemorySize::new(18_500);
    assert_eq!(
        (
            kilos.get_bytes(),
            kilos.get_kibi_bytes(),
            kilos.get_mebi_bytes(),
            kilos.get_gibi_bytes(),
            kilos.get_tebi_bytes()
        ),
        (18_500, 18, 0, 0, 0)
    );
    let megas = MemorySize::new(15 * 1024 * 1024);
    assert_eq!(
        (
            megas.get_bytes(),
            megas.get_kibi_bytes(),
            megas.get_mebi_bytes(),
            megas.get_gibi_bytes(),
            megas.get_tebi_bytes()
        ),
        (15_728_640, 15_360, 15, 0, 0)
    );
    let teras = MemorySize::new(2 * 1024 * 1024 * 1024 * 1024 + 10);
    assert_eq!(
        (
            teras.get_bytes(),
            teras.get_kibi_bytes(),
            teras.get_mebi_bytes(),
            teras.get_gibi_bytes(),
            teras.get_tebi_bytes()
        ),
        (2_199_023_255_562, 2_147_483_648, 2_097_152, 2_048, 2)
    );
    assert_eq!(MemorySize::MAX_VALUE.get_bytes(), i64::MAX);
    assert_eq!(MemorySize::MAX_VALUE.get_mebi_bytes(), -1);
    assert_eq!(MemorySize::of_mebi_bytes(7).get_bytes(), 7 * 1024 * 1024);
    assert_eq!(MemorySize::of_mebi_bytes(7).get_mebi_bytes(), 7);
    assert_eq!(
        panic_message(|| MemorySize::of_mebi_bytes(-1)),
        "bytes must be >= 0"
    );
    assert_eq!(panic_message(|| MemorySize::new(-1)), "bytes must be >= 0");
}

#[test]
fn memory_standard_utils() {
    let size = MemorySize::new(1_234_567_890);
    let cloned = size;
    assert_eq!(cloned, size);
    let mut original_hash = DefaultHasher::new();
    size.hash(&mut original_hash);
    let mut cloned_hash = DefaultHasher::new();
    cloned.hash(&mut cloned_hash);
    assert_eq!(original_hash.finish(), cloned_hash.finish());
    assert_eq!(cloned.to_string(), size.to_string());
    assert_eq!(size.to_string(), "1234567890 bytes");
}

#[test]
fn memory_parse_bytes_kibi_mebi_gibi_tebi() {
    for text in ["1234", "1234b", "1234 b", "1234bytes", "1234 bytes"] {
        assert_eq!(MemorySize::parse_bytes(text).unwrap(), 1234);
    }
    for text in [
        "667766k",
        "667766 k",
        "667766kb",
        "667766 kb",
        "667766kibibytes",
        "667766 kibibytes",
    ] {
        assert_eq!(MemorySize::parse(text).unwrap().get_kibi_bytes(), 667_766);
    }
    for text in [
        "7657623m",
        "7657623 m",
        "7657623mb",
        "7657623 mb",
        "7657623mebibytes",
        "7657623 mebibytes",
    ] {
        assert_eq!(MemorySize::parse(text).unwrap().get_mebi_bytes(), 7_657_623);
    }
    for text in [
        "987654g",
        "987654 g",
        "987654gb",
        "987654 gb",
        "987654gibibytes",
        "987654 gibibytes",
    ] {
        assert_eq!(MemorySize::parse(text).unwrap().get_gibi_bytes(), 987_654);
    }
    for text in [
        "1234567t",
        "1234567 t",
        "1234567tb",
        "1234567 tb",
        "1234567tebibytes",
        "1234567 tebibytes",
    ] {
        assert_eq!(MemorySize::parse(text).unwrap().get_tebi_bytes(), 1_234_567);
    }
}

#[test]
fn memory_upper_case_trim_and_default_unit() {
    for (text, bytes) in [
        ("1 B", 1),
        ("1 K", 1024),
        ("1 M", 1024 * 1024),
        ("1 G", 1024 * 1024 * 1024),
        ("1 T", 1024i64.pow(4)),
    ] {
        assert_eq!(MemorySize::parse(text).unwrap().get_bytes(), bytes);
    }
    assert_eq!(MemorySize::parse_bytes("      155      ").unwrap(), 155);
    assert_eq!(
        MemorySize::parse_bytes("      155      bytes   ").unwrap(),
        155
    );
    assert_eq!(
        MemorySize::parse_with_default_unit("7", MemoryUnit::MegaBytes)
            .unwrap()
            .get_mebi_bytes(),
        7
    );
    assert_eq!(
        MemorySize::parse_with_default_unit("7", MemoryUnit::MegaBytes)
            .unwrap()
            .get_kibi_bytes(),
        7_168
    );
    assert_ne!(
        MemorySize::parse_with_default_unit("7340032", MemoryUnit::MegaBytes)
            .unwrap()
            .get_mebi_bytes(),
        7
    );
    for text in ["7m", "7 m", "7mb", "7 mb", "7mebibytes", "7 mebibytes"] {
        let parsed = MemorySize::parse_with_default_unit(text, MemoryUnit::MegaBytes).unwrap();
        assert_eq!(parsed.get_mebi_bytes(), 7);
        assert_eq!(parsed.get_kibi_bytes(), 7_168);
    }
    assert!(!MemoryUnit::has_unit("7").unwrap());
    assert!(MemoryUnit::has_unit("7m").unwrap());
    assert!(MemoryUnit::has_unit("7 m").unwrap());
    assert!(!MemoryUnit::has_unit("7 ").unwrap());
    assert!(MemoryUnit::has_unit("\u{a0}").unwrap());
    assert!(MemoryUnit::has_unit("").is_err());
}

#[test]
fn memory_invalid_and_message_contract() {
    assert_eq!(
        MemorySize::parse_bytes("").unwrap_err().to_string(),
        "argument is an empty- or whitespace-only string"
    );
    assert_eq!(
        MemorySize::parse_bytes("     ").unwrap_err().to_string(),
        "argument is an empty- or whitespace-only string"
    );
    assert_eq!(
        MemorySize::parse_bytes("foobar or fubar or foo bazz")
            .unwrap_err()
            .to_string(),
        "text does not start with a number"
    );
    assert_eq!(
        MemorySize::parse_bytes("-100 bytes")
            .unwrap_err()
            .to_string(),
        "text does not start with a number"
    );
    assert_eq!(
        MemorySize::parse_bytes("16 gjah").unwrap_err().to_string(),
        "Memory size unit 'gjah' does not match any of the recognized units: (b | bytes) / (k | kb | kibibytes) / (m | mb | mebibytes) / (g | gb | gibibytes) / (t | tb | tebibytes)"
    );
    assert_eq!(
        MemorySize::parse_bytes("16 16 17 18 bytes")
            .unwrap_err()
            .to_string(),
        "Memory size unit '16 17 18 bytes' does not match any of the recognized units: (b | bytes) / (k | kb | kibibytes) / (m | mb | mebibytes) / (g | gb | gibibytes) / (t | tb | tebibytes)"
    );
    assert_eq!(
        MemorySize::parse_bytes("100000000000000000000000000000000 bytes")
            .unwrap_err()
            .to_string(),
        "The value '100000000000000000000000000000000' cannot be re represented as 64bit number (numeric overflow)."
    );
    assert_eq!(
        MemorySize::parse_bytes("9223372036854775808")
            .unwrap_err()
            .to_string(),
        "The value '9223372036854775808' cannot be re represented as 64bit number (numeric overflow)."
    );
    assert_eq!(
        MemorySize::parse_bytes("100000000000000 tb")
            .unwrap_err()
            .to_string(),
        "The value '100000000000000 tb' cannot be re represented as 64bit number of bytes (numeric overflow)."
    );
    assert_eq!(
        MemorySize::parse_bytes("1\u{a0}k").unwrap_err().to_string(),
        "Memory size unit '\u{a0}k' does not match any of the recognized units: (b | bytes) / (k | kb | kibibytes) / (m | mb | mebibytes) / (g | gb | gibibytes) / (t | tb | tebibytes)"
    );
    assert_eq!(
        MemorySize::parse_bytes("\u{a0}").unwrap_err().to_string(),
        "text does not start with a number"
    );
    assert_eq!(MemorySize::parse_bytes("1\0k").unwrap(), 1024);
    assert_eq!(MemorySize::parse_bytes("1\u{001c}k").unwrap(), 1024);
    assert!(MemorySize::parse_bytes("1\u{2003}k").is_err());
    let error = MemorySize::parse_bytes("16 gjah").unwrap_err();
    assert_eq!(error.to_string(), error.message());
    let _: &dyn std::error::Error = &error;
}

#[test]
fn memory_display_matches_flink() {
    for (bytes, expected) in [
        (0, "0 bytes"),
        (1, "1 bytes"),
        (100, "100 bytes"),
        (1024, "1 kb"),
        (1025, "1025 bytes"),
        (1_048_576, "1 mb"),
        (1_073_741_824, "1 gb"),
        (1_073_741_825, "1073741825 bytes"),
        (1_099_511_627_776, "1099511627776 bytes"),
        (2_199_023_255_552, "2199023255552 bytes"),
        (1_125_899_906_842_624, "1125899906842624 bytes"),
        (i64::MAX, "9223372036854775807 bytes"),
        (1_000_000_000_000, "976562500 kb"),
        (1_000_000_000_000_000, "976562500000 kb"),
    ] {
        assert_eq!(
            MemorySize::new(bytes).to_string(),
            expected,
            "unexpected display for {bytes}"
        );
    }
}

#[test]
fn memory_to_human_readable() {
    for (bytes, expected) in [
        (0, "0 bytes"),
        (1, "1 bytes"),
        (1024, "1024 bytes"),
        (1025, "1.001kb (1025 bytes)"),
        (1536, "1.500kb (1536 bytes)"),
        (1_048_576, "1024.000kb (1048576 bytes)"),
        (1_000_000, "976.563kb (1000000 bytes)"),
        (1_000_000_000, "953.674mb (1000000000 bytes)"),
        (1_000_000_000_000, "931.323gb (1000000000000 bytes)"),
        (1_000_000_000_000_000, "909.495tb (1000000000000000 bytes)"),
        (1_099_511_627_776, "1024.000gb (1099511627776 bytes)"),
        (2_199_023_255_552, "2.000tb (2199023255552 bytes)"),
        (i64::MAX, "8388608.000tb (9223372036854775807 bytes)"),
    ] {
        assert_eq!(
            MemorySize::new(bytes).to_human_readable_string(),
            expected,
            "unexpected human-readable output for {bytes}"
        );
    }
}

#[test]
fn memory_arithmetic_matches_flink() {
    assert_eq!(MemorySize::new(1).add(MemorySize::new(2)).get_bytes(), 3);
    assert_eq!(
        panic_message(|| MemorySize::MAX_VALUE.add(MemorySize::new(1))),
        "long overflow"
    );
    assert_eq!(
        MemorySize::new(3).subtract(MemorySize::new(1)).get_bytes(),
        2
    );
    assert_eq!(
        panic_message(|| MemorySize::new(1).subtract(MemorySize::new(2))),
        "bytes must be >= 0"
    );
    assert_eq!(
        MemorySize::MAX_VALUE
            .subtract(MemorySize::MAX_VALUE)
            .get_bytes(),
        0
    );
    assert_eq!(MemorySize::new(3).multiply(1.5).get_bytes(), 4);
    assert_eq!(MemorySize::new(1).multiply(0.5).get_bytes(), 0);
    assert_eq!(MemorySize::MAX_VALUE.multiply(1.0).get_bytes(), i64::MAX);
    assert_eq!(
        MemorySize::new(i64::MAX - 1).multiply(1.0).get_bytes(),
        i64::MAX - 1
    );
    assert_eq!(
        MemorySize::new((1i64 << 53) + 1).multiply(1.0).get_bytes(),
        (1i64 << 53) + 1
    );
    assert_eq!(
        MemorySize::new(1i64 << 62).multiply(1.0).get_bytes(),
        1i64 << 62
    );
    assert_eq!(
        MemorySize::new(i64::MAX / 2).multiply(2.0).get_bytes(),
        i64::MAX - 1
    );
    assert_eq!(MemorySize::new(0).multiply(1_000_000.0).get_bytes(), 0);
    assert_eq!(MemorySize::new(0).multiply(f64::MAX).get_bytes(), 0);
    assert_eq!(MemorySize::new(1).multiply(0.0).get_bytes(), 0);
    assert_eq!(MemorySize::new(1).multiply(-0.0).get_bytes(), 0);
    assert_eq!(
        panic_message(|| MemorySize::new(1i64 << 62).multiply(2.0)),
        "long overflow"
    );
    assert_eq!(
        panic_message(|| MemorySize::new((1i64 << 62) + 1).multiply(2.0)),
        "long overflow"
    );
    assert_eq!(
        panic_message(|| MemorySize::MAX_VALUE.multiply(2.0)),
        "long overflow"
    );
    assert_eq!(
        panic_message(|| MemorySize::new(3).multiply(-1.0)),
        "multiplier must be >= 0"
    );
    assert_eq!(
        panic_message(|| MemorySize::new(3).multiply(f64::NEG_INFINITY)),
        "multiplier must be >= 0"
    );
    assert_eq!(
        panic_message(|| MemorySize::new(3).multiply(f64::NAN)),
        "Character N is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark."
    );
    assert_eq!(
        panic_message(|| MemorySize::new(3).multiply(f64::INFINITY)),
        "Character I is neither a decimal digit number, decimal point, nor \"e\" notation exponential mark."
    );
    assert_eq!(MemorySize::new(100).divide(23).get_bytes(), 4);
    assert_eq!(
        panic_message(|| MemorySize::new(100).divide(0)),
        "/ by zero"
    );
    assert_eq!(
        panic_message(|| MemorySize::new(100).divide(-23)),
        "divisor must be != 0"
    );
}

#[test]
fn hostile_config_values_do_not_panic() {
    const ALPHABET: &[char] = &[
        '0', '1', '2', '9', 'P', 'p', 'T', 't', 'D', 'd', 'H', 'h', 'M', 'm', 'S', 's', '.', ',',
        '+', '-', 'é', 'µ', '😀', '\u{a0}', '\u{2003}', '\u{0085}', '\0', '\u{001c}', '\'', '"',
        ';', 'a', 'g', 'k', 'b', ' ', '\u{7f}',
    ];
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for iteration in 0..50_000 {
        let length = if iteration % 5_000 == 0 {
            1_000
        } else {
            (next() % 24) as usize
        };
        let text: String = (0..length)
            .map(|_| ALPHABET[(next() as usize) % ALPHABET.len()])
            .collect();
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let _ = TimeUtils::parse_duration(&text);
            let _ = TimeUtils::get_string_in_millis(Duration::from_secs(1));
            let _ = TimeUtils::format_with_highest_unit(Duration::from_secs(1));
            let _ = MemorySize::parse_bytes(&text);
            let _ = MemorySize::parse(&text);
        }));
        assert!(outcome.is_ok(), "panic on input {text:?}");
    }
}
