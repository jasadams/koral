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

//! `DateTimeBucketAssigner` and `ZoneId.of` against the unmodified Flink class and OpenJDK 25.
//! `tests/fixtures/date_time_bucket_assigner.txt` holds one input line and one outcome line per
//! case:
//!
//! - `ZID<TAB>hex of the id<TAB>instant`: `OK<TAB>id<TAB>offset seconds at the instant`, or
//!   `ERR<TAB>exception: message` of `ZoneId.of`.
//! - `DT<TAB>hex of the pattern<TAB>hex of the zone<TAB>processing time`: `OK<TAB>bucket id`, or
//!   `ERR<TAB>exception: message` of the constructor or of the first `getBucketId`.
//!
//! The cases where this crate's answer differs from Java's are listed in
//! `tests/fixtures/date_time_bucket_assigner_differences.txt` (`systemv` or `tzdata`, a tab, and
//! the input line): the test fails for a difference that is not listed and for a listed one that
//! no longer differs. `systemv` is the 13 `SystemV/*` ids that Java knows and `jiff` does not;
//! `tzdata` is a zone whose rules in `jiff-tzdb`'s database differ from Java 25's.

use koral_connector_files::sink::filesystem::{
    BucketAssigner, BucketAssignerContext, DateTimeBucketAssigner, ZoneId,
};
use std::panic::{self, AssertUnwindSafe};

const CASES: &str = include_str!("fixtures/date_time_bucket_assigner.txt");
const DIFFERENCES: &str = include_str!("fixtures/date_time_bucket_assigner_differences.txt");
const CASE_COUNT: usize = 10432;

const TEST_TIME_IN_MILLIS: i64 = 1533363082011;

struct MockedContext(i64);

impl BucketAssignerContext for MockedContext {
    fn current_processing_time(&self) -> i64 {
        self.0
    }
    fn current_watermark(&self) -> i64 {
        panic!("UnsupportedOperationException")
    }
    fn timestamp(&self) -> Option<i64> {
        None
    }
}

#[test]
fn get_bucket_path_with_specified_timezone() {
    let assigner: DateTimeBucketAssigner<()> =
        DateTimeBucketAssigner::with_zone_id(ZoneId::of("America/Los_Angeles").unwrap());
    assert_eq!(
        assigner.get_bucket_id(&(), &MockedContext(TEST_TIME_IN_MILLIS)),
        "2018-08-03--23"
    );
}

#[test]
fn get_bucket_path_with_specified_format_string() {
    let assigner: DateTimeBucketAssigner<()> =
        DateTimeBucketAssigner::with_format_string_and_zone_id(
            "yyyy-MM-dd-HH",
            ZoneId::of("America/Los_Angeles").unwrap(),
        );
    assert_eq!(
        assigner.get_bucket_id(&(), &MockedContext(TEST_TIME_IN_MILLIS)),
        "2018-08-03-23"
    );
}

fn unhex(text: &str) -> String {
    let bytes: Vec<u8> = (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap())
        .collect();
    String::from_utf8(bytes).unwrap()
}

fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_owned()
    } else {
        "?".to_owned()
    }
}

#[test]
fn zone_ids_and_bucket_ids_agree_with_java_on_generated_inputs() {
    let hook = panic::take_hook();
    panic::set_hook(Box::new(|_| {}));
    let mut lines = CASES.lines();
    let mut count = 0;
    let mut deferred = 0;
    let mut failures = Vec::new();
    let mut differing: Vec<String> = Vec::new();
    while let Some(input) = lines.next() {
        let expected = lines.next().expect("an outcome follows each input");
        let fields: Vec<&str> = input.split('\t').collect();
        let actual = match fields[0] {
            "ZID" => match ZoneId::of(&unhex(fields[1])) {
                Ok(zone) => format!(
                    "OK\t{}\t{}",
                    zone.get_id(),
                    zone.offset_seconds_at(fields[2].parse().unwrap())
                ),
                Err(error) => format!("ERR\t{error}"),
            },
            "DT" => {
                let result = panic::catch_unwind(AssertUnwindSafe(|| {
                    let zone = ZoneId::of(&unhex(fields[2])).map_err(|error| error.to_string())?;
                    let assigner: DateTimeBucketAssigner<()> =
                        DateTimeBucketAssigner::with_format_string_and_zone_id(
                            unhex(fields[1]),
                            zone,
                        );
                    Ok::<_, String>(
                        assigner.get_bucket_id(&(), &MockedContext(fields[3].parse().unwrap())),
                    )
                }));
                match result {
                    Ok(Ok(bucket)) => format!("OK\t{bucket}"),
                    Ok(Err(error)) => format!("ERR\t{error}"),
                    Err(payload) => format!("ERR\t{}", panic_text(payload)),
                }
            }
            other => panic!("unknown record {other}"),
        };
        count += 1;
        // Java takes these from the locale or a week definition (see the README).
        if actual.contains("is not supported: Java takes its text") {
            deferred += 1;
            continue;
        }
        if actual != expected {
            differing.push(input.to_owned());
            failures.push(format!(
                "{input:?}\n  expected {expected:?}\n  actual   {actual:?}"
            ));
        }
    }
    panic::set_hook(hook);
    assert_eq!(count, CASE_COUNT, "the fixture was read in full");
    let listed: Vec<String> = DIFFERENCES
        .lines()
        .map(|line| line.split_once('\t').unwrap().1.to_owned())
        .collect();
    assert_eq!(
        deferred, 1008,
        "the cases of locale dependent pattern letters"
    );
    assert_eq!(
        differing,
        listed,
        "the differences from Java are not the listed ones:\n{}",
        failures
            .iter()
            .take(10)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}
