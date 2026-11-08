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

//! `SimpleVersionedStringSerializer`, `DefaultRollingPolicy` and `SimpleStringEncoder` against the
//! unmodified Flink classes running on OpenJDK 25. `tests/fixtures/sink_common.txt` holds one input
//! line and one outcome line per case:
//!
//! - `SER<TAB>hex of the UTF-8 of a string`: `OK<TAB>hex of the serialized bytes`.
//! - `DES<TAB>version<TAB>hex`: `OK<TAB>UTF-16 units in hex`, `IOE<TAB>message` for the
//!   `IOException` of an unknown version, or `ERR<TAB>exception: message` for the unchecked
//!   exception of a truncated or negative length.
//! - `RP<TAB>L|D<TAB>part size<TAB>rollover<TAB>inactivity<TAB>size<TAB>created<TAB>last update<TAB>now`
//!   (`-` keeps a default; `L` is the deprecated `long` setters, `D` is `MemorySize` and
//!   `Duration`): `OK` and the three getters and the three decisions, or `ERR<TAB>exception`.
//! - `ENC<TAB>charset name<TAB>hex of the UTF-8 of a string`: `OK<TAB>hex of the bytes written` or
//!   `ERR<TAB>exception: message`.

use koral_connector_api::config::MemorySize;
use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_files::sink::filesystem::{
    DefaultRollingPolicy, DefaultRollingPolicyBuilder, PartFileInfo, RollingPolicy,
    SimpleVersionedStringSerializer,
};
use koral_connector_files::sink::{Encoder, SimpleStringEncoder};
use std::panic::{self, AssertUnwindSafe};
use std::time::Duration;

const CASES: &str = include_str!("fixtures/sink_common.txt");
const CASE_COUNT: usize = 2567;

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn units(text: &str) -> String {
    text.encode_utf16()
        .map(|unit| format!("{unit:04x}"))
        .collect()
}

struct Info {
    size: i64,
    created: i64,
    last: i64,
}

impl PartFileInfo<String> for Info {
    fn get_bucket_id(&self) -> &String {
        static BUCKET: String = String::new();
        &BUCKET
    }
    fn get_creation_time(&self) -> i64 {
        self.created
    }
    fn get_size(&self) -> std::io::Result<i64> {
        Ok(self.size)
    }
    fn get_last_update_time(&self) -> i64 {
        self.last
    }
}

/// Applies the setters in order; a setter that panics is Java's `checkState`
/// (`IllegalStateException`), a `build` that panics is `checkArgument`
/// (`IllegalArgumentException`), and a negative `MemorySize` is rejected by its constructor.
fn policy(line: &[&str]) -> Result<DefaultRollingPolicy<String, String>, &'static str> {
    let long_setters = line[1] == "L";
    let mut builder: DefaultRollingPolicyBuilder =
        DefaultRollingPolicy::<String, String>::builder();
    for (index, raw) in line[2..5].iter().enumerate() {
        if *raw == "-" {
            continue;
        }
        let value: i64 = raw.parse().unwrap();
        let applied = panic::catch_unwind(AssertUnwindSafe(|| match (long_setters, index) {
            (true, 0) => builder.with_max_part_size_bytes(value),
            (true, 1) => builder.with_rollover_interval_millis(value),
            (true, _) => builder.with_inactivity_interval_millis(value),
            (false, 0) => builder.with_max_part_size(MemorySize::new(value)),
            (false, 1) => builder.with_rollover_interval(Duration::from_millis(value as u64)),
            (false, _) => builder.with_inactivity_interval(Duration::from_millis(value as u64)),
        }));
        match applied {
            Ok(next) => builder = next,
            Err(_) if long_setters => return Err("java.lang.IllegalStateException"),
            Err(_) => return Err("java.lang.IllegalArgumentException"),
        }
    }
    panic::catch_unwind(AssertUnwindSafe(|| builder.build()))
        .map_err(|_| "java.lang.IllegalArgumentException")
}

#[test]
fn the_sink_helpers_agree_with_flink_on_generated_inputs() {
    // A panic of a setter is expected and caught.
    let hook = panic::take_hook();
    panic::set_hook(Box::new(|_| {}));
    let mut lines = CASES.lines();
    let mut count = 0;
    let mut failures = Vec::new();
    while let Some(input) = lines.next() {
        let expected = lines.next().expect("an outcome follows each input");
        let fields: Vec<&str> = input.split('\t').collect();
        let actual = match fields[0] {
            "SER" => {
                let text = String::from_utf8(unhex(fields[1])).unwrap();
                let bytes = SimpleVersionedStringSerializer.serialize(&text).unwrap();
                format!("OK\t{}", hex(&bytes))
            }
            "DES" => {
                let version: i32 = fields[1].parse().unwrap();
                match SimpleVersionedStringSerializer.deserialize(version, &unhex(fields[2])) {
                    Ok(text) => format!("OK\t{}", units(&text)),
                    Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
                        format!("ERR\t{error}")
                    }
                    Err(error) => format!("IOE\t{error}"),
                }
            }
            "RP" => match policy(&fields) {
                Err(class) => format!("ERR\t{class}"),
                Ok(policy) => {
                    let info = Info {
                        size: fields[5].parse().unwrap(),
                        created: fields[6].parse().unwrap(),
                        last: fields[7].parse().unwrap(),
                    };
                    let now: i64 = fields[8].parse().unwrap();
                    format!(
                        "OK\t{}\t{}\t{}\t{}\t{}\t{}",
                        policy.get_max_part_size(),
                        policy.get_rollover_interval(),
                        policy.get_inactivity_interval(),
                        policy.should_roll_on_checkpoint(&info).unwrap(),
                        policy.should_roll_on_event(&info, &"x".to_owned()).unwrap(),
                        policy.should_roll_on_processing_time(&info, now).unwrap()
                    )
                }
            },
            "ENC" => {
                let encoder: SimpleStringEncoder<String> = if fields[1] == "<default>" {
                    SimpleStringEncoder::new()
                } else {
                    SimpleStringEncoder::with_charset(fields[1])
                };
                let text = String::from_utf8(unhex(fields[2])).unwrap();
                let mut out = Vec::new();
                match encoder.encode(&text, &mut out) {
                    Ok(()) => format!("OK\t{}", hex(&out)),
                    Err(error) => format!("ERR\t{error}"),
                }
            }
            other => panic!("unknown record {other}"),
        };
        count += 1;
        // Java supports these character sets; this crate does not (see the README).
        let deferred = fields[0] == "ENC"
            && matches!(fields[1], "UTF-16" | "windows-1252")
            && actual.starts_with("ERR\tjava.nio.charset.UnsupportedCharsetException");
        if actual != expected && !deferred {
            failures.push(format!(
                "{input:?}\n  expected {expected:?}\n  actual   {actual:?}"
            ));
        }
    }
    panic::set_hook(hook);
    assert_eq!(count, CASE_COUNT, "the fixture was read in full");
    assert!(
        failures.is_empty(),
        "{} of {count} cases differ:\n{}",
        failures.len(),
        failures
            .iter()
            .take(12)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}
