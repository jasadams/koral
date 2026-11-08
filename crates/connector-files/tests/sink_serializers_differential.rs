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

//! The serializers of the file sink against the unmodified Flink classes
//! (`FileWriterBucketStateSerializer`, `FileSinkCommittableSerializer` and the serializers of
//! the output stream based recoverables of the pinned sources, running on OpenJDK 25, with the
//! classes of `flink-core` 1.20.1 under them: `Path`, `DataOutputSerializer` and the local
//! recoverable and its serializer, which the pinned sources need guava 33 to compile).
//! The cases are 600 of one seed, 8 with an invalid bucket path or in-progress path (three of
//! the four states have both invalid), and 130 of a second seed.
//! `tests/fixtures/sink_serializers.txt` holds one input line and one outcome line per case:
//!
//! - `LR<TAB>hex target<TAB>hex staging file<TAB>offset`: `OK<TAB>hex of LocalRecoverableSerializer`.
//! - `INP<TAB>..LR..<TAB>hex of the target path or -`: the in-progress file recoverable.
//! - `PEN<TAB>..LR..<TAB>path or -<TAB>size`: the pending file recoverable.
//! - `STATE<TAB>hex bucket id<TAB>hex bucket path<TAB>creation time<TAB>0|1[<TAB>..INP..]`: the
//!   bucket state with its version and length.
//! - `COMMITTABLE<TAB>hex bucket id<TAB>P|I<TAB>..PEN.. or ..INP..` or `C<TAB>hex path`: the
//!   committable with its version and length.
//!
//! Each case is serialized here and compared with Java's bytes. The outcome of a state or a
//! committable has a second value, the bytes that the object read back from the first ones
//! serializes to: both libraries must give it, even where it differs from the first (a path with
//! a `%` is quoted again each time it is read as a path string). A case that Java refuses (a
//! relative path in an absolute URI) is refused here.

use koral_connector_api::fs::{CommitRecoverable, LocalRecoverable, Path, ResumeRecoverable};
use koral_connector_api::fs::{FileSystem, RecoverableWriter};
use koral_connector_api::io::SimpleVersionedSerialization;
use koral_connector_files::sink::filesystem::{
    BucketWriter, InProgressFileRecoverable, OutputStreamBasedInProgressFileRecoverable,
    OutputStreamBasedPendingFileRecoverable, PendingFileRecoverable, RowWiseBucketWriter,
};
use koral_connector_files::sink::writer::{FileWriterBucketState, FileWriterBucketStateSerializer};
use koral_connector_files::sink::{
    FileSinkCommittable, FileSinkCommittableSerializer, SimpleStringEncoder,
};
use std::path::PathBuf;
use std::sync::Arc;

const CASES: &str = include_str!("fixtures/sink_serializers.txt");
const CASE_COUNT: usize = 738;

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).unwrap())
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn string(text: &str) -> String {
    String::from_utf8(unhex(text)).unwrap()
}

fn optional_path(text: &str) -> Result<Option<Path>, String> {
    if text == "-" {
        return Ok(None);
    }
    Path::new(&string(text))
        .map(Some)
        .map_err(|error| format!("java.lang.IllegalArgumentException: {}", error.0))
}

fn local_recoverable(fields: &[&str]) -> LocalRecoverable {
    LocalRecoverable::new(
        PathBuf::from(string(fields[0])),
        PathBuf::from(string(fields[1])),
        fields[2].parse().unwrap(),
    )
}

fn in_progress(fields: &[&str]) -> Result<Arc<dyn InProgressFileRecoverable>, String> {
    let resume: Arc<dyn ResumeRecoverable> = Arc::new(local_recoverable(fields));
    Ok(Arc::new(OutputStreamBasedInProgressFileRecoverable::new(
        resume,
        optional_path(fields[3])?,
    )))
}

fn pending(fields: &[&str]) -> Result<Arc<dyn PendingFileRecoverable>, String> {
    let commit: Arc<dyn CommitRecoverable> = Arc::new(local_recoverable(fields));
    Ok(Arc::new(OutputStreamBasedPendingFileRecoverable::new(
        commit,
        optional_path(fields[3])?,
        fields[4].parse().unwrap(),
    )))
}

#[test]
fn the_serializers_agree_with_flink_on_generated_inputs() {
    let local = <dyn FileSystem>::get_local_file_system()
        .create_recoverable_writer()
        .unwrap();
    let bucket_writer = RowWiseBucketWriter::<String, String>::new(
        Arc::clone(&local),
        Arc::new(SimpleStringEncoder::new()),
    );
    let properties = bucket_writer.get_properties();
    let in_progress_serializer = properties.get_in_progress_file_recoverable_serializer();
    let pending_serializer = properties.get_pending_file_recoverable_serializer();
    let state_serializer = FileWriterBucketStateSerializer::new(
        Arc::clone(&in_progress_serializer),
        Arc::clone(&pending_serializer),
    );
    let committable_serializer = FileSinkCommittableSerializer::new(
        Arc::clone(&pending_serializer),
        Arc::clone(&in_progress_serializer),
    );

    let mut lines = CASES.lines();
    let mut count = 0;
    let mut failures = Vec::new();
    while let Some(input) = lines.next() {
        let expected = lines.next().expect("an outcome follows each input");
        let fields: Vec<&str> = input.split('\t').collect();
        let result: Result<Vec<Vec<u8>>, String> = (|| match fields[0] {
            "LR" => {
                let recoverable = local_recoverable(&fields[1..]);
                Ok(vec![recoverable.serialize().map_err(|e| e.to_string())?])
            }
            "INP" => {
                let value = in_progress(&fields[1..])?;
                let bytes = in_progress_serializer.serialize(&value).unwrap();
                Ok(vec![bytes])
            }
            "PEN" => {
                let value = pending(&fields[1..])?;
                let bytes = pending_serializer.serialize(&value).unwrap();
                Ok(vec![bytes])
            }
            "STATE" => {
                // Java evaluates the arguments in order: the bucket path comes first.
                let bucket_path = Path::new(&string(fields[2]))
                    .map_err(|error| format!("java.lang.IllegalArgumentException: {}", error.0))?;
                let in_progress_file = if fields[4] == "1" {
                    Some(in_progress(&fields[5..])?)
                } else {
                    None
                };
                let state = FileWriterBucketState::new(
                    string(fields[1]),
                    bucket_path,
                    fields[3].parse().unwrap(),
                    in_progress_file,
                );
                let bytes = SimpleVersionedSerialization::write_version_and_serialize(
                    &state_serializer,
                    &state,
                )
                .unwrap();
                // Java's bytes are read back and written again.
                let again = SimpleVersionedSerialization::read_version_and_deserialize(
                    &state_serializer,
                    &bytes,
                )
                .and_then(|state| {
                    SimpleVersionedSerialization::write_version_and_serialize(
                        &state_serializer,
                        &state,
                    )
                })
                .unwrap();
                Ok(vec![bytes, again])
            }
            "COMMITTABLE" => {
                let bucket_id = string(fields[1]);
                let committable = match fields[2] {
                    "P" => FileSinkCommittable::for_pending_file(bucket_id, pending(&fields[3..])?),
                    "I" => FileSinkCommittable::for_in_progress_file_to_cleanup(
                        bucket_id,
                        in_progress(&fields[3..])?,
                    ),
                    _ => FileSinkCommittable::for_compacted_file_to_cleanup(
                        bucket_id,
                        Path::new(&string(fields[3])).map_err(|error| {
                            format!("java.lang.IllegalArgumentException: {}", error.0)
                        })?,
                    ),
                };
                let bytes = SimpleVersionedSerialization::write_version_and_serialize(
                    &committable_serializer,
                    &committable,
                )
                .unwrap();
                let again = SimpleVersionedSerialization::read_version_and_deserialize(
                    &committable_serializer,
                    &bytes,
                )
                .and_then(|committable| {
                    SimpleVersionedSerialization::write_version_and_serialize(
                        &committable_serializer,
                        &committable,
                    )
                })
                .unwrap();
                Ok(vec![bytes, again])
            }
            other => panic!("unknown record {other}"),
        })();
        let actual = match result {
            Ok(bytes) => format!(
                "OK\t{}",
                bytes
                    .iter()
                    .map(|bytes| hex(bytes))
                    .collect::<Vec<_>>()
                    .join("\t")
            ),
            Err(error) => format!("ERR\t{error}"),
        };
        count += 1;
        if actual != expected {
            failures.push(format!(
                "{input:?}\n  expected {expected:?}\n  actual   {actual:?}"
            ));
        }
    }
    assert_eq!(count, CASE_COUNT, "the fixture was read in full");
    assert!(
        failures.is_empty(),
        "{} of {count} cases differ:\n{}",
        failures.len(),
        failures
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
    let _ = local as Arc<dyn RecoverableWriter>;
}
