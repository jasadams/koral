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
// Modified for Koral from flink-connector-files FileSourceSplitSerializer.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::split::FileSourceSplit;
use crate::util::CheckpointedPosition;
use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::fs::Path;
use koral_connector_api::io::SimpleVersionedSerializer;
use std::io;

const VERSION: i32 = 1;

/// Flink `FileSourceSplitSerializer`.
#[derive(Clone, Copy, Debug, Default)]
pub struct FileSourceSplitSerializer;

impl FileSourceSplitSerializer {
    /// `INSTANCE`.
    pub const INSTANCE: Self = Self;
}

impl SimpleVersionedSerializer<FileSourceSplit> for FileSourceSplitSerializer {
    fn version(&self) -> i32 {
        VERSION
    }

    fn serialize(&self, split: &FileSourceSplit) -> io::Result<Vec<u8>> {
        if let Some(cached) = split.serialized_form_cache.get() {
            return Ok(cached.clone());
        }
        let mut out = DataOutputSerializer::new();
        out.write_utf(koral_connector_api::source::SourceSplit::split_id(split))?;
        split.path().serialize_to(&mut out);
        out.write_long(split.offset());
        out.write_long(split.length());
        out.write_long(split.file_modification_time());
        out.write_long(split.file_size());
        write_string_array(&mut out, split.hostnames())?;
        match split.get_reader_position() {
            Some(position) => {
                out.write_boolean(true);
                out.write_long(position.get_offset());
                out.write_long(position.get_records_after_offset());
            }
            None => out.write_boolean(false),
        }
        let result = out.into_vec();
        let _ = split.serialized_form_cache.set(result.clone());
        Ok(result)
    }

    fn deserialize(&self, version: i32, serialized: &[u8]) -> io::Result<FileSourceSplit> {
        if version == 1 {
            return deserialize_v1(serialized);
        }
        Err(io::Error::other(format!("Unknown version: {version}")))
    }
}

fn deserialize_v1(serialized: &[u8]) -> io::Result<FileSourceSplit> {
    let mut input = DataInputDeserializer::new(serialized);
    let id = input.read_utf()?;
    // Java substitutes an uninitialised `Path` for a null one; that has no
    // representation here.
    let path: Path = Path::deserialize_from(&mut input)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "the serialized split has a null path",
        )
    })?;
    let offset = input.read_long()?;
    let len = input.read_long()?;
    let modification_time = input.read_long()?;
    let file_size = input.read_long()?;
    let hosts = read_string_array(&mut input)?;
    let reader_position = if input.read_boolean()? {
        let position_offset = input.read_long()?;
        let records_after_offset = input.read_long()?;
        Some(CheckpointedPosition::new(
            position_offset,
            records_after_offset,
        ))
    } else {
        None
    };
    let split = FileSourceSplit::with_reader_position(
        id,
        path,
        offset,
        len,
        modification_time,
        file_size,
        hosts,
        reader_position,
    );
    let _ = split.serialized_form_cache.set(serialized.to_vec());
    Ok(split)
}

fn write_string_array(out: &mut DataOutputSerializer, strings: &[String]) -> io::Result<()> {
    let length = i32::try_from(strings.len())
        .map_err(|_| io::Error::other("too many hostnames to serialize"))?;
    out.write_int(length);
    for string in strings {
        out.write_utf(string)?;
    }
    Ok(())
}

fn read_string_array(input: &mut DataInputDeserializer<'_>) -> io::Result<Vec<String>> {
    let len = input.read_int()?;
    if len < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("NegativeArraySizeException: {len}"),
        ));
    }
    let mut strings = Vec::new();
    for _ in 0..len {
        strings.push(input.read_utf()?);
    }
    Ok(strings)
}
