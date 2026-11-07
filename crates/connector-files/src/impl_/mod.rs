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
// Modified for Koral from flink-connector-files impl/*.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `org.apache.flink.connector.file.src.impl`: the enumerators, the reader and the
//! adapters a file source is built from.

mod continuous_file_split_enumerator;
mod file_records;
mod file_source_reader;
mod file_source_record_emitter;
mod file_source_split_reader;
mod static_file_split_enumerator;
mod stream_format_adapter;

pub use continuous_file_split_enumerator::ContinuousFileSplitEnumerator;
pub use file_records::FileRecords;
pub use file_source_reader::FileSourceReader;
pub use static_file_split_enumerator::StaticFileSplitEnumerator;
pub use stream_format_adapter::StreamFormatAdapter;

pub(crate) use file_source_record_emitter::FileSourceRecordEmitter;
pub(crate) use file_source_split_reader::FileSourceSplitReader;
