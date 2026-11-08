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
// Modified for Koral from flink-connector-files file/sink at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The sink side of Flink's `flink-connector-files` and `flink-file-sink-common`.

mod committer;
mod file_sink;
mod file_sink_committable;
pub mod filesystem;
mod serialization;
pub mod writer;

pub use committer::FileCommitter;
pub use file_sink::{
    BulkFormatBuilder, DefaultBulkFormatBuilder, DefaultRowFormatBuilder, FileSink,
    RowFormatBuilder,
};
pub use file_sink_committable::{FileSinkCommittable, FileSinkCommittableSerializer};
pub use serialization::{Encoder, SimpleStringEncoder};
