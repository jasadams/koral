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
// Modified for Koral: connector contracts shared by the runtime and connectors.

//! Shared connector contracts: the Flink sink2 traits and the source API that
//! connectors implement and `koral-runtime` drives.
#![forbid(unsafe_code)]

pub mod config;
pub mod data;
pub mod erased_source;
pub mod eventtime;
pub mod fs;
pub mod io;
pub mod processing_time;
pub mod sink;
pub mod source;
pub mod types;
pub mod util;

pub use config::{ConfigError, MemorySize, MemoryUnit, TimeUtils};
pub use erased_source::{ErasedEnumCheckpoint, ErasedSourceAdapter, ErasedSplit};
pub use eventtime::{
    AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, NO_TIMESTAMP,
    NoOpWatermarkUpdateListener, TimestampAssigner, Watermark, WatermarkGenerator, WatermarkOutput,
    WatermarkOutputMultiplexer, WatermarkUpdateListener,
};
pub use io::{InputStatus, SimpleVersionedSerialization, SimpleVersionedSerializer};
pub use processing_time::{ProcessingTimeCallback, ProcessingTimeService, TimerHandle};
pub use sink::{
    CommitRequest, CommitState, Committer, CommitterInit, Sink, SinkError, SinkWriter,
    SinkWriterContext, SupportsCommitter, WriterInit,
};
pub use source::{
    Boundedness, BoxedCallable, BoxedHandler, BoxedPeriodicCallable, DatastreamWatermark,
    ReaderInfo, ReaderOutput, Source, SourceError, SourceEvent, SourceOutput, SourceReader,
    SourceReaderContext, SourceSplit, SplitEnumerator, SplitEnumeratorContext,
    SplitEnumeratorContextExt, SplitsAssignment,
};
pub use types::{RowKind, UnsupportedRowKindByte};
pub use util::clock::{Clock, SystemClock};
