// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral: direct Rust port of Flink's source reader layer.

//! Native split fetching and the reader layer that consumes the fetch queue,
//! ported from Apache Flink at
//! `c48b1f1746dfd8d38858fd35468f5ab90797513d`.
//!
//! These are reader implementation helpers, not Koral source/checkpoint ports.
//! The caller supplies an existing Tokio runtime; the manager owns its fetcher
//! tasks. A timed-out helper close is not participant closure. Keep the manager
//! and runtime alive until its tasks have actually been joined.
//!
//! The Flink-core source and event-time contracts live in
//! `koral-connector-api`; this module re-exports the ones its reader layer
//! requires so a connector implements one set of traits.

mod fetcher;
mod manager;
mod rate_limit;
mod reader;
mod reader_options;
mod records;
mod split_reader;

pub use fetcher::{SplitFetcher, SplitFetcherTask};
pub use koral_connector_api::eventtime::{
    NO_TIMESTAMP, NoOpWatermarkUpdateListener, TimestampAssigner, Watermark, WatermarkGenerator,
    WatermarkOutput, WatermarkOutputMultiplexer, WatermarkUpdateListener,
};
pub use koral_connector_api::io::InputStatus;
pub use koral_connector_api::source::{
    BoxedCallable, BoxedHandler, BoxedPeriodicCallable, DatastreamWatermark, ReaderInfo,
    ReaderOutput, SourceError, SourceEvent, SourceOutput, SourceReader, SourceReaderContext,
    SourceSplit, SplitEnumeratorContext, SplitEnumeratorContextExt, SplitsAssignment,
};
pub use manager::{FetcherErrors, SingleThreadFetcherManager, SplitFetcherManager};
pub use rate_limit::{
    GatedRateLimiter, NoOpRateLimiter, NoOpRateLimiterStrategy, PerCheckpointRateLimiterStrategy,
    RateLimiter, RateLimiterStrategy, no_op, per_checkpoint,
};
pub use reader::{
    ReaderAvailability, RecordEmitter, RecordEvaluator, SingleThreadMultiplexSourceReaderBase,
    SourceReaderBase, SourceReaderHooks, SourceReaderManager, SplitStateHandle,
};
pub use reader_options::{
    ALLOW_UNALIGNED_SOURCE_SPLITS, ELEMENT_QUEUE_CAPACITY, SOURCE_READER_CLOSE_TIMEOUT,
    SourceReaderOptions,
};
pub use records::{Records, RecordsWithSplitIds};
pub use split_reader::{SplitReader, SplitsChange};
