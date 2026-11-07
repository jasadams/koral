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
// Modified for Koral from flink-connector-base reader/SourceReaderOptions.java and
// flink-core configuration/PipelineOptions.java (ALLOW_UNALIGNED_SOURCE_SPLITS) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The options of a source reader, read from the task configuration.

use koral_connector_api::config::{ConfigError, ConfigOption, ConfigOptions, Configuration};
use std::sync::LazyLock;

/// `SourceReaderOptions.SOURCE_READER_CLOSE_TIMEOUT`: the timeout, in milliseconds, when
/// closing the source reader (default 30000).
pub static SOURCE_READER_CLOSE_TIMEOUT: LazyLock<ConfigOption<i64>> = LazyLock::new(|| {
    ConfigOptions::key("source.reader.close.timeout")
        .long_type()
        .default_value(30000)
});

/// `SourceReaderOptions.ELEMENT_QUEUE_CAPACITY`: the capacity of the element queue in the
/// source reader (default 2).
pub static ELEMENT_QUEUE_CAPACITY: LazyLock<ConfigOption<i32>> = LazyLock::new(|| {
    ConfigOptions::key("source.reader.element.queue.capacity")
        .int_type()
        .default_value(2)
});

/// `PipelineOptions.ALLOW_UNALIGNED_SOURCE_SPLITS`: whether split readers that cannot pause
/// or resume are tolerated under watermark alignment (default false).
pub static ALLOW_UNALIGNED_SOURCE_SPLITS: LazyLock<ConfigOption<bool>> = LazyLock::new(|| {
    ConfigOptions::key("pipeline.watermark-alignment.allow-unaligned-source-splits")
        .boolean_type()
        .default_value(false)
});

/// Flink `SourceReaderOptions`: the values of the options a source reader reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceReaderOptions {
    /// `sourceReaderCloseTimeout`, in milliseconds.
    pub source_reader_close_timeout: i64,
    /// `elementQueueCapacity`.
    pub element_queue_capacity: i32,
}

impl SourceReaderOptions {
    /// Reads the options from `config`.
    pub fn new(config: &Configuration) -> Result<Self, ConfigError> {
        Ok(Self {
            source_reader_close_timeout: config
                .get(&SOURCE_READER_CLOSE_TIMEOUT)?
                .unwrap_or_default(),
            element_queue_capacity: config.get(&ELEMENT_QUEUE_CAPACITY)?.unwrap_or_default(),
        })
    }
}
