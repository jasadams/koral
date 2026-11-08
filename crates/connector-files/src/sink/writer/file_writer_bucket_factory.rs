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
// Modified for Koral from flink-connector-files file/sink/writer/{FileWriterBucketFactory,
// DefaultFileWriterBucketFactory}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `FileWriterBucketFactory` and `DefaultFileWriterBucketFactory`.

use super::{FileWriterBucket, FileWriterBucketState};
use crate::sink::filesystem::{BucketWriter, OutputFileConfig, RollingPolicy};
use koral_connector_api::fs::Path;
use std::io;
use std::sync::Arc;

/// Flink `FileWriterBucketFactory<IN>`.
pub trait FileWriterBucketFactory<IN>: Send + Sync {
    /// `getNewBucket`.
    fn get_new_bucket(
        &self,
        bucket_id: &str,
        bucket_path: &Path,
        bucket_writer: Arc<dyn BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
        output_file_config: &OutputFileConfig,
    ) -> io::Result<FileWriterBucket<IN>>;

    /// `restoreBucket`.
    fn restore_bucket(
        &self,
        bucket_writer: Arc<dyn BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
        bucket_state: &FileWriterBucketState,
        output_file_config: &OutputFileConfig,
    ) -> io::Result<FileWriterBucket<IN>>;
}

/// Flink `DefaultFileWriterBucketFactory`.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultFileWriterBucketFactory;

impl<IN> FileWriterBucketFactory<IN> for DefaultFileWriterBucketFactory {
    fn get_new_bucket(
        &self,
        bucket_id: &str,
        bucket_path: &Path,
        bucket_writer: Arc<dyn BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
        output_file_config: &OutputFileConfig,
    ) -> io::Result<FileWriterBucket<IN>> {
        Ok(FileWriterBucket::get_new(
            bucket_id.to_owned(),
            bucket_path.clone(),
            bucket_writer,
            rolling_policy,
            output_file_config.clone(),
        ))
    }

    fn restore_bucket(
        &self,
        bucket_writer: Arc<dyn BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
        bucket_state: &FileWriterBucketState,
        output_file_config: &OutputFileConfig,
    ) -> io::Result<FileWriterBucket<IN>> {
        FileWriterBucket::restore(
            bucket_writer,
            rolling_policy,
            bucket_state,
            output_file_config.clone(),
        )
    }
}
