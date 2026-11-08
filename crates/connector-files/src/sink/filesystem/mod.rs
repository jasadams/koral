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
// Modified for Koral from flink-file-sink-common streaming/api/functions/sink/filesystem at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `org.apache.flink.streaming.api.functions.sink.filesystem` of
//! `flink-file-sink-common`: bucket assigners, rolling policies and the part file naming.

mod base_path_bucket_assigner;
mod bucket_assigner;
mod bucket_writer;
mod bulk;
mod date_time_bucket_assigner;
mod date_time_formatter;
mod in_progress_file_writer;
mod output_file_config;
mod output_stream_based_part_file_writer;
mod part_file_info;
mod rolling_policy;
mod row_wise;
mod simple_versioned_string_serializer;
mod writer_properties;
mod zone_id;

pub use base_path_bucket_assigner::BasePathBucketAssigner;
pub use bucket_assigner::{BucketAssigner, BucketAssignerContext, BucketIdSerializer};
pub use bucket_writer::{BucketWriter, PendingFile};
pub use bulk::{
    BulkBucketWriter, BulkPartWriter, BulkPartWriterFactory, BulkWriter, BulkWriterFactory,
};
pub use date_time_bucket_assigner::DateTimeBucketAssigner;
pub use date_time_formatter::{DateTimeFormatter, PatternError};
pub use in_progress_file_writer::{
    InProgressFileRecoverable, InProgressFileWriter, PendingFileRecoverable,
};
pub use output_file_config::{OutputFileConfig, OutputFileConfigBuilder};
pub use output_stream_based_part_file_writer::{
    OutputStreamBasedBucketWriter, OutputStreamBasedInProgressFileRecoverable,
    OutputStreamBasedInProgressFileRecoverableSerializer, OutputStreamBasedPartFileWriter,
    OutputStreamBasedPendingFileRecoverable, OutputStreamBasedPendingFileRecoverableSerializer,
    PartOutputStream, PartWriterFactory,
};
pub use part_file_info::PartFileInfo;
pub use rolling_policy::{
    CheckpointRollingPolicy, DefaultRollingPolicy, DefaultRollingPolicyBuilder,
    OnCheckpointRollingPolicy, RollOnEveryCheckpoint, RollingPolicy,
};
pub use row_wise::{RowWiseBucketWriter, RowWisePartWriter, RowWisePartWriterFactory};
pub use simple_versioned_string_serializer::{
    INSTANCE as SIMPLE_VERSIONED_STRING_SERIALIZER, SimpleVersionedStringSerializer,
};
pub use writer_properties::{
    InProgressFileRecoverableSerializer, PendingFileRecoverableSerializer, RecoverableSerializer,
    WriterProperties,
};
pub use zone_id::{ZoneId, ZoneIdError};
