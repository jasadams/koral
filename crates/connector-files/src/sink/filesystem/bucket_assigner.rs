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
// Modified for Koral from flink-file-sink-common streaming/api/functions/sink/filesystem/BucketAssigner.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `BucketAssigner`: decides the bucket an element is written to.

use koral_connector_api::io::SimpleVersionedSerializer;
use std::sync::Arc;

/// Flink `BucketAssigner.Context`: what an assigner may use to choose a bucket.
pub trait BucketAssignerContext {
    /// `currentProcessingTime`.
    fn current_processing_time(&self) -> i64;

    /// `currentWatermark`.
    fn current_watermark(&self) -> i64;

    /// `timestamp`: the timestamp of the element being processed, if it has one.
    fn timestamp(&self) -> Option<i64>;
}

/// The serializer a [`BucketAssigner`] gives for its bucket ids.
pub type BucketIdSerializer<BucketId> = Arc<dyn SimpleVersionedSerializer<BucketId> + Send + Sync>;

/// Flink `BucketAssigner<IN, BucketID>`.
///
/// Flink's interface extends `Serializable`; a Rust assigner is `Send + Sync` instead,
/// because it is shared by the writer and nothing here serializes it.
pub trait BucketAssigner<IN, BucketId>: Send + Sync {
    /// `getBucketId`: the bucket of `element`.
    fn get_bucket_id(&self, element: &IN, context: &dyn BucketAssignerContext) -> BucketId;

    /// `getSerializer`: the serializer of the bucket ids, used for the writer state.
    fn get_serializer(&self) -> BucketIdSerializer<BucketId>;
}
