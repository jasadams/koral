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
// Modified for Koral from flink-file-sink-common streaming/api/functions/sink/filesystem/PartFileInfo.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `PartFileInfo`.

use std::io;

/// Flink `PartFileInfo<BucketID>`: what a [`RollingPolicy`](super::RollingPolicy) may know
/// about the part file that is open.
pub trait PartFileInfo<BucketId> {
    /// `getBucketId`: the bucket id the assigner gave.
    fn get_bucket_id(&self) -> &BucketId;

    /// `getCreationTime`: when the part file was created, in milliseconds.
    fn get_creation_time(&self) -> i64;

    /// `getSize`: the size of the part file.
    fn get_size(&self) -> io::Result<i64>;

    /// `getLastUpdateTime`: the last time the part file was written to, in milliseconds.
    fn get_last_update_time(&self) -> i64;
}
