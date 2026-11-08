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
// Modified for Koral from flink-file-sink-common .../bucketassigners/BasePathBucketAssigner.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `BasePathBucketAssigner`.

use super::{
    BucketAssigner, BucketAssignerContext, BucketIdSerializer, SimpleVersionedStringSerializer,
};
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

/// Flink `BasePathBucketAssigner`: no bucketing; every file goes to the base path.
pub struct BasePathBucketAssigner<T> {
    element: PhantomData<fn(&T)>,
}

impl<T> BasePathBucketAssigner<T> {
    /// A new assigner.
    pub fn new() -> Self {
        Self {
            element: PhantomData,
        }
    }
}

impl<T> Default for BasePathBucketAssigner<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> BucketAssigner<T, String> for BasePathBucketAssigner<T> {
    fn get_bucket_id(&self, _element: &T, _context: &dyn BucketAssignerContext) -> String {
        String::new()
    }

    fn get_serializer(&self) -> BucketIdSerializer<String> {
        Arc::new(SimpleVersionedStringSerializer)
    }
}

impl<T> fmt::Display for BasePathBucketAssigner<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BasePathBucketAssigner")
    }
}
