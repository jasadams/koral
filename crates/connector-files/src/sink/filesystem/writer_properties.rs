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
// Modified for Koral from flink-file-sink-common streaming/api/functions/sink/filesystem/
// WriterProperties.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `WriterProperties`.

use super::{InProgressFileRecoverable, PendingFileRecoverable};
use koral_connector_api::io::SimpleVersionedSerializer;
use std::any::Any;
use std::sync::Arc;

/// A serializer that can be downcast to its type, as Java's `instanceof` and cast let the
/// state serializer reach the serializers inside the serializers of a writer's recoverables.
pub trait RecoverableSerializer<E>: SimpleVersionedSerializer<E> + Send + Sync {
    /// The serializer as `Any`.
    fn as_any(&self) -> &dyn Any;
}

impl<E, T: SimpleVersionedSerializer<E> + Send + Sync + 'static> RecoverableSerializer<E> for T {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// The serializer of the in-progress file recoverables of a writer.
pub type InProgressFileRecoverableSerializer =
    Arc<dyn RecoverableSerializer<Arc<dyn InProgressFileRecoverable>>>;

/// The serializer of the pending file recoverables of a writer.
pub type PendingFileRecoverableSerializer =
    Arc<dyn RecoverableSerializer<Arc<dyn PendingFileRecoverable>>>;

/// Flink `WriterProperties`: what a bucket writer tells about the files it writes.
#[derive(Clone)]
pub struct WriterProperties {
    in_progress_file_recoverable_serializer: InProgressFileRecoverableSerializer,
    pending_file_recoverable_serializer: PendingFileRecoverableSerializer,
    supports_resume: bool,
}

impl WriterProperties {
    /// The constructor.
    pub fn new(
        in_progress_file_recoverable_serializer: InProgressFileRecoverableSerializer,
        pending_file_recoverable_serializer: PendingFileRecoverableSerializer,
        supports_resume: bool,
    ) -> Self {
        Self {
            in_progress_file_recoverable_serializer,
            pending_file_recoverable_serializer,
            supports_resume,
        }
    }

    /// `supportsResume`.
    pub fn supports_resume(&self) -> bool {
        self.supports_resume
    }

    /// `getPendingFileRecoverableSerializer`.
    pub fn get_pending_file_recoverable_serializer(&self) -> PendingFileRecoverableSerializer {
        Arc::clone(&self.pending_file_recoverable_serializer)
    }

    /// `getInProgressFileRecoverableSerializer`.
    pub fn get_in_progress_file_recoverable_serializer(
        &self,
    ) -> InProgressFileRecoverableSerializer {
        Arc::clone(&self.in_progress_file_recoverable_serializer)
    }
}
