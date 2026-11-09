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
// Modified for Koral from flink-runtime runtime/state storage interfaces, the
// in-memory JobManagerCheckpointStorage, DefaultOperatorStateBackend and the
// operator checkpoint hooks at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink checkpoint storage interfaces, operator list state, the task state
//! manager and the operator checkpoint hooks.

pub mod checkpoint_hooks;
pub mod checkpoint_storage_loader;
pub mod externalized_snapshot_location;
pub mod filesystem;
pub mod filesystem_checkpoint_storage;
pub mod operator_backend_serialization_proxy;
pub mod operator_state_backend;
pub mod storage;
pub mod task_state_manager;

pub use checkpoint_hooks::{
    CheckpointFunctionError, CheckpointListener, CheckpointedFunction, FunctionSnapshotContext,
    StateInitializationContext,
};
pub use filesystem::{
    FileStateHandle, FsCheckpointStateOutputStream, FsCheckpointStreamFactory,
    MAX_FILE_STATE_THRESHOLD, RelativeFileStateHandle,
};
pub use operator_backend_serialization_proxy::{
    OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION, read_operator_backend_serialization_proxy,
    read_operator_backend_serialization_proxy_header, write_operator_backend_serialization_proxy,
};
pub use operator_state_backend::{DefaultOperatorStateBackend, SimpleVersionedListState};
pub use storage::{
    ByteStreamStateHandle, CheckpointMetadataOutputStream, CheckpointStateOutputStream,
    CheckpointStorage, CheckpointStorageAccess, CheckpointStorageLocation, CheckpointStreamFactory,
    CheckpointedStateScope, CompletedCheckpointStorageLocation, DEFAULT_MAX_STATE_SIZE,
    JobManagerCheckpointStorage, OperatorStateDistributionMode, OperatorStateMetaInfo,
    OperatorStatePartitions, OperatorStreamStateHandle, PhysicalStateHandleId, StateInputStream,
    StateObject, StreamStateHandle,
};
pub use task_state_manager::{TaskStateManager, TaskStateManagerImpl};
