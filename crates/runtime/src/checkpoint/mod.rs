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
// Modified for Koral from flink-runtime runtime/checkpoint value types at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's checkpoint value types and coordinator configuration.
//!
//! Savepoint, unaligned-checkpoint and batch-snapshot fields are deliberately
//! absent with those deferred features; the in-scope fields keep Flink's names,
//! defaults and validation.

pub mod checkpoint_config;
pub mod cleaner;
pub mod completed;
pub mod coordinator;
pub mod decider;
pub mod failure_manager;
pub mod finished_state_checker;
pub mod id_counter;
pub mod messages;
pub mod metadata;
pub mod operator_state;
pub mod pending;
pub mod plan;
pub mod plan_calculator;
pub mod restore;
pub mod store;
pub mod subsume;
pub mod value;

pub use cleaner::CheckpointsCleaner;
pub use completed::{Checkpoint, CompletedCheckpoint, DiscardObject, NoopDiscardObject};
pub use coordinator::CheckpointCoordinator;
pub use decider::{
    CheckpointRequestDecider, CheckpointTriggerRequest, DEFAULT_MAX_QUEUED_REQUESTS,
    RequestDecision,
};
pub use failure_manager::{
    CheckpointFailureManager, EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE, FailJobCallback,
    UNLIMITED_TOLERABLE_FAILURE_NUMBER,
};
pub use id_counter::{CheckpointIdCounter, StandaloneCheckpointIdCounter};
pub use messages::{AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint};
pub use metadata::{
    CheckpointMetadata, DeserializationContext, HEADER_MAGIC_NUMBER, METADATA_FORMAT_VERSION,
    SerializationContext, load_and_validate_checkpoint, load_checkpoint_metadata,
    resolve_checkpoint_exclusive_dir, store_checkpoint_metadata,
};
pub use operator_state::{
    FullyFinishedOperatorStateError, OperatorState, OperatorSubtaskState, TaskStateSnapshot,
};
pub use pending::{PendingCheckpoint, TaskAcknowledgeResult};
pub use plan::{
    CheckpointJobVertex, CheckpointPlan, CheckpointPlanCalculator, CheckpointPlanCalculatorContext,
    CheckpointTask, FinishedTaskStateProvider,
};
pub use plan_calculator::{DefaultCheckpointPlan, DefaultCheckpointPlanCalculator};
pub use restore::JobManagerTaskRestore;
pub use store::{CompletedCheckpointStore, StandaloneCompletedCheckpointStore};
pub use subsume::subsume;
pub use value::{
    CheckpointCoordinatorConfiguration, CheckpointCoordinatorConfigurationBuilder,
    CheckpointException, CheckpointFailureReason, CheckpointMetaData, CheckpointProperties,
    CheckpointRetentionPolicy, CheckpointType, RecoveryClaimMode, SavepointRestoreSettings,
    SharingFilesStrategy,
};
