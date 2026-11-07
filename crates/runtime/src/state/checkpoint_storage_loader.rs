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
// Modified for Koral from flink-runtime runtime/state/{CheckpointStorageLoader,
// ConfigurableCheckpointStorage,CheckpointStorageFactory}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Resolves the checkpoint storage from application, job and cluster
//! configuration.
//!
//! Rust-forced differences and deferrals:
//!
//! - Flink loads a custom storage factory by class name through a class loader.
//!   Here factories are registered by name on the loader; a name that is neither
//!   `jobmanager`, `filesystem` nor registered fails with Flink's
//!   `DynamicCodeLoadingException` text. The "class is not a factory" failure has
//!   no equivalent.
//! - Legacy state backends are not ported, so a state backend never takes
//!   precedence over the configured storage and `load` has no state backend
//!   parameter.
//! - There is no logger; the informational and warning log lines are not
//!   produced.
//! - High-availability defaults are not ported.

use crate::coordination::JobId;
use crate::core::fs::LocalFileSystem;
use crate::options::checkpointing_options::{CHECKPOINT_STORAGE, CHECKPOINTS_DIRECTORY};
use crate::state::externalized_snapshot_location::StorageConfigError;
use crate::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use crate::state::storage::{
    CheckpointStorage, CheckpointStorageAccess, CompletedCheckpointStorageLocation,
    JobManagerCheckpointStorage,
};
use koral_connector_api::config::{Configuration, ReadableConfig, ReadableConfigOptions};
use std::collections::HashMap;
use std::io;
use std::sync::Arc;

const JOB_MANAGER_STORAGE_NAME: &str = "jobmanager";
const FILE_SYSTEM_STORAGE_NAME: &str = "filesystem";

/// Flink `ConfigurableCheckpointStorage`: a storage that can be re-created with
/// values from configuration.
pub trait ConfigurableCheckpointStorage: CheckpointStorage {
    fn configure(
        &self,
        config: &dyn ReadableConfig,
    ) -> Result<CheckpointStorageKind, StorageConfigError>;
}

/// Flink `CheckpointStorageFactory`.
pub trait CheckpointStorageFactory: Send + Sync {
    fn create_from_config(
        &self,
        config: &dyn ReadableConfig,
    ) -> Result<CheckpointStorageKind, StorageConfigError>;
}

/// A checkpoint storage whose built-in kinds stay inspectable after loading.
#[derive(Clone)]
pub enum CheckpointStorageKind {
    JobManager(JobManagerCheckpointStorage),
    FileSystem(FileSystemCheckpointStorage),
    Custom(Arc<dyn CheckpointStorage>),
    ConfigurableCustom(Arc<dyn ConfigurableCheckpointStorage>),
}

impl std::fmt::Debug for CheckpointStorageKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::JobManager(_) => "CheckpointStorageKind::JobManager",
            Self::FileSystem(_) => "CheckpointStorageKind::FileSystem",
            Self::Custom(_) => "CheckpointStorageKind::Custom",
            Self::ConfigurableCustom(_) => "CheckpointStorageKind::ConfigurableCustom",
        })
    }
}

impl CheckpointStorage for CheckpointStorageKind {
    fn resolve_checkpoint(
        &self,
        external_pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        match self {
            Self::JobManager(storage) => {
                CheckpointStorage::resolve_checkpoint(storage, external_pointer)
            }
            Self::FileSystem(storage) => {
                CheckpointStorage::resolve_checkpoint(storage, external_pointer)
            }
            Self::Custom(storage) => storage.resolve_checkpoint(external_pointer),
            Self::ConfigurableCustom(storage) => storage.resolve_checkpoint(external_pointer),
        }
    }

    fn create_checkpoint_storage(
        &self,
        job_id: JobId,
    ) -> io::Result<Arc<dyn CheckpointStorageAccess>> {
        match self {
            Self::JobManager(storage) => storage.create_checkpoint_storage(job_id),
            Self::FileSystem(storage) => storage.create_checkpoint_storage(job_id),
            Self::Custom(storage) => storage.create_checkpoint_storage(job_id),
            Self::ConfigurableCustom(storage) => storage.create_checkpoint_storage(job_id),
        }
    }
}

/// Flink `CheckpointStorageLoader`.
pub struct CheckpointStorageLoader {
    file_system: Arc<dyn LocalFileSystem>,
    factories: HashMap<String, Arc<dyn CheckpointStorageFactory>>,
}

impl CheckpointStorageLoader {
    pub fn new(file_system: Arc<dyn LocalFileSystem>) -> Self {
        Self {
            file_system,
            factories: HashMap::new(),
        }
    }

    /// Registers a factory under the name used as `execution.checkpointing.storage`.
    pub fn with_factory(
        mut self,
        name: impl Into<String>,
        factory: Arc<dyn CheckpointStorageFactory>,
    ) -> Self {
        self.factories.insert(name.into(), factory);
        self
    }

    /// Flink `fromConfig`: `None` when no storage is configured.
    pub fn from_config(
        &self,
        config: &(impl ReadableConfig + ?Sized),
    ) -> Result<Option<CheckpointStorageKind>, StorageConfigError> {
        let Some(storage_name) = config
            .get(&CHECKPOINT_STORAGE)
            .map_err(|error| StorageConfigError::IllegalArgument(error.to_string()))?
        else {
            return Ok(None);
        };
        match storage_name.to_lowercase().as_str() {
            JOB_MANAGER_STORAGE_NAME => self.create_job_manager(config).map(Some),
            FILE_SYSTEM_STORAGE_NAME => self.create_file_system(config).map(Some),
            _ => {
                let factory = self.factories.get(&storage_name).ok_or_else(|| {
                    StorageConfigError::DynamicCodeLoading(format!(
                        "Cannot find configured state backend factory class: {storage_name}"
                    ))
                })?;
                factory
                    .create_from_config(&ReadableAdapter(config))
                    .map(Some)
            }
        }
    }

    /// Flink `load` without a legacy state backend. Job configuration overrides
    /// cluster configuration, except that an application-defined storage is
    /// configured from the cluster configuration alone.
    pub fn load(
        &self,
        from_application: Option<&CheckpointStorageKind>,
        job_config: &Configuration,
        cluster_config: &Configuration,
    ) -> Result<CheckpointStorageKind, StorageConfigError> {
        let mut merged = cluster_config.clone();
        merged.add_all(job_config);
        if let Some(application) = from_application {
            return match application {
                CheckpointStorageKind::JobManager(storage) => storage
                    .configure(cluster_config, Arc::clone(&self.file_system))
                    .map(CheckpointStorageKind::JobManager),
                CheckpointStorageKind::FileSystem(storage) => storage
                    .configure(cluster_config)
                    .map(CheckpointStorageKind::FileSystem),
                CheckpointStorageKind::ConfigurableCustom(storage) => {
                    storage.configure(cluster_config)
                }
                CheckpointStorageKind::Custom(_) => Ok(application.clone()),
            };
        }
        match self.from_config(&merged)? {
            Some(storage) => Ok(storage),
            None => {
                let has_directory = merged
                    .get_optional(&CHECKPOINTS_DIRECTORY)
                    .map_err(|error| StorageConfigError::IllegalArgument(error.to_string()))?
                    .is_some();
                if has_directory {
                    self.create_file_system(&merged)
                } else {
                    self.create_job_manager(&merged)
                }
            }
        }
    }

    fn create_file_system(
        &self,
        config: &(impl ReadableConfig + ?Sized),
    ) -> Result<CheckpointStorageKind, StorageConfigError> {
        FileSystemCheckpointStorage::create_from_config(config, Arc::clone(&self.file_system))
            .map(CheckpointStorageKind::FileSystem)
    }

    fn create_job_manager(
        &self,
        config: &(impl ReadableConfig + ?Sized),
    ) -> Result<CheckpointStorageKind, StorageConfigError> {
        JobManagerCheckpointStorage::create_from_config(config, Arc::clone(&self.file_system))
            .map(CheckpointStorageKind::JobManager)
    }
}

/// Lets an unsized configuration be passed on as a `&dyn ReadableConfig`.
struct ReadableAdapter<'a, C: ReadableConfig + ?Sized>(&'a C);

impl<C: ReadableConfig + ?Sized> ReadableConfig for ReadableAdapter<'_, C> {
    fn raw_value(
        &self,
        key: &str,
        can_be_prefix_map: bool,
    ) -> Option<koral_connector_api::config::ConfigValue> {
        self.0.raw_value(key, can_be_prefix_map)
    }
    fn contains_key(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }
    fn key_set(&self) -> std::collections::HashSet<String> {
        self.0.key_set()
    }
    fn to_map(&self) -> HashMap<String, String> {
        self.0.to_map()
    }
    fn additional_sensitive_keys(
        &self,
    ) -> Result<Vec<String>, koral_connector_api::config::ConfigError> {
        self.0.additional_sensitive_keys()
    }
    fn key_prefix(&self) -> &str {
        self.0.key_prefix()
    }
}
