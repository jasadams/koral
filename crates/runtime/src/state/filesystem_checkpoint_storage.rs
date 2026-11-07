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
// Modified for Koral from flink-runtime runtime/state/filesystem/
// {AbstractFsCheckpointStorageAccess,FsCheckpointStorageAccess,
// FsCheckpointStorageLocation}.java and
// runtime/state/storage/FileSystemCheckpointStorage.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Durable, file-system-backed checkpoint storage: the directory layout
//! (`<job-id>/chk-<id>/`, `shared/`, `taskowned/`, `_metadata`), the
//! per-job storage access that lays it out, and the per-checkpoint
//! location built from it.
//!
//! Rust-forced differences and deferrals:
//!
//! - Real savepoints and the `LEGACY` claim mode are out of scope: there
//!   is no `initializeLocationForSavepoint`, no default savepoint
//!   directory, and [`FsCheckpointStorageAccess::has_default_savepoint_location`]
//!   is always `false`.
//! - There is no `CheckpointStorageLocationReference` or
//!   `resolveCheckpointStorageLocation`: Koral's `CheckpointStorageAccess`
//!   trait already collapsed the coordinator/worker split into one
//!   `initialize_location_for_checkpoint(checkpoint_id)` that both sides
//!   call directly (see `state::storage`'s own module doc comment), so
//!   there is no serialized reference to resolve on the worker side.
//! - File merging (`toFileMergingStorage`) and the task-owned state
//!   toolset (`createTaskOwnedCheckpointStateToolset`,
//!   `FsCheckpointStateToolset`, `PathsCopyingFileSystem`) are deferred
//!   with the rest of those features; Koral's `CheckpointStorageAccess`
//!   trait has no member for either.
//! - `FileSystemCheckpointStorage::configure`/`create_from_config` take the
//!   injected file system where Flink takes a class loader. Configured paths
//!   must use the local `file` scheme.
//! - No `equals`/`hashCode`/`toString`/`serialVersionUID`: nothing
//!   compares or serializes a storage value in this port.

use crate::coordination::JobId;
use crate::core::fs::LocalFileSystem;
use crate::core::metadata_output_stream::FsCheckpointMetadataOutputStream;
use crate::state::externalized_snapshot_location::{
    ExternalizedSnapshotLocation, SnapshotPath, StorageConfigError,
};
use crate::state::filesystem::{
    FsCheckpointStateOutputStream, FsCheckpointStreamFactory, FsCompletedCheckpointStorageLocation,
    METADATA_FILE_NAME, resolve_checkpoint_pointer,
};
use crate::state::storage::{
    CheckpointStateOutputStream, CheckpointStorage, CheckpointStorageAccess,
    CheckpointStorageLocation, CheckpointStreamFactory, CheckpointedStateScope,
    CompletedCheckpointStorageLocation,
};
use koral_connector_api::config::{ReadableConfig, ReadableConfigOptions};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Flink's `new IOException("Failed to create directory for " + role +
/// ": " + path)`: a message with no cause text of its own, chained to
/// the original error as its cause, the same split `core::metadata_output_stream::FinalizeError`
/// already uses for the identical reason.
#[derive(Debug)]
struct MkdirsError {
    message: String,
    source: io::Error,
}

impl fmt::Display for MkdirsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for MkdirsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

fn wrap_mkdirs_error(role: &str, path: &Path, source: io::Error) -> io::Error {
    io::Error::new(
        source.kind(),
        MkdirsError {
            message: format!("Failed to create directory for {role}: {}", path.display()),
            source,
        },
    )
}

/// Flink `AbstractFsCheckpointStorageAccess.CHECKPOINT_DIR_PREFIX`.
pub const CHECKPOINT_DIR_PREFIX: &str = "chk-";

/// Flink `AbstractFsCheckpointStorageAccess.CHECKPOINT_SHARED_STATE_DIR`.
pub const CHECKPOINT_SHARED_STATE_DIR: &str = "shared";

/// Flink `AbstractFsCheckpointStorageAccess.CHECKPOINT_TASK_OWNED_STATE_DIR`.
pub const CHECKPOINT_TASK_OWNED_STATE_DIR: &str = "taskowned";

/// Flink's own configured defaults for `FileSystemCheckpointStorage`
/// (`CheckpointingOptions.FS_SMALL_FILE_THRESHOLD`/`FS_WRITE_BUFFER_SIZE`),
/// used when a threshold is neither given nor configured.
pub const DEFAULT_FILE_STATE_THRESHOLD: usize = 20 * 1024;
pub const DEFAULT_WRITE_BUFFER_SIZE: usize = 4 * 1024;

/// Flink's `getCheckpointDirectoryForJob`: shared with `state::storage`'s
/// `MemoryBackendCheckpointStorageAccess`, matching the same static method
/// on their common Flink base class, `AbstractFsCheckpointStorageAccess`.
pub(crate) fn checkpoint_directory_for_job(base_checkpoint_path: &Path, job_id: JobId) -> PathBuf {
    base_checkpoint_path.join(job_id.to_string())
}

/// Flink's `createCheckpointDirectory`: shared the same way as
/// `checkpoint_directory_for_job` above.
pub(crate) fn create_checkpoint_directory(base_directory: &Path, checkpoint_id: i64) -> PathBuf {
    base_directory.join(format!("{CHECKPOINT_DIR_PREFIX}{checkpoint_id}"))
}

/// Flink `FsCheckpointStorageLocation`: a storage location for
/// checkpoints on the local file system, composed from (rather than
/// Java-subclassing) an [`FsCheckpointStreamFactory`], since Rust has no
/// inheritance.
pub struct FsCheckpointStorageLocation {
    file_system: Arc<dyn LocalFileSystem>,
    stream_factory: FsCheckpointStreamFactory,
    checkpoint_directory: PathBuf,
    shared_state_directory: PathBuf,
    task_owned_state_directory: PathBuf,
    metadata_file_path: PathBuf,
}

impl FsCheckpointStorageLocation {
    pub fn new(
        file_system: Arc<dyn LocalFileSystem>,
        checkpoint_directory: PathBuf,
        shared_state_directory: PathBuf,
        task_owned_state_directory: PathBuf,
        file_state_size_threshold: usize,
        write_buffer_size: usize,
    ) -> Self {
        // The metadata file has no entropy marker to strip: entropy
        // injection is deferred (see `state::filesystem`'s module doc).
        let metadata_file_path = checkpoint_directory.join(METADATA_FILE_NAME);
        let stream_factory = FsCheckpointStreamFactory::new(
            Arc::clone(&file_system),
            checkpoint_directory.clone(),
            shared_state_directory.clone(),
            file_state_size_threshold,
            write_buffer_size,
        );
        Self {
            file_system,
            stream_factory,
            checkpoint_directory,
            shared_state_directory,
            task_owned_state_directory,
            metadata_file_path,
        }
    }

    pub fn checkpoint_directory(&self) -> &Path {
        &self.checkpoint_directory
    }

    pub fn shared_state_directory(&self) -> &Path {
        &self.shared_state_directory
    }

    pub fn task_owned_state_directory(&self) -> &Path {
        &self.task_owned_state_directory
    }

    pub fn metadata_file_path(&self) -> &Path {
        &self.metadata_file_path
    }

    /// Flink's (inherited) `createCheckpointStateOutputStream`.
    pub fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> FsCheckpointStateOutputStream {
        self.stream_factory
            .create_checkpoint_state_output_stream(scope)
    }

    /// Flink's `createMetadataOutputStream`.
    pub fn create_metadata_output_stream(&self) -> io::Result<FsCheckpointMetadataOutputStream> {
        FsCheckpointMetadataOutputStream::new(
            Arc::clone(&self.file_system),
            self.metadata_file_path.clone(),
            self.checkpoint_directory.clone(),
        )
    }

    /// Flink's `disposeOnFailure`: on a failure, no state in the
    /// checkpoint directory needs to be kept, so the whole directory is
    /// dropped at once, recursively -- unlike a completed location's own
    /// disposal (`FsCompletedCheckpointStorageLocation::dispose_storage_location`),
    /// which expects individual state handles to already be gone and
    /// fails if the directory is not empty.
    pub fn dispose_on_failure(&self) -> io::Result<()> {
        self.file_system
            .delete_directory(&self.checkpoint_directory, true)
    }
}

impl CheckpointStreamFactory for FsCheckpointStorageLocation {
    fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::new(self.create_checkpoint_state_output_stream(scope)))
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(resolve_checkpoint_pointer(
            Arc::clone(&self.file_system),
            pointer,
        )?))
    }
}

impl CheckpointStorageLocation for FsCheckpointStorageLocation {
    fn create_metadata_output_stream(
        &self,
    ) -> io::Result<Box<dyn crate::state::storage::CheckpointMetadataOutputStream>> {
        Ok(Box::new(self.create_metadata_output_stream()?))
    }

    fn dispose_on_failure(&self) -> io::Result<()> {
        self.dispose_on_failure()
    }
}

/// Flink `FsCheckpointStorageAccess`: durable checkpoint storage access
/// for one job, laid out under `<checkpoint_base_directory>/<job-id>/`.
pub struct FsCheckpointStorageAccess {
    file_system: Arc<dyn LocalFileSystem>,
    checkpoints_directory: PathBuf,
    shared_state_directory: PathBuf,
    task_owned_state_directory: PathBuf,
    file_size_threshold: usize,
    write_buffer_size: usize,
}

impl FsCheckpointStorageAccess {
    /// Flink's constructor without `createCheckpointSubDirs`, which passes `true`.
    pub fn new(
        file_system: Arc<dyn LocalFileSystem>,
        checkpoint_base_directory: PathBuf,
        job_id: JobId,
        file_size_threshold: usize,
        write_buffer_size: usize,
    ) -> Self {
        Self::new_with_checkpoint_sub_dirs(
            file_system,
            checkpoint_base_directory,
            true,
            job_id,
            file_size_threshold,
            write_buffer_size,
        )
    }

    /// Flink's constructor with `createCheckpointSubDirs`: without the job-id
    /// sub-directory the checkpoints, `shared/` and `taskowned/` sit directly under the
    /// base directory.
    pub fn new_with_checkpoint_sub_dirs(
        file_system: Arc<dyn LocalFileSystem>,
        checkpoint_base_directory: PathBuf,
        create_checkpoint_sub_dirs: bool,
        job_id: JobId,
        file_size_threshold: usize,
        write_buffer_size: usize,
    ) -> Self {
        let checkpoints_directory = if create_checkpoint_sub_dirs {
            checkpoint_directory_for_job(&checkpoint_base_directory, job_id)
        } else {
            checkpoint_base_directory
        };
        let shared_state_directory = checkpoints_directory.join(CHECKPOINT_SHARED_STATE_DIR);
        let task_owned_state_directory =
            checkpoints_directory.join(CHECKPOINT_TASK_OWNED_STATE_DIR);
        Self {
            file_system,
            checkpoints_directory,
            shared_state_directory,
            task_owned_state_directory,
            file_size_threshold,
            write_buffer_size,
        }
    }

    pub fn checkpoints_directory(&self) -> &Path {
        &self.checkpoints_directory
    }

    pub fn shared_state_directory(&self) -> &Path {
        &self.shared_state_directory
    }

    pub fn task_owned_state_directory(&self) -> &Path {
        &self.task_owned_state_directory
    }

    /// Flink's `initializeLocationForCheckpoint`.
    pub fn initialize_location_for_checkpoint(
        &self,
        checkpoint_id: i64,
    ) -> io::Result<FsCheckpointStorageLocation> {
        assert!(
            checkpoint_id >= 0,
            "Illegal negative checkpoint id: {checkpoint_id}."
        );
        let checkpoint_dir =
            create_checkpoint_directory(&self.checkpoints_directory, checkpoint_id);
        // Flink ignores the result of this `mkdirs`: a directory that could not be
        // created fails the first stream opened into it instead.
        let _ = self.file_system.mkdirs(&checkpoint_dir);
        Ok(FsCheckpointStorageLocation::new(
            Arc::clone(&self.file_system),
            checkpoint_dir,
            self.shared_state_directory.clone(),
            self.task_owned_state_directory.clone(),
            self.file_size_threshold,
            self.write_buffer_size,
        ))
    }

    /// Flink's `createTaskOwnedStateStream`: calls the 4-argument
    /// `FsCheckpointStateOutputStream` constructor, which defaults
    /// `allowRelativePaths` to `false` -- the task-owned directory is not
    /// under any checkpoint's exclusive directory, so a handle here must
    /// always be an absolute `FileStateHandle`, never a
    /// `RelativeFileStateHandle` (which the `_metadata` encoder would
    /// resolve against the wrong directory).
    pub fn create_task_owned_state_stream(&self) -> FsCheckpointStateOutputStream {
        FsCheckpointStateOutputStream::new(
            self.task_owned_state_directory.clone(),
            Arc::clone(&self.file_system),
            self.write_buffer_size,
            self.file_size_threshold,
            false,
        )
    }

    /// Flink's `resolveCheckpoint`.
    pub fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<FsCompletedCheckpointStorageLocation> {
        resolve_checkpoint_pointer(Arc::clone(&self.file_system), pointer)
    }
}

impl CheckpointStorageAccess for FsCheckpointStorageAccess {
    /// Flink's `supportsHighlyAvailableStorage`: `true`, faithfully --
    /// this reports that durable file-system storage is *capable* of
    /// backing an HA setup, independent of the no-HA decision that keeps
    /// Koral's completed-checkpoint store itself standalone-only (see
    /// `checkpoint::store`'s module doc comment).
    fn supports_highly_available_storage(&self) -> bool {
        true
    }

    fn has_default_savepoint_location(&self) -> bool {
        false
    }

    /// Flink's `initializeBaseLocationsForCheckpoint`.
    fn initialize_base_locations_for_checkpoint(&self) -> io::Result<()> {
        self.file_system
            .mkdirs(&self.shared_state_directory)
            .map_err(|error| {
                wrap_mkdirs_error("shared state", &self.shared_state_directory, error)
            })?;
        self.file_system
            .mkdirs(&self.task_owned_state_directory)
            .map_err(|error| {
                wrap_mkdirs_error("task owned state", &self.task_owned_state_directory, error)
            })?;
        Ok(())
    }

    fn initialize_location_for_checkpoint(
        &self,
        checkpoint_id: i64,
    ) -> io::Result<Box<dyn CheckpointStorageLocation>> {
        Ok(Box::new(
            self.initialize_location_for_checkpoint(checkpoint_id)?,
        ))
    }

    fn create_task_owned_state_stream(&self) -> io::Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(Box::new(self.create_task_owned_state_stream()))
    }

    fn resolve_checkpoint(
        &self,
        pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(self.resolve_checkpoint(pointer)?))
    }
}

/// Flink `FileSystemCheckpointStorage`: the top-level, user-facing
/// checkpoint storage policy that creates an [`FsCheckpointStorageAccess`]
/// per job. The two thresholds stay unset (Flink's `-1`) until given or
/// configured; the getters resolve unset values to Flink's defaults.
#[derive(Clone)]
pub struct FileSystemCheckpointStorage {
    file_system: Arc<dyn LocalFileSystem>,
    checkpoint_path: PathBuf,
    savepoint_path: Option<SnapshotPath>,
    file_state_threshold: Option<usize>,
    write_buffer_size: Option<usize>,
    /// Flink's `createCheckpointSubDirs` (`TernaryBoolean`): `None` is undefined, so
    /// [`Self::configure`] reads the option and the default is `true`.
    create_checkpoint_sub_dirs: Option<bool>,
}

/// Flink's constructors build the checkpoint path through
/// `ExternalizedSnapshotLocation.validatePath`, whose `IllegalArgumentException` is
/// unchecked: a path without a scheme and the root directory fail the construction.
pub(crate) fn validated_constructor_path(path: &Path) {
    let outcome = SnapshotPath::from_local(path).and_then(|snapshot_path| {
        ExternalizedSnapshotLocation::build(
            Some(snapshot_path),
            None,
            &koral_connector_api::config::Configuration::new(),
        )
    });
    if let Err(error) = outcome {
        panic!("{error}");
    }
}

impl FileSystemCheckpointStorage {
    /// Flink's `FileSystemCheckpointStorage(Path checkpointDirectory)`: both
    /// thresholds unset, so [`Self::configure`] can fill them from configuration.
    pub fn new(file_system: Arc<dyn LocalFileSystem>, checkpoint_path: PathBuf) -> Self {
        validated_constructor_path(&checkpoint_path);
        Self {
            file_system,
            checkpoint_path,
            savepoint_path: None,
            file_state_threshold: None,
            write_buffer_size: None,
            create_checkpoint_sub_dirs: None,
        }
    }

    /// Flink's `FileSystemCheckpointStorage(Path, int, int)`, folding in
    /// what its own `configure` does to the write-buffer size:
    /// `Math.max(bufferSize, fileStateThreshold)`, so a buffer smaller than the
    /// threshold (which would otherwise make `FsCheckpointStateOutputStream`'s
    /// own `bufferSize >= localStateThreshold` precondition panic) is raised
    /// to the threshold.
    pub fn with_thresholds(
        file_system: Arc<dyn LocalFileSystem>,
        checkpoint_path: PathBuf,
        file_state_threshold: usize,
        write_buffer_size: usize,
    ) -> Self {
        assert!(
            file_state_threshold <= crate::state::filesystem::MAX_FILE_STATE_THRESHOLD,
            "The threshold for file state size must not be larger than {}",
            crate::state::filesystem::MAX_FILE_STATE_THRESHOLD
        );
        validated_constructor_path(&checkpoint_path);
        Self {
            file_system,
            checkpoint_path,
            savepoint_path: None,
            file_state_threshold: Some(file_state_threshold),
            write_buffer_size: Some(write_buffer_size.max(file_state_threshold)),
            create_checkpoint_sub_dirs: None,
        }
    }

    /// Flink's `getCheckpointPath`.
    pub fn checkpoint_path(&self) -> &Path {
        &self.checkpoint_path
    }

    /// Flink's `getSavepointPath`. Savepoints themselves are not created (see
    /// docs/flink-port.md); the path is validated and kept.
    pub fn savepoint_path(&self) -> Option<&SnapshotPath> {
        self.savepoint_path.as_ref()
    }

    /// Flink's `getMinFileSizeThreshold`.
    pub fn min_file_size_threshold(&self) -> usize {
        self.file_state_threshold
            .unwrap_or(DEFAULT_FILE_STATE_THRESHOLD)
    }

    /// Flink's `getWriteBufferSize`: the stored size, or 4 KiB when none was given or
    /// configured. A configured or constructed size is already raised to the
    /// threshold; the size a checkpoint stream buffers is `max(this, threshold)`.
    pub fn write_buffer_size(&self) -> usize {
        self.write_buffer_size.unwrap_or(DEFAULT_WRITE_BUFFER_SIZE)
    }

    /// The size a checkpoint stream buffers: Flink's `Math.max(writeBufferSize,
    /// fileStateThreshold)` in the stream factory.
    pub fn stream_buffer_size(&self) -> usize {
        self.write_buffer_size().max(self.min_file_size_threshold())
    }

    /// Flink's `configure(ReadableConfig, ClassLoader)`: a copy whose unset
    /// thresholds and base paths come from `config`. A configured threshold
    /// outside `0..=1 MiB` is ignored in favour of the default. The class loader
    /// has no equivalent; the file system is the one given at construction.
    pub fn configure(
        &self,
        config: &(impl ReadableConfig + ?Sized),
    ) -> Result<Self, StorageConfigError> {
        use crate::options::checkpointing_options::{
            CREATE_CHECKPOINT_SUB_DIR, FS_SMALL_FILE_THRESHOLD, FS_WRITE_BUFFER_SIZE,
        };
        let illegal = |error: koral_connector_api::config::ConfigError| {
            StorageConfigError::IllegalArgument(error.to_string())
        };
        let file_state_threshold = match self.file_state_threshold {
            Some(threshold) => threshold,
            None => {
                let configured = config.get(&FS_SMALL_FILE_THRESHOLD).map_err(illegal)?;
                configured
                    .map(|size| size.get_bytes())
                    .filter(|bytes| {
                        (0..=crate::state::filesystem::MAX_FILE_STATE_THRESHOLD as i64)
                            .contains(bytes)
                    })
                    .and_then(|bytes| usize::try_from(bytes).ok())
                    .unwrap_or(DEFAULT_FILE_STATE_THRESHOLD)
            }
        };
        let buffer_size = match self.write_buffer_size {
            Some(size) => i64::try_from(size).unwrap_or(i64::MAX),
            None => i64::from(
                config
                    .get(&FS_WRITE_BUFFER_SIZE)
                    .map_err(illegal)?
                    .unwrap_or(DEFAULT_WRITE_BUFFER_SIZE as i32),
            ),
        };
        let write_buffer_size = usize::try_from(buffer_size)
            .unwrap_or(0)
            .max(file_state_threshold);
        let location = ExternalizedSnapshotLocation::build(
            Some(SnapshotPath::from_local(&self.checkpoint_path)?),
            self.savepoint_path.clone(),
            config,
        )?;
        let checkpoint_path = location
            .base_checkpoint_path()
            .map(SnapshotPath::to_local_path)
            .transpose()?
            .unwrap_or_else(|| self.checkpoint_path.clone());
        Ok(Self {
            file_system: Arc::clone(&self.file_system),
            checkpoint_path,
            savepoint_path: location.base_savepoint_path().cloned(),
            file_state_threshold: Some(file_state_threshold),
            write_buffer_size: Some(write_buffer_size),
            create_checkpoint_sub_dirs: Some(match self.create_checkpoint_sub_dirs {
                Some(configured) => configured,
                None => config
                    .get(&CREATE_CHECKPOINT_SUB_DIR)
                    .map_err(illegal)?
                    .unwrap_or(true),
            }),
        })
    }

    /// Flink's `createFromConfig`: the checkpoint directory is required; invalid
    /// values are reported as an `IllegalConfiguration` error.
    pub fn create_from_config(
        config: &(impl ReadableConfig + ?Sized),
        file_system: Arc<dyn LocalFileSystem>,
    ) -> Result<Self, StorageConfigError> {
        use crate::options::checkpointing_options::CHECKPOINTS_DIRECTORY;
        let checkpoint_dir = config
            .get(&CHECKPOINTS_DIRECTORY)
            .map_err(|error| StorageConfigError::IllegalArgument(error.to_string()))?
            .ok_or_else(|| {
                StorageConfigError::illegal_configuration(format!(
                    "Cannot create the file system state backend: The configuration does not specify the checkpoint directory '{}'",
                    CHECKPOINTS_DIRECTORY.key()
                ))
            })?;
        let wrap = |error: StorageConfigError| match error {
            StorageConfigError::IllegalArgument(_) => {
                StorageConfigError::illegal_configuration_caused_by(
                    "Invalid configuration for the state backend",
                    &error,
                )
            }
            other => other,
        };
        let path = SnapshotPath::parse(&checkpoint_dir).map_err(wrap)?;
        let validated = ExternalizedSnapshotLocation::build(
            Some(path),
            None,
            &koral_connector_api::config::Configuration::new(),
        )
        .map_err(wrap)?;
        let local = validated
            .base_checkpoint_path()
            .map(SnapshotPath::to_local_path)
            .transpose()
            .map_err(wrap)?
            .ok_or_else(|| StorageConfigError::illegal_configuration("missing checkpoint path"))?;
        Self::new(file_system, local)
            .configure(config)
            .map_err(wrap)
    }
}

impl CheckpointStorage for FileSystemCheckpointStorage {
    fn resolve_checkpoint(
        &self,
        external_pointer: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Ok(Box::new(resolve_checkpoint_pointer(
            Arc::clone(&self.file_system),
            external_pointer,
        )?))
    }

    fn create_checkpoint_storage(
        &self,
        job_id: JobId,
    ) -> io::Result<Arc<dyn CheckpointStorageAccess>> {
        Ok(Arc::new(
            FsCheckpointStorageAccess::new_with_checkpoint_sub_dirs(
                Arc::clone(&self.file_system),
                self.checkpoint_path.clone(),
                self.create_checkpoint_sub_dirs.unwrap_or(true),
                job_id,
                self.min_file_size_threshold(),
                self.stream_buffer_size(),
            ),
        ))
    }
}
