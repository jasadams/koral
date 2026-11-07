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
// Modified for Koral from flink-runtime runtime/state/CheckpointStorageLoaderTest.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Mapping:
// - testNoCheckpointStorageDefined -> no_checkpoint_storage_defined.
// - testLegacyStateBackendTakesPrecedence, testModernStateBackendDoesNotTakePrecedence:
//   skipped; state backends are not ported.
// - testLoadingFromFactory -> loading_from_factory (factories are registered by name).
// - testDefaultCheckpointStorage -> default_checkpoint_storage.
// - testLoadingFails -> loading_fails; the "class is not a factory" case is skipped
//   (it needs class loading).
// - testLoadJobManagerStorageNoParameters -> load_job_manager_without_parameters.
// - testLoadJobManagerStorageWithParameters -> load_job_manager_with_parameters.
// - testConfigureJobManagerStorage -> configure_job_manager_storage.
// - testConfigureJobManagerStorageWithParameters -> configure_job_manager_uses_cluster_config.
// - testLoadFileSystemCheckpointStorage -> load_file_system_storage.
// - testLoadFileSystemCheckpointStorageMixed -> load_file_system_storage_mixed.
// - testHighAvailabilityDefault, testHighAvailabilityDefaultLocalPaths: skipped;
//   high availability is not ported.
// The remaining tests pin the error texts and boundaries.

use koral_connector_api::config::ReadableConfig;
use koral_connector_api::config::{ConfigOptions, Configuration, MemorySize};
use koral_runtime::coordination::JobId;
use koral_runtime::core::fs::{FsOutputStream, LocalFileSystem, StdFileSystem, WriteMode};
use koral_runtime::state::checkpoint_storage_loader::{
    CheckpointStorageFactory, CheckpointStorageKind, CheckpointStorageLoader,
    ConfigurableCheckpointStorage,
};
use koral_runtime::state::externalized_snapshot_location::{SnapshotPath, StorageConfigError};
use koral_runtime::state::filesystem_checkpoint_storage::FileSystemCheckpointStorage;
use koral_runtime::state::{
    CheckpointStorage, CheckpointStorageAccess, CompletedCheckpointStorageLocation,
    JobManagerCheckpointStorage, StateInputStream,
};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

struct MockStorage;

impl CheckpointStorage for MockStorage {
    fn resolve_checkpoint(
        &self,
        _: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(io::Error::other("mock"))
    }
    fn create_checkpoint_storage(&self, _: JobId) -> io::Result<Arc<dyn CheckpointStorageAccess>> {
        Err(io::Error::other("mock"))
    }
}

struct WorkingFactory;

impl CheckpointStorageFactory for WorkingFactory {
    fn create_from_config(
        &self,
        _: &dyn ReadableConfig,
    ) -> Result<CheckpointStorageKind, StorageConfigError> {
        Ok(CheckpointStorageKind::Custom(Arc::new(MockStorage)))
    }
}

struct FailingFactory;

impl CheckpointStorageFactory for FailingFactory {
    fn create_from_config(
        &self,
        _: &dyn ReadableConfig,
    ) -> Result<CheckpointStorageKind, StorageConfigError> {
        Err(StorageConfigError::IllegalConfiguration {
            message: "test failure".to_owned(),
            cause: None,
        })
    }
}

struct ConfigurableMock;

impl CheckpointStorage for ConfigurableMock {
    fn resolve_checkpoint(
        &self,
        _: &str,
    ) -> io::Result<Box<dyn CompletedCheckpointStorageLocation>> {
        Err(io::Error::other("mock"))
    }
    fn create_checkpoint_storage(&self, _: JobId) -> io::Result<Arc<dyn CheckpointStorageAccess>> {
        Err(io::Error::other("mock"))
    }
}

impl ConfigurableCheckpointStorage for ConfigurableMock {
    fn configure(
        &self,
        config: &dyn ReadableConfig,
    ) -> Result<CheckpointStorageKind, StorageConfigError> {
        assert!(config.contains_key("execution.checkpointing.dir"));
        Ok(CheckpointStorageKind::Custom(Arc::new(MockStorage)))
    }
}

fn loader() -> CheckpointStorageLoader {
    CheckpointStorageLoader::new(Arc::new(StdFileSystem))
        .with_factory("working", Arc::new(WorkingFactory))
        .with_factory("failing", Arc::new(FailingFactory))
}

fn folder() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let uri = format!("file:{}/", dir.path().display());
    (dir, uri)
}

fn path(text: &str) -> SnapshotPath {
    SnapshotPath::parse(text).unwrap()
}

fn config(entries: &[(&str, &str)]) -> Configuration {
    let mut configuration = Configuration::new();
    for (key, value) in entries {
        configuration.set_string(*key, *value);
    }
    configuration
}

fn job_manager(kind: CheckpointStorageKind) -> JobManagerCheckpointStorage {
    match kind {
        CheckpointStorageKind::JobManager(storage) => storage,
        _ => panic!("expected the job manager storage"),
    }
}

fn file_system(kind: CheckpointStorageKind) -> FileSystemCheckpointStorage {
    match kind {
        CheckpointStorageKind::FileSystem(storage) => storage,
        _ => panic!("expected the file system storage"),
    }
}

#[test]
fn no_checkpoint_storage_defined() {
    assert!(
        loader()
            .from_config(&Configuration::new())
            .unwrap()
            .is_none()
    );
}

#[test]
fn loading_from_factory() {
    let job = config(&[("execution.checkpointing.storage", "working")]);
    let cluster = config(&[("execution.checkpointing.storage", "jobmanager")]);
    assert!(matches!(
        loader().load(None, &job, &cluster).unwrap(),
        CheckpointStorageKind::Custom(_)
    ));
    assert!(matches!(
        loader()
            .load(None, &Configuration::new(), &cluster)
            .unwrap(),
        CheckpointStorageKind::JobManager(_)
    ));
}

#[test]
fn default_checkpoint_storage() {
    assert!(matches!(
        loader()
            .load(None, &Configuration::new(), &Configuration::new())
            .unwrap(),
        CheckpointStorageKind::JobManager(_)
    ));
    let (dir1, uri1) = folder();
    let (dir2, uri2) = folder();
    let job = config(&[("execution.checkpointing.dir", &uri1)]);
    let cluster = config(&[("execution.checkpointing.dir", &uri2)]);
    let storage = file_system(loader().load(None, &job, &cluster).unwrap());
    assert_eq!(storage.checkpoint_path(), dir1.path());
    let storage = file_system(
        loader()
            .load(None, &Configuration::new(), &cluster)
            .unwrap(),
    );
    assert_eq!(storage.checkpoint_path(), dir2.path());
}

#[test]
fn loading_fails() {
    let missing = config(&[("execution.checkpointing.storage", "does.not.exist")]);
    let error = loader()
        .load(None, &Configuration::new(), &missing)
        .unwrap_err();
    assert_eq!(
        error,
        StorageConfigError::DynamicCodeLoading(
            "Cannot find configured state backend factory class: does.not.exist".to_owned()
        )
    );
    let failing = config(&[("execution.checkpointing.storage", "failing")]);
    assert_eq!(
        loader()
            .load(None, &Configuration::new(), &failing)
            .unwrap_err(),
        StorageConfigError::IllegalConfiguration {
            message: "test failure".to_owned(),
            cause: None
        }
    );
    // Factory names keep their case; built-in names do not.
    let upper = config(&[("execution.checkpointing.storage", "WORKING")]);
    assert!(loader().load(None, &Configuration::new(), &upper).is_err());
    let built_in = config(&[("execution.checkpointing.storage", "JobManager")]);
    assert!(
        loader()
            .load(None, &Configuration::new(), &built_in)
            .is_ok()
    );
}

#[test]
fn load_job_manager_without_parameters() {
    let configuration = config(&[("execution.checkpointing.storage", "jobmanager")]);
    let storage = job_manager(loader().from_config(&configuration).unwrap().unwrap());
    assert_eq!(storage.checkpoint_path(), None);
    assert_eq!(storage.savepoint_path(), None);
}

#[test]
fn load_job_manager_with_parameters() {
    let (_dir, savepoints) = folder();
    let configuration = config(&[
        ("execution.checkpointing.storage", "jobmanager"),
        ("execution.checkpointing.savepoint-dir", &savepoints),
    ]);
    let storage = job_manager(loader().from_config(&configuration).unwrap().unwrap());
    assert_eq!(storage.savepoint_path(), Some(&path(&savepoints)));
}

#[test]
fn configure_job_manager_storage() {
    let (_dir, savepoints) = folder();
    let cluster = config(&[
        ("execution.checkpointing.storage", "filesystem"),
        ("execution.checkpointing.savepoint-dir", &savepoints),
    ]);
    let application =
        CheckpointStorageKind::JobManager(JobManagerCheckpointStorage::with_max_state_size(100));
    let storage = job_manager(
        loader()
            .load(Some(&application), &Configuration::new(), &cluster)
            .unwrap(),
    );
    assert_eq!(storage.savepoint_path(), Some(&path(&savepoints)));
    assert_eq!(storage.max_state_size(), 100);
}

#[test]
fn configure_job_manager_uses_cluster_config() {
    let (_cluster_dir, cluster_savepoints) = folder();
    let (_job_dir, job_savepoints) = folder();
    let cluster = config(&[("execution.checkpointing.savepoint-dir", &cluster_savepoints)]);
    let job = config(&[("execution.checkpointing.savepoint-dir", &job_savepoints)]);
    let application = CheckpointStorageKind::JobManager(JobManagerCheckpointStorage::new());
    let storage = job_manager(loader().load(Some(&application), &job, &cluster).unwrap());
    assert_eq!(storage.savepoint_path(), Some(&path(&cluster_savepoints)));
}

/// `execution.checkpointing.create-subdir` (deprecated key
/// `state.checkpoints.create-subdir`) decides whether the job-id sub-directory is
/// created; the default is `true`.
#[test]
fn the_create_subdir_option_decides_where_the_job_directory_goes() {
    // Whether checkpoint 5 landed directly under the base directory or under the
    // job's sub-directory.
    let location_of = |kind: CheckpointStorageKind, base: &std::path::Path| {
        let access = match kind {
            CheckpointStorageKind::JobManager(storage) => {
                storage.create_checkpoint_storage(JobId::new(3)).unwrap()
            }
            CheckpointStorageKind::FileSystem(storage) => {
                storage.create_checkpoint_storage(JobId::new(3)).unwrap()
            }
            _ => panic!("unexpected storage"),
        };
        access.initialize_base_locations_for_checkpoint().unwrap();
        access.initialize_location_for_checkpoint(5).unwrap();
        (
            base.join("chk-5").exists(),
            base.join(JobId::new(3).to_string()).join("chk-5").exists(),
        )
    };
    for (entries, expect_sub_dir) in [
        (vec![], true),
        (
            vec![("execution.checkpointing.create-subdir", "true")],
            true,
        ),
        (
            vec![("execution.checkpointing.create-subdir", "false")],
            false,
        ),
        (vec![("state.checkpoints.create-subdir", "false")], false),
    ] {
        for file_system_storage in [false, true] {
            let (dir, uri) = folder();
            let mut cluster = config(&entries);
            cluster.set_string("execution.checkpointing.dir", &uri);
            let application = if file_system_storage {
                CheckpointStorageKind::FileSystem(FileSystemCheckpointStorage::new(
                    Arc::new(StdFileSystem),
                    dir.path().to_path_buf(),
                ))
            } else {
                CheckpointStorageKind::JobManager(
                    JobManagerCheckpointStorage::with_checkpoint_path(
                        Arc::new(StdFileSystem),
                        dir.path().to_path_buf(),
                    ),
                )
            };
            let loaded = loader()
                .load(Some(&application), &Configuration::new(), &cluster)
                .unwrap();
            assert_eq!(
                location_of(loaded, dir.path()),
                if expect_sub_dir {
                    (false, true)
                } else {
                    (true, false)
                },
                "{entries:?} (file system storage: {file_system_storage})"
            );
        }
    }
}

#[test]
fn job_manager_checkpoint_directory_becomes_durable() {
    let (dir, uri) = folder();
    let cluster = config(&[("execution.checkpointing.dir", &uri)]);
    let application = CheckpointStorageKind::JobManager(JobManagerCheckpointStorage::new());
    let storage = job_manager(
        loader()
            .load(Some(&application), &Configuration::new(), &cluster)
            .unwrap(),
    );
    assert_eq!(storage.checkpoint_path(), Some(dir.path()));
}

#[test]
fn load_file_system_storage() {
    let (checkpoints_dir, checkpoints) = folder();
    let (_savepoints_dir, savepoints) = folder();
    let threshold = MemorySize::parse("900kb").unwrap();
    let configuration = config(&[
        ("execution.checkpointing.storage", "filesystem"),
        ("execution.checkpointing.dir", &checkpoints),
        ("execution.checkpointing.savepoint-dir", &savepoints),
        ("execution.checkpointing.data-inline-threshold", "900kb"),
        ("execution.checkpointing.write-buffer-size", "1024"),
    ]);
    let storage = file_system(loader().from_config(&configuration).unwrap().unwrap());
    assert_eq!(storage.checkpoint_path(), checkpoints_dir.path());
    assert_eq!(storage.savepoint_path(), Some(&path(&savepoints)));
    assert_eq!(
        storage.min_file_size_threshold() as i64,
        threshold.get_bytes()
    );
    assert_eq!(
        storage.write_buffer_size() as i64,
        threshold.get_bytes().max(1024)
    );
}

#[test]
fn load_file_system_storage_mixed() {
    let (app_dir, _) = folder();
    let (_cluster_dir, checkpoints) = folder();
    let (_savepoint_dir, savepoints) = folder();
    let application =
        CheckpointStorageKind::FileSystem(FileSystemCheckpointStorage::with_thresholds(
            Arc::new(StdFileSystem),
            PathBuf::from(app_dir.path()),
            1_000_000,
            4_000_000,
        ));
    let cluster = config(&[
        ("execution.checkpointing.storage", "jobmanager"),
        ("execution.checkpointing.dir", &checkpoints),
        ("execution.checkpointing.savepoint-dir", &savepoints),
        ("execution.checkpointing.data-inline-threshold", "20"),
        ("execution.checkpointing.write-buffer-size", "3000000"),
    ]);
    let storage = file_system(
        loader()
            .load(Some(&application), &Configuration::new(), &cluster)
            .unwrap(),
    );
    assert_eq!(storage.checkpoint_path(), app_dir.path());
    assert_eq!(storage.savepoint_path(), Some(&path(&savepoints)));
    assert_eq!(storage.min_file_size_threshold(), 1_000_000);
    assert_eq!(storage.write_buffer_size(), 4_000_000);
}

#[test]
fn configure_file_system_uses_cluster_config() {
    let (app_dir, _) = folder();
    let (_cluster_dir, cluster_savepoints) = folder();
    let (_job_dir, job_savepoints) = folder();
    let application = CheckpointStorageKind::FileSystem(FileSystemCheckpointStorage::new(
        Arc::new(StdFileSystem),
        PathBuf::from(app_dir.path()),
    ));
    let cluster = config(&[
        ("execution.checkpointing.savepoint-dir", &cluster_savepoints),
        ("execution.checkpointing.data-inline-threshold", "2kb"),
    ]);
    let job = config(&[
        ("execution.checkpointing.savepoint-dir", &job_savepoints),
        ("execution.checkpointing.data-inline-threshold", "3kb"),
    ]);
    let storage = file_system(loader().load(Some(&application), &job, &cluster).unwrap());
    assert_eq!(storage.savepoint_path(), Some(&path(&cluster_savepoints)));
    assert_eq!(storage.min_file_size_threshold(), 2048);
    assert_eq!(storage.write_buffer_size(), 4096);
}

#[test]
fn custom_application_storage_is_used_or_configured() {
    let plain = CheckpointStorageKind::Custom(Arc::new(MockStorage));
    assert!(matches!(
        loader()
            .load(Some(&plain), &Configuration::new(), &Configuration::new())
            .unwrap(),
        CheckpointStorageKind::Custom(_)
    ));
    let configurable = CheckpointStorageKind::ConfigurableCustom(Arc::new(ConfigurableMock));
    let cluster = config(&[("execution.checkpointing.dir", "file:/x")]);
    assert!(matches!(
        loader()
            .load(Some(&configurable), &Configuration::new(), &cluster)
            .unwrap(),
        CheckpointStorageKind::Custom(_)
    ));
}

#[test]
fn file_system_threshold_and_buffer_boundaries() {
    let (dir, uri) = folder();
    let build = |threshold: &str, buffer: &str| {
        let configuration = config(&[
            ("execution.checkpointing.dir", &uri),
            ("execution.checkpointing.data-inline-threshold", threshold),
            ("execution.checkpointing.write-buffer-size", buffer),
        ]);
        let storage = FileSystemCheckpointStorage::create_from_config(
            &configuration,
            Arc::new(StdFileSystem),
        )
        .unwrap();
        (
            storage.min_file_size_threshold(),
            storage.write_buffer_size(),
        )
    };
    assert_eq!(build("0", "0"), (0, 0));
    assert_eq!(build("1mb", "1"), (1_048_576, 1_048_576));
    assert_eq!(build("1025kb", "9"), (20 * 1024, 20 * 1024));
    assert_eq!(build("5000", "-7"), (5000, 5000));
    assert_eq!(build("5000", "9000"), (5000, 9000));
    let defaults = FileSystemCheckpointStorage::create_from_config(
        &config(&[("execution.checkpointing.dir", &uri)]),
        Arc::new(StdFileSystem),
    )
    .unwrap();
    assert_eq!(
        (
            defaults.min_file_size_threshold(),
            defaults.write_buffer_size()
        ),
        (20 * 1024, 20 * 1024)
    );
    assert_eq!(defaults.checkpoint_path(), dir.path());
    // A threshold that is not a number fails the configuration read.
    let invalid = config(&[
        ("execution.checkpointing.dir", &uri),
        ("execution.checkpointing.data-inline-threshold", "lots"),
    ]);
    assert_eq!(
        FileSystemCheckpointStorage::create_from_config(&invalid, Arc::new(StdFileSystem))
            .err()
            .unwrap()
            .to_string(),
        "Invalid configuration for the state backend"
    );
}

#[test]
fn invalid_directories_fail_with_flink_messages() {
    let fs = || -> Arc<StdFileSystem> { Arc::new(StdFileSystem) };
    let create = |entries: &[(&str, &str)]| {
        FileSystemCheckpointStorage::create_from_config(&config(entries), fs())
            .err()
            .unwrap()
    };
    assert_eq!(
        create(&[]),
        StorageConfigError::IllegalConfiguration {
            message: "Cannot create the file system state backend: The configuration does not specify the checkpoint directory 'execution.checkpointing.dir'".to_owned(),
            cause: None
        }
    );
    let no_scheme = create(&[("execution.checkpointing.dir", "/tmp/cp")]);
    assert_eq!(
        no_scheme.to_string(),
        "Invalid configuration for the state backend"
    );
    assert_eq!(
        no_scheme.cause(),
        Some(
            "The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI."
        )
    );
    assert_eq!(
        create(&[("execution.checkpointing.dir", "file:/")]).cause(),
        Some("Cannot use the root directory for checkpoints.")
    );
    assert_eq!(
        create(&[("execution.checkpointing.dir", "")]).cause(),
        Some("Can not create a Path from an empty string")
    );
    assert_eq!(
        create(&[("execution.checkpointing.dir", "hdfs://nn/cp")]).cause(),
        Some(
            "Could not find a file system implementation for scheme 'hdfs'. Only the local 'file' scheme is supported."
        )
    );
    // The savepoint directory is validated too, with the same messages.
    let bad_savepoint = create(&[
        ("execution.checkpointing.dir", "file:/cp"),
        ("execution.checkpointing.savepoint-dir", "sp"),
    ]);
    assert!(bad_savepoint.cause().unwrap().starts_with("The scheme"));
    // JobManager storage reports the same wrapped errors for its optional paths.
    let error = JobManagerCheckpointStorage::create_from_config(
        &config(&[("execution.checkpointing.savepoint-dir", "")]),
        fs(),
    )
    .err()
    .unwrap();
    assert_eq!(
        error.to_string(),
        "Cannot parse value for execution.checkpointing.savepoint-dir . Not a valid path."
    );
    // configure() on an application-defined storage does not wrap the argument error.
    let application = CheckpointStorageKind::JobManager(JobManagerCheckpointStorage::new());
    let cluster = config(&[("execution.checkpointing.savepoint-dir", "relative")]);
    assert!(matches!(
        loader().load(Some(&application), &Configuration::new(), &cluster).unwrap_err(),
        StorageConfigError::IllegalArgument(message) if message.starts_with("The scheme")
    ));
}

#[test]
fn hostile_storage_settings_never_panic() {
    let alphabet: Vec<char> = "ab/:. \\é😀\0-_#?%".chars().collect();
    let mut state = 0x5eed_1234_abcd_ef01u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let loader = loader();
    for _ in 0..30_000 {
        let text: String = (0..(next() % 14))
            .map(|_| alphabet[(next() as usize) % alphabet.len()])
            .collect();
        let configuration = config(&[
            ("execution.checkpointing.dir", &text),
            ("execution.checkpointing.savepoint-dir", &text),
            ("execution.checkpointing.storage", &text),
            ("execution.checkpointing.data-inline-threshold", &text),
            ("execution.checkpointing.write-buffer-size", &text),
        ]);
        let _ = loader.load(None, &configuration, &Configuration::new());
        let _ = loader.from_config(&configuration);
        let _ = SnapshotPath::parse(&text).map(|p| (p.to_string(), p.to_local_path()));
        let option = ConfigOptions::key("x").string_type().no_default_value();
        let _ = configuration.get(&option);
    }
}

/// A local file system that counts the operations it is asked to perform, so a test
/// can tell which of two file systems a storage uses.
#[derive(Default)]
struct CountingFileSystem {
    calls: AtomicUsize,
}

impl CountingFileSystem {
    fn tick(&self) -> StdFileSystem {
        self.calls.fetch_add(1, Ordering::SeqCst);
        StdFileSystem
    }
}

impl LocalFileSystem for CountingFileSystem {
    fn create(&self, path: &Path, mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
        self.tick().create(path, mode)
    }
    fn open(&self, path: &Path) -> io::Result<Box<dyn StateInputStream>> {
        self.tick().open(path)
    }
    fn delete(&self, path: &Path) -> io::Result<()> {
        self.tick().delete(path)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.tick().exists(path)
    }
    fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.tick().rename_no_replace(from, to)
    }
    fn file_size(&self, path: &Path) -> io::Result<i64> {
        self.tick().file_size(path)
    }
    fn truncate(&self, path: &Path, length: i64) -> io::Result<()> {
        self.tick().truncate(path, length)
    }
    fn open_for_append(&self, path: &Path) -> io::Result<(Box<dyn FsOutputStream>, i64)> {
        self.tick().open_for_append(path)
    }
    fn mkdirs(&self, path: &Path) -> io::Result<()> {
        self.tick().mkdirs(path)
    }
    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        self.tick().is_dir(path)
    }
    fn delete_directory(&self, path: &Path, recursive: bool) -> io::Result<()> {
        self.tick().delete_directory(path, recursive)
    }
}

/// The number of file system operations needed to start the first checkpoint.
fn operations_to_start_a_checkpoint(
    storage: &JobManagerCheckpointStorage,
    fs: &CountingFileSystem,
) -> usize {
    let access = storage.create_checkpoint_storage(JobId::new(1)).unwrap();
    access.initialize_base_locations_for_checkpoint().unwrap();
    let _location = access.initialize_location_for_checkpoint(1).unwrap();
    fs.calls.load(Ordering::SeqCst)
}

/// `configure` keeps the file system a durable job-manager storage was built with;
/// only a storage that had no durable path takes the injected one.
#[test]
fn job_manager_configure_keeps_its_original_file_system() {
    let original_dir = tempfile::tempdir().unwrap();
    let (_savepoint_dir, savepoints) = folder();
    let original = Arc::new(CountingFileSystem::default());
    let injected = Arc::new(CountingFileSystem::default());
    let storage = JobManagerCheckpointStorage::with_checkpoint_path(
        Arc::clone(&original) as Arc<dyn LocalFileSystem>,
        original_dir.path().to_path_buf(),
    );
    let configured = storage
        .configure(
            &config(&[("execution.checkpointing.savepoint-dir", &savepoints)]),
            Arc::clone(&injected) as Arc<dyn LocalFileSystem>,
        )
        .unwrap();
    assert_eq!(configured.checkpoint_path(), Some(original_dir.path()));
    assert!(operations_to_start_a_checkpoint(&configured, &original) > 0);
    assert_eq!(injected.calls.load(Ordering::SeqCst), 0);

    // Without a durable path the configured directory is opened through the
    // injected file system.
    let (_dir, uri) = folder();
    let fresh = JobManagerCheckpointStorage::new()
        .configure(
            &config(&[("execution.checkpointing.dir", &uri)]),
            Arc::clone(&injected) as Arc<dyn LocalFileSystem>,
        )
        .unwrap();
    assert!(operations_to_start_a_checkpoint(&fresh, &injected) > 0);
}

/// The `marker` and `cluster-only` values a factory saw, per call.
type SeenValues = Vec<(Option<String>, Option<String>)>;

struct RecordingFactory {
    seen: Arc<Mutex<SeenValues>>,
}

impl CheckpointStorageFactory for RecordingFactory {
    fn create_from_config(
        &self,
        config: &dyn ReadableConfig,
    ) -> Result<CheckpointStorageKind, StorageConfigError> {
        let map = config.to_map();
        self.seen
            .lock()
            .unwrap()
            .push((map.get("marker").cloned(), map.get("cluster-only").cloned()));
        Ok(CheckpointStorageKind::Custom(Arc::new(MockStorage)))
    }
}

/// A registered factory receives the configuration the loader was given: the merged
/// job-over-cluster configuration from `load`, and the passed configuration from
/// `from_config`.
#[test]
fn factories_observe_the_callers_configuration() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let loader = CheckpointStorageLoader::new(Arc::new(StdFileSystem)).with_factory(
        "recording",
        Arc::new(RecordingFactory {
            seen: Arc::clone(&seen),
        }),
    );
    let job = config(&[
        ("execution.checkpointing.storage", "recording"),
        ("marker", "from-job"),
    ]);
    let cluster = config(&[("marker", "from-cluster"), ("cluster-only", "yes")]);
    loader.load(None, &job, &cluster).unwrap();
    loader.from_config(&job).unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        [
            (Some("from-job".to_owned()), Some("yes".to_owned())),
            (Some("from-job".to_owned()), None),
        ]
    );
}

/// The decision and result the base-path validation reaches for `text`, in the form
/// of the pinned Java run: `OK|<Path.toString>` or `ERR|<message>`.
fn path_decision(text: &str) -> String {
    let mut configuration = Configuration::new();
    configuration.set_string("execution.checkpointing.savepoint-dir", text);
    match JobManagerCheckpointStorage::new().configure(&configuration, Arc::new(StdFileSystem)) {
        Ok(storage) => format!("OK|{}", storage.savepoint_path().unwrap()),
        Err(error) => format!(
            "ERR|{}",
            error
                .cause()
                .map_or_else(|| error.to_string(), str::to_owned)
        ),
    }
}

/// JDK 25 trims leading, trailing and repeated spaces from the input it echoes in a
/// `URISyntaxException`; the JDKs Flink supports (17 and 21) echo it unchanged and
/// so does the port. The expected texts come from a JDK 25 run, so the echoed input
/// is trimmed the same way before comparing.
fn trim_echoed_input(message: &str) -> String {
    let prefix = "ERR|java.net.URISyntaxException: ";
    let Some(rest) = message.strip_prefix(prefix) else {
        return message.to_owned();
    };
    let Some(split) = rest.find(": ") else {
        return message.to_owned();
    };
    let (reason, input) = rest.split_at(split + 2);
    let mut trimmed = String::new();
    let mut in_space = true;
    for c in input.chars() {
        if c == ' ' {
            if in_space {
                continue;
            }
            in_space = true;
        } else {
            in_space = false;
        }
        trimmed.push(c);
    }
    if trimmed.ends_with(' ') {
        trimmed.pop();
    }
    format!("{prefix}{reason}{trimmed}")
}

/// Every base path is accepted or rejected exactly as the pinned `Path(String)`
/// and `ExternalizedSnapshotLocation` validation do, with the same message and the
/// same normalised text. The corpus was produced by running the pinned Java over a
/// cross product of scheme, authority and path forms and over random strings.
#[test]
fn base_paths_are_accepted_and_rejected_like_flink() {
    let mut accepted = 0;
    let mut rejected = 0;
    for (text, expected) in ORACLE {
        assert_eq!(
            &trim_echoed_input(&path_decision(text)),
            expected,
            "{text:?}"
        );
        if expected.starts_with("OK|") {
            accepted += 1;
        } else {
            rejected += 1;
        }
    }
    assert_eq!((accepted, rejected), ORACLE_COUNTS);
}

/// The checkpoint directory read from configuration goes through the same
/// validation, wrapped as an invalid-configuration error.
#[test]
fn configured_checkpoint_directories_reject_what_flink_rejects() {
    for text in [
        "file:tmp/x",
        ":/x",
        "1:/x",
        "a_b:/x",
        "ab:c/d",
        "ab://a[b]/x",
        "file:",
        "/tmp/x",
    ] {
        let error = FileSystemCheckpointStorage::create_from_config(
            &config(&[("execution.checkpointing.dir", text)]),
            Arc::new(StdFileSystem),
        )
        .err()
        .unwrap_or_else(|| panic!("{text} must be rejected"));
        assert_eq!(
            error.to_string(),
            "Invalid configuration for the state backend",
            "{text}"
        );
        assert_eq!(
            error.cause().map(str::to_owned),
            path_decision(text).strip_prefix("ERR|").map(str::to_owned),
            "{text}"
        );
    }
}

const ORACLE_COUNTS: (usize, usize) = (114, 440);

const ORACLE: &[(&str, &str)] = &[
    ("ab://[fe80::1%ab]/x", "OK|ab://[fe80::1%ab]/x"),
    (
        "ab://host-]/x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 9: ab://host-]/x",
    ),
    (
        "ab://[::1]:99999999999/x",
        "ERR|java.net.URISyntaxException: Malformed port number at index 11: ab://[::1]:99999999999/x",
    ),
    ("file:/a\u{85}b", "OK|file:/a\u{85}b"),
    ("ab://[fe80::1%eth0]/x", "OK|ab://[fe80::1%eth0]/x"),
    (
        "ab://[::1.2.3.256]/x",
        "ERR|java.net.URISyntaxException: Malformed IPv4 address at index 14: ab://[::1.2.3.256]/x",
    ),
    (
        "ab://[1:2:3]/x",
        "ERR|java.net.URISyntaxException: IPv6 address too short at index 6: ab://[1:2:3]/x",
    ),
    ("ab://[::1.2.3.255]/x", "OK|ab://[::1.2.3.255]/x"),
    (
        "ab://u:p@h:80./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a+b://ho st./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a.b://\u{e9}./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "ab://h%st./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a.b://a@@ba/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "ab://a@@ba/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a+b://h:a/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "FILE://h:xa/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "FILE://h:x./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a+b://./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "ab://\u{e9}./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a-b://host:80./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a-b://./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a.b://\u{e9}a/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "file://@a/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "ab://u@ha/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "hdfs://a@@b./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "FILE://u@ha/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "file://@./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a+b://h_st./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a-b://h:x./a:b",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a-b://host:80a/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "file://u@ha/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "a+b://h:xa/./b:c",
        "ERR|Can not create a Path from an empty string",
    ),
    (
        "ab://C:",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "ab://\u{e9}/a/b/../..",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a-b://h:/a/b/../..",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a.b://\u{e9}/",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a-b://u@hx",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a-b://h:x y",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "FILE://\u{e9}x y",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a-b://u:p@h:80x y",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "file://host:80",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a+b://u:p@h:80\\x",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "file://\u{e9}.",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "file://\u{e9}x",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "file://u@h\\x",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "FILE://a@@bx%y",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "hdfs://ho stx%y",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a-b://host:80x y",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "file://[::1]:80",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    ("b1:/", "ERR|Cannot use the root directory for checkpoints."),
    (
        "ab://h:x\u{e9}",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "s3a://u@hx#y",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "ab://h%st",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a-b://host",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "hdfs:/a/b/../..",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "a+b://u@hx y",
        "ERR|Cannot use the root directory for checkpoints.",
    ),
    (
        "hdfs://[::1x y",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 16: hdfs://[::1x%20y",
    ),
    (
        "s3a://[::1a:b",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 13: s3a://[::1a:b",
    ),
    (
        "a-b://[::1x y",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 15: a-b://[::1x%20y",
    ),
    (
        "//[::1/x",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 6: //[::1/x",
    ),
    (
        "file://[::1/a/./b",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 11: file://[::1/a/./b",
    ),
    (
        "a+b://[::1./a:b",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 11: a+b://[::1./a:b",
    ),
    (
        "s3a://[::1tmp/x",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 13: s3a://[::1tmp/x",
    ),
    (
        "a+b://[::1//x",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 10: a+b://[::1/x",
    ),
    (
        "a.b://[::1/a/../b",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 10: a.b://[::1/a/../b",
    ),
    (
        "file://[::1../x",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 13: file://[::1../x",
    ),
    (
        "hdfs://[::1/a/b/../..",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 11: hdfs://[::1/a/b/../..",
    ),
    (
        "s3a://[::1.",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 11: s3a://[::1.",
    ),
    (
        "hdfs://[::1c:/x",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 13: hdfs://[::1c:/x",
    ),
    (
        "a-b://[::1x//y",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 11: a-b://[::1x/y",
    ),
    (
        "s3a://[::1/a/b/..",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 10: s3a://[::1/a/b/..",
    ),
    (
        "//[::1c:/x",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 8: //[::1c:/x",
    ),
    (
        "file://[::1/",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 11: file://[::1/",
    ),
    (
        "a.b://[::1/c:/x",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 10: a.b://[::1/c:/x",
    ),
    (
        "file://[::1\u{e9}",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 12: file://[::1\u{e9}",
    ),
    (
        "a+b://[::1/",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 10: a+b://[::1/",
    ),
    (
        "s3a://[::1/..",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 10: s3a://[::1/..",
    ),
    (
        "ab://[::1/a/.",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 9: ab://[::1/a/.",
    ),
    (
        "file://[::1",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 11: file://[::1",
    ),
    (
        "//[::1../x",
        "ERR|java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 8: //[::1../x",
    ),
    (
        "//::1]",
        "ERR|java.net.URISyntaxException: Expected hostname at index 2: //::1]",
    ),
    (
        "hdfs://::1]./x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: hdfs://::1]./x",
    ),
    (
        "hdfs://::1]x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: hdfs://::1]x",
    ),
    (
        "//::1]..",
        "ERR|java.net.URISyntaxException: Expected hostname at index 2: //::1]..",
    ),
    (
        "a-b://::1]/x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 6: a-b://::1]/x",
    ),
    (
        "ab://::1]\\x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 5: ab://::1]%5Cx",
    ),
    (
        "ab://::1]/tmp/x/",
        "ERR|java.net.URISyntaxException: Expected hostname at index 5: ab://::1]/tmp/x",
    ),
    (
        "a+b://::1]/a/../b",
        "ERR|java.net.URISyntaxException: Expected hostname at index 6: a+b://::1]/a/../b",
    ),
    (
        "file://::1]/x/",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: file://::1]/x",
    ),
    (
        "a.b://::1]x y",
        "ERR|java.net.URISyntaxException: Expected hostname at index 6: a.b://::1]x%20y",
    ),
    (
        "FILE://::1]/tmp/x/",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: FILE://::1]/tmp/x",
    ),
    (
        "s3a://::1]/x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 6: s3a://::1]/x",
    ),
    (
        "ab://::1]/x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 5: ab://::1]/x",
    ),
    (
        "file://::1]/a/../b",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: file://::1]/a/../b",
    ),
    (
        "s3a://::1]/x\\y",
        "ERR|java.net.URISyntaxException: Expected hostname at index 6: s3a://::1]/x/y",
    ),
    (
        "ab://::1]",
        "ERR|java.net.URISyntaxException: Expected hostname at index 5: ab://::1]",
    ),
    (
        "//::1]./x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 2: //::1]./x",
    ),
    (
        "a+b://::1]x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 6: a+b://::1]x",
    ),
    (
        "file://::1]..",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: file://::1]..",
    ),
    (
        "FILE://::1]",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: FILE://::1]",
    ),
    (
        "hdfs://::1]x//y",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: hdfs://::1]x/y",
    ),
    (
        "file://::1]x y",
        "ERR|java.net.URISyntaxException: Expected hostname at index 7: file://::1]x%20y",
    ),
    (
        "//::1]x",
        "ERR|java.net.URISyntaxException: Expected hostname at index 2: //::1]x",
    ),
    (
        "//::1]./a:b",
        "ERR|java.net.URISyntaxException: Expected hostname at index 2: //::1]./a:b",
    ),
    (
        "s3a://[1:2:3:4:5:6:7:8]a:b",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: s3a://[1:2:3:4:5:6:7:8]a:b",
    ),
    (
        "a-b://[1:2:3:4:5:6:7:8]x//y",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: a-b://[1:2:3:4:5:6:7:8]x/y",
    ),
    (
        "s3a://[1:2:3:4:5:6:7:8]./a:b",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: s3a://[1:2:3:4:5:6:7:8]./a:b",
    ),
    (
        "file://[::ffff:1.2.3.4]x",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: file://[::ffff:1.2.3.4]x",
    ),
    (
        "a+b://[1:2:3:4:5:6:7:8]x%y",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: a+b://[1:2:3:4:5:6:7:8]x%25y",
    ),
    (
        "ab://[::1]a/./b:c",
        "ERR|java.net.URISyntaxException: Expected port number at index 10: ab://[::1]a/./b:c",
    ),
    (
        "file://[::ffff:1.2.3.4]x y",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: file://[::ffff:1.2.3.4]x%20y",
    ),
    (
        "s3a://[::1].",
        "ERR|java.net.URISyntaxException: Expected port number at index 11: s3a://[::1].",
    ),
    (
        "s3a://[::ffff:1.2.3.4]x?y",
        "ERR|java.net.URISyntaxException: Expected port number at index 22: s3a://[::ffff:1.2.3.4]x%3Fy",
    ),
    (
        "file://[::ffff:1.2.3.4]x%y",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: file://[::ffff:1.2.3.4]x%25y",
    ),
    (
        "a+b://[::ffff:1.2.3.4]..",
        "ERR|java.net.URISyntaxException: Expected port number at index 22: a+b://[::ffff:1.2.3.4]..",
    ),
    (
        "a-b://[::1]./a:b",
        "ERR|java.net.URISyntaxException: Expected port number at index 11: a-b://[::1]./a:b",
    ),
    (
        "file://[::1].",
        "ERR|java.net.URISyntaxException: Expected port number at index 12: file://[::1].",
    ),
    (
        "hdfs://[::ffff:1.2.3.4]a/./b:c",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: hdfs://[::ffff:1.2.3.4]a/./b:c",
    ),
    (
        "a+b://[::1]c:/x",
        "ERR|java.net.URISyntaxException: Expected port number at index 11: a+b://[::1]c:/x",
    ),
    (
        "hdfs://[1:2:3:4:5:6:7:8]a/./b:c",
        "ERR|java.net.URISyntaxException: Expected port number at index 24: hdfs://[1:2:3:4:5:6:7:8]a/./b:c",
    ),
    (
        "file://[::1]c:/x",
        "ERR|java.net.URISyntaxException: Expected port number at index 12: file://[::1]c:/x",
    ),
    (
        "hdfs://[::ffff:1.2.3.4]a:b",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: hdfs://[::ffff:1.2.3.4]a:b",
    ),
    (
        "hdfs://[::ffff:1.2.3.4]C:",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: hdfs://[::ffff:1.2.3.4]C:",
    ),
    (
        "FILE://[::1]x",
        "ERR|java.net.URISyntaxException: Expected port number at index 12: FILE://[::1]x",
    ),
    (
        "//[::1]x",
        "ERR|java.net.URISyntaxException: Expected port number at index 7: //[::1]x",
    ),
    (
        "FILE://[1:2:3:4:5:6:7:8]x//y",
        "ERR|java.net.URISyntaxException: Expected port number at index 24: FILE://[1:2:3:4:5:6:7:8]x/y",
    ),
    (
        "a.b://[::1]\u{e9}",
        "ERR|java.net.URISyntaxException: Expected port number at index 11: a.b://[::1]\u{e9}",
    ),
    (
        "a-b://[1:2:3:4:5:6:7:8]./a:b",
        "ERR|java.net.URISyntaxException: Expected port number at index 23: a-b://[1:2:3:4:5:6:7:8]./a:b",
    ),
    (
        "://a@[::1]:8a:b",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://a@[::1]:8a:b",
    ),
    (
        "://u@h/x\\y",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://u@h/x/y",
    ),
    (
        ":\\\u{a0}a-+]:]#a1",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: :/%C2%A0a-+%5D:%5D%23a1",
    ),
    (
        ":///x/",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: :///x",
    ),
    (
        "://[::1]/a/../..",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://[::1]/a/../..",
    ),
    (
        "://[::1]x",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://[::1]x",
    ),
    (
        "://h%st/../a",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://h%25st/../a",
    ),
    (
        ":/\u{a0}\u{a0};+9A@.",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: :/%C2%A0%C2%A0;+9A@.",
    ),
    (
        "://a@[::1]:8x//y",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://a@[::1]:8x/y",
    ),
    (
        "://h/xa/./b:c",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://h/xa/./b:c",
    ),
    (
        "://::1]C:",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://::1]C:",
    ),
    (
        "://host:80x%y",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://host:80x%25y",
    ),
    (
        ":///a/.",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: :///a/.",
    ),
    (
        "://h_sta/./b:c",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://h_sta/./b:c",
    ),
    (
        "://[::1]C:",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://[::1]C:",
    ),
    (
        "://\u{e9}/a/../..",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://\u{e9}/a/../..",
    ),
    (
        "://[zz]/a/../b",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://[zz]/a/../b",
    ),
    (
        ":/../a",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: :/../a",
    ),
    (
        "://a@@b/a/../..",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://a@@b/a/../..",
    ),
    (
        "://a@[::1]:8C:",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://a@[::1]:8C:",
    ),
    (
        "://u:p@h:80a:b",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://u:p@h:80a:b",
    ),
    (
        ":\\;?",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: :/;%3F",
    ),
    (
        "://u@hc:/x",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://u@hc:/x",
    ),
    (
        "://h%stx",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: ://h%25stx",
    ),
    (
        "hdfs:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 5: hdfs:",
    ),
    (
        "b-:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: b-:",
    ),
    (
        "A9:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: A9:",
    ),
    (
        "a-b:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 4: a-b:",
    ),
    (
        "bB-B:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 5: bB-B:",
    ),
    (
        "a.b:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 4: a.b:",
    ),
    (
        "file:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 5: file:",
    ),
    (
        "ba:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: ba:",
    ),
    (
        "a1:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: a1:",
    ),
    (
        "B+:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: B+:",
    ),
    (
        "Ba:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: Ba:",
    ),
    (
        "bb:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: bb:",
    ),
    (
        "AaBA+A.1:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 9: AaBA+A.1:",
    ),
    (
        "Bba:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 4: Bba:",
    ),
    (
        "b++9:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 5: b++9:",
    ),
    (
        "aB:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: aB:",
    ),
    (
        "b-.b:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 5: b-.b:",
    ),
    (
        "FILE:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 5: FILE:",
    ),
    (
        "a+b:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 4: a+b:",
    ),
    (
        "B9a:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 4: B9a:",
    ),
    (
        "B9:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: B9:",
    ),
    (
        "B1a:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 4: B1a:",
    ),
    (
        "s3a:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 4: s3a:",
    ),
    (
        "ab:",
        "ERR|java.net.URISyntaxException: Expected scheme-specific part at index 3: ab:",
    ),
    (
        "#;[\u{e9}[-\\:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 6: #;[\u{e9}[-\\:",
    ),
    (
        "#a\u{a0}1=:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 2: #a\u{a0}1=:",
    ),
    (
        "# +:/",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 1: # +:/",
    ),
    (
        "#; \\[1_#:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 2: #; \\[1_#:",
    ),
    (
        "_##? %:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 2: _##? %:",
    ),
    (
        "9?# B%:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 3: 9?# B%:",
    ),
    (
        "b#\\]AA-\\b:/.\u{a0}",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 2: b#\\]AA-\\b:/.%C2%A0",
    ),
    (
        "#\u{e9}\u{1f600}B\u{e9}\u{1f600}\u{e9}\\;:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 9: #\u{e9}\u{1f600}B\u{e9}\u{1f600}\u{e9}\\;:",
    ),
    (
        "B?#?\u{0}:\\",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 4: B?#?\u{0}:/",
    ),
    (
        "# :",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 1: # :",
    ),
    (
        "##@:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 1: ##@:",
    ),
    (
        "#_#?\u{a0}\u{a0}:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 2: #_#?\u{a0}\u{a0}:",
    ),
    (
        "#?\u{0}:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 2: #?\u{0}:",
    ),
    (
        "#;;1\\\u{e9}99_\u{0}:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 4: #;;1\\\u{e9}99_\u{0}:",
    ),
    (
        "# %]%\u{1f600}B\u{0}\u{e9}:\\ \u{1f600}",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 1: # %]%\u{1f600}B\u{0}\u{e9}:/%20\u{1f600}",
    ),
    (
        ";-?#B[? [;@=:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 7: ;-?#B[? [;@=:",
    ),
    (
        "#_?\u{a0}#:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 3: #_?\u{a0}#:",
    ),
    (
        "@@#+# @B+% :",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 4: @@#+# @B+% :",
    ),
    (
        "#B[.\u{0} +:/a;%",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 4: #B[.\u{0} +:/a;%25",
    ),
    (
        "#a@\\+@#[\u{a0}A+:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 3: #a@\\+@#[\u{a0}A+:",
    ),
    (
        ";;#9b[ \u{1f600}\\%?:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 6: ;;#9b[ \u{1f600}\\%?:",
    ),
    (
        "a## \u{1f600}\\A-9;:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 2: a## \u{1f600}\\A-9;:",
    ),
    (
        ";1-B#+\\:/:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 6: ;1-B#+\\:/:",
    ),
    (
        "=a##\u{0}9#9B\u{e9}#a:",
        "ERR|java.net.URISyntaxException: Illegal character in fragment at index 3: =a##\u{0}9#9B\u{e9}#a:",
    ),
    (
        "file://a[b]./a:b",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: file://a[b]./a:b",
    ),
    (
        "hdfs://a[b]a:b",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: hdfs://a[b]a:b",
    ),
    (
        "a-b://a[b]./x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: a-b://a[b]./x",
    ),
    (
        "a.b://a[b]a:b",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: a.b://a[b]a:b",
    ),
    (
        "//+]\u{0}",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 2: //+]%00",
    ),
    (
        "file://a[b]/x/",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: file://a[b]/x",
    ),
    (
        "s3a://a[b]./x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: s3a://a[b]./x",
    ),
    (
        "hdfs://a[b]tmp/x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: hdfs://a[b]tmp/x",
    ),
    (
        "hdfs://a[b]/x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: hdfs://a[b]/x",
    ),
    (
        "//a[b]../x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 3: //a[b]../x",
    ),
    (
        "file://a[b]/",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: file://a[b]/",
    ),
    (
        "s3a://a[b]/",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: s3a://a[b]/",
    ),
    (
        "a+b://a[b]tmp/x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: a+b://a[b]tmp/x",
    ),
    (
        "a+b://a[b]x//y",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: a+b://a[b]x/y",
    ),
    (
        "hdfs://a[b].",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: hdfs://a[b].",
    ),
    (
        "//a[b]./a:b",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 3: //a[b]./a:b",
    ),
    (
        "//a[b]/x\\y",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 3: //a[b]/x/y",
    ),
    (
        "FILE://a[b]\\x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: FILE://a[b]%5Cx",
    ),
    (
        "s3a://a[b]../x",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: s3a://a[b]../x",
    ),
    (
        "ab://a[b]x%y",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 6: ab://a[b]x%25y",
    ),
    (
        "a-b://a[b]/tmp/x/",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: a-b://a[b]/tmp/x",
    ),
    (
        "a.b://a[b]x#y",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 7: a.b://a[b]x%23y",
    ),
    (
        "file://a[b]/tmp/x/",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: file://a[b]/tmp/x",
    ),
    (
        "file://a[b]/../a",
        "ERR|java.net.URISyntaxException: Illegal character in hostname at index 8: file://a[b]/../a",
    ),
    (
        "] .#\\A-:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: ] .#\\A-:",
    ),
    (
        " \\9\u{e9}.9@9a@#=:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \\9\u{e9}.9@9a@#=:",
    ),
    (
        "+]#1=[:\\;.",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 1: +]#1=[:/;.",
    ),
    (
        "[?_#B%:/;b:.",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: [?_#B%:/;b:.",
    ),
    (
        " ?]+:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: ?]+:",
    ),
    (
        "\u{a0}=#_\\+_B:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \u{a0}=#_\\+_B:",
    ),
    (
        "\\?;\u{a0}:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \\?;\u{a0}:",
    ),
    (
        "\u{0}\u{1f600}?;a:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \u{0}\u{1f600}?;a:",
    ),
    (
        "]?@=:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: ]?@=:",
    ),
    (
        "\u{1f600} A# +b\\_]:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 2: \u{1f600} A# +b\\_]:",
    ),
    (
        "\u{0}]#_%B;:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \u{0}]#_%B;:",
    ),
    (
        "@\u{0}\\ =[1#1b\\_:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 1: @\u{0}\\ =[1#1b\\_:",
    ),
    (
        "[#b\\=\u{1f600}?@\\:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: [#b\\=\u{1f600}?@\\:",
    ),
    (
        "[1b#\u{1f600}a%\u{1f600}:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: [1b#\u{1f600}a%\u{1f600}:",
    ),
    (
        " #19+:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: #19+:",
    ),
    (
        " \u{e9}.\u{1f600}?BB@B:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \u{e9}.\u{1f600}?BB@B:",
    ),
    (
        "b_-\u{e9}@\u{a0}9]#B#:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 5: b_-\u{e9}@\u{a0}9]#B#:",
    ),
    (
        ";\\B?BB%\u{0}9]:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 1: ;\\B?BB%\u{0}9]:",
    ),
    (
        "\u{0}1 ;#\\:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \u{0}1 ;#\\:",
    ),
    (
        "\u{a0}?-;:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \u{a0}?-;:",
    ),
    (
        "\\-[?:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \\-[?:",
    ),
    (
        "]#19[?[:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: ]#19[?[:",
    ),
    (
        "\u{a0}9-%_?%a?9:",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 0: \u{a0}9-%_?%a?9:",
    ),
    (
        "B\u{0}?:/a.1A./",
        "ERR|java.net.URISyntaxException: Illegal character in path at index 1: B\u{0}?:/a.1A.",
    ),
    (
        "//a@[::1]:8a:b",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 11: //a@[::1]:8a:b",
    ),
    (
        "file://a@[::1]:8x//y",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 16: file://a@[::1]:8x/y",
    ),
    (
        "s3a://a@[::1]:8x//y",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: s3a://a@[::1]:8x/y",
    ),
    (
        "ab://[::1]:80x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 13: ab://[::1]:80x",
    ),
    (
        "file://[::1]:80x%y",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: file://[::1]:80x%25y",
    ),
    (
        "a+b://a@[::1]:8x?y",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: a+b://a@[::1]:8x%3Fy",
    ),
    (
        "file://[::1]:80../x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: file://[::1]:80../x",
    ),
    (
        "ab://a@[::1]:8./a:b",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 14: ab://a@[::1]:8./a:b",
    ),
    (
        "//[::1]:80./a:b",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 10: //[::1]:80./a:b",
    ),
    (
        "a-b://[::1]:80../x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 14: a-b://[::1]:80../x",
    ),
    (
        "a.b://[::1]:80c:/x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 14: a.b://[::1]:80c:/x",
    ),
    (
        "//[::1]:80x%y",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 10: //[::1]:80x%25y",
    ),
    (
        "a.b://a@[::1]:8.",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: a.b://a@[::1]:8.",
    ),
    (
        "ab://[::1]:80./a:b",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 13: ab://[::1]:80./a:b",
    ),
    (
        "ab://[::1]:80..",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 13: ab://[::1]:80..",
    ),
    (
        "a.b://[::1]:80\u{e9}",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 14: a.b://[::1]:80\u{e9}",
    ),
    (
        "//[::1]:80x y",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 10: //[::1]:80x%20y",
    ),
    (
        "a.b://a@[::1]:8c:/x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: a.b://a@[::1]:8c:/x",
    ),
    (
        "file://[::1]:80x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: file://[::1]:80x",
    ),
    (
        "file://[::1]:80c:/x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: file://[::1]:80c:/x",
    ),
    (
        "file://[::1]:80\u{e9}",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: file://[::1]:80\u{e9}",
    ),
    (
        "file://a@[::1]:8c:/x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 16: file://a@[::1]:8c:/x",
    ),
    (
        "hdfs://a@[::1]:8c:/x",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 16: hdfs://a@[::1]:8c:/x",
    ),
    (
        "s3a://a@[::1]:8x%y",
        "ERR|java.net.URISyntaxException: Illegal character in port number at index 15: s3a://a@[::1]:8x%25y",
    ),
    (
        "? \u{0}\u{1f600}:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 1: ? \u{0}\u{1f600}:",
    ),
    (
        "\u{e9}9B?b= ;:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 6: \u{e9}9B?b= ;:",
    ),
    (
        "1?\\\u{0}]?:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 2: 1?\\\u{0}]?:",
    ),
    (
        "?];a? b:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 5: ?];a? b:",
    ),
    (
        "@?+_\\:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 4: @?+_\\:",
    ),
    (
        "?=\u{a0}\u{1f600}-\u{e9}:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 2: ?=\u{a0}\u{1f600}-\u{e9}:",
    ),
    (
        "?  %-;1\u{a0}:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 1: ? %-;1\u{a0}:",
    ),
    (
        "1\u{e9}?A\\\u{e9}:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 4: 1\u{e9}?A\\\u{e9}:",
    ),
    (
        "\u{1f600}B? ?\u{0}:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 4: \u{1f600}B? ?\u{0}:",
    ),
    (
        "b\u{1f600}B?;1\u{0}:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 7: b\u{1f600}B?;1\u{0}:",
    ),
    (
        "? @-\u{1f600}:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 1: ? @-\u{1f600}:",
    ),
    (
        ";B-?\\+#@\u{a0}[:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 4: ;B-?\\+#@\u{a0}[:",
    ),
    (
        ".?\u{a0}\u{e9}BB%A:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 2: .?\u{a0}\u{e9}BB%A:",
    ),
    (
        "?a\\:\\\\_\u{a0};",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 2: ?a\\:/_%C2%A0;",
    ),
    (
        "???\u{e9}\u{0}.\u{1f600}:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 4: ???\u{e9}\u{0}.\u{1f600}:",
    ),
    (
        ".=a??=\\9-1:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 6: .=a??=\\9-1:",
    ),
    (
        "=?\u{0}-=:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 2: =?\u{0}-=:",
    ),
    (
        "?\u{0};A:/b-",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 1: ?\u{0};A:/b-",
    ),
    (
        "?a\u{0}@\u{1f600}@;:\\\u{1f600}",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 2: ?a\u{0}@\u{1f600}@;:/\u{1f600}",
    ),
    (
        "? \u{a0}:\\_\\91a?:;",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 1: ? \u{a0}:/_/91a%3F:;",
    ),
    (
        "? \u{e9}@ :/",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 1: ? \u{e9}@ :/",
    ),
    (
        ".?@\\_ +BA; @:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 3: .?@\\_ +BA; @:",
    ),
    (
        "-b\u{e9}?[?-\u{a0}[ :",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 7: -b\u{e9}?[?-\u{a0}[ :",
    ),
    (
        "?\u{0}=?:",
        "ERR|java.net.URISyntaxException: Illegal character in query at index 1: ?\u{0}=?:",
    ),
    (
        "a b://h:x/../a",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a b://h:x/../a",
    ),
    (
        "1a://host:80../x",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: 1a://host:80../x",
    ),
    (
        "\u{e9}://h/x",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: \u{e9}://h/x",
    ),
    (
        "\u{e9}://host/a/b/../..",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: \u{e9}://host/a/b/../..",
    ),
    (
        "a_b://ho st\u{e9}",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a_b://ho%20st\u{e9}",
    ),
    (
        "1@;=\u{a0}9@\u{a0}1a:",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: 1@;=\u{a0}9@\u{a0}1a:",
    ),
    (
        "a b://hostx y",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a b://hostx%20y",
    ),
    (
        "  [+\\:",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: [+\\:",
    ),
    (
        "a_b://a@[::1]:8/",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a_b://a@[::1]:8/",
    ),
    (
        "\u{e9}://h%st/a/.",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: \u{e9}://h%25st/a/.",
    ),
    (
        "a%b://\u{e9}/../a",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a%b://\u{e9}/../a",
    ),
    (
        "+\u{e9}9[9:",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: +\u{e9}9[9:",
    ),
    (
        "a b://ho st./a:b",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a b://ho%20st./a:b",
    ),
    (
        "\u{e9}://u@h/x",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: \u{e9}://u@h/x",
    ),
    (
        "a%b://h_st/../a",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a%b://h_st/../a",
    ),
    (
        "a b://h:/x/",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a b://h:/x",
    ),
    (
        "a b://x%y",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a b://x%25y",
    ),
    (
        "a%b://u:p@h:80/x\\y",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a%b://u:p@h:80/x/y",
    ),
    (
        "a b://C:",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a b://C:",
    ),
    (
        "a b://a[b]/a/../b",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a b://a[b]/a/../b",
    ),
    (
        "\u{e9}://@/tmp/x/",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: \u{e9}://@/tmp/x",
    ),
    (
        "a b://[::1]x#y",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 1: a b://[::1]x%23y",
    ),
    (
        "=%+:",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: =%+:",
    ),
    (
        "\u{e9}://[::1]x%y",
        "ERR|java.net.URISyntaxException: Illegal character in scheme name at index 0: \u{e9}://[::1]x%25y",
    ),
    (
        "hdfs://[zz]x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 8: hdfs://[zz]x",
    ),
    (
        "FILE://[zz]/",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 8: FILE://[zz]/",
    ),
    (
        "FILE://[zz]",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 8: FILE://[zz]",
    ),
    (
        "a-b://[zz]/c:/x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: a-b://[zz]/c:/x",
    ),
    (
        "ab://[zz]/a/./b",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 6: ab://[zz]/a/./b",
    ),
    (
        "//[zz]x#y",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 3: //[zz]x%23y",
    ),
    (
        "//[zz]C:",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 3: //[zz]C:",
    ),
    (
        "s3a://[zz]x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: s3a://[zz]x",
    ),
    (
        "FILE://[zz]x%y",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 8: FILE://[zz]x%25y",
    ),
    (
        "file://[zz]/x\\y",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 8: file://[zz]/x/y",
    ),
    (
        "a+b://[zz]..",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: a+b://[zz]..",
    ),
    (
        "a-b://[zz]/x/",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: a-b://[zz]/x",
    ),
    (
        "s3a://[zz]//x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: s3a://[zz]/x",
    ),
    (
        "hdfs://[zz]./x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 8: hdfs://[zz]./x",
    ),
    (
        "a+b://[zz]./x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: a+b://[zz]./x",
    ),
    (
        "ab://[zz].",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 6: ab://[zz].",
    ),
    (
        "a-b://[zz]/a/b/../..",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: a-b://[zz]/a/b/../..",
    ),
    (
        "a-b://[zz]a:b",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: a-b://[zz]a:b",
    ),
    (
        "s3a://[zz].",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: s3a://[zz].",
    ),
    (
        "a+b://[zz]/a/.",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: a+b://[zz]/a/.",
    ),
    (
        "s3a://[zz]/a/b/../..",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: s3a://[zz]/a/b/../..",
    ),
    (
        "file://[zz]//x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 8: file://[zz]/x",
    ),
    (
        "//[zz]/c:/x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 3: //[zz]/c:/x",
    ),
    (
        "s3a://[zz]tmp/x",
        "ERR|java.net.URISyntaxException: Malformed IPv6 address at index 7: s3a://[zz]tmp/x",
    ),
    (
        "\u{1f600}%_B+1+#\u{1f600}\\B:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 2: \u{1f600}%_B+1+#\u{1f600}\\B:",
    ),
    (
        "%\u{0}#:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 0: %\u{0}#:",
    ),
    (
        "?-%\u{a0}=_:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 2: ?-%\u{a0}=_:",
    ),
    (
        "?[%?;\\a;#=:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 2: ?[%?;\\a;#=:",
    ),
    (
        "%\u{e9}%B@1 ?:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 0: %\u{e9}%B@1 ?:",
    ),
    (
        "%+-]1?\u{e9}\u{e9}]:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 0: %+-]1?\u{e9}\u{e9}]:",
    ),
    (
        "%?#%\u{e9}\u{1f600}=-:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 0: %?#%\u{e9}\u{1f600}=-:",
    ),
    (
        "#;.A9?.;%aB%:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 11: #;.A9?.;%aB%:",
    ),
    (
        "?]___%_b \u{0}-\u{e9}:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 5: ?]___%_b \u{0}-\u{e9}:",
    ),
    (
        "%?AAa@@A+[@:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 0: %?AAa@@A+[@:",
    ),
    (
        "\u{e9}@=\u{e9}%#\\:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 4: \u{e9}@=\u{e9}%#\\:",
    ),
    (
        ".#%-@%\u{a0}=B%b:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 2: .#%-@%\u{a0}=B%b:",
    ),
    (
        "%#\u{e9}]@_:\\",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 0: %#\u{e9}]@_:/",
    ),
    (
        "a\u{e9}%#\u{e9}:/\u{a0};\u{1f600}",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 2: a\u{e9}%#\u{e9}:/%C2%A0;\u{1f600}",
    ),
    (
        "\u{e9}A#9]=@%-:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 7: \u{e9}A#9]=@%-:",
    ),
    (
        "+%+=AA@\u{a0}?\u{e9}:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 1: +%+=AA@\u{a0}?\u{e9}:",
    ),
    (
        "=-?% ://\\aB",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 3: =-?% ://%5CaB",
    ),
    (
        "?.9%1[\u{a0}:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 3: ?.9%1[\u{a0}:",
    ),
    (
        "%?;.=:/_9=[",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 0: %?;.=:/_9=%5B",
    ),
    (
        "?]\u{e9}%\u{a0}%\\:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 3: ?]\u{e9}%\u{a0}%\\:",
    ),
    (
        "BA\u{e9}#9%:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 5: BA\u{e9}#9%:",
    ),
    (
        "#%+\u{a0}]]:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 1: #%+\u{a0}]]:",
    ),
    (
        ".1@\u{e9}%#.-=:",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 4: .1@\u{e9}%#.-=:",
    ),
    (
        "?.%:/?",
        "ERR|java.net.URISyntaxException: Malformed escape pair at index 2: ?.%:/%3F",
    ),
    ("a+b://h:x/a/../b", "OK|a+b://h:x/b"),
    ("s3a://tmp/x", "OK|s3a://tmp/x"),
    ("hdfs://host/c:/x", "OK|hdfs://host/c:/x"),
    ("file://host/x\\y", "OK|file://host/x/y"),
    ("a+b://h:/x\\y", "OK|a+b://h:/x/y"),
    ("a-b://u@h/a/.", "OK|a-b://u@h/a/"),
    ("file://ho st/x/", "OK|file://ho st/x"),
    ("hdfs://hostx//y", "OK|hdfs://hostx/y"),
    ("hdfs://a@[::1]:8//x", "OK|hdfs://a@[::1]:8/x"),
    ("s3a://h_st/a/../..", "OK|s3a://h_st/.."),
    ("ab://host/..", "OK|ab://host/.."),
    ("a-b://u:p@h:80/tmp/x/", "OK|a-b://u:p@h:80/tmp/x"),
    ("a-b://h_st/x", "OK|a-b://h_st/x"),
    ("a+b://a@@btmp/x", "OK|a+b://a@@btmp/x"),
    ("a.b://[::1]:80/a/.", "OK|a.b://[::1]:80/a/"),
    ("FILE://@/x", "OK|FILE://@/x"),
    ("ab://h:x/a/../..", "OK|ab://h:x/.."),
    ("hdfs://h:x/../a", "OK|hdfs://h:x/../a"),
    ("FILE:///x", "OK|FILE:/x"),
    ("ab://[::ffff:1.2.3.4]/a/.", "OK|ab://[::ffff:1.2.3.4]/a/"),
    ("ab://h:/c:/x", "OK|ab://h:/c:/x"),
    ("FILE://\u{e9}../x", "OK|FILE://\u{e9}../x"),
    ("a+b://u@hx//y", "OK|a+b://u@hx/y"),
    ("a+b://u:p@h:80/a/b/..", "OK|a+b://u:p@h:80/a/"),
    ("hdfs://u@h/a/../b", "OK|hdfs://u@h/b"),
    ("a.b://ho st/a/../b", "OK|a.b://ho st/b"),
    ("file://x//y", "OK|file://x/y"),
    ("ab://h%st//x", "OK|ab://h%st/x"),
    ("a-b://\u{e9}../x", "OK|a-b://\u{e9}../x"),
    ("a-b://h/x/c:/x", "OK|a-b://h/x/c:/x"),
    ("a.b://h/x/c:/x", "OK|a.b://h/x/c:/x"),
    ("a+b://a@@b/c:/x", "OK|a+b://a@@b/c:/x"),
    ("ab:///a/../..", "OK|ab:/.."),
    ("a+b://h%stx//y", "OK|a+b://h%stx/y"),
    ("s3a://[::ffff:1.2.3.4]/a/.", "OK|s3a://[::ffff:1.2.3.4]/a/"),
    ("a.b://h/x/a/./b", "OK|a.b://h/x/a/b"),
    ("hdfs://ho st./x", "OK|hdfs://ho st./x"),
    ("FILE://host:80/c:/x", "OK|FILE://host:80/c:/x"),
    ("a.b://h:x/x/", "OK|a.b://h:x/x"),
    ("FILE://ho stx//y", "OK|FILE://ho stx/y"),
    ("hdfs://\u{e9}//x", "OK|hdfs://\u{e9}/x"),
    (
        "hdfs://[::ffff:1.2.3.4]/x\\y",
        "OK|hdfs://[::ffff:1.2.3.4]/x/y",
    ),
    ("ab://h:xtmp/x", "OK|ab://h:xtmp/x"),
    ("FILE:////x", "OK|FILE:/x"),
    ("s3a://a@[::1]:8/x", "OK|s3a://a@[::1]:8/x"),
    ("a-b://u:p@h:80/a/./b", "OK|a-b://u:p@h:80/a/b"),
    ("s3a://h/xC:", "OK|s3a://h/xC:"),
    ("s3a://host/..", "OK|s3a://host/.."),
    ("file://host:80/a/.", "OK|file://host:80/a/"),
    ("ab://host:80//x", "OK|ab://host:80/x"),
    ("a-b:/a/../b", "OK|a-b:/b"),
    ("file://a@@b/x\\y", "OK|file://a@@b/x/y"),
    ("file://ho st../x", "OK|file://ho st../x"),
    ("a+b://[::1]/x", "OK|a+b://[::1]/x"),
    ("ab:///c:/x", "OK|ab:/c:/x"),
    ("a-b://\u{e9}/a/../b", "OK|a-b://\u{e9}/b"),
    ("a+b:/../a", "OK|a+b:/../a"),
    ("s3a://[::1]/a/.", "OK|s3a://[::1]/a/"),
    ("a+b://h/x/a/.", "OK|a+b://h/x/a/"),
    ("file://u@h../x", "OK|file://u@h../x"),
    ("hdfs://h:../x", "OK|hdfs://h:../x"),
    ("file://h/x/../a", "OK|file://h/a"),
    ("a+b://host../x", "OK|a+b://host../x"),
    ("file://u:p@h:80x//y", "OK|file://u:p@h:80x/y"),
    ("hdfs:///a/../b", "OK|hdfs:/b"),
    ("a-b://u@h/a/b/..", "OK|a-b://u@h/a/"),
    ("s3a://a@@bx//y", "OK|s3a://a@@bx/y"),
    ("FILE://h:x/c:/x", "OK|FILE://h:x/c:/x"),
    ("a+b://h:/a/./b", "OK|a+b://h:/a/b"),
    ("FILE://h/xc:/x", "OK|FILE://h/xc:/x"),
    ("a-b://host:80//x", "OK|a-b://host:80/x"),
    ("a-b://host:80/..", "OK|a-b://host:80/.."),
    ("a+b://h_st/a/.", "OK|a+b://h_st/a/"),
    ("a+b://[::ffff:1.2.3.4]//x", "OK|a+b://[::ffff:1.2.3.4]/x"),
    (
        "a-b://[::ffff:1.2.3.4]/tmp/x/",
        "OK|a-b://[::ffff:1.2.3.4]/tmp/x",
    ),
    ("FILE:\\x", "OK|FILE:/x"),
    ("hdfs://h:/tmp/x/", "OK|hdfs://h:/tmp/x"),
    ("a+b://h_st/c:/x", "OK|a+b://h_st/c:/x"),
    ("a-b://[::1]/c:/x", "OK|a-b://[::1]/c:/x"),
    ("a-b://h:x../x", "OK|a-b://h:x../x"),
    ("s3a://ho st/..", "OK|s3a://ho st/.."),
    ("a-b://h:x/tmp/x/", "OK|a-b://h:x/tmp/x"),
    ("a.b://h:/a/../b", "OK|a.b://h:/b"),
    ("FILE://a@@btmp/x", "OK|FILE://a@@btmp/x"),
    ("a-b://h_st/../a", "OK|a-b://h_st/../a"),
    ("a-b://hostc:/x", "OK|a-b://hostc:/x"),
    ("a-b://h:x/../a", "OK|a-b://h:x/../a"),
    ("s3a://../x", "OK|s3a://../x"),
    ("s3a://a@[::1]:8/../a", "OK|s3a://a@[::1]:8/../a"),
    ("a.b://a@@b/a/.", "OK|a.b://a@@b/a/"),
    ("ab://\u{e9}//x", "OK|ab://\u{e9}/x"),
    ("a.b://[::1]/a/./b", "OK|a.b://[::1]/a/b"),
    ("hdfs://ho st/tmp/x/", "OK|hdfs://ho st/tmp/x"),
    ("s3a://h:x//y", "OK|s3a://h:x/y"),
    ("FILE://h:x/a/.", "OK|FILE://h:x/a/"),
    ("a-b://h%st//x", "OK|a-b://h%st/x"),
    ("a-b://h_st/a/../..", "OK|a-b://h_st/.."),
    ("s3a://[::1]/x/", "OK|s3a://[::1]/x"),
    ("a-b://[1:2:3:4:5:6:7:8]/x", "OK|a-b://[1:2:3:4:5:6:7:8]/x"),
    ("a+b://@/../a", "OK|a+b://@/../a"),
    ("hdfs://u:p@h:80/a/./b", "OK|hdfs://u:p@h:80/a/b"),
    (
        "ab://[::ffff:1.2.3.4]/tmp/x/",
        "OK|ab://[::ffff:1.2.3.4]/tmp/x",
    ),
    ("a-b://u:p@h:80//x", "OK|a-b://u:p@h:80/x"),
    ("FILE://u@h/x\\y", "OK|FILE://u@h/x/y"),
    ("a+b://a@@b/a/.", "OK|a+b://a@@b/a/"),
    ("file:///a/../b", "OK|file:/b"),
    ("a.b://h_st./x", "OK|a.b://h_st./x"),
    ("ab://h%sttmp/x", "OK|ab://h%sttmp/x"),
    ("file://u@h//x", "OK|file://u@h/x"),
    ("a-b://u:p@h:80c:/x", "OK|a-b://u:p@h:80c:/x"),
    (
        "[:+",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: [:+",
    ),
    (
        "9\\:B\\:B-:9\u{e9}",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: 9\\:B/:B-:9\u{e9}",
    ),
    (
        "?#%B:+A\u{a0}/ ",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: ?#%B:+A%C2%A0/%20",
    ),
    (
        ":ab.",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: :ab.",
    ),
    (
        "_:\u{1f600}@?+@\u{a0}%@=b",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: _:\u{1f600}@%3F+@%C2%A0%25@=b",
    ),
    (
        " a:B[]%",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: a:B%5B%5D%25",
    ),
    (
        ":-\u{e9}_-1/\u{0}B",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: :-\u{e9}_-1/%00B",
    ),
    (
        "\\=B=:.",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: \\=B=:.",
    ),
    (
        ":b+\u{e9}:+@\u{a0}.",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: :b+\u{e9}:+@%C2%A0.",
    ),
    (
        "\\-:?\u{a0}",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: \\-:%3F%C2%A0",
    ),
    (
        "@_.;:@-",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: @_.;:@-",
    ),
    (
        ":9_[[_",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: :9_%5B%5B_",
    ),
    (
        "#.=A[b@[\u{0}=:]",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: #.=A[b@[\u{0}=:%5D",
    ),
    (
        "\\:[[#-b\u{e9}\\\\",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: \\:%5B%5B%23-b\u{e9}",
    ),
    (
        "@:]_.",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: @:%5D_.",
    ),
    (
        "9=+9\u{1f600}=.a-:?",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: 9=+9\u{1f600}=.a-:%3F",
    ),
    (
        ":%\\\u{a0}B9]1+\u{0}-",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: :%25/%C2%A0B9%5D1+%00-",
    ),
    (
        "=:@=\\B99[ ?_",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: =:@=/B99%5B%20%3F_",
    ),
    (
        ":B1\\B% [=?9%",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: :B1/B%25%20%5B=%3F9%25",
    ),
    (
        ":b_@AaA;ab\u{0}",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: :b_@AaA;ab%00",
    ),
    (
        "-]B9:B\u{e9}\u{0}+1",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: -]B9:B\u{e9}%00+1",
    ),
    (
        ".A:-/",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: .A:-",
    ),
    (
        "[:]\u{0}",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: [:%5D%00",
    ),
    (
        "\u{a0}:_]\u{a0}\u{1f600}9+a?B",
        "ERR|java.net.URISyntaxException: Relative path in absolute URI: \u{a0}:_%5D%C2%A0\u{1f600}9+a%3FB",
    ),
    (
        "\u{e9}B9?[;[b/@",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "[#/\u{0}B\u{0}? ",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "+9 \u{e9}=\u{0}9#=",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        " .@; ",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "a?b://[::1//x",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "1+\u{0}",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        ".@#@[",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "a?b://host:80/a/../b",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "a#b://h_st\u{e9}",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "_[\\Aa/:;_\u{1f600}#9",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "/[A=\u{1f600}B_.+aa:\u{0}",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\u{1f600}\\-;",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "a://a[b]x#y",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "/\u{1f600}//b\\\u{e9}a",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "+;=\u{a0}+a#/\u{e9}#\u{1f600}%",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "1??[",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "1\u{0}?bA",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "a9\u{1f600};b/.A=",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "b#?.#\u{1f600}\u{a0}+",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "91@%",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\u{a0} +[A\\]ba;1/",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\u{a0}.-B; . \u{a0}1%\\",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\u{a0}/]@+[9",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "?]9.[%_\u{e9}_",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    ("", "ERR|Can not create a Path from an empty string"),
    (
        "/",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "x",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\u{e9}",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        ".",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        ":",
        "ERR|java.net.URISyntaxException: Expected scheme name at index 0: :",
    ),
    (
        "[",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "B",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "@",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "=",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "#",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "_",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "?",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "+",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        " ",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        ";",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "b",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "-",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\u{0}",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "a",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "1",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "]",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "%",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\u{a0}",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "A",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\u{1f600}",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "\\",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
    (
        "9",
        "ERR|The scheme (hdfs://, file://, etc) is null. Please specify the file system scheme explicitly in the URI.",
    ),
];
