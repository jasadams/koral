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
// Modified for Koral from flink-connector-files src/test/.../testutils/{TestingFileSystem,
// TestingFileEnumerator}.java and flink-connector-test-utils
// {TestingSplitEnumeratorContext,TestingReaderContext}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Test collaborators: a file system with scripted contents, a scripted file enumerator
//! and recording enumerator and reader contexts.
#![allow(dead_code)]

pub mod output;

use koral_connector_api::config::Configuration;
use koral_connector_api::fs::{
    BlockLocation, FileStatus, FileSystem, FileSystemFactory, FileSystemKind, FsDataInputStream,
    Path, Uri,
};
use koral_connector_api::source::{
    BoxedCallable, BoxedHandler, BoxedPeriodicCallable, ReaderInfo, SourceEvent,
    SourceReaderContext, SourceSplit, SplitEnumeratorContext, SplitsAssignment,
};
use koral_connector_files::{FileEnumerator, FileSourceSplit};
use std::any::Any;
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A scheme no other test of the same binary uses.
pub fn unique_scheme(prefix: &str) -> String {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!("{prefix}{}", COUNTER.fetch_add(1, Ordering::SeqCst))
}

// ---------------------------------------------------------------------------
// TestingFileSystem
// ---------------------------------------------------------------------------

/// `TestingFileSystem.TestBlockLocation`.
#[derive(Debug)]
pub struct TestBlockLocation {
    hosts: Vec<String>,
    offset: i64,
    length: i64,
}

impl TestBlockLocation {
    pub fn block(offset: i64, length: i64, hosts: &[&str]) -> Arc<dyn BlockLocation> {
        assert!(offset >= 0);
        assert!(length >= 0);
        Arc::new(Self {
            hosts: hosts.iter().map(|host| (*host).to_owned()).collect(),
            offset,
            length,
        })
    }
}

impl BlockLocation for TestBlockLocation {
    fn get_hosts(&self) -> io::Result<Vec<String>> {
        Ok(self.hosts.clone())
    }

    fn get_offset(&self) -> i64 {
        self.offset
    }

    fn get_length(&self) -> i64 {
        self.length
    }

    fn compare_to(&self, _other: &dyn BlockLocation) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
}

/// `TestingFileSystem.TestFileStatus`.
pub struct TestFileStatus {
    path: Path,
    len: i64,
    is_dir: bool,
    blocks: Vec<Arc<dyn BlockLocation>>,
    stream: Mutex<Option<Box<dyn FsDataInputStream>>>,
}

impl std::fmt::Debug for TestFileStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} {}",
            self.path,
            if self.is_dir { "[DIR]" } else { "[FILE]" }
        )
    }
}

impl TestFileStatus {
    pub fn for_file_with_default_block(path: Path, len: i64) -> Arc<Self> {
        Self::for_file_with_blocks(path, len, vec![TestBlockLocation::block(0, len, &[])])
    }

    pub fn for_file_with_blocks(
        path: Path,
        len: i64,
        blocks: Vec<Arc<dyn BlockLocation>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            path,
            len,
            is_dir: false,
            blocks,
            stream: Mutex::new(None),
        })
    }

    pub fn for_file_with_stream(
        path: Path,
        len: i64,
        stream: Box<dyn FsDataInputStream>,
    ) -> Arc<Self> {
        Arc::new(Self {
            path,
            len,
            is_dir: false,
            blocks: vec![TestBlockLocation::block(0, len, &[])],
            stream: Mutex::new(Some(stream)),
        })
    }

    pub fn for_directory(path: Path) -> Arc<Self> {
        Arc::new(Self {
            path,
            len: 4096,
            is_dir: true,
            blocks: Vec::new(),
            stream: Mutex::new(None),
        })
    }
}

impl FileStatus for TestFileStatus {
    fn get_len(&self) -> i64 {
        self.len
    }

    fn get_block_size(&self) -> i64 {
        64 << 20
    }

    fn get_replication(&self) -> i16 {
        1
    }

    fn get_modification_time(&self) -> i64 {
        0
    }

    fn get_access_time(&self) -> i64 {
        0
    }

    fn is_dir(&self) -> bool {
        self.is_dir
    }

    fn get_path(&self) -> &Path {
        &self.path
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// `TestingFileSystem`: a file system whose files, directories and blocks are scripted.
pub struct TestingFileSystem {
    scheme: String,
    directories: HashMap<Path, Vec<Arc<TestFileStatus>>>,
    files: HashMap<Path, Arc<TestFileStatus>>,
}

struct TestingFactory {
    scheme: String,
    fs: Arc<TestingFileSystem>,
}

impl FileSystemFactory for TestingFactory {
    fn get_scheme(&self) -> &str {
        &self.scheme
    }

    fn create(&self, _fs_uri: &Uri) -> io::Result<Arc<dyn FileSystem>> {
        Ok(Arc::clone(&self.fs) as Arc<dyn FileSystem>)
    }
}

impl TestingFileSystem {
    /// `createWithFiles`: files of 10 MiB with one block each.
    pub fn create_with_files(scheme: &str, files: &[Path]) -> Arc<Self> {
        let status = files
            .iter()
            .map(|path| TestFileStatus::for_file_with_default_block(path.clone(), 10 << 20))
            .collect();
        Self::create_for_file_status(scheme, status)
    }

    /// `createForFileStatus`.
    pub fn create_for_file_status(scheme: &str, files: Vec<Arc<TestFileStatus>>) -> Arc<Self> {
        let mut file_map: HashMap<Path, Arc<TestFileStatus>> = HashMap::new();
        let mut directories: HashMap<Path, Vec<Arc<TestFileStatus>>> = HashMap::new();
        for file in files {
            assert!(
                !file_map.contains_key(file.get_path()),
                "Already have a status for path {}",
                file.get_path()
            );
            file_map.insert(file.get_path().clone(), Arc::clone(&file));
            Self::add_parent_directories(&file, &mut file_map, &mut directories);
        }
        Arc::new(Self {
            scheme: scheme.to_owned(),
            directories,
            files: file_map,
        })
    }

    fn add_parent_directories(
        file: &Arc<TestFileStatus>,
        files: &mut HashMap<Path, Arc<TestFileStatus>>,
        directories: &mut HashMap<Path, Vec<Arc<TestFileStatus>>>,
    ) {
        let Some(parent_path) = file.get_path().get_parent().unwrap() else {
            return;
        };
        let parent_status = TestFileStatus::for_directory(parent_path.clone());
        directories
            .entry(parent_path.clone())
            .or_default()
            .push(Arc::clone(file));
        match files.get(&parent_path) {
            None => {
                files.insert(parent_path, Arc::clone(&parent_status));
                Self::add_parent_directories(&parent_status, files, directories);
            }
            Some(existing) => assert!(
                existing.is_dir(),
                "have a file already for a directory path"
            ),
        }
    }

    /// `register`: makes `FileSystem.get` return this file system for its scheme.
    pub fn register(self: &Arc<Self>) {
        <dyn FileSystem>::register_factory(Arc::new(TestingFactory {
            scheme: self.scheme.clone(),
            fs: Arc::clone(self),
        }));
    }

    /// `unregister`.
    pub fn unregister(&self) {
        <dyn FileSystem>::unregister_factory(&self.scheme);
    }
}

impl FileSystem for TestingFileSystem {
    fn get_working_directory(&self) -> Path {
        unimplemented!("UnsupportedOperationException")
    }

    fn get_home_directory(&self) -> Path {
        unimplemented!("UnsupportedOperationException")
    }

    fn get_uri(&self) -> Uri {
        Uri::new(Some(&self.scheme), Some(""), "").expect("a URI with an empty authority")
    }

    fn get_file_status(&self, f: &Path) -> io::Result<Arc<dyn FileStatus>> {
        match self.files.get(f) {
            Some(status) => Ok(Arc::clone(status) as Arc<dyn FileStatus>),
            None => Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("File not found: {f}"),
            )),
        }
    }

    fn get_file_block_locations(
        &self,
        file: &dyn FileStatus,
        _start: i64,
        _len: i64,
    ) -> io::Result<Vec<Arc<dyn BlockLocation>>> {
        let status = match file.as_any().downcast_ref::<TestFileStatus>() {
            Some(status) => Some(status),
            None => self.files.get(file.get_path()).map(Arc::as_ref),
        };
        match status {
            Some(status) => Ok(status.blocks.clone()),
            None => Err(io::Error::new(
                io::ErrorKind::NotFound,
                file.get_path().to_string(),
            )),
        }
    }

    fn open_with_buffer_size(
        &self,
        f: &Path,
        _buffer_size: usize,
    ) -> io::Result<Box<dyn FsDataInputStream>> {
        self.open(f)
    }

    fn open(&self, f: &Path) -> io::Result<Box<dyn FsDataInputStream>> {
        let status = self.get_file_status(f)?;
        let status = status
            .as_ref()
            .as_any()
            .downcast_ref::<TestFileStatus>()
            .expect("a test status");
        lock(&status.stream)
            .take()
            .ok_or_else(|| io::Error::other("No stream registered for this file"))
    }

    fn list_status(&self, f: &Path) -> io::Result<Option<Vec<Arc<dyn FileStatus>>>> {
        match self.directories.get(f) {
            Some(contents) => Ok(Some(
                contents
                    .iter()
                    .map(|status| Arc::clone(status) as Arc<dyn FileStatus>)
                    .collect(),
            )),
            None => Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("Directory not found: {f}"),
            )),
        }
    }

    fn delete(
        &self,
        _f: &koral_connector_api::fs::Path,
        _recursive: bool,
    ) -> std::io::Result<bool> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
    fn mkdirs(&self, _f: &koral_connector_api::fs::Path) -> std::io::Result<bool> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
    fn create(
        &self,
        _f: &koral_connector_api::fs::Path,
        _mode: koral_connector_api::fs::WriteMode,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::FsOutputStream>> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
    fn rename(
        &self,
        _src: &koral_connector_api::fs::Path,
        _dst: &koral_connector_api::fs::Path,
    ) -> std::io::Result<bool> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
    fn is_distributed_fs(&self) -> bool {
        false
    }

    fn get_kind(&self) -> FileSystemKind {
        FileSystemKind::FileSystem
    }
}

/// An input stream that records that it was closed (dropped).
pub struct CloseTestingInputStream {
    closed: Arc<AtomicBool>,
}

impl CloseTestingInputStream {
    pub fn new() -> (Self, Arc<AtomicBool>) {
        let closed = Arc::new(AtomicBool::new(false));
        (
            Self {
                closed: Arc::clone(&closed),
            },
            closed,
        )
    }
}

impl Drop for CloseTestingInputStream {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}

impl Read for CloseTestingInputStream {
    fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
        unimplemented!("UnsupportedOperationException")
    }
}

impl FsDataInputStream for CloseTestingInputStream {
    fn seek(&mut self, _desired: u64) -> io::Result<()> {
        Ok(())
    }

    fn get_pos(&mut self) -> io::Result<u64> {
        Ok(0)
    }
}

// ---------------------------------------------------------------------------
// TestingFileEnumerator
// ---------------------------------------------------------------------------

/// `TestingFileEnumerator`: returns the splits added since the last enumeration.
#[derive(Clone, Default)]
pub struct TestingFileEnumerator {
    splits: Arc<Mutex<Vec<FileSourceSplit>>>,
}

impl TestingFileEnumerator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_splits(&self, new_splits: Vec<FileSourceSplit>) {
        lock(&self.splits).extend(new_splits);
    }
}

impl FileEnumerator for TestingFileEnumerator {
    fn enumerate_splits(
        &mut self,
        _paths: &[Path],
        _min_desired_splits: i32,
    ) -> io::Result<Vec<FileSourceSplit>> {
        Ok(std::mem::take(&mut *lock(&self.splits)))
    }
}

// ---------------------------------------------------------------------------
// Contexts
// ---------------------------------------------------------------------------

/// What `TestingSplitEnumeratorContext.SplitAssignmentState` records for a subtask.
#[derive(Clone, Debug, Default)]
pub struct SplitAssignmentState<S> {
    pub assigned_splits: Vec<S>,
    pub received_no_more_splits_signal: bool,
}

type PeriodicAction = (BoxedPeriodicCallable, BoxedHandler);

/// `TestingSplitEnumeratorContext`: records assignments and runs the scheduled calls on
/// demand.
pub struct TestingSplitEnumeratorContext<S: SourceSplit + Clone> {
    parallelism: usize,
    readers: Mutex<BTreeMap<usize, ReaderInfo<S>>>,
    assignments: Mutex<BTreeMap<usize, SplitAssignmentState<S>>>,
    one_time: Mutex<Vec<(BoxedCallable, BoxedHandler)>>,
    periodic: Mutex<Vec<PeriodicAction>>,
}

impl<S: SourceSplit + Clone> TestingSplitEnumeratorContext<S> {
    pub fn new(parallelism: usize) -> Self {
        Self {
            parallelism,
            readers: Mutex::new(BTreeMap::new()),
            assignments: Mutex::new(BTreeMap::new()),
            one_time: Mutex::new(Vec::new()),
            periodic: Mutex::new(Vec::new()),
        }
    }

    pub fn register_reader(&self, subtask: usize, location: &str) {
        lock(&self.readers).insert(subtask, ReaderInfo::new(subtask, location.to_owned()));
    }

    pub fn unregister_reader(&self, subtask: usize) {
        lock(&self.readers).remove(&subtask);
    }

    pub fn get_split_assignments(&self) -> BTreeMap<usize, SplitAssignmentState<S>> {
        lock(&self.assignments).clone()
    }

    /// `triggerAllActions`: runs every scheduled call once, one-time calls first.
    pub fn trigger_all_actions(&self) {
        let one_time = std::mem::take(&mut *lock(&self.one_time));
        for (callable, handler) in one_time {
            handler(callable());
        }
        let mut periodic = std::mem::take(&mut *lock(&self.periodic));
        for (callable, handler) in &mut periodic {
            let result = callable();
            handler(result);
        }
        lock(&self.periodic).extend(periodic);
    }
}

impl<S: SourceSplit + Clone> SplitEnumeratorContext<S> for TestingSplitEnumeratorContext<S> {
    fn send_event_to_source_reader(&self, _subtask_id: usize, _event: Box<dyn SourceEvent>) {}

    fn current_parallelism(&self) -> usize {
        self.parallelism
    }

    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<S>> {
        lock(&self.readers).clone()
    }

    fn assign_splits(&self, assignment: SplitsAssignment<S>) {
        let mut assignments = lock(&self.assignments);
        for (subtask, splits) in assignment.into_assignment() {
            assignments
                .entry(subtask)
                .or_insert_with(|| SplitAssignmentState {
                    assigned_splits: Vec::new(),
                    received_no_more_splits_signal: false,
                })
                .assigned_splits
                .extend(splits);
        }
    }

    fn signal_no_more_splits(&self, subtask: usize) {
        lock(&self.assignments)
            .entry(subtask)
            .or_insert_with(|| SplitAssignmentState {
                assigned_splits: Vec::new(),
                received_no_more_splits_signal: false,
            })
            .received_no_more_splits_signal = true;
    }

    fn run_in_coordinator_thread(&self, runnable: Box<dyn FnOnce() + Send + 'static>) {
        runnable();
    }

    fn call_async_boxed(&self, callable: BoxedCallable, handler: BoxedHandler) {
        lock(&self.one_time).push((callable, handler));
    }

    fn call_async_periodic_boxed(
        &self,
        callable: BoxedPeriodicCallable,
        handler: BoxedHandler,
        _initial_delay: std::time::Duration,
        _period: std::time::Duration,
    ) {
        lock(&self.periodic).push((callable, handler));
    }
}

/// `TestingReaderContext`: counts the split requests.
pub struct TestingReaderContext {
    num_split_requests: Cell<usize>,
    configuration: Configuration,
}

impl TestingReaderContext {
    pub fn new() -> Self {
        Self::with_configuration(Configuration::new())
    }

    pub fn with_configuration(configuration: Configuration) -> Self {
        Self {
            num_split_requests: Cell::new(0),
            configuration,
        }
    }

    pub fn get_num_split_requests(&self) -> usize {
        self.num_split_requests.get()
    }
}

impl SourceReaderContext for TestingReaderContext {
    fn local_host_name(&self) -> &str {
        "localhost"
    }

    fn index_of_subtask(&self) -> usize {
        0
    }

    fn send_split_request(&self) {
        self.num_split_requests
            .set(self.num_split_requests.get() + 1);
    }

    fn send_source_event_to_coordinator(&self, _event: Box<dyn SourceEvent>) {}

    fn configuration(&self) -> Configuration {
        self.configuration.clone()
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// A scratch directory removed when dropped.
pub struct TempDir(pub std::path::PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "koral-files-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    pub fn join(&self, name: &str) -> std::path::PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A small deterministic generator (xorshift64*), for the randomized tests.
pub struct Random(u64);

impl Random {
    pub fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    pub fn next_usize(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let value = self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33;
        (value as usize) % bound
    }
}

/// A Tokio runtime that does not wait for its tasks when dropped, so that a failing test
/// fails instead of hanging on fetcher threads that no one closed.
pub struct TestRuntime(Option<tokio::runtime::Runtime>);

impl TestRuntime {
    pub fn new() -> Self {
        Self(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap(),
        ))
    }
}

impl std::ops::Deref for TestRuntime {
    type Target = tokio::runtime::Runtime;

    fn deref(&self) -> &tokio::runtime::Runtime {
        self.0
            .as_ref()
            .expect("the runtime is present until it is dropped")
    }
}

impl Drop for TestRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}
