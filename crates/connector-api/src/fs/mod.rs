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
// Modified for Koral from flink-core core/fs/{FileSystem,FileStatus,BlockLocation,
// FSDataInputStream,FileSystemFactory,Path,UnsupportedFileSystemSchemeException}.java
// and core/fs/local/*.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `org.apache.flink.core.fs`: [`Path`], [`FileStatus`],
//! [`BlockLocation`], [`FsDataInputStream`], the [`FileSystem`] contract with its
//! scheme registry, and the local file system over `std::fs`.
//!
//! The write side is [`FsOutputStream`], `create`, `delete`, `mkdirs`, `rename` and
//! `create_recoverable_writer`, with the [`RecoverableWriter`] contract and its local
//! implementation over the injectable [`LocalFileOperations`].

mod file_io;
mod local;
mod local_recoverable;
mod path;
mod recoverable;
mod uri;

pub use file_io::{
    FsOutputStream, LocalFileOperations, StateInputStream, StdFileSystem, WriteMode,
};
pub use local_recoverable::{
    LocalCommitter, LocalRecoverable, LocalRecoverableFsDataOutputStream,
    LocalRecoverableSerializer, LocalRecoverableWriter,
};
pub use recoverable::{
    CommitRecoverable, CommitRecoverableSerializer, RecoverableCommitter,
    RecoverableFsDataOutputStream, RecoverableWriter, ResumeRecoverable,
    ResumeRecoverableSerializer,
};

pub use local::{
    LocalBlockLocation, LocalDataInputStream, LocalFileStatus, LocalFileSystem,
    LocalFileSystemFactory,
};
pub use path::{CUR_DIR, Path, PathError, SEPARATOR};
pub use uri::Uri;

use std::any::Any;
use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, OnceLock};

/// Flink `FileStatus`: the metadata of a file or directory.
pub trait FileStatus: Send + Sync + std::fmt::Debug {
    /// `getLen`: the length in bytes.
    fn get_len(&self) -> i64;

    /// `getBlockSize`.
    fn get_block_size(&self) -> i64;

    /// `getReplication`.
    fn get_replication(&self) -> i16;

    /// `getModificationTime`: milliseconds since the epoch.
    fn get_modification_time(&self) -> i64;

    /// `getAccessTime`.
    fn get_access_time(&self) -> i64;

    /// `isDir`.
    fn is_dir(&self) -> bool;

    /// `getPath`.
    fn get_path(&self) -> &Path;

    /// Java's `instanceof`: lets a file system recognise its own statuses.
    fn as_any(&self) -> &dyn Any;
}

/// Flink `LocatedFileStatus`: a status that knows its block locations.
pub trait LocatedFileStatus: FileStatus {
    /// `getBlockLocations`.
    fn get_block_locations(&self) -> Vec<Arc<dyn BlockLocation>>;
}

/// Flink `BlockLocation`: where a block of a file is stored.
pub trait BlockLocation: Send + Sync + std::fmt::Debug {
    /// `getHosts`.
    fn get_hosts(&self) -> io::Result<Vec<String>>;

    /// `getOffset`.
    fn get_offset(&self) -> i64;

    /// `getLength`.
    fn get_length(&self) -> i64;

    /// `compareTo`.
    fn compare_to(&self, other: &dyn BlockLocation) -> std::cmp::Ordering;
}

/// Flink `FSDataInputStream`: a seekable input stream. Java's `read` returns `-1` at
/// the end of the stream; `std::io::Read` returns `0`.
pub trait FsDataInputStream: io::Read + Send {
    /// `seek`: moves to the absolute position `desired`.
    fn seek(&mut self, desired: u64) -> io::Result<()>;

    /// `getPos`.
    fn get_pos(&mut self) -> io::Result<u64>;
}

/// Flink `FileSystemKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileSystemKind {
    /// A file system with directories and atomic renames.
    FileSystem,
    /// An object store.
    ObjectStore,
}

/// Flink `FileSystem`.
pub trait FileSystem: Send + Sync {
    /// `getWorkingDirectory`.
    fn get_working_directory(&self) -> Path;

    /// `getHomeDirectory`.
    fn get_home_directory(&self) -> Path;

    /// `getUri`: the URI identifying this file system.
    fn get_uri(&self) -> Uri;

    /// `getFileStatus`. A missing file fails with `ErrorKind::NotFound`, Java's
    /// `FileNotFoundException`.
    fn get_file_status(&self, f: &Path) -> io::Result<Arc<dyn FileStatus>>;

    /// `getFileBlockLocations`.
    fn get_file_block_locations(
        &self,
        file: &dyn FileStatus,
        start: i64,
        len: i64,
    ) -> io::Result<Vec<Arc<dyn BlockLocation>>>;

    /// `open(Path, int)`.
    fn open_with_buffer_size(
        &self,
        f: &Path,
        buffer_size: usize,
    ) -> io::Result<Box<dyn FsDataInputStream>>;

    /// `open(Path)`.
    fn open(&self, f: &Path) -> io::Result<Box<dyn FsDataInputStream>>;

    /// `listStatus`: the statuses of a directory's entries or of a single file. Java
    /// returns `null` where this returns `None` (a path that does not exist, or a
    /// directory that cannot be listed).
    fn list_status(&self, f: &Path) -> io::Result<Option<Vec<Arc<dyn FileStatus>>>>;

    /// `exists`: whether `get_file_status` succeeds.
    fn exists(&self, f: &Path) -> io::Result<bool> {
        match self.get_file_status(f) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// `createRecoverableWriter`. Java's default throws `UnsupportedOperationException`; the
    /// default here is the `ErrorKind::Unsupported` error with its message.
    fn create_recoverable_writer(&self) -> io::Result<Arc<dyn RecoverableWriter>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "This file system does not support recoverable writers.",
        ))
    }

    /// `delete`: removes a file or a directory; `false` when something could not be removed.
    /// A non-empty directory with `recursive` false is an error.
    fn delete(&self, f: &Path, recursive: bool) -> io::Result<bool>;

    /// `mkdirs`: creates a directory with its missing parents; `false` when it could not.
    fn mkdirs(&self, f: &Path) -> io::Result<bool>;

    /// `create`: a stream writing a new file, creating the missing parent directories. Java's
    /// `FileAlreadyExistsException` for [`WriteMode::NoOverwrite`] is `ErrorKind::AlreadyExists`.
    fn create(&self, f: &Path, overwrite_mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>>;

    /// `rename`: `false` when the move failed in a way Java's `Files.move` reports as a regular
    /// failure (a missing source, no permission, a non-empty target directory).
    fn rename(&self, src: &Path, dst: &Path) -> io::Result<bool>;

    /// `isDistributedFS`.
    fn is_distributed_fs(&self) -> bool;

    /// `getDefaultBlockSize`: 32 MiB.
    fn get_default_block_size(&self) -> i64 {
        32 * 1024 * 1024
    }

    /// `getKind`.
    fn get_kind(&self) -> FileSystemKind;
}

/// Flink `FileSystemFactory`: creates the file system of one scheme.
pub trait FileSystemFactory: Send + Sync {
    /// `getScheme`.
    fn get_scheme(&self) -> &str;

    /// `create`.
    fn create(&self, fs_uri: &Uri) -> io::Result<Arc<dyn FileSystem>>;
}

/// Flink's `DIRECTLY_SUPPORTED_FILESYSTEM`: the plugins that serve a scheme. Flink has no
/// plugin for a scheme that is absent here.
fn directly_supported_plugins(scheme: &str) -> &'static [&'static str] {
    match scheme {
        "wasb" | "wasbs" | "abfs" | "abfss" => &["flink-fs-azure-hadoop"],
        "oss" => &["flink-oss-fs-hadoop"],
        "s3" => &[
            "flink-s3-fs-hadoop",
            "flink-s3-fs-presto",
            "flink-s3-fs-native",
        ],
        "s3a" => &["flink-s3-fs-hadoop", "flink-s3-fs-native"],
        "s3p" => &["flink-s3-fs-presto"],
        "gs" => &["flink-gs-fs-hadoop"],
        _ => &[],
    }
}

type CacheKey = (String, Option<String>);

struct Registry {
    factories: HashMap<String, Arc<dyn FileSystemFactory>>,
    cache: HashMap<CacheKey, Arc<dyn FileSystem>>,
}

fn registry() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        let mut factories: HashMap<String, Arc<dyn FileSystemFactory>> = HashMap::new();
        factories.insert("file".to_owned(), Arc::new(LocalFileSystemFactory));
        Mutex::new(Registry {
            factories,
            cache: HashMap::new(),
        })
    })
}

impl dyn FileSystem {
    /// `FileSystem.getLocalFileSystem`.
    pub fn get_local_file_system() -> Arc<dyn FileSystem> {
        LocalFileSystem::get_shared_instance()
    }

    /// `FileSystem.get`: the file system for a URI, resolved by scheme. A URI without
    /// a scheme is read against the default file system, the local one.
    pub fn get(fs_uri: &Uri) -> io::Result<Arc<dyn FileSystem>> {
        let uri = if fs_uri.get_scheme().is_some() {
            fs_uri.clone()
        } else {
            let path = fs_uri.get_path();
            let path = if path.starts_with('/') {
                path.to_owned()
            } else {
                let working = std::env::current_dir()?;
                let working = working.to_string_lossy().replace('\\', "/");
                let path = Path::new(&format!("{working}/{path}"))?;
                path.get_path().to_owned()
            };
            Uri::new(Some("file"), None, &path)?
        };
        let scheme = uri.get_scheme().unwrap_or("file").to_owned();
        if scheme == "file"
            && uri
                .get_authority()
                .is_some_and(|authority| !authority.is_empty())
        {
            let authority = uri.get_authority().unwrap_or_default();
            return Err(io::Error::other(format!(
                "Found local file path with authority '{authority}' in path '{}'. Hint: Did \
                 you forget a slash? (correct path would be 'file:///{authority}{}')",
                uri.to_uri_string(),
                uri.get_path()
            )));
        }
        let key = (scheme.clone(), uri.get_authority().map(str::to_owned));
        let factory = {
            let registry = registry().lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = registry.cache.get(&key) {
                return Ok(Arc::clone(cached));
            }
            registry.factories.get(&scheme).cloned()
        };
        let Some(factory) = factory else {
            let plugins = directly_supported_plugins(&scheme);
            let message = if plugins.is_empty() {
                format!(
                    "Could not find a file system implementation for scheme '{scheme}'. The \
                     scheme is not directly supported by Flink and no Hadoop file system to \
                     support this scheme could be loaded. For a full list of supported file \
                     systems, please see \
                     https://nightlies.apache.org/flink/flink-docs-stable/ops/filesystems/."
                )
            } else {
                format!(
                    "Could not find a file system implementation for scheme '{scheme}'. The \
                     scheme is directly supported by Flink through the following plugin(s): {}. \
                     Please ensure that each plugin resides within its own subfolder within the \
                     plugins directory. See https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/filesystems/plugins/ \
                     for more information. If you want to use a Hadoop file system for that \
                     scheme, please add the scheme to the configuration \
                     fs.allowed-fallback-filesystems. For a full list of supported file systems, \
                     please see https://nightlies.apache.org/flink/flink-docs-stable/ops/filesystems/.",
                    plugins.join(", ")
                )
            };
            return Err(io::Error::new(io::ErrorKind::Unsupported, message));
        };
        let fs = factory.create(&uri)?;
        registry()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cache
            .insert(key, Arc::clone(&fs));
        Ok(fs)
    }

    /// Registers the factory of a scheme, replacing a previous one and dropping every
    /// file system cached for that scheme (Flink's `FileSystem.initialize` rebuilds
    /// both).
    pub fn register_factory(factory: Arc<dyn FileSystemFactory>) {
        let scheme = factory.get_scheme().to_owned();
        let mut registry = registry().lock().unwrap_or_else(|e| e.into_inner());
        registry.cache.retain(|(cached, _), _| *cached != scheme);
        registry.factories.insert(scheme, factory);
    }

    /// Removes the factory of a scheme and the file systems cached for it.
    pub fn unregister_factory(scheme: &str) {
        let mut registry = registry().lock().unwrap_or_else(|e| e.into_inner());
        registry.cache.retain(|(cached, _), _| cached != scheme);
        registry.factories.remove(scheme);
    }
}
