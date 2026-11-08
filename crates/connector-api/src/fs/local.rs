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
// Modified for Koral from flink-core core/fs/local/{LocalFileSystem,
// LocalFileSystemFactory,LocalFileStatus,LocalBlockLocation,LocalDataInputStream}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

use super::{
    BlockLocation, FileStatus, FileSystem, FileSystemFactory, FileSystemKind, FsDataInputStream,
    FsOutputStream, LocalFileOperations, LocalRecoverableWriter, LocatedFileStatus, Path,
    RecoverableWriter, StdFileSystem, Uri, WriteMode,
};
use std::any::Any;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::{Arc, OnceLock};
use std::time::UNIX_EPOCH;

/// Flink `LocalBlockLocation`: a local file is one block at offset zero with no
/// hosts.
#[derive(Debug, Clone)]
pub struct LocalBlockLocation {
    length: i64,
}

impl LocalBlockLocation {
    /// A block of `length` bytes.
    pub fn new(length: i64) -> Self {
        Self { length }
    }
}

impl BlockLocation for LocalBlockLocation {
    fn get_hosts(&self) -> io::Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn get_offset(&self) -> i64 {
        0
    }

    fn get_length(&self) -> i64 {
        self.length
    }

    fn compare_to(&self, _other: &dyn BlockLocation) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
}

/// Flink `LocalFileStatus`.
#[derive(Debug, Clone)]
pub struct LocalFileStatus {
    file: std::path::PathBuf,
    path: Path,
    len: i64,
}

impl LocalFileStatus {
    fn new(file: std::path::PathBuf, fs: &LocalFileSystem) -> io::Result<Self> {
        let absolute = std::path::absolute(&file)?;
        let mut text = absolute.to_string_lossy().into_owned();
        if absolute.is_dir() && !text.ends_with('/') {
            text.push('/');
        }
        let path = Path::new(&format!(
            "{}:{text}",
            fs.get_uri().get_scheme().unwrap_or("file")
        ))?;
        let len = std::fs::metadata(&file)
            .map(|metadata| i64::try_from(metadata.len()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        Ok(Self { file, path, len })
    }

    /// `getFile`.
    pub fn file(&self) -> &std::path::Path {
        &self.file
    }
}

impl LocatedFileStatus for LocalFileStatus {
    fn get_block_locations(&self) -> Vec<Arc<dyn BlockLocation>> {
        vec![Arc::new(LocalBlockLocation::new(self.len))]
    }
}

impl FileStatus for LocalFileStatus {
    fn get_len(&self) -> i64 {
        self.len
    }

    fn get_block_size(&self) -> i64 {
        self.len
    }

    fn get_replication(&self) -> i16 {
        1
    }

    fn get_modification_time(&self) -> i64 {
        let Ok(modified) = std::fs::metadata(&self.file).and_then(|metadata| metadata.modified())
        else {
            return 0;
        };
        match modified.duration_since(UNIX_EPOCH) {
            Ok(elapsed) => i64::try_from(elapsed.as_millis()).unwrap_or(0),
            Err(before) => i64::try_from(before.duration().as_millis()).map_or(0, |ms| -ms),
        }
    }

    fn get_access_time(&self) -> i64 {
        0
    }

    fn is_dir(&self) -> bool {
        self.file.is_dir()
    }

    fn get_path(&self) -> &Path {
        &self.path
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// `File.toString`: repeated and trailing slashes removed.
fn display_like_java_file(file: &std::path::Path) -> String {
    let given = file.to_string_lossy();
    let mut text = String::with_capacity(given.len());
    for character in given.chars() {
        if !(character == '/' && text.ends_with('/')) {
            text.push(character);
        }
    }
    if text.len() > 1 && text.ends_with('/') {
        text.pop();
    }
    text
}

/// Flink `LocalDataInputStream`.
#[derive(Debug)]
pub struct LocalDataInputStream {
    file: File,
}

impl LocalDataInputStream {
    /// Opens `file` for reading.
    ///
    /// Like Java's `FileInputStream`, a directory cannot be opened.
    pub fn new(file: &std::path::Path) -> io::Result<Self> {
        let opened = File::open(file)?;
        if opened.metadata()?.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                // `File.toString` has no trailing slash.
                format!("{} (Is a directory)", display_like_java_file(file)),
            ));
        }
        Ok(Self { file: opened })
    }
}

impl Read for LocalDataInputStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.file.read(buffer)
    }
}

impl FsDataInputStream for LocalDataInputStream {
    fn seek(&mut self, desired: u64) -> io::Result<()> {
        if desired != self.get_pos()? {
            self.file.seek(SeekFrom::Start(desired))?;
        }
        Ok(())
    }

    fn get_pos(&mut self) -> io::Result<u64> {
        self.file.stream_position()
    }
}

/// Flink `LocalFileSystem`.
#[derive(Debug)]
pub struct LocalFileSystem {
    working_dir: Path,
    home_dir: Path,
}

impl LocalFileSystem {
    /// A local file system rooted at the current working and home directories.
    pub fn new() -> Self {
        let directory = |path: Option<std::path::PathBuf>| {
            let path = path.unwrap_or_else(|| std::path::PathBuf::from("/"));
            Path::from_local_file(&path)
                .or_else(|_| Path::new("/"))
                .unwrap_or_else(|_| unreachable!("the root path is valid"))
        };
        Self {
            working_dir: directory(std::env::current_dir().ok()),
            home_dir: directory(std::env::var_os("HOME").map(std::path::PathBuf::from)),
        }
    }

    /// `getSharedInstance`.
    pub fn get_shared_instance() -> Arc<dyn FileSystem> {
        static INSTANCE: OnceLock<Arc<LocalFileSystem>> = OnceLock::new();
        let instance: Arc<LocalFileSystem> =
            Arc::clone(INSTANCE.get_or_init(|| Arc::new(Self::new())));
        instance
    }

    /// `pathToFile`.
    pub fn path_to_file(&self, path: &Path) -> std::path::PathBuf {
        let local_path = path.get_path();
        if local_path.is_empty() {
            std::path::PathBuf::from(".")
        } else {
            // `new File(String)` drops the trailing slashes, so a link named with one is
            // the link and not the directory it points to.
            let trimmed = local_path.trim_end_matches('/');
            std::path::PathBuf::from(if trimmed.is_empty() { "/" } else { trimmed })
        }
    }
}

impl Default for LocalFileSystem {
    fn default() -> Self {
        Self::new()
    }
}

fn user_name() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .unwrap_or_else(|_| "unknown".to_owned())
}

impl FileSystem for LocalFileSystem {
    fn get_working_directory(&self) -> Path {
        self.working_dir.clone()
    }

    fn get_home_directory(&self) -> Path {
        self.home_dir.clone()
    }

    fn get_uri(&self) -> Uri {
        Uri::new(Some("file"), None, "/").expect("the local root is a valid URI")
    }

    fn get_file_status(&self, f: &Path) -> io::Result<Arc<dyn FileStatus>> {
        let file = self.path_to_file(f);
        if file.exists() {
            Ok(Arc::new(LocalFileStatus::new(file, self)?))
        } else {
            Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "File {f} does not exist or the user running Flink ('{}') has \
                     insufficient permissions to access it.",
                    user_name()
                ),
            ))
        }
    }

    fn get_file_block_locations(
        &self,
        file: &dyn FileStatus,
        _start: i64,
        _len: i64,
    ) -> io::Result<Vec<Arc<dyn BlockLocation>>> {
        match file.as_any().downcast_ref::<LocalFileStatus>() {
            Some(status) => Ok(status.get_block_locations()),
            None => Err(io::Error::other(format!(
                "File status does not belong to the LocalFileSystem: {file:?}"
            ))),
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
        Ok(Box::new(LocalDataInputStream::new(&self.path_to_file(f))?))
    }

    fn exists(&self, f: &Path) -> io::Result<bool> {
        Ok(self.path_to_file(f).exists())
    }

    fn list_status(&self, f: &Path) -> io::Result<Option<Vec<Arc<dyn FileStatus>>>> {
        let local = self.path_to_file(f);
        if !local.exists() {
            return Ok(None);
        }
        if local.is_file() {
            return Ok(Some(vec![Arc::new(LocalFileStatus::new(local, self)?)]));
        }
        let Ok(entries) = std::fs::read_dir(&local) else {
            return Ok(None);
        };
        let mut names = Vec::new();
        for entry in entries {
            match entry {
                Ok(entry) => names.push(entry.file_name().to_string_lossy().into_owned()),
                Err(_) => return Ok(None),
            }
        }
        let mut results = Vec::with_capacity(names.len());
        for name in names {
            results.push(self.get_file_status(&Path::with_child(f, &name)?)?);
        }
        Ok(Some(results))
    }

    fn create_recoverable_writer(&self) -> io::Result<Arc<dyn RecoverableWriter>> {
        Ok(Arc::new(LocalRecoverableWriter::new(Arc::new(
            StdFileSystem,
        ))))
    }

    fn delete(&self, f: &Path, recursive: bool) -> io::Result<bool> {
        let file = self.path_to_file(f);
        if file.is_file() {
            return Ok(std::fs::remove_file(&file).is_ok());
        } else if !recursive && file.is_dir() {
            let Ok(contained) = std::fs::read_dir(&file) else {
                return Err(io::Error::other(format!(
                    "Directory {} does not exist or an I/O error occurred",
                    display_like_java_file(&file)
                )));
            };
            if contained.count() != 0 {
                return Err(io::Error::other(format!(
                    "Directory {} is not empty",
                    display_like_java_file(&file)
                )));
            }
        }
        Ok(delete_file_or_directory(&file))
    }

    fn mkdirs(&self, f: &Path) -> io::Result<bool> {
        mkdirs_internal(&self.path_to_file(f))
    }

    fn create(&self, f: &Path, overwrite_mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
        if self.exists(f)? && overwrite_mode == WriteMode::NoOverwrite {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("File already exists: {f}"),
            ));
        }
        if let Some(parent) = f.get_parent()?
            && !self.mkdirs(&parent)?
        {
            return Err(io::Error::other(format!(
                "Mkdirs failed to create {parent}"
            )));
        }
        StdFileSystem.create(&self.path_to_file(f), WriteMode::Overwrite)
    }

    fn rename(&self, src: &Path, dst: &Path) -> io::Result<bool> {
        let src_file = self.path_to_file(src);
        let dst_file = self.path_to_file(dst);
        if let Some(parent) = dst_file.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        // `Files.move` with `REPLACE_EXISTING`: moving a file onto itself does nothing, an
        // existing target is deleted first (a directory only when it is empty).
        if let (Ok(source), Ok(target)) = (
            std::fs::symlink_metadata(&src_file),
            std::fs::symlink_metadata(&dst_file),
        ) {
            if same_file(&source, &target) {
                return Ok(true);
            }
            let removed = if target.is_dir() {
                std::fs::remove_dir(&dst_file)
            } else {
                std::fs::remove_file(&dst_file)
            };
            if let Err(error) = removed {
                return regular_move_failure(error);
            }
        }
        match std::fs::rename(&src_file, &dst_file) {
            Ok(()) => Ok(true),
            Err(error) => regular_move_failure(error),
        }
    }

    fn is_distributed_fs(&self) -> bool {
        false
    }

    fn get_kind(&self) -> FileSystemKind {
        FileSystemKind::FileSystem
    }
}

/// Flink `LocalFileSystemFactory`.
#[derive(Debug, Default)]
pub struct LocalFileSystemFactory;

impl FileSystemFactory for LocalFileSystemFactory {
    fn get_scheme(&self) -> &str {
        "file"
    }

    fn create(&self, _fs_uri: &Uri) -> io::Result<Arc<dyn FileSystem>> {
        Ok(LocalFileSystem::get_shared_instance())
    }
}

/// The failures of `Files.move` that Java's `LocalFileSystem.rename` turns into `false`
/// (`NoSuchFileException`, `AccessDeniedException`, `DirectoryNotEmptyException`).
fn regular_move_failure(error: io::Error) -> io::Result<bool> {
    match error.kind() {
        io::ErrorKind::NotFound
        | io::ErrorKind::PermissionDenied
        | io::ErrorKind::DirectoryNotEmpty => Ok(false),
        _ => Err(error),
    }
}

#[cfg(unix)]
fn same_file(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    left.dev() == right.dev() && left.ino() == right.ino()
}

#[cfg(not(unix))]
fn same_file(_left: &std::fs::Metadata, _right: &std::fs::Metadata) -> bool {
    false
}

/// `LocalFileSystem.delete(File)`: a directory's contents first, then the directory; `false`
/// at the first thing that cannot be removed. A symbolic link to a directory is entered, as
/// `File.isDirectory` follows it, and then removed itself, as `File.delete` removes the link.
fn delete_file_or_directory(file: &std::path::Path) -> bool {
    if file.is_dir() {
        if let Ok(entries) = std::fs::read_dir(file) {
            for entry in entries.flatten() {
                if !delete_file_or_directory(&entry.path()) {
                    return false;
                }
            }
        }
        if std::fs::symlink_metadata(file).is_ok_and(|metadata| metadata.is_symlink()) {
            std::fs::remove_file(file).is_ok()
        } else {
            std::fs::remove_dir(file).is_ok()
        }
    } else {
        std::fs::remove_file(file).is_ok()
    }
}

/// `LocalFileSystem.mkdirsInternal`.
fn mkdirs_internal(file: &std::path::Path) -> io::Result<bool> {
    if file.is_dir() {
        Ok(true)
    } else if file.exists() && !file.is_dir() {
        // The directory check comes again after `exists`: another thread may have made the
        // directory since the first check, which is not an error.
        let absolute = std::path::absolute(file)?;
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            absolute.to_string_lossy().into_owned(),
        ))
    } else {
        let parent = file
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty());
        let parent_made = match parent {
            Some(parent) => mkdirs_internal(parent)?,
            None => true,
        };
        Ok(parent_made && (std::fs::create_dir(file).is_ok() || file.is_dir()))
    }
}
