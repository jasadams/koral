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
// Modified for Koral from flink-core core/fs/
// {FileSystem,FSDataOutputStream,FSDataInputStream}.java and core/fs/local/*.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The local file operations under Flink's `LocalFileSystem`, behind a small injectable
//! trait: [`LocalFileOperations`] with its one production implementation [`StdFileSystem`]
//! (a thin wrapper over `std::fs`).
//!
//! Flink's local file system calls `java.io.File` and `java.nio.file.Files` directly. A Rust
//! test cannot replace those, so the operations the recoverable writer and the checkpoint
//! file streams use are one trait that a test double implements to fail a chosen operation.

use std::fs::OpenOptions;
use std::io::{self, Seek};
use std::path::Path;

/// Flink `FSDataInputStream`, as the local file operations and the checkpoint state handles
/// return it: a seekable readable stream over bytes.
pub trait StateInputStream: io::Read + Send {
    /// Flink `FSDataInputStream.seek`: seeks to an absolute byte position.
    fn seek_to(&mut self, desired: i64) -> io::Result<()>;

    /// Flink `FSDataInputStream.getPos`.
    fn pos(&self) -> i64;
}

/// Flink `FileSystem.WriteMode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteMode {
    NoOverwrite,
    Overwrite,
}

/// Flink `FSDataOutputStream`, trimmed to `write`, `getPos` and `sync`.
/// `close` is explicit and fallible, unlike `std::fs::File`'s `Drop`, so a
/// test double can simulate a close failure the way Flink's tests mock one.
pub trait FsOutputStream: io::Write + Send {
    /// Flink `FSDataOutputStream.getPos`.
    fn pos(&self) -> io::Result<i64>;

    /// Flink `FSDataOutputStream.sync`.
    fn sync(&self) -> io::Result<()>;

    /// Flink `FSDataOutputStream.close`.
    fn close(self: Box<Self>) -> io::Result<()>;
}

/// Flink `LocalFileSystem`'s `java.io.File` and `java.nio` operations, trimmed to the members
/// the local recoverable writer and the file checkpoint stream call. It is the seam a test
/// replaces to inject a failing operation; [`StdFileSystem`] is the one production
/// implementation.
pub trait LocalFileOperations: Send + Sync {
    /// Flink `FileSystem.create`.
    fn create(&self, path: &Path, mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>>;

    /// Flink `FileSystem.open`.
    fn open(&self, path: &Path) -> io::Result<Box<dyn StateInputStream>>;

    /// Flink `FileSystem.delete` for a single file; this port never deletes
    /// a directory through this trait, so there is no recursive flag.
    fn delete(&self, path: &Path) -> io::Result<()>;

    /// Flink `FileSystem.exists`.
    fn exists(&self, path: &Path) -> io::Result<bool>;

    /// Moves the file `from` to `to` and never replaces an existing `to`: the
    /// destination name is created atomically and fails if it already exists, so a
    /// target that appears at any moment makes the call fail with an
    /// `AlreadyExists` error whose text starts `Target file already exists`, and
    /// leaves both files as they were. Moving a file onto itself (the same path, or
    /// another spelling of the same directory entry, including a symbolic link that
    /// resolves to it) and two hard links of one file both succeed and change
    /// nothing, as `rename(2)` does.
    ///
    /// This is a deliberately **stricter-than-Flink** behaviour, not a port of
    /// Flink's observable behaviour. `LocalCommitter.commit` (the only caller of
    /// this, inlined there via `Files.move(ATOMIC_MOVE)`, not through Flink's own
    /// `FileSystem.rename` member, which has different, replace-permitting
    /// semantics and stays unported) is written to refuse an existing target: it
    /// catches `FileAlreadyExistsException`. On Linux, though, the JDK implements
    /// `ATOMIC_MOVE` as a bare `rename(2)`, which silently **replaces** an
    /// existing regular-file target, so Flink's checkpoint commit actually
    /// overwrites a pre-existing target file rather than refusing it. Koral
    /// refuses instead, since silently clobbering an already-published checkpoint
    /// file is worse than erroring.
    ///
    /// [`StdFileSystem`] uses a hard link: `link(from, to)` fails atomically with
    /// `EEXIST` when `to` exists (a dangling symbolic link counts), and the new
    /// name is created before `from` is unlinked, so the target never lacks
    /// content. It needs `from` and `to` on one file system that supports hard
    /// links, and `from` must not be a directory; otherwise the call fails with
    /// the operating system's error and moves nothing, instead of falling back to
    /// a check followed by a rename. If removing `from` fails after the link was
    /// made, the target is already published and the error is returned; the
    /// call finds `to` and `from` naming one file under two entries and, like
    /// `rename(2)`, succeeds and changes nothing; the caller that owns `from`
    /// removes it (see [`LocalFileOperations::is_second_link_of`]).
    fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()>;

    /// Whether `from` and `to` are two different directory entries for one existing
    /// file, which is what an interrupted [`Self::rename_no_replace`] leaves
    /// behind (the new name linked, the old name not yet removed). Missing paths and
    /// platforms without file identity answer `false`.
    fn is_second_link_of(&self, from: &Path, to: &Path) -> bool {
        !same_entry(from, to) && same_file(from, to)
    }

    /// Flink `File.length()`.
    fn file_size(&self, path: &Path) -> io::Result<i64>;

    /// Flink `FileChannel.truncate`.
    fn truncate(&self, path: &Path, length: i64) -> io::Result<()>;

    /// Flink `FileChannel.open(path, WRITE, APPEND)` plus the channel's
    /// starting `position()`: opens an existing file for appending, and
    /// reports the length already on disk, so a resumed write can verify
    /// and extend from the correct offset.
    fn open_for_append(&self, path: &Path) -> io::Result<(Box<dyn FsOutputStream>, i64)>;

    /// Flink `FileSystem.mkdirs`: creates `path` and any missing parent
    /// directories, succeeding (as a no-op) if `path` already exists as a
    /// directory.
    fn mkdirs(&self, path: &Path) -> io::Result<()>;

    /// Flink `FileStatus.isDir()`, reached through `FileSystem.getFileStatus`:
    /// `true` if `path` is a directory, `false` if it is a regular file.
    /// Unlike `exists`, this errors if `path` does not exist at all (the
    /// same `FileNotFoundException` `getFileStatus` throws).
    fn is_dir(&self, path: &Path) -> io::Result<bool>;

    /// Flink `FileSystem.delete` for a directory (the single-file `delete`
    /// above never handles directories). `recursive = false` fails if the
    /// directory is not empty, matching Flink's own `LocalFileOperations.delete`
    /// in that mode; `recursive = true` always removes the directory and
    /// everything in it. A missing directory is not an error either way
    /// (Flink's own `delete` returns `false`, with no exception, for a
    /// path that does not exist, and both of its only two callers here --
    /// a failed checkpoint's and a completed checkpoint's disposal --
    /// ignore that return value), so disposing an already-disposed or
    /// never-created location stays a silent, idempotent no-op.
    fn delete_directory(&self, path: &Path, recursive: bool) -> io::Result<()>;
}

/// Flink's local `FileSystem`: the one production implementation, a thin
/// wrapper over `std::fs`.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdFileSystem;

/// Whether both paths resolve to the same directory entry once `.`, `..` and
/// symbolic links are resolved.
fn same_entry(left: &Path, right: &Path) -> bool {
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

/// Whether both paths name one existing file (same device and inode).
#[cfg(unix)]
fn same_file(left: &Path, right: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (
        std::fs::symlink_metadata(left),
        std::fs::symlink_metadata(right),
    ) {
        (Ok(left), Ok(right)) => left.dev() == right.dev() && left.ino() == right.ino(),
        _ => false,
    }
}

#[cfg(not(unix))]
fn same_file(_left: &Path, _right: &Path) -> bool {
    false
}

impl LocalFileOperations for StdFileSystem {
    fn create(&self, path: &Path, mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
        // Flink's `LocalFileOperations.create` always `mkdirs` the parent first;
        // a missing parent directory is not an error here either.
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut options = OpenOptions::new();
        options.write(true);
        match mode {
            WriteMode::NoOverwrite => options.create_new(true),
            WriteMode::Overwrite => options.create(true).truncate(true),
        };
        let file = options.open(path)?;
        Ok(Box::new(StdOutputStream { file, written: 0 }))
    }

    fn open(&self, path: &Path) -> io::Result<Box<dyn StateInputStream>> {
        let file = std::fs::File::open(path)?;
        Ok(Box::new(StdInputStream { file, position: 0 }))
    }

    fn delete(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        // Flink's `File.exists()` returns a plain `bool`, swallowing any
        // stat error (for example a permission error on a parent
        // directory) as "does not exist"; `Path::exists` has the same
        // swallow-errors behaviour, unlike `try_exists`.
        Ok(path.exists())
    }

    fn rename_no_replace(&self, from: &Path, to: &Path) -> io::Result<()> {
        match std::fs::hard_link(from, to) {
            Ok(()) => std::fs::remove_file(from),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                // `rename(2)` and Java's `Files.move` succeed and do nothing when
                // both names resolve to one existing file: the same directory entry
                // (the same path, `dir/./p`, or a symbolic link that resolves to
                // the other name) or two entries for one file (hard links).
                if same_entry(from, to) || same_file(from, to) {
                    return Ok(());
                }
                Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("Target file already exists: {}", to.display()),
                ))
            }
            Err(error) => Err(error),
        }
    }

    fn file_size(&self, path: &Path) -> io::Result<i64> {
        let len = std::fs::metadata(path)?.len();
        i64::try_from(len)
            .map_err(|_| io::Error::other(format!("file size {len} exceeds the i64 field")))
    }

    fn truncate(&self, path: &Path, length: i64) -> io::Result<()> {
        let length = u64::try_from(length)
            .map_err(|_| io::Error::other(format!("invalid truncate length {length}")))?;
        let file = OpenOptions::new().write(true).open(path)?;
        // Flink's `FileChannel.truncate(size)` only ever shrinks: "If the
        // given size is greater than or equal to the file's current size
        // then the file is not modified." `File::set_len` instead
        // zero-extends a file shorter than `length`, so this checks first
        // and leaves a file at or above `length` untouched, rather than
        // padding it.
        if file.metadata()?.len() > length {
            file.set_len(length)
        } else {
            Ok(())
        }
    }

    fn open_for_append(&self, path: &Path) -> io::Result<(Box<dyn FsOutputStream>, i64)> {
        let file = OpenOptions::new().append(true).open(path)?;
        let len = file.metadata()?.len();
        let written = i64::try_from(len)
            .map_err(|_| io::Error::other(format!("file size {len} exceeds the i64 field")))?;
        Ok((Box::new(StdOutputStream { file, written }), written))
    }

    fn mkdirs(&self, path: &Path) -> io::Result<()> {
        std::fs::create_dir_all(path)
    }

    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        Ok(std::fs::metadata(path)?.is_dir())
    }

    fn delete_directory(&self, path: &Path, recursive: bool) -> io::Result<()> {
        let result = if recursive {
            std::fs::remove_dir_all(path)
        } else {
            std::fs::remove_dir(path)
        };
        match result {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }
}

struct StdOutputStream {
    file: std::fs::File,
    written: i64,
}

impl io::Write for StdOutputStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.file.write(buf)?;
        self.written += written as i64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl FsOutputStream for StdOutputStream {
    fn pos(&self) -> io::Result<i64> {
        Ok(self.written)
    }

    fn sync(&self) -> io::Result<()> {
        // Flink's `LocalDataOutputStream.sync` calls `FileDescriptor.sync`
        // (fsync, data and metadata); `sync_all` matches that, `sync_data`
        // (fdatasync) would be a weaker guarantee.
        self.file.sync_all()
    }

    fn close(self: Box<Self>) -> io::Result<()> {
        Ok(())
    }
}

struct StdInputStream {
    file: std::fs::File,
    position: i64,
}

impl io::Read for StdInputStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.file.read(buf)?;
        self.position += read as i64;
        Ok(read)
    }
}

impl StateInputStream for StdInputStream {
    fn seek_to(&mut self, desired: i64) -> io::Result<()> {
        let offset =
            u64::try_from(desired).map_err(|_| io::Error::other("position out of bounds"))?;
        self.file.seek(io::SeekFrom::Start(offset))?;
        self.position = desired;
        Ok(())
    }

    fn pos(&self) -> i64 {
        self.position
    }
}
