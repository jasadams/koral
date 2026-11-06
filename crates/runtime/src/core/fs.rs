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
// {FileSystem,FSDataOutputStream,FSDataInputStream}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! A small internal local file-system abstraction, trimmed to the members
//! the ported file-stream code calls.
//!
//! Flink's `FileSystem` is a pluggable, scheme-keyed abstraction resolved
//! through a static registry (`FileSystem.get(URI)`), supporting many
//! backends. Koral supports only the local file system (a Koral decision
//! recorded in docs/flink-port.md), so this is one small trait with one
//! production implementation (`StdFileSystem`, a thin wrapper over
//! `std::fs`) injected where Flink resolves a `FileSystem` from a path,
//! rather than a registry.

use crate::state::StateInputStream;
use std::fs::OpenOptions;
use std::io::{self, Seek};
use std::path::Path;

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

/// Flink `FileSystem`, trimmed to the members the file checkpoint stream
/// factory and its output stream call.
pub trait LocalFileSystem: Send + Sync {
    /// Flink `FileSystem.create`.
    fn create(&self, path: &Path, mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>>;

    /// Flink `FileSystem.open`.
    fn open(&self, path: &Path) -> io::Result<Box<dyn StateInputStream>>;

    /// Flink `FileSystem.delete` for a single file; this port never deletes
    /// a directory through this trait, so there is no recursive flag.
    fn delete(&self, path: &Path) -> io::Result<()>;

    /// Flink `FileSystem.exists`.
    fn exists(&self, path: &Path) -> io::Result<bool>;
}

/// Flink's local `FileSystem`: the one production implementation, a thin
/// wrapper over `std::fs`.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdFileSystem;

impl LocalFileSystem for StdFileSystem {
    fn create(&self, path: &Path, mode: WriteMode) -> io::Result<Box<dyn FsOutputStream>> {
        // Flink's `LocalFileSystem.create` always `mkdirs` the parent first;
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
