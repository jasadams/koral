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

//! A part file's bulk writer and its stream, as a test drives them.

use koral_connector_api::fs::{
    FsOutputStream, LocalFileOperations, LocalRecoverableWriter, Path, RecoverableWriter,
    StateInputStream, StdFileSystem, WriteMode,
};
use koral_connector_files::sink::filesystem::{
    BucketWriter, BulkBucketWriter, BulkWriter, BulkWriterFactory, InProgressFileWriter,
    PartOutputStream,
};
use koral_format_csv::{CsvBulkWriter, CsvBulkWriterFactory};
use koral_table_factory::data::GenericRowData;
use std::any::Any;
use std::cell::RefCell;
use std::io;
use std::sync::{Arc, Mutex};

thread_local! {
    static PROBE: RefCell<Option<Box<dyn Any>>> = const { RefCell::new(None) };
}

/// Keeps the writer a part file creates, so the test can drive it and read the stream.
struct ProbeFactory<W, F> {
    make: F,
    writer: std::marker::PhantomData<fn() -> W>,
}

struct Idle;

impl BulkWriter<GenericRowData> for Idle {
    fn add_element(&mut self, _: &GenericRowData) -> io::Result<()> {
        Ok(())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn finish(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<W: 'static, F: Fn(PartOutputStream) -> W + Send + Sync> BulkWriterFactory<GenericRowData>
    for ProbeFactory<W, F>
{
    fn create(&self, out: PartOutputStream) -> io::Result<Box<dyn BulkWriter<GenericRowData>>> {
        let writer = (self.make)(out.clone());
        PROBE.with(|p| *p.borrow_mut() = Some(Box::new((out, writer))));
        Ok(Box::new(Idle))
    }
}

/// A new in-progress part file in a temporary directory, with a writer over its stream.
pub struct OpenPart<W> {
    pub dir: tempfile::TempDir,
    pub part: Box<dyn InProgressFileWriter<GenericRowData, String>>,
    pub stream: PartOutputStream,
    pub writer: W,
}

fn open_with<W: 'static>(
    make: impl Fn(PartOutputStream) -> W + Send + Sync + 'static,
) -> OpenPart<W> {
    open_on(Arc::new(StdFileSystem), make)
}

fn open_on<W: 'static>(
    files: Arc<dyn LocalFileOperations>,
    make: impl Fn(PartOutputStream) -> W + Send + Sync + 'static,
) -> OpenPart<W> {
    let dir = tempfile::tempdir().unwrap();
    let path = Path::from_local_file(&dir.path().join("part")).unwrap();
    let recoverable: Arc<dyn RecoverableWriter> = Arc::new(LocalRecoverableWriter::new(files));
    let bucket_writer: BulkBucketWriter<GenericRowData, String> = BulkBucketWriter::new(
        recoverable,
        Arc::new(ProbeFactory {
            make,
            writer: std::marker::PhantomData,
        }),
    );
    let part = bucket_writer
        .open_new_in_progress_file(&"b".to_owned(), &path, 0)
        .unwrap();
    let probe = PROBE.with(|p| p.borrow_mut().take().unwrap());
    let (stream, writer) = *probe.downcast::<(PartOutputStream, W)>().unwrap();
    OpenPart {
        dir,
        part,
        stream,
        writer,
    }
}

/// The writer `factory` creates, as the concrete writer.
#[allow(dead_code)] // each test binary uses some of the openers
pub fn open_part(factory: CsvBulkWriterFactory) -> OpenPart<CsvBulkWriter> {
    open_with(move |out| factory.create_writer(out))
}

/// The writer a `BulkWriter.Factory` creates.
#[allow(dead_code)] // each test binary uses some of the openers
pub fn open_dyn_part(
    factory: Arc<dyn BulkWriterFactory<GenericRowData>>,
) -> OpenPart<Box<dyn BulkWriter<GenericRowData>>> {
    open_with(move |out| factory.create(out).unwrap())
}

impl<W> OpenPart<W> {
    /// The bytes of the files in the directory.
    pub fn bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        for entry in std::fs::read_dir(self.dir.path()).unwrap() {
            bytes.extend(std::fs::read(entry.unwrap().path()).unwrap_or_default());
        }
        bytes
    }
}

/// The calls that reach the file stream: `write:<bytes>`, `flush` and `sync`.
pub type Calls = Arc<Mutex<Vec<String>>>;

struct Recording {
    inner: Box<dyn FsOutputStream>,
    calls: Calls,
}

impl io::Write for Recording {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buffer)?;
        self.calls.lock().unwrap().push(format!("write:{n}"));
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.calls.lock().unwrap().push("flush".to_owned());
        self.inner.flush()
    }
}

impl FsOutputStream for Recording {
    fn pos(&self) -> io::Result<i64> {
        self.inner.pos()
    }

    fn sync(&self) -> io::Result<()> {
        self.calls.lock().unwrap().push("sync".to_owned());
        self.inner.sync()
    }

    fn close(self: Box<Self>) -> io::Result<()> {
        self.inner.close()
    }
}

/// The local file system, with the calls on the streams it creates recorded.
struct RecordingFs {
    calls: Calls,
}

impl LocalFileOperations for RecordingFs {
    fn create(
        &self,
        path: &std::path::Path,
        mode: WriteMode,
    ) -> io::Result<Box<dyn FsOutputStream>> {
        Ok(Box::new(Recording {
            inner: StdFileSystem.create(path, mode)?,
            calls: self.calls.clone(),
        }))
    }
    fn open(&self, path: &std::path::Path) -> io::Result<Box<dyn StateInputStream>> {
        StdFileSystem.open(path)
    }
    fn delete(&self, path: &std::path::Path) -> io::Result<()> {
        StdFileSystem.delete(path)
    }
    fn exists(&self, path: &std::path::Path) -> io::Result<bool> {
        StdFileSystem.exists(path)
    }
    fn rename_no_replace(&self, from: &std::path::Path, to: &std::path::Path) -> io::Result<()> {
        StdFileSystem.rename_no_replace(from, to)
    }
    fn file_size(&self, path: &std::path::Path) -> io::Result<i64> {
        StdFileSystem.file_size(path)
    }
    fn truncate(&self, path: &std::path::Path, length: i64) -> io::Result<()> {
        StdFileSystem.truncate(path, length)
    }
    fn open_for_append(
        &self,
        path: &std::path::Path,
    ) -> io::Result<(Box<dyn FsOutputStream>, i64)> {
        let (inner, size) = StdFileSystem.open_for_append(path)?;
        Ok((
            Box::new(Recording {
                inner,
                calls: self.calls.clone(),
            }),
            size,
        ))
    }
    fn mkdirs(&self, path: &std::path::Path) -> io::Result<()> {
        StdFileSystem.mkdirs(path)
    }
    fn is_dir(&self, path: &std::path::Path) -> io::Result<bool> {
        StdFileSystem.is_dir(path)
    }
    fn delete_directory(&self, path: &std::path::Path, recursive: bool) -> io::Result<()> {
        StdFileSystem.delete_directory(path, recursive)
    }
}

/// Like [`open_dyn_part`], on a file system that records the calls on the file's stream.
#[allow(dead_code)] // each test binary uses some of the openers
pub fn open_recorded_part(
    factory: Arc<dyn BulkWriterFactory<GenericRowData>>,
) -> (OpenPart<Box<dyn BulkWriter<GenericRowData>>>, Calls) {
    let calls: Calls = Arc::new(Mutex::new(Vec::new()));
    let files = Arc::new(RecordingFs {
        calls: calls.clone(),
    });
    let open = open_on(files, move |out| factory.create(out).unwrap());
    (open, calls)
}
