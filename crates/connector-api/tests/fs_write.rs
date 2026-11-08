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

//! Flink's `AbstractRecoverableWriterTest` (through `LocalFileSystemRecoverableWriterTest`) and the
//! write-side cases of `LocalFileSystemTest`, run on the local file system through the
//! `FileSystem` and `RecoverableWriter` traits.

use koral_connector_api::fs::{
    CommitRecoverable, FileSystem, Path, RecoverableFsDataOutputStream, RecoverableWriter,
    ResumeRecoverable, WriteMode,
};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::Arc;

const TEST_DATA1: &str = "THIS IS A TEST 1.";
const TEST_DATA2: &str = "THIS IS A TEST 2.";
const TEST_DATA3: &str = "THIS IS A TEST 3.";

fn local() -> Arc<dyn FileSystem> {
    <dyn FileSystem>::get_local_file_system()
}

fn path_of(file: &std::path::Path) -> Path {
    Path::from_local_file(file).unwrap()
}

/// The names and contents of the files directly in `directory`.
fn file_content_by_name(directory: &Path) -> BTreeMap<String, String> {
    let mut contents = BTreeMap::new();
    for status in local().list_status(directory).unwrap().unwrap() {
        let mut bytes = Vec::new();
        local()
            .open(status.get_path())
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        contents.insert(
            status.get_path().get_name().to_owned(),
            String::from_utf8(bytes).unwrap(),
        );
    }
    contents
}

struct Fixture {
    _root: tempfile::TempDir,
    base: Path,
}

fn prepare() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let base = Path::with_child(&path_of(root.path()), "case").unwrap();
    assert!(local().mkdirs(&base).unwrap());
    Fixture { _root: root, base }
}

fn writer() -> Arc<dyn RecoverableWriter> {
    local().create_recoverable_writer().unwrap()
}

fn write(stream: &mut dyn RecoverableFsDataOutputStream, text: &str) {
    stream.write_all(text.as_bytes()).unwrap();
}

#[test]
fn close_with_no_data() {
    let fixture = prepare();
    let path = Path::with_child(&fixture.base, "part-0").unwrap();
    let stream = writer().open(&path).unwrap();
    for (name, content) in file_content_by_name(&fixture.base) {
        assert!(name.starts_with(".part-0.inprogress."), "{name}");
        assert_eq!(content, "");
    }
    stream.close_for_commit().unwrap().commit().unwrap();
    let files = file_content_by_name(&fixture.base);
    assert_eq!(
        files,
        BTreeMap::from([("part-0".to_owned(), String::new())])
    );
}

#[test]
fn commit_after_normal_close() {
    let fixture = prepare();
    let path = Path::with_child(&fixture.base, "part-0").unwrap();
    let mut stream = writer().open(&path).unwrap();
    write(stream.as_mut(), TEST_DATA1);
    stream.close_for_commit().unwrap().commit().unwrap();
    assert_eq!(
        file_content_by_name(&fixture.base),
        BTreeMap::from([("part-0".to_owned(), TEST_DATA1.to_owned())])
    );
}

#[test]
fn commit_after_persist() {
    let fixture = prepare();
    let path = Path::with_child(&fixture.base, "part-0").unwrap();
    let mut stream = writer().open(&path).unwrap();
    write(stream.as_mut(), TEST_DATA1);
    stream.persist().unwrap();
    write(stream.as_mut(), TEST_DATA2);
    stream.close_for_commit().unwrap().commit().unwrap();
    assert_eq!(
        file_content_by_name(&fixture.base),
        BTreeMap::from([("part-0".to_owned(), format!("{TEST_DATA1}{TEST_DATA2}"))])
    );
}

/// `testResumeAfterMultiplePersist`: persists after nothing, after data, twice in a row and
/// after more data; the chosen one is serialized, deserialized by another writer and resumed.
fn resume_after_multiple_persist(
    persist_name: &str,
    expected_post_recovery: &str,
    expected_final: &str,
) {
    let fixture = prepare();
    let path = Path::with_child(&fixture.base, "part-0").unwrap();
    let init_writer = writer();
    let mut recoverables: BTreeMap<&str, Arc<dyn ResumeRecoverable>> = BTreeMap::new();
    let mut stream = init_writer.open(&path).unwrap();
    recoverables.insert("EMPTY", stream.persist().unwrap());
    write(stream.as_mut(), TEST_DATA1);
    recoverables.insert("INTERM-STATE", stream.persist().unwrap());
    recoverables.insert("INTERM-IMEDIATE", stream.persist().unwrap());
    write(stream.as_mut(), TEST_DATA2);
    recoverables.insert("FINAL", stream.persist().unwrap());
    stream.close().unwrap();

    let serializer = init_writer.get_resume_recoverable_serializer();
    let serialized = serializer.serialize(&recoverables[persist_name]).unwrap();
    // A new writer, so that no state of the first one leaks in.
    let new_writer = writer();
    let deserializer = new_writer.get_resume_recoverable_serializer();
    let recovered = deserializer
        .deserialize(serializer.version(), &serialized)
        .unwrap();

    let mut recovered_stream = new_writer.recover(recovered.as_ref()).unwrap();
    // The data is truncated to the persisted offset.
    let files = file_content_by_name(&fixture.base);
    assert_eq!(files.len(), 1);
    for (name, content) in files {
        assert!(name.starts_with(".part-0.inprogress."), "{name}");
        assert_eq!(content, expected_post_recovery);
    }
    write(recovered_stream.as_mut(), TEST_DATA3);
    recovered_stream
        .close_for_commit()
        .unwrap()
        .commit()
        .unwrap();
    assert_eq!(
        file_content_by_name(&fixture.base),
        BTreeMap::from([("part-0".to_owned(), expected_final.to_owned())])
    );
}

#[test]
fn recover_with_empty_state() {
    resume_after_multiple_persist("EMPTY", "", TEST_DATA3);
}

#[test]
fn recover_with_state() {
    resume_after_multiple_persist(
        "INTERM-STATE",
        TEST_DATA1,
        &format!("{TEST_DATA1}{TEST_DATA3}"),
    );
}

#[test]
fn recover_from_interm_without_additional_state() {
    resume_after_multiple_persist(
        "INTERM-IMEDIATE",
        TEST_DATA1,
        &format!("{TEST_DATA1}{TEST_DATA3}"),
    );
}

#[test]
fn recover_after_multiple_persists_state() {
    resume_after_multiple_persist(
        "FINAL",
        &format!("{TEST_DATA1}{TEST_DATA2}"),
        &format!("{TEST_DATA1}{TEST_DATA2}{TEST_DATA3}"),
    );
}

#[test]
fn commit_after_recovery() {
    let fixture = prepare();
    let path = Path::with_child(&fixture.base, "part-0").unwrap();
    let init_writer = writer();
    let mut stream = init_writer.open(&path).unwrap();
    write(stream.as_mut(), TEST_DATA1);
    stream.persist().unwrap();
    stream.persist().unwrap();
    write(stream.as_mut(), TEST_DATA2);
    let recoverable = stream.close_for_commit().unwrap().get_recoverable();

    let serializer = init_writer.get_commit_recoverable_serializer();
    let serialized = serializer.serialize(&recoverable).unwrap();
    let new_writer = writer();
    let deserializer = new_writer.get_commit_recoverable_serializer();
    let recovered: Arc<dyn CommitRecoverable> = deserializer
        .deserialize(deserializer.version(), &serialized)
        .unwrap();
    new_writer
        .recover_for_commit(recovered.as_ref())
        .unwrap()
        .commit_after_recovery()
        .unwrap();
    assert_eq!(
        file_content_by_name(&fixture.base),
        BTreeMap::from([("part-0".to_owned(), format!("{TEST_DATA1}{TEST_DATA2}"))])
    );
}

// `testExceptionWritingAfterCloseForCommit` is not ported: `close_for_commit` takes the stream
// by value, so a write after it does not compile (see the deviations of the local writer).

#[test]
fn resume_after_commit() {
    let fixture = prepare();
    let path = Path::with_child(&fixture.base, "part-0").unwrap();
    let writer = writer();
    let mut stream = writer.open(&path).unwrap();
    write(stream.as_mut(), TEST_DATA1);
    let recoverable = stream.persist().unwrap();
    write(stream.as_mut(), TEST_DATA2);
    stream.close_for_commit().unwrap().commit().unwrap();
    // The file is already committed.
    assert!(writer.recover(recoverable.as_ref()).is_err());
}

#[test]
fn resume_with_wrong_offset() {
    let fixture = prepare();
    let path = Path::with_child(&fixture.base, "part-0").unwrap();
    let writer = writer();
    let mut stream = writer.open(&path).unwrap();
    write(stream.as_mut(), TEST_DATA1);
    let recoverable1 = stream.persist().unwrap();
    write(stream.as_mut(), TEST_DATA2);
    let recoverable2 = stream.persist().unwrap();
    write(stream.as_mut(), TEST_DATA3);
    stream.close().unwrap();
    let _resumed = writer.recover(recoverable1.as_ref()).unwrap();
    // The file was truncated to the first offset, so the second is missing data.
    assert!(writer.recover(recoverable2.as_ref()).is_err());
}

#[test]
fn a_recoverable_of_another_writer_is_refused() {
    #[derive(Debug)]
    struct Foreign;
    impl CommitRecoverable for Foreign {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn equals(&self, _other: &dyn CommitRecoverable) -> bool {
            false
        }
    }
    let refused = std::panic::catch_unwind(|| {
        let _ = writer().recover_for_commit(&Foreign);
    });
    assert!(refused.is_err());
}

// ---- LocalFileSystemTest ----

#[test]
fn local_filesystem_creates_lists_and_deletes() {
    let root = tempfile::tempdir().unwrap();
    let tempdir = root.path().join("dir");
    let testfile1 = tempdir.join("one");
    let testfile2 = tempdir.join("two");
    let (dir_path, path1, path2) = (path_of(&tempdir), path_of(&testfile1), path_of(&testfile2));
    let lfs = local();

    assert!(!lfs.exists(&dir_path).unwrap());
    std::fs::create_dir_all(&tempdir).unwrap();
    assert!(lfs.exists(&dir_path).unwrap());
    assert!(lfs.get_file_status(&dir_path).unwrap().is_dir());
    assert!(lfs.list_status(&dir_path).unwrap().unwrap().is_empty());

    lfs.delete(&dir_path, true).unwrap();
    assert!(!lfs.exists(&dir_path).unwrap());
    assert!(!tempdir.exists());

    lfs.mkdirs(&dir_path).unwrap();
    assert!(tempdir.exists());

    let mut output1 = lfs.create(&path1, WriteMode::NoOverwrite).unwrap();
    std::fs::File::create_new(&testfile2).unwrap();
    assert!(testfile1.exists());
    assert!(lfs.exists(&path2).unwrap());

    let bytes = [1u8, 2, 3, 4, 5];
    output1.write_all(&bytes).unwrap();
    output1.close().unwrap();
    assert_eq!(std::fs::metadata(&testfile1).unwrap().len(), 5);
    assert_eq!(std::fs::read(&testfile1).unwrap(), bytes);
    assert_eq!(lfs.get_file_status(&path1).unwrap().get_len(), 5);
    assert_eq!(lfs.list_status(&path1).unwrap().unwrap()[0].get_len(), 5);

    std::fs::write(&testfile2, bytes).unwrap();
    let mut read = [0u8; 5];
    lfs.open(&path2).unwrap().read_exact(&mut read).unwrap();
    assert_eq!(read, bytes);
    assert_eq!(lfs.list_status(&dir_path).unwrap().unwrap().len(), 2);
    let status = lfs.get_file_status(&path1).unwrap();
    assert_eq!(
        lfs.get_file_block_locations(status.as_ref(), 0, 0)
            .unwrap()
            .len(),
        1
    );

    assert!(lfs.delete(&path1, false).unwrap());
    assert!(lfs.delete(&dir_path, true).unwrap());
    assert!(!tempdir.exists());
}

#[test]
fn rename_path() {
    let root = tempfile::tempdir().unwrap();
    let src_dir = root.path().join("src").join("B");
    std::fs::create_dir_all(&src_dir).unwrap();
    let src_file = src_dir.join("test.csv");
    std::fs::File::create_new(&src_file).unwrap();
    let dest_dir = root.path().join("dst").join("B");
    let dest_file = dest_dir.join("test.csv");
    let fs = local();

    assert!(fs.exists(&path_of(&src_dir)).unwrap());
    assert!(!fs.exists(&path_of(&dest_dir)).unwrap());
    assert!(fs.rename(&path_of(&src_dir), &path_of(&dest_dir)).unwrap());
    assert!(fs.exists(&path_of(&dest_file)).unwrap());
    assert!(!fs.exists(&path_of(&src_dir)).unwrap());

    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::File::create_new(&src_file).unwrap();
    assert!(
        fs.rename(&path_of(&src_file), &path_of(&dest_file))
            .unwrap()
    );
    assert!(!fs.exists(&path_of(&src_file)).unwrap());
    assert!(fs.exists(&path_of(&src_dir)).unwrap());
    assert!(fs.exists(&path_of(&dest_file)).unwrap());
}

#[test]
fn rename_non_existing_file() {
    let root = tempfile::tempdir().unwrap();
    let fs = local();
    let src = path_of(&root.path().join("someFile.txt"));
    let dst = path_of(&root.path().join("target"));
    assert!(!fs.rename(&src, &dst).unwrap());
}

#[test]
fn rename_to_non_empty_target_dir() {
    let fs = local();
    let src_folder = tempfile::tempdir().unwrap();
    let src_file = src_folder.path().join("someFile.txt");
    std::fs::File::create_new(&src_file).unwrap();
    let dst_folder = tempfile::tempdir().unwrap();
    let dst_file = dst_folder.path().join("target");
    std::fs::File::create_new(&dst_file).unwrap();

    assert!(
        !fs.rename(&path_of(src_folder.path()), &path_of(dst_folder.path()))
            .unwrap()
    );
    std::fs::remove_file(&dst_file).unwrap();
    assert!(
        fs.rename(&path_of(src_folder.path()), &path_of(dst_folder.path()))
            .unwrap()
    );
    assert!(dst_folder.path().join("someFile.txt").exists());
}

#[test]
fn concurrent_mkdirs() {
    let fs = local();
    let root = tempfile::tempdir().unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(10));
    let mut targets = Vec::new();
    for index in 0..10 {
        let mut dir = root.path().to_path_buf();
        for depth in 0..10 {
            dir.push(format!("d{depth}"));
        }
        dir.push(format!("t{index}"));
        targets.push(dir);
    }
    let handles: Vec<_> = targets
        .into_iter()
        .map(|target| {
            let (fs, barrier) = (Arc::clone(&fs), Arc::clone(&barrier));
            std::thread::spawn(move || {
                barrier.wait();
                assert!(fs.mkdirs(&path_of(&target)).unwrap());
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
}

#[test]
fn creating_file_in_current_directory_with_relative_path() {
    let fs = local();
    let name = format!(
        "local_fs_test_{}",
        koral_connector_api::util::random_uuid_string()
    );
    let path = Path::new(&name).unwrap();
    let outcome = fs.create(&path, WriteMode::Overwrite);
    for _ in 0..10 {
        if !fs.exists(&path).unwrap() {
            break;
        }
        fs.delete(&path, true).unwrap();
    }
    outcome.unwrap();
}

#[test]
fn mkdirs_fails_for_an_existing_file() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    std::fs::File::create_new(&file).unwrap();
    let error = local().mkdirs(&path_of(&file)).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(local().mkdirs(&path_of(&file.join("below"))).is_err());
}

#[test]
fn create_without_overwrite_refuses_an_existing_file() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    std::fs::write(&file, b"keep").unwrap();
    let path = path_of(&file);
    let error = local().create(&path, WriteMode::NoOverwrite).err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&file).unwrap(), b"keep");
    local().create(&path, WriteMode::Overwrite).unwrap();
    assert_eq!(std::fs::read(&file).unwrap(), b"");
}

#[test]
fn delete_of_a_non_empty_directory_without_recursion_is_an_error() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("dir");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("f"), b"x").unwrap();
    let error = local().delete(&path_of(&dir), false).unwrap_err();
    assert!(error.to_string().ends_with("is not empty"), "{error}");
    assert!(dir.join("f").exists());
    assert!(local().delete(&path_of(&dir), true).unwrap());
}

/// `File.delete` removes a symbolic link and not its target, but `LocalFileSystem.delete(File)`
/// first empties the directory the link points to.
#[cfg(unix)]
#[test]
fn delete_of_a_symbolic_link_to_a_directory_removes_the_link() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("target");
    std::fs::create_dir(&target).unwrap();
    std::fs::write(target.join("file"), b"x").unwrap();
    let empty_target = root.path().join("empty");
    std::fs::create_dir(&empty_target).unwrap();
    let link = root.path().join("link");
    let empty_link = root.path().join("empty-link");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    std::os::unix::fs::symlink(&empty_target, &empty_link).unwrap();

    assert!(local().delete(&path_of(&empty_link), false).unwrap());
    assert!(std::fs::symlink_metadata(&empty_link).is_err());
    assert!(empty_target.is_dir());

    assert!(local().delete(&path_of(&link), true).unwrap());
    assert!(std::fs::symlink_metadata(&link).is_err());
    assert!(target.is_dir());
    assert!(!target.join("file").exists());
}
