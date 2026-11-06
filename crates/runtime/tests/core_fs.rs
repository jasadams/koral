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
// Modified for Koral from flink-core core/fs/{FileSystem,FSDataOutputStream}
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// `LocalFileSystem` is Koral's own small trait, trimmed to four members
// (`create`/`open`/`delete`/`exists`), not a direct Flink class, so there is
// no single pinned test class for it. The closest pinned class is
// `local.LocalFileSystemTest`:
// - testLocalFilesystem exercises exactly those four members (among others
//   this trait does not have: mkdirs, listStatus, getFileStatus,
//   getFileBlockLocations), partly mapped by
//   create_no_overwrite_then_read_back_round_trips and
//   exists_and_delete_agree_with_the_real_file_state.
// - testRenamePath/testRenameNonExistingFile/testRenameFileWithNoAccess/
//   testRenameToNonEmptyTargetDir: skipped; there is no `rename`.
// - testConcurrentMkdirs: skipped; `mkdirs` is an internal step of
//   `create`, not a member of this trait, and this port has no concurrent
//   writers to the same directory in scope.
// - testCreatingFileInCurrentDirectoryWithRelativePath: skipped; Koral uses
//   `std::path::PathBuf` directly, with no relative-path resolution against
//   a working directory.
// - testFlushMethodFailsOnClosedOutputStream and its three siblings
//   (write/int, write/bytes, write/sub-array, getPos): skipped; `FsOutputStream`
//   has no separate `close()` to call before these, matching
//   `FsCheckpointStateOutputStream`'s own lack of one.
// None of its other cases map;
// these tests instead cover the members the file checkpoint stream factory
// calls.

use koral_runtime::core::fs::{LocalFileSystem, StdFileSystem, WriteMode};
use std::io::{Read, Write};

#[test]
fn create_no_overwrite_then_read_back_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;

    let mut output = fs.create(&path, WriteMode::NoOverwrite).unwrap();
    output.write_all(b"hello checkpoint").unwrap();
    output.close().unwrap();

    let mut input = fs.open(&path).unwrap();
    let mut read_back = Vec::new();
    input.read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, b"hello checkpoint");
}

#[test]
fn create_no_overwrite_fails_when_the_file_already_exists() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;

    fs.create(&path, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"first")
        .unwrap();

    assert!(fs.create(&path, WriteMode::NoOverwrite).is_err());
}

#[test]
fn create_overwrite_replaces_existing_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;

    let mut first = fs.create(&path, WriteMode::NoOverwrite).unwrap();
    first.write_all(b"first content").unwrap();
    first.close().unwrap();

    let mut second = fs.create(&path, WriteMode::Overwrite).unwrap();
    second.write_all(b"ab").unwrap();
    second.close().unwrap();

    let mut input = fs.open(&path).unwrap();
    let mut read_back = Vec::new();
    input.read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, b"ab");
}

#[test]
fn exists_and_delete_agree_with_the_real_file_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;

    assert!(!fs.exists(&path).unwrap());

    fs.create(&path, WriteMode::NoOverwrite)
        .unwrap()
        .close()
        .unwrap();
    assert!(fs.exists(&path).unwrap());

    fs.delete(&path).unwrap();
    assert!(!fs.exists(&path).unwrap());
    assert!(fs.delete(&path).is_err(), "deleting twice is an error");
}

#[test]
fn the_output_streams_position_tracks_bytes_written_across_calls() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;
    let mut output = fs.create(&path, WriteMode::NoOverwrite).unwrap();

    assert_eq!(output.pos().unwrap(), 0);
    output.write_all(b"abc").unwrap();
    assert_eq!(output.pos().unwrap(), 3);
    output.write_all(b"de").unwrap();
    assert_eq!(output.pos().unwrap(), 5);
    output.sync().unwrap();
    output.close().unwrap();
}

// `rename`/`file_size`/`truncate`/`open_for_append` are not a port of
// `FileSystem.rename`/`File.length`/`FileChannel.truncate` as general,
// directly exposed `FileSystem` members (`FileSystem.rename` itself stays
// unported, per the mapping comment above; nothing in this port's scope
// calls it). They model the specific, narrower primitives
// `LocalRecoverableFsDataOutputStream`'s committer and resume path inline
// directly (`java.nio.file.Files.move(..., ATOMIC_MOVE)`,
// `FileChannel.truncate`, `FileChannel.open(..., APPEND)`), not reached
// through Flink's own `FileSystem` interface either.

#[test]
fn rename_moves_the_file_and_refuses_to_replace_an_existing_target() {
    let dir = tempfile::tempdir().unwrap();
    let from = dir.path().join("from");
    let to = dir.path().join("to");
    let fs = StdFileSystem;
    fs.create(&from, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"payload")
        .unwrap();

    fs.rename(&from, &to).unwrap();
    assert!(!from.exists());
    let mut read_back = Vec::new();
    fs.open(&to).unwrap().read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, b"payload");

    // A second file renamed onto the same, now-existing target must be
    // refused, not silently overwrite it.
    fs.create(&from, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"other")
        .unwrap();
    let error = fs.rename(&from, &to).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    // The target is untouched, and the source was not consumed by the
    // failed attempt.
    let mut unchanged = Vec::new();
    fs.open(&to).unwrap().read_to_end(&mut unchanged).unwrap();
    assert_eq!(unchanged, b"payload");
    assert!(from.exists());
}

#[test]
fn rename_of_a_missing_source_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let fs = StdFileSystem;
    assert!(
        fs.rename(&dir.path().join("missing"), &dir.path().join("to"))
            .is_err()
    );
}

#[test]
fn file_size_matches_the_bytes_written() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;
    fs.create(&path, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"0123456789")
        .unwrap();
    assert_eq!(fs.file_size(&path).unwrap(), 10);
}

#[test]
fn truncate_shortens_a_file_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;
    fs.create(&path, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"0123456789")
        .unwrap();

    fs.truncate(&path, 4).unwrap();
    assert_eq!(fs.file_size(&path).unwrap(), 4);
    let mut read_back = Vec::new();
    fs.open(&path).unwrap().read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, b"0123");
}

/// Flink's `FileChannel.truncate(size)` never extends a file: a size at
/// or above the current length leaves it unmodified. `File::set_len`
/// would otherwise zero-extend it, which must not happen here.
#[test]
fn truncate_never_extends_a_shorter_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;
    fs.create(&path, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"0123")
        .unwrap();

    // Requesting a length greater than the current size must be a no-op.
    fs.truncate(&path, 10).unwrap();
    assert_eq!(fs.file_size(&path).unwrap(), 4);
    let mut read_back = Vec::new();
    fs.open(&path).unwrap().read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, b"0123");

    // Requesting exactly the current length must also be a no-op.
    fs.truncate(&path, 4).unwrap();
    assert_eq!(fs.file_size(&path).unwrap(), 4);
}

#[test]
fn open_for_append_reports_the_existing_length_and_appends_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;
    fs.create(&path, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"0123")
        .unwrap();

    let (mut output, starting_length) = fs.open_for_append(&path).unwrap();
    assert_eq!(starting_length, 4);
    assert_eq!(output.pos().unwrap(), 4);
    output.write_all(b"45").unwrap();
    assert_eq!(output.pos().unwrap(), 6);
    output.close().unwrap();

    let mut read_back = Vec::new();
    fs.open(&path).unwrap().read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, b"012345");
}

#[test]
fn the_input_streams_position_tracks_seeks_and_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state");
    let fs = StdFileSystem;
    fs.create(&path, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"0123456789")
        .unwrap();

    let mut input = fs.open(&path).unwrap();
    assert_eq!(input.pos(), 0);

    let mut buffer = [0u8; 3];
    input.read_exact(&mut buffer).unwrap();
    assert_eq!(&buffer, b"012");
    assert_eq!(input.pos(), 3);

    input.seek_to(7).unwrap();
    assert_eq!(input.pos(), 7);
    input.read_exact(&mut buffer).unwrap();
    assert_eq!(&buffer, b"789");

    assert!(input.seek_to(-1).is_err());
}

/// Flink's `LocalFileSystem.create` always `mkdirs` the parent first.
#[test]
fn create_makes_missing_parent_directories() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a").join("b").join("state");
    let fs = StdFileSystem;

    let mut output = fs.create(&path, WriteMode::NoOverwrite).unwrap();
    output.write_all(b"nested").unwrap();
    output.close().unwrap();

    let mut input = fs.open(&path).unwrap();
    let mut read_back = Vec::new();
    input.read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, b"nested");
}

#[test]
fn opening_a_missing_file_fails() {
    let dir = tempfile::tempdir().unwrap();
    let fs = StdFileSystem;
    assert!(fs.open(&dir.path().join("missing")).is_err());
}

/// Flink's `LocalFileSystem.mkdirs`: creates missing parents too, and is
/// a no-op (not an error) if the directory already exists.
#[test]
fn mkdirs_creates_missing_parents_and_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a").join("b");
    let fs = StdFileSystem;

    fs.mkdirs(&path).unwrap();
    assert!(path.is_dir());
    fs.mkdirs(&path).unwrap();
    assert!(path.is_dir());
}

#[test]
fn is_dir_distinguishes_a_file_from_a_directory() {
    let dir = tempfile::tempdir().unwrap();
    let file_path = dir.path().join("a-file");
    std::fs::write(&file_path, b"x").unwrap();
    let fs = StdFileSystem;

    assert!(fs.is_dir(dir.path()).unwrap());
    assert!(!fs.is_dir(&file_path).unwrap());
    assert!(fs.is_dir(&dir.path().join("missing")).is_err());
}

/// Flink's `LocalFileSystem.delete(path, recursive)` on a directory:
/// `recursive = true` removes everything in it; `recursive = false`
/// fails if it is not empty, and succeeds (removing it) if it is.
#[test]
fn delete_directory_recursive_removes_everything() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target");
    std::fs::create_dir_all(target.join("nested")).unwrap();
    std::fs::write(target.join("file"), b"x").unwrap();
    let fs = StdFileSystem;

    fs.delete_directory(&target, true).unwrap();
    assert!(!target.exists());
}

#[test]
fn delete_directory_non_recursive_fails_loudly_if_not_empty_else_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target");
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join("file"), b"x").unwrap();
    let fs = StdFileSystem;

    assert!(fs.delete_directory(&target, false).is_err());
    assert!(target.exists());

    std::fs::remove_file(target.join("file")).unwrap();
    fs.delete_directory(&target, false).unwrap();
    assert!(!target.exists());
}

/// Flink's own `delete` returns `false`, with no exception, for a path
/// that does not exist; both of `delete_directory`'s only two callers
/// (a failed checkpoint's and a completed checkpoint's disposal) ignore
/// that return value, so disposing an already-gone directory must stay a
/// silent no-op here too, for both recursion modes.
#[test]
fn delete_directory_on_a_missing_path_is_a_silent_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("never-existed");
    let fs = StdFileSystem;

    fs.delete_directory(&missing, true).unwrap();
    fs.delete_directory(&missing, false).unwrap();
}
