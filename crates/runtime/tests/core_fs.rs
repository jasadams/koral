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
//   testRenameToNonEmptyTargetDir: skipped; there is no general `rename`
//   (`rename_no_replace` has its own tests below).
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

// `rename_no_replace`/`file_size`/`truncate`/`open_for_append` are not a port of
// `FileSystem.rename`/`File.length`/`FileChannel.truncate` as general,
// directly exposed `FileSystem` members (`FileSystem.rename` itself stays
// unported, per the mapping comment above; nothing in this port's scope
// calls it). They model the specific, narrower primitives
// `LocalRecoverableFsDataOutputStream`'s committer and resume path inline
// directly (`java.nio.file.Files.move(..., ATOMIC_MOVE)`,
// `FileChannel.truncate`, `FileChannel.open(..., APPEND)`), not reached
// through Flink's own `FileSystem` interface either.

#[test]
fn rename_no_replace_moves_the_file_and_refuses_to_replace_an_existing_target() {
    let dir = tempfile::tempdir().unwrap();
    let from = dir.path().join("from");
    let to = dir.path().join("to");
    let fs = StdFileSystem;
    fs.create(&from, WriteMode::NoOverwrite)
        .unwrap()
        .write_all(b"payload")
        .unwrap();

    fs.rename_no_replace(&from, &to).unwrap();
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
    let error = fs.rename_no_replace(&from, &to).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    // The target is untouched, and the source was not consumed by the
    // failed attempt.
    let mut unchanged = Vec::new();
    fs.open(&to).unwrap().read_to_end(&mut unchanged).unwrap();
    assert_eq!(unchanged, b"payload");
    assert!(from.exists());
}

#[test]
fn rename_no_replace_of_a_missing_source_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let fs = StdFileSystem;
    assert!(
        fs.rename_no_replace(&dir.path().join("missing"), &dir.path().join("to"))
            .is_err()
    );
}

#[test]
fn rename_no_replace_error_text_names_the_target() {
    let dir = tempfile::tempdir().unwrap();
    let (from, to) = (dir.path().join("from"), dir.path().join("to"));
    std::fs::write(&from, b"a").unwrap();
    std::fs::write(&to, b"b").unwrap();
    let error = StdFileSystem.rename_no_replace(&from, &to).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(
        error.to_string(),
        format!("Target file already exists: {}", to.display())
    );
}

/// Whatever exists at the target blocks the move: a directory, a symbolic link to
/// a file, and a dangling symbolic link (which `exists` reports as absent).
#[test]
#[cfg(unix)]
fn rename_no_replace_refuses_every_kind_of_existing_target() {
    let dir = tempfile::tempdir().unwrap();
    let from = dir.path().join("from");
    std::fs::write(&from, b"payload").unwrap();

    let directory = dir.path().join("directory");
    std::fs::create_dir(&directory).unwrap();
    let file = dir.path().join("file");
    std::fs::write(&file, b"keep").unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&file, &link).unwrap();
    let dangling = dir.path().join("dangling");
    std::os::unix::fs::symlink(dir.path().join("nowhere"), &dangling).unwrap();
    assert!(!StdFileSystem.exists(&dangling).unwrap());

    for target in [&directory, &file, &link, &dangling] {
        let error = StdFileSystem.rename_no_replace(&from, target).unwrap_err();
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::AlreadyExists,
            "{target:?}"
        );
        assert_eq!(std::fs::read(&from).unwrap(), b"payload");
    }
    assert_eq!(std::fs::read(&file).unwrap(), b"keep");
    assert!(
        std::fs::symlink_metadata(&dangling)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(!dir.path().join("nowhere").exists());
}

/// A directory cannot be hard-linked: the call fails and moves nothing, instead of
/// falling back to a check followed by a rename.
#[test]
fn rename_no_replace_does_not_move_a_directory() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    std::fs::create_dir(&source).unwrap();
    let error = StdFileSystem
        .rename_no_replace(&source, &dir.path().join("target"))
        .unwrap_err();
    assert_ne!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(source.is_dir());
    assert!(!dir.path().join("target").exists());
}

/// Two names for one file (what a move interrupted after the link leaves) are a
/// success that changes nothing, as in `rename(2)`; a different file with the same
/// bytes is still a conflict.
#[test]
fn rename_no_replace_between_two_names_of_one_file_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (from, to) = (dir.path().join("from"), dir.path().join("to"));
    std::fs::write(&from, b"payload").unwrap();
    std::fs::hard_link(&from, &to).unwrap();
    StdFileSystem.rename_no_replace(&from, &to).unwrap();
    assert_eq!(std::fs::read(&from).unwrap(), b"payload");
    assert_eq!(std::fs::read(&to).unwrap(), b"payload");
    assert!(StdFileSystem.is_second_link_of(&from, &to));
    std::fs::remove_file(&from).unwrap();
    assert!(!StdFileSystem.is_second_link_of(&from, &to));

    std::fs::write(&from, b"payload").unwrap();
    assert_eq!(
        StdFileSystem
            .rename_no_replace(&from, &to)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::AlreadyExists
    );
    assert!(from.exists());
}

/// Two writers racing to publish the same target: exactly one wins, and the target
/// holds the winner's bytes, in every round.
#[test]
fn rename_no_replace_has_exactly_one_winner_under_a_race() {
    use std::sync::{Arc, Barrier};
    let dir = tempfile::tempdir().unwrap();
    for round in 0..300 {
        let target = dir.path().join(format!("target-{round}"));
        let barrier = Arc::new(Barrier::new(2));
        let handles: Vec<_> = (0..2)
            .map(|writer| {
                let source = dir.path().join(format!("source-{round}-{writer}"));
                std::fs::write(&source, format!("writer-{writer}")).unwrap();
                let (barrier, target) = (Arc::clone(&barrier), target.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    (
                        writer,
                        source.clone(),
                        StdFileSystem.rename_no_replace(&source, &target),
                    )
                })
            })
            .collect();
        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let winners: Vec<_> = results.iter().filter(|(_, _, r)| r.is_ok()).collect();
        assert_eq!(winners.len(), 1, "round {round}");
        let (winner, _, _) = winners[0];
        assert_eq!(
            std::fs::read(&target).unwrap(),
            format!("writer-{winner}").into_bytes()
        );
        for (writer, source, result) in &results {
            if writer != winner {
                assert_eq!(
                    result.as_ref().unwrap_err().kind(),
                    std::io::ErrorKind::AlreadyExists
                );
                assert!(source.exists(), "the loser's source is untouched");
            } else {
                assert!(!source.exists());
            }
        }
    }
}

/// Moving a file onto itself is a no-op that leaves it in place, as `rename(2)` and
/// Java's `Files.move` do, however the same entry is spelled.
#[test]
#[cfg(unix)]
fn rename_no_replace_onto_the_same_entry_keeps_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p");
    std::fs::write(&path, b"payload").unwrap();
    StdFileSystem.rename_no_replace(&path, &path).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"payload");

    let dotted = dir.path().join(".").join("p");
    StdFileSystem.rename_no_replace(&path, &dotted).unwrap();
    StdFileSystem.rename_no_replace(&dotted, &path).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"payload");

    // A symbolic link that resolves to the file names the same entry, in either
    // direction; both names stay.
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    StdFileSystem.rename_no_replace(&path, &link).unwrap();
    StdFileSystem.rename_no_replace(&link, &path).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"payload");
    assert!(
        std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink()
    );

    // Through a directory symlink too.
    let sub = dir.path().join("sub");
    std::fs::create_dir(&sub).unwrap();
    std::fs::write(sub.join("q"), b"q").unwrap();
    let via = dir.path().join("via");
    std::os::unix::fs::symlink(&sub, &via).unwrap();
    StdFileSystem
        .rename_no_replace(&sub.join("q"), &via.join("q"))
        .unwrap();
    assert_eq!(std::fs::read(sub.join("q")).unwrap(), b"q");
}

/// Two hard links of one file are two entries for one file: the move succeeds and
/// both names stay, exactly as `rename(2)` and `Files.move` behave.
#[test]
#[cfg(unix)]
fn rename_no_replace_between_hard_links_leaves_both_names() {
    let dir = tempfile::tempdir().unwrap();
    let (first, second) = (dir.path().join("first"), dir.path().join("second"));
    std::fs::write(&first, b"payload").unwrap();
    std::fs::hard_link(&first, &second).unwrap();
    StdFileSystem.rename_no_replace(&first, &second).unwrap();
    StdFileSystem.rename_no_replace(&second, &first).unwrap();
    assert_eq!(std::fs::read(&first).unwrap(), b"payload");
    assert_eq!(std::fs::read(&second).unwrap(), b"payload");
    assert!(StdFileSystem.is_second_link_of(&first, &second));
    assert!(StdFileSystem.is_second_link_of(&second, &first));
    // The same entry, a symbolic link and a missing path are not a second link.
    assert!(!StdFileSystem.is_second_link_of(&first, &first));
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&first, &link).unwrap();
    assert!(!StdFileSystem.is_second_link_of(&first, &link));
    assert!(!StdFileSystem.is_second_link_of(&first, &dir.path().join("missing")));
}

/// When unlinking the source fails after the link was made, the call fails with both
/// names present; repeating it succeeds and, like `rename(2)` between two names of
/// one file, changes nothing. Needs a directory the process cannot write to, so it
/// is skipped for a user that ignores permissions.
#[test]
#[cfg(unix)]
fn a_failed_unlink_leaves_both_names_and_a_retry_changes_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let (source_dir, target_dir) = (dir.path().join("source"), dir.path().join("target"));
    std::fs::create_dir(&source_dir).unwrap();
    std::fs::create_dir(&target_dir).unwrap();
    let (from, to) = (source_dir.join("from"), target_dir.join("to"));
    std::fs::write(&from, b"payload").unwrap();
    std::fs::set_permissions(&source_dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let restore =
        || std::fs::set_permissions(&source_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    if std::fs::write(source_dir.join("probe"), b"x").is_ok() {
        restore();
        return;
    }

    let error = StdFileSystem.rename_no_replace(&from, &to).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert_eq!(std::fs::read(&from).unwrap(), b"payload");
    assert_eq!(std::fs::read(&to).unwrap(), b"payload");
    // The retry finds two names of one file and does nothing.
    StdFileSystem.rename_no_replace(&from, &to).unwrap();
    assert_eq!(std::fs::read(&from).unwrap(), b"payload");
    assert_eq!(std::fs::read(&to).unwrap(), b"payload");
    restore();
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
