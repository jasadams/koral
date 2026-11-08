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
// Ported from flink-connector-files src/test/.../enumerate/NonSplittingRecursiveEnumeratorTest.java, BlockSplittingRecursiveEnumeratorTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The file enumerators.
//!
//! The Flink test compares the expected splits with themselves in its collection
//! assertion; these tests compare the splits found. A scripted file system registered under
//! a scheme of its own stands in for `TestingFileSystem.register`.

mod support;

use koral_connector_api::fs::{FileStatus, FileSystem, Path};
use koral_connector_api::source::SourceSplit;
use koral_connector_files::{
    BlockSplittingRecursiveEnumerator, DefaultFileFilter, FileEnumerator, FileSourceSplit,
    NonSplittingRecursiveEnumerator,
};
use std::io;
use std::sync::Arc;
use support::{TempDir, TestBlockLocation, TestFileStatus, TestingFileSystem, unique_scheme};

fn path(text: &str) -> Path {
    Path::new(text).unwrap()
}

fn to_paths(splits: &[FileSourceSplit]) -> Vec<Path> {
    splits.iter().map(|split| split.path().clone()).collect()
}

fn sorted_by_path(mut paths: Vec<Path>) -> Vec<Path> {
    paths.sort();
    paths
}

/// A scripted file system registered for the life of the guard.
struct Registered(Arc<TestingFileSystem>);

impl Registered {
    fn new(fs: Arc<TestingFileSystem>) -> Self {
        fs.register();
        Self(fs)
    }
}

impl Drop for Registered {
    fn drop(&mut self) {
        self.0.unregister();
    }
}

fn both() -> Vec<(&'static str, Box<dyn FileEnumerator>)> {
    vec![
        (
            "non-splitting",
            Box::new(NonSplittingRecursiveEnumerator::new()),
        ),
        (
            "block-splitting",
            Box::new(BlockSplittingRecursiveEnumerator::new()),
        ),
    ]
}

#[test]
fn test_include_files_from_nested_directories() {
    for (name, mut enumerator) in both() {
        let scheme = unique_scheme("testfs");
        let test_paths = vec![
            path(&format!("{scheme}:///dir/file1")),
            path(&format!("{scheme}:///dir/nested/file.out")),
            path(&format!("{scheme}:///dir/nested/anotherfile.txt")),
        ];
        let _fs = Registered::new(TestingFileSystem::create_with_files(&scheme, &test_paths));
        let splits = enumerator
            .enumerate_splits(&[path(&format!("{scheme}:///dir"))], 1)
            .unwrap();
        assert_eq!(
            sorted_by_path(to_paths(&splits)),
            sorted_by_path(test_paths),
            "{name}"
        );
    }
}

#[test]
fn test_default_hidden_files_filter() {
    for (name, mut enumerator) in both() {
        let scheme = unique_scheme("testfs");
        let _fs = Registered::new(TestingFileSystem::create_with_files(
            &scheme,
            &[
                path(&format!("{scheme}:///visiblefile")),
                path(&format!("{scheme}:///.hiddenfile1")),
                path(&format!("{scheme}:///_hiddenfile2")),
            ],
        ));
        let splits = enumerator
            .enumerate_splits(&[path(&format!("{scheme}:///"))], 1)
            .unwrap();
        assert_eq!(
            to_paths(&splits),
            vec![path(&format!("{scheme}:///visiblefile"))],
            "{name}"
        );
    }
}

#[test]
fn test_hidden_directories() {
    for (name, mut enumerator) in both() {
        let scheme = unique_scheme("testfs");
        let _fs = Registered::new(TestingFileSystem::create_with_files(
            &scheme,
            &[
                path(&format!("{scheme}:///dir/visiblefile")),
                path(&format!("{scheme}:///dir/.hiddendir/file")),
                path(&format!("{scheme}:///_notvisible/afile")),
            ],
        ));
        let splits = enumerator
            .enumerate_splits(&[path(&format!("{scheme}:///"))], 1)
            .unwrap();
        assert_eq!(
            to_paths(&splits),
            vec![path(&format!("{scheme}:///dir/visiblefile"))],
            "{name}"
        );
    }
}

#[test]
fn test_files_with_no_block_info() {
    for (name, mut enumerator) in both() {
        let scheme = unique_scheme("testfs");
        let test_path = path(&format!("{scheme}:///dir/file1"));
        let _fs = Registered::new(TestingFileSystem::create_for_file_status(
            &scheme,
            vec![TestFileStatus::for_file_with_blocks(
                test_path.clone(),
                12345,
                Vec::new(),
            )],
        ));
        let splits = enumerator
            .enumerate_splits(&[path(&format!("{scheme}:///dir"))], 0)
            .unwrap();
        assert_eq!(splits.len(), 1, "{name}");
        assert_eq!(splits[0].path(), &test_path);
        assert_eq!((splits[0].offset(), splits[0].length()), (0, 12345));
        assert_eq!(splits[0].file_size(), 12345);
        assert!(splits[0].hostnames().is_empty());
    }
}

#[test]
fn test_file_with_incorrect_blocks() {
    for (name, mut enumerator) in both() {
        let scheme = unique_scheme("testfs");
        let test_path = path(&format!("{scheme}:///testdir/testfile"));
        let _fs = Registered::new(TestingFileSystem::create_for_file_status(
            &scheme,
            vec![TestFileStatus::for_file_with_blocks(
                test_path.clone(),
                10000,
                vec![
                    TestBlockLocation::block(0, 1000, &[]),
                    TestBlockLocation::block(2000, 1000, &[]),
                ],
            )],
        ));
        let splits = enumerator
            .enumerate_splits(&[path(&format!("{scheme}:///testdir"))], 0)
            .unwrap();
        assert_eq!(splits.len(), 1, "{name}");
        assert_eq!(splits[0].path(), &test_path);
        assert_eq!((splits[0].offset(), splits[0].length()), (0, 10000));
        assert_eq!(splits[0].file_size(), 10000);
    }
}

fn multi_block_fs(scheme: &str, file: &Path) -> Registered {
    Registered::new(TestingFileSystem::create_for_file_status(
        scheme,
        vec![TestFileStatus::for_file_with_blocks(
            file.clone(),
            1000,
            vec![
                TestBlockLocation::block(0, 100, &["host1", "host2"]),
                TestBlockLocation::block(100, 520, &["host2", "host3"]),
                TestBlockLocation::block(620, 380, &["host3", "host4"]),
            ],
        )],
    ))
}

#[test]
fn test_file_with_multiple_blocks_non_splitting() {
    let scheme = unique_scheme("testfs");
    let test_path = path(&format!("{scheme}:///dir/file"));
    let _fs = multi_block_fs(&scheme, &test_path);
    let splits = NonSplittingRecursiveEnumerator::new()
        .enumerate_splits(&[path(&format!("{scheme}:///dir"))], 0)
        .unwrap();
    assert_eq!(splits.len(), 1);
    assert_eq!((splits[0].offset(), splits[0].length()), (0, 1000));
    assert_eq!(splits[0].hostnames(), ["host1", "host2", "host3", "host4"]);
}

#[test]
fn test_file_with_multiple_blocks_block_splitting() {
    let scheme = unique_scheme("testfs");
    let test_path = path(&format!("{scheme}:///dir/file"));
    let _fs = multi_block_fs(&scheme, &test_path);
    let splits = BlockSplittingRecursiveEnumerator::new()
        .enumerate_splits(&[path(&format!("{scheme}:///dir"))], 0)
        .unwrap();
    let found: Vec<(i64, i64, Vec<String>)> = splits
        .iter()
        .map(|split| (split.offset(), split.length(), split.hostnames().to_vec()))
        .collect();
    let hosts = |hosts: &[&str]| {
        hosts
            .iter()
            .map(|host| (*host).to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        found,
        vec![
            (0, 100, hosts(&["host1", "host2"])),
            (100, 520, hosts(&["host2", "host3"])),
            (620, 380, hosts(&["host3", "host4"])),
        ]
    );
    assert!(
        splits
            .iter()
            .all(|split| split.path() == &test_path && split.file_size() == 1000)
    );
}

// ---- Behaviour the Flink tests leave to the implementation ----

#[test]
fn split_ids_count_up_from_one_and_continue_across_calls() {
    let scheme = unique_scheme("testfs");
    let _fs = Registered::new(TestingFileSystem::create_with_files(
        &scheme,
        &[
            path(&format!("{scheme}:///a")),
            path(&format!("{scheme}:///b")),
        ],
    ));
    let mut enumerator = NonSplittingRecursiveEnumerator::new();
    let ids = |enumerator: &mut NonSplittingRecursiveEnumerator| -> Vec<String> {
        let mut ids: Vec<String> = enumerator
            .enumerate_splits(&[path(&format!("{scheme}:///"))], 1)
            .unwrap()
            .iter()
            .map(|split| split.split_id().to_owned())
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(ids(&mut enumerator), ["0000000001", "0000000002"]);
    assert_eq!(ids(&mut enumerator), ["0000000003", "0000000004"]);
}

#[test]
fn files_with_a_compression_suffix_are_not_split_by_blocks() {
    let scheme = unique_scheme("testfs");
    let blocks = || {
        vec![
            TestBlockLocation::block(0, 500, &["h1"]),
            TestBlockLocation::block(500, 500, &["h2"]),
        ]
    };
    let names = [
        "f.gz",
        "f.gzip",
        "f.deflate",
        "f.bz2",
        "f.xz",
        "fgz",
        "f.txt",
        "f.gz.txt",
        "xz.csv",
    ];
    let statuses = names
        .iter()
        .map(|name| {
            TestFileStatus::for_file_with_blocks(
                path(&format!("{scheme}:///d/{name}")),
                1000,
                blocks(),
            )
        })
        .collect();
    let _fs = Registered::new(TestingFileSystem::create_for_file_status(&scheme, statuses));
    let splits = BlockSplittingRecursiveEnumerator::new()
        .enumerate_splits(&[path(&format!("{scheme}:///d"))], 0)
        .unwrap();
    for name in names {
        let count = splits
            .iter()
            .filter(|split| split.path().get_name() == name)
            .count();
        // A suffix counts only at the end of the path.
        let expected = if ["f.txt", "f.gz.txt", "xz.csv"].contains(&name) {
            2
        } else {
            1
        };
        assert_eq!(count, expected, "{name}");
    }
    // The unsplit file carries the hosts of all its blocks.
    let gz = splits
        .iter()
        .find(|split| split.path().get_name() == "f.gz")
        .unwrap();
    assert_eq!(
        (gz.offset(), gz.length(), gz.hostnames().to_vec()),
        (0, 1000, vec!["h1".to_owned(), "h2".to_owned()])
    );
}

#[test]
fn custom_non_splittable_suffixes_replace_the_default_ones() {
    let scheme = unique_scheme("testfs");
    let blocks = || {
        vec![
            TestBlockLocation::block(0, 500, &[]),
            TestBlockLocation::block(500, 500, &[]),
        ]
    };
    let _fs = Registered::new(TestingFileSystem::create_for_file_status(
        &scheme,
        vec![
            TestFileStatus::for_file_with_blocks(
                path(&format!("{scheme}:///d/a.gz")),
                1000,
                blocks(),
            ),
            TestFileStatus::for_file_with_blocks(
                path(&format!("{scheme}:///d/a.custom")),
                1000,
                blocks(),
            ),
        ],
    ));
    let mut enumerator = BlockSplittingRecursiveEnumerator::with_file_filter_and_suffixes(
        DefaultFileFilter.into_filter(),
        vec![".custom".to_owned()],
    );
    let splits = enumerator
        .enumerate_splits(&[path(&format!("{scheme}:///d"))], 0)
        .unwrap();
    let count = |name: &str| {
        splits
            .iter()
            .filter(|split| split.path().get_name() == name)
            .count()
    };
    assert_eq!((count("a.gz"), count("a.custom")), (2, 1));
    assert!(enumerator.is_file_splittable(&path("/x/a.gz")));
    assert!(!enumerator.is_file_splittable(&path("/x/b.custom")));

    let all_splittable = BlockSplittingRecursiveEnumerator::with_file_filter_and_suffixes(
        DefaultFileFilter.into_filter(),
        Vec::new(),
    );
    assert!(all_splittable.is_file_splittable(&path("/x/a.gz")));
}

#[test]
fn a_custom_file_filter_decides_what_is_enumerated() {
    let scheme = unique_scheme("testfs");
    let _fs = Registered::new(TestingFileSystem::create_with_files(
        &scheme,
        &[
            path(&format!("{scheme}:///d/keep.txt")),
            path(&format!("{scheme}:///d/drop.log")),
            path(&format!("{scheme}:///d/.dot.txt")),
        ],
    ));
    let mut enumerator =
        NonSplittingRecursiveEnumerator::with_file_filter(Arc::new(|path: &Path| {
            path.get_name().ends_with(".txt") || path.get_name() == "d"
        }));
    let splits = enumerator
        .enumerate_splits(&[path(&format!("{scheme}:///d"))], 1)
        .unwrap();
    assert_eq!(
        sorted_by_path(to_paths(&splits)),
        sorted_by_path(vec![
            path(&format!("{scheme}:///d/keep.txt")),
            path(&format!("{scheme}:///d/.dot.txt"))
        ])
    );
}

#[test]
fn a_path_that_does_not_exist_is_an_error() {
    let scheme = unique_scheme("testfs");
    let _fs = Registered::new(TestingFileSystem::create_with_files(
        &scheme,
        &[path(&format!("{scheme}:///d/f"))],
    ));
    for (name, mut enumerator) in both() {
        let error = enumerator
            .enumerate_splits(&[path(&format!("{scheme}:///missing"))], 1)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound, "{name}");
        assert!(
            error.to_string().starts_with("File not found: "),
            "{name}: {error}"
        );
    }
}

#[test]
fn several_paths_are_enumerated_in_order() {
    let scheme = unique_scheme("testfs");
    let _fs = Registered::new(TestingFileSystem::create_with_files(
        &scheme,
        &[
            path(&format!("{scheme}:///one/a")),
            path(&format!("{scheme}:///two/b")),
        ],
    ));
    let splits = NonSplittingRecursiveEnumerator::new()
        .enumerate_splits(
            &[
                path(&format!("{scheme}:///two")),
                path(&format!("{scheme}:///one/a")),
            ],
            1,
        )
        .unwrap();
    assert_eq!(
        to_paths(&splits),
        vec![
            path(&format!("{scheme}:///two/b")),
            path(&format!("{scheme}:///one/a"))
        ]
    );
}

#[test]
fn the_default_file_filter_hides_dot_and_underscore_names() {
    let filter = DefaultFileFilter;
    assert!(filter.test(&path("/dir/visible")));
    assert!(filter.test(&path("/")));
    assert!(!filter.test(&path("/dir/.hidden")));
    assert!(!filter.test(&path("/dir/_hidden")));
    assert!(filter.test(&path("/dir/mid_dle.x")));
}

#[test]
fn a_local_directory_is_enumerated_with_real_metadata() {
    let dir = TempDir::new("enumerate");
    std::fs::create_dir_all(dir.join("sub")).unwrap();
    std::fs::write(dir.join("a.txt"), b"hello").unwrap();
    std::fs::write(dir.join("sub/b.txt"), b"hello world").unwrap();
    std::fs::write(dir.join(".hidden"), b"x").unwrap();
    for (name, mut enumerator) in both() {
        let splits = enumerator
            .enumerate_splits(&[Path::from_local_file(&dir.0).unwrap()], 1)
            .unwrap();
        let mut found: Vec<(String, i64, i64)> = splits
            .iter()
            .map(|split| {
                (
                    split.path().get_name().to_owned(),
                    split.length(),
                    split.file_size(),
                )
            })
            .collect();
        found.sort();
        assert_eq!(
            found,
            vec![("a.txt".to_owned(), 5, 5), ("b.txt".to_owned(), 11, 11)],
            "{name}"
        );
        assert!(
            splits
                .iter()
                .all(|split| split.file_modification_time() > 0 && split.hostnames().is_empty())
        );
    }
}

/// A file system whose directory listing fails like Java's `null` result.
struct NullListing(Arc<TestingFileSystem>);

impl FileSystem for NullListing {
    fn get_working_directory(&self) -> Path {
        self.0.get_working_directory()
    }
    fn get_home_directory(&self) -> Path {
        self.0.get_home_directory()
    }
    fn get_uri(&self) -> koral_connector_api::fs::Uri {
        self.0.get_uri()
    }
    fn get_file_status(&self, f: &Path) -> io::Result<Arc<dyn FileStatus>> {
        self.0.get_file_status(f)
    }
    fn get_file_block_locations(
        &self,
        file: &dyn FileStatus,
        start: i64,
        len: i64,
    ) -> io::Result<Vec<Arc<dyn koral_connector_api::fs::BlockLocation>>> {
        self.0.get_file_block_locations(file, start, len)
    }
    fn open_with_buffer_size(
        &self,
        f: &Path,
        buffer_size: usize,
    ) -> io::Result<Box<dyn koral_connector_api::fs::FsDataInputStream>> {
        self.0.open_with_buffer_size(f, buffer_size)
    }
    fn open(&self, f: &Path) -> io::Result<Box<dyn koral_connector_api::fs::FsDataInputStream>> {
        self.0.open(f)
    }
    fn list_status(&self, _f: &Path) -> io::Result<Option<Vec<Arc<dyn FileStatus>>>> {
        Ok(None)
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
    fn get_kind(&self) -> koral_connector_api::fs::FileSystemKind {
        koral_connector_api::fs::FileSystemKind::FileSystem
    }
}

struct NullListingFactory {
    scheme: String,
    fs: Arc<NullListing>,
}

impl koral_connector_api::fs::FileSystemFactory for NullListingFactory {
    fn get_scheme(&self) -> &str {
        &self.scheme
    }
    fn create(&self, _fs_uri: &koral_connector_api::fs::Uri) -> io::Result<Arc<dyn FileSystem>> {
        Ok(Arc::clone(&self.fs) as Arc<dyn FileSystem>)
    }
}

#[test]
fn a_directory_that_cannot_be_listed_fails_the_enumeration() {
    let scheme = unique_scheme("testfs");
    let inner = TestingFileSystem::create_with_files(&scheme, &[path(&format!("{scheme}:///d/f"))]);
    <dyn FileSystem>::register_factory(Arc::new(NullListingFactory {
        scheme: scheme.clone(),
        fs: Arc::new(NullListing(inner)),
    }));
    let error = NonSplittingRecursiveEnumerator::new()
        .enumerate_splits(&[path(&format!("{scheme}:///d"))], 1)
        .unwrap_err();
    <dyn FileSystem>::unregister_factory(&scheme);
    assert!(error.to_string().contains("no listing"), "{error}");
}
