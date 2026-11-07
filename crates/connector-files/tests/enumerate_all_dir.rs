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
// Ported from flink-connector-files src/test/.../enumerate/NonSplittingRecursiveAllDirEnumeratorTest.java, BlockSplittingRecursiveAllDirEnumeratorTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The all-directories file enumerators.
//!
//! The Java tests build the enumerators from path patterns. No regular-expression engine is
//! available, so each pattern is written as the function that accepts the same paths; like
//! `RegexFileFilter`, the function applies after the default hidden-file filter.

mod support;

use koral_connector_api::fs::Path;
use koral_connector_files::{
    BlockSplittingRecursiveAllDirEnumerator, DefaultFileFilter, FileEnumerator, FileFilter,
    FileSourceSplit, NonSplittingRecursiveAllDirEnumerator,
};
use std::sync::Arc;
use support::{TestBlockLocation, TestFileStatus, TestingFileSystem, unique_scheme};

fn path(text: &str) -> Path {
    Path::new(text).unwrap()
}

/// `RegexFileFilter`: the default filter and the pattern, matched against the whole path.
fn pattern_filter(matches: impl Fn(&str) -> bool + Send + Sync + 'static) -> FileFilter {
    Arc::new(move |path: &Path| DefaultFileFilter.test(path) && matches(path.get_path()))
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    NonSplitting,
    BlockSplitting,
}

fn create_enumerator(kind: Kind, filter: FileFilter) -> Box<dyn FileEnumerator> {
    match kind {
        Kind::NonSplitting => Box::new(NonSplittingRecursiveAllDirEnumerator::with_file_filter(
            filter,
        )),
        Kind::BlockSplitting => Box::new(
            BlockSplittingRecursiveAllDirEnumerator::with_file_filter_and_suffixes(
                filter,
                koral_connector_files::get_common_suffixes()
                    .iter()
                    .map(|suffix| (*suffix).to_owned())
                    .collect(),
            ),
        ),
    }
}

const KINDS: [Kind; 2] = [Kind::NonSplitting, Kind::BlockSplitting];

fn sorted(mut paths: Vec<Path>) -> Vec<Path> {
    paths.sort();
    paths
}

fn to_paths(splits: &[FileSourceSplit]) -> Vec<Path> {
    splits.iter().map(|split| split.path().clone()).collect()
}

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

fn enumerate(kind: Kind, filter: FileFilter, base: &str, min: i32) -> Vec<FileSourceSplit> {
    create_enumerator(kind, filter)
        .enumerate_splits(&[path(base)], min)
        .unwrap()
}

#[test]
fn test_include_single_file() {
    for kind in KINDS {
        let scheme = unique_scheme("testfs");
        let paths: Vec<Path> = [
            "/dir/file1",
            "/dir/nested/file.out",
            "/dir/nested/anotherfile.txt",
        ]
        .iter()
        .map(|p| path(&format!("{scheme}://{p}")))
        .collect();
        let _fs = Registered::new(TestingFileSystem::create_with_files(&scheme, &paths));
        let splits = enumerate(
            kind,
            pattern_filter(|path| path == "/dir/nested/file.out"),
            &format!("{scheme}:///dir"),
            1,
        );
        assert_eq!(to_paths(&splits), vec![paths[1].clone()], "{kind:?}");
    }
}

#[test]
fn test_include_files_from_regex_directory() {
    for kind in KINDS {
        let scheme = unique_scheme("testfs");
        let paths: Vec<Path> = [
            "/dir/file1",
            "/dir/nested/file.out",
            "/dir/nested/anotherFile.txt",
            "/dir/nested/nested/doubleNestedFile.txt",
        ]
        .iter()
        .map(|p| path(&format!("{scheme}://{p}")))
        .collect();
        let _fs = Registered::new(TestingFileSystem::create_with_files(&scheme, &paths));
        // "/dir/nest.[a-z]/.*": any character, a lower-case letter and a slash follow "nest".
        let splits = enumerate(
            kind,
            pattern_filter(|path| {
                path.strip_prefix("/dir/nest").is_some_and(|rest| {
                    let mut chars = rest.chars();
                    chars.next().is_some()
                        && chars.next().is_some_and(|c| c.is_ascii_lowercase())
                        && chars.as_str().starts_with('/')
                })
            }),
            &format!("{scheme}:///dir"),
            1,
        );
        assert_eq!(
            sorted(to_paths(&splits)),
            sorted(paths[1..].to_vec()),
            "{kind:?}"
        );
    }
}

#[test]
fn test_include_single_file_from_multi_directory() {
    for kind in KINDS {
        let scheme = unique_scheme("testfs");
        let paths: Vec<Path> = [
            "/dir/file1",
            "/dir/nested/file.out",
            "/dir/nested/anotherFile.txt",
            "/dir/nested/nested/doubleNestedFile.txt",
            "/dir/anotherNested/file.out",
            "/dir/anotherNested/nested/file.out",
        ]
        .iter()
        .map(|p| path(&format!("{scheme}://{p}")))
        .collect();
        let _fs = Registered::new(TestingFileSystem::create_with_files(&scheme, &paths));
        // "/dir/.*/file.out"
        let splits = enumerate(
            kind,
            pattern_filter(|path| {
                path.strip_prefix("/dir/")
                    .is_some_and(|rest| rest.ends_with("/file.out"))
            }),
            &format!("{scheme}:///dir"),
            1,
        );
        let expected: Vec<Path> = paths
            .iter()
            .filter(|p| p.get_path().ends_with("file.out"))
            .cloned()
            .collect();
        assert_eq!(sorted(to_paths(&splits)), sorted(expected), "{kind:?}");
    }
}

#[test]
fn test_default_hidden_files_filter() {
    for kind in KINDS {
        let scheme = unique_scheme("testfs");
        let paths: Vec<Path> = ["/visiblefile", "/.hiddenfile1", "/_hiddenfile2"]
            .iter()
            .map(|p| path(&format!("{scheme}://{p}")))
            .collect();
        let _fs = Registered::new(TestingFileSystem::create_with_files(&scheme, &paths));
        // "/.*"
        let splits = enumerate(
            kind,
            pattern_filter(|path| path.starts_with('/')),
            &format!("{scheme}:///"),
            1,
        );
        assert_eq!(to_paths(&splits), vec![paths[0].clone()], "{kind:?}");
    }
}

#[test]
fn test_hidden_directories() {
    for kind in KINDS {
        let scheme = unique_scheme("testfs");
        let paths: Vec<Path> = [
            "/dir/visiblefile",
            "/dir/.hiddendir/file",
            "/_notvisible/afile",
        ]
        .iter()
        .map(|p| path(&format!("{scheme}://{p}")))
        .collect();
        let _fs = Registered::new(TestingFileSystem::create_with_files(&scheme, &paths));
        let splits = enumerate(
            kind,
            pattern_filter(|path| path.starts_with('/')),
            &format!("{scheme}:///"),
            1,
        );
        assert_eq!(to_paths(&splits), vec![paths[0].clone()], "{kind:?}");
    }
}

#[test]
fn test_files_with_no_block_info() {
    for kind in KINDS {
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
        // "/.*/file."
        let splits = enumerate(
            kind,
            pattern_filter(|path| {
                let mut chars = path.chars();
                chars.next_back().is_some()
                    && path.starts_with('/')
                    && chars.as_str().len() >= 6
                    && chars.as_str().ends_with("/file")
            }),
            &format!("{scheme}:///dir"),
            0,
        );
        assert_eq!(splits.len(), 1, "{kind:?}");
        assert_eq!(splits[0].path(), &test_path);
        assert_eq!(
            (
                splits[0].offset(),
                splits[0].length(),
                splits[0].file_size()
            ),
            (0, 12345, 12345)
        );
    }
}

#[test]
fn test_file_with_incorrect_blocks() {
    for kind in KINDS {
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
        let splits = enumerate(
            kind,
            pattern_filter(|path| path.starts_with('/')),
            &format!("{scheme}:///testdir"),
            0,
        );
        assert_eq!(splits.len(), 1, "{kind:?}");
        assert_eq!((splits[0].offset(), splits[0].length()), (0, 10000));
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
    let expected = test_path.get_path().to_owned();
    let splits = enumerate(
        Kind::NonSplitting,
        pattern_filter(move |path| path == expected),
        &format!("{scheme}:///dir"),
        0,
    );
    assert_eq!(splits.len(), 1);
    assert_eq!((splits[0].offset(), splits[0].length()), (0, 1000));
    assert_eq!(splits[0].hostnames(), ["host1", "host2", "host3", "host4"]);
}

#[test]
fn test_file_with_multiple_blocks_block_splitting() {
    let scheme = unique_scheme("testfs");
    let test_path = path(&format!("{scheme}:///dir/file"));
    let _fs = multi_block_fs(&scheme, &test_path);
    let expected = test_path.get_path().to_owned();
    let splits = enumerate(
        Kind::BlockSplitting,
        pattern_filter(move |path| path == expected),
        &format!("{scheme}:///dir"),
        0,
    );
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
}

#[test]
fn the_filter_is_not_asked_about_directories() {
    // A filter that rejects every directory name still reaches the files below: only a
    // hidden directory is skipped.
    let scheme = unique_scheme("testfs");
    let paths: Vec<Path> = ["/dir/sub/file.txt", "/dir/.hidden/file.txt"]
        .iter()
        .map(|p| path(&format!("{scheme}://{p}")))
        .collect();
    let _fs = Registered::new(TestingFileSystem::create_with_files(&scheme, &paths));
    for kind in KINDS {
        let splits = enumerate(
            kind,
            Arc::new(|path: &Path| path.get_name() == "file.txt"),
            &format!("{scheme}:///dir"),
            1,
        );
        assert_eq!(to_paths(&splits), vec![paths[0].clone()], "{kind:?}");
    }
}
