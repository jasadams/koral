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
// Modified for Koral from flink-connector-files enumerate/FileEnumerator.java,
// enumerate/NonSplittingRecursiveEnumerator.java,
// enumerate/BlockSplittingRecursiveEnumerator.java, enumerate/DefaultFileFilter.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `org.apache.flink.connector.file.src.enumerate`: how a file source finds
//! the files and turns them into splits.
//!
//! `RegexFileFilter` and the constructors of the `*AllDir*` enumerators that take a path
//! pattern are not ported: no crate of the workspace provides a regular-expression engine.
//! The enumerators take a filter function instead.

use crate::compression::get_common_suffixes;
use crate::split::FileSourceSplit;
use koral_connector_api::fs::{BlockLocation, FileStatus, FileSystem, Path};
use std::collections::HashSet;
use std::io;
use std::sync::Arc;

/// Flink `FileEnumerator`: finds the splits of some paths.
pub trait FileEnumerator: Send {
    /// `enumerateSplits`: the splits of the files at `paths`, with at least
    /// `min_desired_splits` where the enumerator can create them.
    fn enumerate_splits(
        &mut self,
        paths: &[Path],
        min_desired_splits: i32,
    ) -> io::Result<Vec<FileSourceSplit>>;
}

/// Flink `FileEnumerator.Provider`.
#[derive(Clone)]
pub struct FileEnumeratorProvider(Arc<dyn Fn() -> Box<dyn FileEnumerator> + Send + Sync>);

impl FileEnumeratorProvider {
    /// A provider from a factory function.
    pub fn new(create: impl Fn() -> Box<dyn FileEnumerator> + Send + Sync + 'static) -> Self {
        Self(Arc::new(create))
    }

    /// `create`.
    pub fn create(&self) -> Box<dyn FileEnumerator> {
        (self.0)()
    }
}

/// A file filter, Java's `Predicate<Path>`.
pub type FileFilter = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

/// Flink `DefaultFileFilter`: accepts every file except hidden ones, those starting with a
/// dot or an underscore.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultFileFilter;

impl DefaultFileFilter {
    /// `test`.
    pub fn test(&self, path: &Path) -> bool {
        let file_name = path.get_name();
        match file_name.chars().next() {
            None => true,
            Some(first) => first != '.' && first != '_',
        }
    }

    /// This filter as a [`FileFilter`].
    pub fn into_filter(self) -> FileFilter {
        Arc::new(move |path| self.test(path))
    }
}

/// The recursion of Flink's `NonSplittingRecursiveEnumerator` with the conversion of a file
/// to splits left to the implementor, the one method its subclass overrides.
trait RecursiveEnumerator {
    fn file_filter(&self) -> &FileFilter;

    fn convert_to_source_splits(
        &mut self,
        file: &dyn FileStatus,
        fs: &dyn FileSystem,
        target: &mut Vec<FileSourceSplit>,
    ) -> io::Result<()>;

    fn enumerate(&mut self, paths: &[Path]) -> io::Result<Vec<FileSourceSplit>> {
        let mut splits = Vec::new();
        for path in paths {
            let fs = path.get_file_system()?;
            let status = fs.get_file_status(path)?;
            self.add_splits_for_path(status.as_ref(), fs.as_ref(), &mut splits)?;
        }
        Ok(splits)
    }

    fn add_splits_for_path(
        &mut self,
        file_status: &dyn FileStatus,
        fs: &dyn FileSystem,
        target: &mut Vec<FileSourceSplit>,
    ) -> io::Result<()> {
        if !(self.file_filter())(file_status.get_path()) {
            return Ok(());
        }
        if !file_status.is_dir() {
            return self.convert_to_source_splits(file_status, fs, target);
        }
        // Java dereferences the null `listStatus` returns for a directory that cannot be
        // listed, which throws a NullPointerException.
        let contained_files = fs.list_status(file_status.get_path())?.ok_or_else(|| {
            io::Error::other(format!(
                "NullPointerException: the file system returned no listing for {}",
                file_status.get_path()
            ))
        })?;
        for contained_status in contained_files {
            self.add_splits_for_path(contained_status.as_ref(), fs, target)?;
        }
        Ok(())
    }
}

/// The largest id of the ten-digit counter.
const MAX_ID: u64 = 9_999_999_999;

fn next_id(counter: &mut u64) -> String {
    // The Java counter is a char array of ten digits; incrementing past the last id runs
    // off its start with an `ArrayIndexOutOfBoundsException`.
    assert!(
        *counter < MAX_ID,
        "ArrayIndexOutOfBoundsException: Index -1 out of bounds for length 10"
    );
    *counter += 1;
    format!("{:010}", *counter)
}

fn get_hosts_from_block_locations(
    block_locations: &[Arc<dyn BlockLocation>],
) -> io::Result<Vec<String>> {
    match block_locations {
        [] => Ok(Vec::new()),
        [only] => only.get_hosts(),
        blocks => {
            let mut seen = HashSet::new();
            let mut all_hosts = Vec::new();
            for block in blocks {
                for host in block.get_hosts()? {
                    if seen.insert(host.clone()) {
                        all_hosts.push(host);
                    }
                }
            }
            Ok(all_hosts)
        }
    }
}

/// Flink `NonSplittingRecursiveEnumerator`: one split per file, found by recursing into
/// directories.
pub struct NonSplittingRecursiveEnumerator {
    file_filter: FileFilter,
    current_id: u64,
}

impl NonSplittingRecursiveEnumerator {
    /// An enumerator using the [`DefaultFileFilter`].
    pub fn new() -> Self {
        Self::with_file_filter(DefaultFileFilter.into_filter())
    }

    /// An enumerator using the given filter.
    pub fn with_file_filter(file_filter: FileFilter) -> Self {
        Self {
            file_filter,
            current_id: 0,
        }
    }
}

impl Default for NonSplittingRecursiveEnumerator {
    fn default() -> Self {
        Self::new()
    }
}

impl RecursiveEnumerator for NonSplittingRecursiveEnumerator {
    fn file_filter(&self) -> &FileFilter {
        &self.file_filter
    }

    fn convert_to_source_splits(
        &mut self,
        file: &dyn FileStatus,
        fs: &dyn FileSystem,
        target: &mut Vec<FileSourceSplit>,
    ) -> io::Result<()> {
        let hosts = get_hosts_from_block_locations(&fs.get_file_block_locations(
            file,
            0,
            file.get_len(),
        )?)?;
        target.push(FileSourceSplit::with_hostnames(
            next_id(&mut self.current_id),
            file.get_path().clone(),
            0,
            file.get_len(),
            file.get_modification_time(),
            file.get_len(),
            hosts,
        ));
        Ok(())
    }
}

impl FileEnumerator for NonSplittingRecursiveEnumerator {
    fn enumerate_splits(
        &mut self,
        paths: &[Path],
        _min_desired_splits: i32,
    ) -> io::Result<Vec<FileSourceSplit>> {
        self.enumerate(paths)
    }
}

/// Flink `BlockSplittingRecursiveEnumerator`: one split per block of a file, except for
/// files with a non-splittable suffix.
pub struct BlockSplittingRecursiveEnumerator {
    base: NonSplittingRecursiveEnumerator,
    non_splittable_file_suffixes: Vec<String>,
}

impl BlockSplittingRecursiveEnumerator {
    /// An enumerator using the [`DefaultFileFilter`] and the suffixes of the standard
    /// decompressors as the non-splittable suffixes.
    pub fn new() -> Self {
        Self::with_file_filter_and_suffixes(
            DefaultFileFilter.into_filter(),
            get_common_suffixes()
                .iter()
                .map(|suffix| (*suffix).to_owned())
                .collect(),
        )
    }

    /// An enumerator using the given filter and non-splittable suffixes.
    pub fn with_file_filter_and_suffixes(
        file_filter: FileFilter,
        non_splittable_file_suffixes: Vec<String>,
    ) -> Self {
        Self {
            base: NonSplittingRecursiveEnumerator::with_file_filter(file_filter),
            non_splittable_file_suffixes,
        }
    }

    /// `isFileSplittable`.
    pub fn is_file_splittable(&self, file_path: &Path) -> bool {
        if self.non_splittable_file_suffixes.is_empty() {
            return true;
        }
        let path = file_path.get_path();
        !self
            .non_splittable_file_suffixes
            .iter()
            .any(|suffix| path.ends_with(suffix.as_str()))
    }
}

impl Default for BlockSplittingRecursiveEnumerator {
    fn default() -> Self {
        Self::new()
    }
}

/// `getBlockLocationsForFile`: the blocks of a file, or `None` when there are none or their
/// lengths do not add up to the file length.
fn get_block_locations_for_file(
    file: &dyn FileStatus,
    fs: &dyn FileSystem,
) -> io::Result<Option<Vec<Arc<dyn BlockLocation>>>> {
    let len = file.get_len();
    let blocks = fs.get_file_block_locations(file, 0, len)?;
    if blocks.is_empty() {
        return Ok(None);
    }
    let total_len: i64 = blocks.iter().map(|block| block.get_length()).sum();
    if total_len != len {
        // Block lengths do not match the file length: split the file as a whole.
        return Ok(None);
    }
    Ok(Some(blocks))
}

impl RecursiveEnumerator for BlockSplittingRecursiveEnumerator {
    fn file_filter(&self) -> &FileFilter {
        &self.base.file_filter
    }

    fn convert_to_source_splits(
        &mut self,
        file: &dyn FileStatus,
        fs: &dyn FileSystem,
        target: &mut Vec<FileSourceSplit>,
    ) -> io::Result<()> {
        if !self.is_file_splittable(file.get_path()) {
            return self.base.convert_to_source_splits(file, fs, target);
        }
        match get_block_locations_for_file(file, fs)? {
            None => target.push(FileSourceSplit::new(
                next_id(&mut self.base.current_id),
                file.get_path().clone(),
                0,
                file.get_len(),
                file.get_modification_time(),
                file.get_len(),
            )),
            Some(blocks) => {
                for block in blocks {
                    target.push(FileSourceSplit::with_hostnames(
                        next_id(&mut self.base.current_id),
                        file.get_path().clone(),
                        block.get_offset(),
                        block.get_length(),
                        file.get_modification_time(),
                        file.get_len(),
                        block.get_hosts()?,
                    ));
                }
            }
        }
        Ok(())
    }
}

impl FileEnumerator for BlockSplittingRecursiveEnumerator {
    fn enumerate_splits(
        &mut self,
        paths: &[Path],
        _min_desired_splits: i32,
    ) -> io::Result<Vec<FileSourceSplit>> {
        self.enumerate(paths)
    }
}

/// The recursion of the `*AllDir*` enumerators: hidden directories are skipped, the file
/// filter decides about files only, and a directory is never offered to it.
fn add_splits_for_path_all_dir<E: RecursiveEnumerator + ?Sized>(
    enumerator: &mut E,
    file_status: &dyn FileStatus,
    fs: &dyn FileSystem,
    target: &mut Vec<FileSourceSplit>,
) -> io::Result<()> {
    if file_status.is_dir() {
        if !DefaultFileFilter.test(file_status.get_path()) {
            return Ok(());
        }
        let contained_files = fs.list_status(file_status.get_path())?.ok_or_else(|| {
            io::Error::other(format!(
                "NullPointerException: the file system returned no listing for {}",
                file_status.get_path()
            ))
        })?;
        for contained_status in contained_files {
            add_splits_for_path_all_dir(enumerator, contained_status.as_ref(), fs, target)?;
        }
        Ok(())
    } else if (enumerator.file_filter())(file_status.get_path()) {
        enumerator.convert_to_source_splits(file_status, fs, target)
    } else {
        Ok(())
    }
}

/// Flink `NonSplittingRecursiveAllDirEnumerator`: one split per file the filter accepts,
/// found in every directory that is not hidden.
pub struct NonSplittingRecursiveAllDirEnumerator {
    base: NonSplittingRecursiveEnumerator,
}

impl NonSplittingRecursiveAllDirEnumerator {
    /// An enumerator offering the files to `file_filter`.
    pub fn with_file_filter(file_filter: FileFilter) -> Self {
        Self {
            base: NonSplittingRecursiveEnumerator::with_file_filter(file_filter),
        }
    }
}

impl RecursiveEnumerator for NonSplittingRecursiveAllDirEnumerator {
    fn file_filter(&self) -> &FileFilter {
        &self.base.file_filter
    }

    fn convert_to_source_splits(
        &mut self,
        file: &dyn FileStatus,
        fs: &dyn FileSystem,
        target: &mut Vec<FileSourceSplit>,
    ) -> io::Result<()> {
        self.base.convert_to_source_splits(file, fs, target)
    }

    fn add_splits_for_path(
        &mut self,
        file_status: &dyn FileStatus,
        fs: &dyn FileSystem,
        target: &mut Vec<FileSourceSplit>,
    ) -> io::Result<()> {
        add_splits_for_path_all_dir(self, file_status, fs, target)
    }
}

impl FileEnumerator for NonSplittingRecursiveAllDirEnumerator {
    fn enumerate_splits(
        &mut self,
        paths: &[Path],
        _min_desired_splits: i32,
    ) -> io::Result<Vec<FileSourceSplit>> {
        self.enumerate(paths)
    }
}

/// Flink `BlockSplittingRecursiveAllDirEnumerator`: as the non-splitting all-directories
/// enumerator, with one split per block.
pub struct BlockSplittingRecursiveAllDirEnumerator {
    base: BlockSplittingRecursiveEnumerator,
}

impl BlockSplittingRecursiveAllDirEnumerator {
    /// An enumerator offering the files to `file_filter`; files with one of the
    /// `non_splittable_file_suffixes` are not split.
    pub fn with_file_filter_and_suffixes(
        file_filter: FileFilter,
        non_splittable_file_suffixes: Vec<String>,
    ) -> Self {
        Self {
            base: BlockSplittingRecursiveEnumerator::with_file_filter_and_suffixes(
                file_filter,
                non_splittable_file_suffixes,
            ),
        }
    }

    /// `isFileSplittable`.
    pub fn is_file_splittable(&self, file_path: &Path) -> bool {
        self.base.is_file_splittable(file_path)
    }
}

impl RecursiveEnumerator for BlockSplittingRecursiveAllDirEnumerator {
    fn file_filter(&self) -> &FileFilter {
        &self.base.base.file_filter
    }

    fn convert_to_source_splits(
        &mut self,
        file: &dyn FileStatus,
        fs: &dyn FileSystem,
        target: &mut Vec<FileSourceSplit>,
    ) -> io::Result<()> {
        self.base.convert_to_source_splits(file, fs, target)
    }

    fn add_splits_for_path(
        &mut self,
        file_status: &dyn FileStatus,
        fs: &dyn FileSystem,
        target: &mut Vec<FileSourceSplit>,
    ) -> io::Result<()> {
        add_splits_for_path_all_dir(self, file_status, fs, target)
    }
}

impl FileEnumerator for BlockSplittingRecursiveAllDirEnumerator {
    fn enumerate_splits(
        &mut self,
        paths: &[Path],
        _min_desired_splits: i32,
    ) -> io::Result<Vec<FileSourceSplit>> {
        self.enumerate(paths)
    }
}
