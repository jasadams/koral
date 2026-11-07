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
// Modified for Koral from flink-connector-files util/ArrayResultIterator.java,
// util/IteratorResultIterator.java, util/SingletonResultIterator.java,
// util/RecyclableIterator.java, util/RecordMapperWrapperRecordIterator.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use super::{Closeable, MutableRecordAndPosition, RecordAndPosition};
use crate::reader::{BulkFormatReader, RecordIterator};
use std::io;

/// The `Runnable` a `RecyclableIterator` runs on `releaseBatch`.
type Recycler = Box<dyn Fn() + Send + Sync>;

fn run(recycler: &Option<Recycler>) {
    if let Some(recycler) = recycler {
        recycler();
    }
}

/// Flink `ArrayResultIterator`: the first `num` records of an array, with positions
/// counting from an offset and a skip count.
pub struct ArrayResultIterator<E> {
    recycler: Option<Recycler>,
    records: std::vec::IntoIter<E>,
    record_and_position: MutableRecordAndPosition<E>,
}

impl<E> Default for ArrayResultIterator<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> ArrayResultIterator<E> {
    /// An iterator without records and without a recycler.
    pub fn new() -> Self {
        Self {
            recycler: None,
            records: Vec::new().into_iter(),
            record_and_position: MutableRecordAndPosition::new(),
        }
    }

    /// An iterator that runs `recycler` when its batch is released.
    pub fn with_recycler(recycler: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            recycler: Some(Box::new(recycler)),
            ..Self::new()
        }
    }

    /// `set`: the first `num` of `records`, starting at `offset` with `skip_count_of_first`
    /// records already skipped.
    ///
    /// # Panics
    ///
    /// Panics when `num` exceeds the number of records, like Java's
    /// `ArrayIndexOutOfBoundsException`.
    pub fn set(&mut self, mut records: Vec<E>, num: usize, offset: i64, skip_count_of_first: i64) {
        assert!(
            num <= records.len(),
            "num {num} exceeds the {} records",
            records.len()
        );
        records.truncate(num);
        self.records = records.into_iter();
        self.record_and_position
            .set(None, offset, skip_count_of_first);
    }
}

impl<E: Send> RecordIterator<E> for ArrayResultIterator<E> {
    fn next(&mut self) -> Option<RecordAndPosition<E>> {
        let record = self.records.next()?;
        self.record_and_position.set_next(record);
        self.record_and_position.take()
    }

    fn release_batch(&mut self) {
        run(&self.recycler);
    }
}

/// Flink `IteratorResultIterator`: the records of an iterator.
pub struct IteratorResultIterator<E> {
    recycler: Option<Recycler>,
    records: Box<dyn Iterator<Item = E> + Send>,
    record_and_position: MutableRecordAndPosition<E>,
}

impl<E> IteratorResultIterator<E> {
    /// Records from `records`, the first one at `offset` with `starting_skip_count` records
    /// already skipped.
    pub fn new(
        records: impl Iterator<Item = E> + Send + 'static,
        offset: i64,
        starting_skip_count: i64,
    ) -> Self {
        let mut record_and_position = MutableRecordAndPosition::new();
        record_and_position.set_position(offset, starting_skip_count);
        Self {
            recycler: None,
            records: Box::new(records),
            record_and_position,
        }
    }

    /// As [`Self::new`], running `recycler` when the batch is released.
    pub fn with_recycler(
        records: impl Iterator<Item = E> + Send + 'static,
        offset: i64,
        starting_skip_count: i64,
        recycler: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        Self {
            recycler: Some(Box::new(recycler)),
            ..Self::new(records, offset, starting_skip_count)
        }
    }
}

impl<E: Send> RecordIterator<E> for IteratorResultIterator<E> {
    fn next(&mut self) -> Option<RecordAndPosition<E>> {
        let record = self.records.next()?;
        self.record_and_position.set_next(record);
        self.record_and_position.take()
    }

    fn release_batch(&mut self) {
        run(&self.recycler);
    }
}

/// Flink `SingletonResultIterator`: at most one record.
pub struct SingletonResultIterator<E> {
    recycler: Option<Recycler>,
    element: Option<RecordAndPosition<E>>,
}

impl<E> Default for SingletonResultIterator<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> SingletonResultIterator<E> {
    /// An iterator without a record and without a recycler.
    pub fn new() -> Self {
        Self {
            recycler: None,
            element: None,
        }
    }

    /// An iterator that runs `recycler` when its batch is released.
    pub fn with_recycler(recycler: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            recycler: Some(Box::new(recycler)),
            element: None,
        }
    }

    /// `set`.
    pub fn set(&mut self, element: E, offset: i64, skip_count: i64) {
        self.element = Some(RecordAndPosition::new(element, offset, skip_count));
    }
}

impl<E: Send> RecordIterator<E> for SingletonResultIterator<E> {
    fn next(&mut self) -> Option<RecordAndPosition<E>> {
        self.element.take()
    }

    fn release_batch(&mut self) {
        run(&self.recycler);
    }
}

/// Flink `RecordMapperWrapperRecordIterator`: maps every record of the wrapped iterator.
pub struct RecordMapperWrapperRecordIterator<I, O> {
    wrapped: Box<dyn RecordIterator<I>>,
    mapper: std::sync::Arc<dyn Fn(I) -> O + Send + Sync>,
}

impl<I, O> RecordMapperWrapperRecordIterator<I, O> {
    /// Wraps `wrapped`, mapping its records with `mapper`.
    pub fn new(
        wrapped: Box<dyn RecordIterator<I>>,
        mapper: std::sync::Arc<dyn Fn(I) -> O + Send + Sync>,
    ) -> Self {
        Self { wrapped, mapper }
    }
}

impl<I: Send, O: Send> RecordIterator<O> for RecordMapperWrapperRecordIterator<I, O> {
    fn next(&mut self) -> Option<RecordAndPosition<O>> {
        let record = self.wrapped.next()?;
        let mapper = &self.mapper;
        Some(record.map(|record| mapper(record)))
    }

    fn release_batch(&mut self) {
        self.wrapped.release_batch();
    }
}

struct MappedReader<I, O> {
    wrapped: Box<dyn BulkFormatReader<I>>,
    mapper: std::sync::Arc<dyn Fn(I) -> O + Send + Sync>,
}

impl<I, O> Closeable for MappedReader<I, O> {
    fn close(&mut self) -> io::Result<()> {
        self.wrapped.close()
    }
}

impl<I: Send + 'static, O: Send + 'static> BulkFormatReader<O> for MappedReader<I, O> {
    fn read_batch(&mut self) -> io::Result<Option<Box<dyn RecordIterator<O>>>> {
        Ok(self.wrapped.read_batch()?.map(|iterator| {
            Box::new(RecordMapperWrapperRecordIterator::new(
                iterator,
                std::sync::Arc::clone(&self.mapper),
            )) as Box<dyn RecordIterator<O>>
        }))
    }
}

/// `RecordMapperWrapperRecordIterator.wrapReader`.
pub fn wrap_reader<I: Send + 'static, O: Send + 'static>(
    wrapped_reader: Box<dyn BulkFormatReader<I>>,
    record_mapper: impl Fn(I) -> O + Send + Sync + 'static,
) -> Box<dyn BulkFormatReader<O>> {
    Box::new(MappedReader {
        wrapped: wrapped_reader,
        mapper: std::sync::Arc::new(record_mapper),
    })
}
