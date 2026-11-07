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
// Ported from flink-connector-files src/test/.../util/{Array,Iterator,Singleton}ResultIteratorTest.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The `util` package: positions, result iterators, the pool and the helpers.

use koral_connector_files::{
    ArrayResultIterator, BulkFormatReader, CheckpointedPosition, Closeable, IteratorResultIterator,
    MutableRecordAndPosition, Pool, RecordAndPosition, RecordIterator, SingletonResultIterator,
    do_with_cleanup_on_exception, for_each_remaining, wrap_reader,
};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

// ---- CheckpointedPosition ----

#[test]
fn a_position_holds_its_offset_and_skip_count() {
    let position = CheckpointedPosition::new(42, 7);
    assert_eq!(position.get_offset(), 42);
    assert_eq!(position.get_records_after_offset(), 7);
    assert_eq!(position, CheckpointedPosition::new(42, 7));
    assert_ne!(position, CheckpointedPosition::new(42, 8));
    assert_ne!(position, CheckpointedPosition::new(43, 7));
}

#[test]
fn a_position_prints_no_offset_by_name() {
    assert_eq!(
        CheckpointedPosition::new(CheckpointedPosition::NO_OFFSET, 3).to_string(),
        "CheckpointedPosition: offset=NO_OFFSET, recordsToSkip=3"
    );
    assert_eq!(
        CheckpointedPosition::new(10, 3).to_string(),
        "CheckpointedPosition: offset=10, recordsToSkip=3"
    );
    assert_eq!(CheckpointedPosition::NO_OFFSET, -1);
}

#[test]
#[should_panic(expected = "offset must be >= 0 or NO_OFFSET")]
fn a_position_rejects_an_offset_below_no_offset() {
    let _ = CheckpointedPosition::new(-2, 0);
}

#[test]
#[should_panic(expected = "recordsAfterOffset must be >= 0")]
fn a_position_rejects_a_negative_skip_count() {
    let _ = CheckpointedPosition::new(0, -1);
}

// ---- RecordAndPosition ----

#[test]
fn a_record_with_position_prints_like_flink() {
    let record = RecordAndPosition::new("rec", 5, 9);
    assert_eq!(record.to_string(), "rec @ 5 + 9");
    assert_eq!(*record.get_record(), "rec");
    assert_eq!(record.get_offset(), 5);
    assert_eq!(record.get_record_skip_count(), 9);
    assert_eq!(
        RecordAndPosition::<()>::NO_OFFSET,
        CheckpointedPosition::NO_OFFSET
    );
}

#[test]
fn the_mutable_position_counts_records() {
    let mut mutable = MutableRecordAndPosition::new();
    assert!(mutable.take().is_none());
    mutable.set(Some("a"), 10, 1);
    assert_eq!(mutable.take().unwrap().to_string(), "a @ 10 + 1");
    mutable.set_position(20, 5);
    mutable.set_next("b");
    mutable.set_next("c");
    assert_eq!(mutable.get_record(), Some(&"c"));
    assert_eq!(mutable.get_offset(), 20);
    assert_eq!(mutable.get_record_skip_count(), 7);
    let taken = mutable.take().unwrap();
    assert_eq!(
        (
            *taken.get_record(),
            taken.get_offset(),
            taken.get_record_skip_count()
        ),
        ("c", 20, 7)
    );
}

// ---- ArrayResultIteratorTest ----

#[test]
fn array_empty_construction() {
    let mut iter = ArrayResultIterator::<u8>::new();
    assert!(iter.next().is_none());
}

#[test]
fn array_get_elements() {
    let elements = vec!["1", "2", "3", "4"];
    let initial_pos = 1422;
    let initial_skip_count = 17;
    let mut iter = ArrayResultIterator::new();
    iter.set(
        elements.clone(),
        elements.len(),
        initial_pos,
        initial_skip_count,
    );
    for (i, element) in elements.iter().enumerate() {
        let rec_and_pos = iter.next().unwrap();
        assert_eq!(rec_and_pos.get_record(), element);
        assert_eq!(rec_and_pos.get_offset(), initial_pos);
        assert_eq!(
            rec_and_pos.get_record_skip_count(),
            initial_skip_count + i as i64 + 1
        );
    }
}

#[test]
fn array_exhausted() {
    let mut iter = ArrayResultIterator::new();
    iter.set(vec!["1", "2"], 2, 0, 0);
    iter.next();
    iter.next();
    assert!(iter.next().is_none());
}

#[test]
fn array_sub_range() {
    let mut iter = ArrayResultIterator::new();
    iter.set(vec!["1", "2", "3"], 2, 0, 0);
    assert!(iter.next().is_some());
    assert!(iter.next().is_some());
    assert!(iter.next().is_none());
}

#[test]
fn array_no_recycler() {
    let mut iter = ArrayResultIterator::<u8>::new();
    iter.release_batch();
}

#[test]
fn array_recycler() {
    let recycled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&recycled);
    let mut iter =
        ArrayResultIterator::<u8>::with_recycler(move || flag.store(true, Ordering::SeqCst));
    iter.release_batch();
    assert!(recycled.load(Ordering::SeqCst));
}

#[test]
fn array_can_be_set_again_after_it_was_exhausted() {
    let mut iter = ArrayResultIterator::new();
    iter.set(vec![1], 1, 0, 0);
    assert_eq!(iter.next().unwrap().into_record(), 1);
    iter.set(vec![2, 3], 2, 100, 5);
    let second = iter.next().unwrap();
    assert_eq!(
        (second.get_offset(), second.get_record_skip_count()),
        (100, 6)
    );
}

// ---- IteratorResultIteratorTest ----

#[test]
fn iterator_get_elements() {
    let elements = vec!["1", "2", "3", "4"];
    let initial_pos = 1422;
    let initial_skip_count = 17;
    let mut iter = IteratorResultIterator::new(
        elements.clone().into_iter(),
        initial_pos,
        initial_skip_count,
    );
    for (i, element) in elements.iter().enumerate() {
        let rec_and_pos = iter.next().unwrap();
        assert_eq!(rec_and_pos.get_record(), element);
        assert_eq!(rec_and_pos.get_offset(), initial_pos);
        assert_eq!(
            rec_and_pos.get_record_skip_count(),
            initial_skip_count + i as i64 + 1
        );
    }
}

#[test]
fn iterator_exhausted() {
    let mut iter = IteratorResultIterator::new(vec!["1", "2"].into_iter(), 0, 0);
    iter.next();
    iter.next();
    assert!(iter.next().is_none());
}

#[test]
fn iterator_recycler_runs_on_release() {
    let count = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&count);
    let mut iter =
        IteratorResultIterator::with_recycler(std::iter::empty::<u8>(), 0, 0, move || {
            counter.fetch_add(1, Ordering::SeqCst);
        });
    iter.release_batch();
    iter.release_batch();
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

// ---- SingletonResultIteratorTest ----

#[test]
fn singleton_empty_construction() {
    let mut iter = SingletonResultIterator::<u8>::new();
    assert!(iter.next().is_none());
}

#[test]
fn singleton_get_element() {
    let pos = 1422;
    let skip_count = 17;
    let mut iter = SingletonResultIterator::new();
    iter.set("element", pos, skip_count);
    let record = iter.next().unwrap();
    assert_eq!(*record.get_record(), "element");
    assert_eq!(record.get_offset(), pos);
    assert_eq!(record.get_record_skip_count(), skip_count);
}

#[test]
fn singleton_exhausted() {
    let mut iter = SingletonResultIterator::new();
    iter.set("x", 1, 2);
    iter.next();
    assert!(iter.next().is_none());
}

#[test]
fn singleton_no_recycler() {
    let mut iter = SingletonResultIterator::<u8>::new();
    iter.release_batch();
}

#[test]
fn singleton_recycler() {
    let recycled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&recycled);
    let mut iter =
        SingletonResultIterator::<u8>::with_recycler(move || flag.store(true, Ordering::SeqCst));
    iter.release_batch();
    assert!(recycled.load(Ordering::SeqCst));
}

// ---- Pool ----

#[test]
fn a_pool_hands_out_what_was_added_and_recycled() {
    let pool = Pool::new(2);
    assert!(pool.try_poll_entry().is_none());
    pool.add("a");
    pool.add("b");
    let first = pool.poll_entry();
    let second = pool.try_poll_entry().unwrap();
    assert_eq!((first, second), ("a", "b"));
    assert!(pool.try_poll_entry().is_none());
    let recycler = pool.recycler();
    recycler(first);
    assert_eq!(pool.poll_entry(), "a");
}

#[test]
#[should_panic(expected = "No space left in pool")]
fn a_pool_refuses_more_objects_than_its_capacity() {
    let pool = Pool::new(1);
    pool.add(1);
    pool.add(2);
}

#[test]
fn polling_an_empty_pool_waits_for_a_recycled_object() {
    let pool = Pool::new(1);
    pool.add(7);
    let taken = pool.poll_entry();
    let recycler = pool.recycler();
    let handle = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(50));
        recycler(taken + 1);
    });
    assert_eq!(pool.poll_entry(), 8);
    handle.join().unwrap();
}

// ---- Utils ----

struct CloseCounter {
    closed: Arc<AtomicUsize>,
}

impl Closeable for CloseCounter {
    fn close(&mut self) -> io::Result<()> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn cleanup_on_exception_closes_only_when_the_code_fails() {
    let closed = Arc::new(AtomicUsize::new(0));
    let mut resource = CloseCounter {
        closed: Arc::clone(&closed),
    };
    assert_eq!(
        do_with_cleanup_on_exception(&mut resource, || Ok(5)).unwrap(),
        5
    );
    assert_eq!(closed.load(Ordering::SeqCst), 0);
    let error = do_with_cleanup_on_exception(&mut resource, || -> io::Result<()> {
        Err(io::Error::other("boom"))
    })
    .unwrap_err();
    assert_eq!(error.to_string(), "boom");
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[test]
fn cleanup_on_exception_closes_and_continues_unwinding_on_a_panic() {
    let closed = Arc::new(AtomicUsize::new(0));
    let mut resource = CloseCounter {
        closed: Arc::clone(&closed),
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        do_with_cleanup_on_exception(&mut resource, || -> io::Result<()> { panic!("kaboom") })
    }));
    assert!(outcome.is_err());
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

struct VecReader {
    batches: Vec<Vec<i32>>,
    closed: Arc<AtomicUsize>,
    fail_after: Option<usize>,
    fail_on_close: bool,
    read: usize,
}

impl VecReader {
    fn new(batches: Vec<Vec<i32>>, closed: &Arc<AtomicUsize>) -> Self {
        Self {
            batches,
            closed: Arc::clone(closed),
            fail_after: None,
            fail_on_close: false,
            read: 0,
        }
    }
}

impl Closeable for VecReader {
    fn close(&mut self) -> io::Result<()> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        if self.fail_on_close {
            Err(io::Error::other("close failed"))
        } else {
            Ok(())
        }
    }
}

impl BulkFormatReader<i32> for VecReader {
    fn read_batch(&mut self) -> io::Result<Option<Box<dyn RecordIterator<i32>>>> {
        if self.fail_after == Some(self.read) {
            return Err(io::Error::other("read failed"));
        }
        if self.read >= self.batches.len() {
            return Ok(None);
        }
        let batch = self.batches[self.read].clone();
        self.read += 1;
        Ok(Some(Box::new(IteratorResultIterator::new(
            batch.into_iter(),
            0,
            0,
        ))))
    }
}

#[test]
fn for_each_remaining_visits_every_record_and_closes_the_reader() {
    let closed = Arc::new(AtomicUsize::new(0));
    let mut reader = VecReader::new(vec![vec![1, 2], vec![3]], &closed);
    let mut seen = Vec::new();
    for_each_remaining(&mut reader, |record| seen.push(record)).unwrap();
    assert_eq!(seen, vec![1, 2, 3]);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[test]
fn for_each_remaining_closes_the_reader_when_reading_fails() {
    let closed = Arc::new(AtomicUsize::new(0));
    let mut reader = VecReader::new(vec![vec![1], vec![2]], &closed);
    reader.fail_after = Some(1);
    let mut seen = Vec::new();
    let error = for_each_remaining(&mut reader, |record| seen.push(record)).unwrap_err();
    assert_eq!(error.to_string(), "read failed");
    assert_eq!(seen, vec![1]);
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[test]
fn a_failure_to_close_replaces_the_result() {
    let closed = Arc::new(AtomicUsize::new(0));
    let mut reader = VecReader::new(vec![vec![1]], &closed);
    reader.fail_on_close = true;
    let error = for_each_remaining(&mut reader, |_| {}).unwrap_err();
    assert_eq!(error.to_string(), "close failed");
}

// ---- RecordMapperWrapperRecordIterator ----

#[test]
fn a_wrapped_reader_maps_every_record_and_keeps_the_positions() {
    let closed = Arc::new(AtomicUsize::new(0));
    let reader = VecReader::new(vec![vec![1, 2], vec![3]], &closed);
    let mut mapped = wrap_reader(Box::new(reader), |value: i32| format!("v{value}"));
    let mut batch = mapped.read_batch().unwrap().unwrap();
    let first = batch.next().unwrap();
    assert_eq!(
        (
            first.get_record().as_str(),
            first.get_offset(),
            first.get_record_skip_count()
        ),
        ("v1", 0, 1)
    );
    assert_eq!(batch.next().unwrap().into_record(), "v2");
    assert!(batch.next().is_none());
    batch.release_batch();
    let mut batch = mapped.read_batch().unwrap().unwrap();
    assert_eq!(batch.next().unwrap().into_record(), "v3");
    assert!(mapped.read_batch().unwrap().is_none());
    mapped.close().unwrap();
    assert_eq!(closed.load(Ordering::SeqCst), 1);
}

#[test]
#[should_panic(expected = "pool capacity must be positive")]
fn a_pool_of_no_capacity_is_refused() {
    let _ = Pool::<u8>::new(0);
}

#[test]
#[should_panic(expected = "exceeds the 2 records")]
fn an_array_iterator_refuses_more_records_than_it_has() {
    ArrayResultIterator::<u8>::new().set(vec![1, 2], 3, 0, 0);
}
