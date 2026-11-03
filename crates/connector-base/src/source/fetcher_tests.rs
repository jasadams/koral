// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral: SplitFetcherTest.testWakeup's FetchTask/full-put
// collaboration, with deterministic registration rather than scheduler timing.

use super::*;
use std::future::Future;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Wake, Waker};
use std::time::Duration;

struct Split;
impl SourceSplit for Split {
    fn split_id(&self) -> &str {
        "split"
    }
}

struct Batch {
    record: Option<u32>,
    finished: HashSet<String>,
}
impl RecordsWithSplitIds<u32> for Batch {
    fn next_split(&mut self) -> Option<&str> {
        Some("split")
    }
    fn next_record_from_split(&mut self) -> Option<u32> {
        self.record.take()
    }
    fn finished_splits(&self) -> &HashSet<String> {
        &self.finished
    }
}

struct Reader(AtomicUsize);
impl SplitReader<u32, Split> for Reader {
    fn fetch(&self) -> io::Result<Records<u32>> {
        assert_eq!(
            self.0.fetch_add(1, Ordering::SeqCst),
            0,
            "lastRecords was lost and fetched again"
        );
        Ok(Box::new(Batch {
            record: Some(123),
            finished: HashSet::from(["split".into()]),
        }))
    }
    fn handle_splits_changes(&self, _: SplitsChange<'_, Split>) -> io::Result<()> {
        Ok(())
    }
    fn wake_up(&self) {
        panic!("a parked put must wake the producer, not native fetch");
    }
    fn close(&self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct Probe(AtomicUsize);
impl Wake for Probe {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback() {
    let queue: Handover<Records<u32>> = Handover::new(1.try_into().unwrap());
    let mut filler = queue.producer();
    assert!(
        filler
            .put(Box::new(Batch {
                record: None,
                finished: HashSet::new()
            }))
            .await
            .is_ok()
    );
    let callbacks = Arc::new(AtomicUsize::new(0));
    let hook_calls = callbacks.clone();
    let hook_queue = queue.clone();
    let mut runner = Runner::new(
        0,
        queue.clone(),
        Arc::new(Reader(AtomicUsize::new(0))),
        Handle::current(),
        Arc::new(|error| panic!("unexpected native error: {error}")),
        Box::new(|producer| {
            producer.release();
        }),
        Arc::new(move |ids| {
            assert_eq!(ids, ["split"]);
            assert_eq!(
                hook_queue.len(),
                1,
                "callback must follow the successful put"
            );
            hook_calls.fetch_add(1, Ordering::SeqCst);
        }),
        false,
    );
    let fetcher = runner.fetcher();
    {
        let guard = fetcher.0.state.lock();
        let mut state = guard.borrow_mut();
        state.assigned.insert("split".into(), Arc::new(Split));
        state.running = Some(RunningTask::Fetch);
    }
    let probe = Arc::new(Probe::default());
    let waker = Waker::from(probe.clone());
    let mut pending = Box::pin(runner.fetch.run(&fetcher));
    // This poll runs native fetch and actually registers Producer.put's wake on
    // the full queue before the wakeup request, with no timing assumptions.
    assert!(
        pending
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert_eq!(probe.0.load(Ordering::SeqCst), 0);
    fetcher.wake_up(true);
    assert!(
        probe.0.load(Ordering::SeqCst) > 0,
        "registered put was not woken"
    );
    tokio::time::timeout(Duration::from_secs(10), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(runner.fetch.last_records.is_some());
    assert_eq!(callbacks.load(Ordering::SeqCst), 0);
    assert!(fetcher.assigned_splits().contains_key("split"));
    drop(queue.poll());
    tokio::time::timeout(Duration::from_secs(10), runner.fetch.run(&fetcher))
        .await
        .unwrap()
        .unwrap();
    assert!(runner.fetch.last_records.is_none());
    assert_eq!(callbacks.load(Ordering::SeqCst), 1);
    assert!(fetcher.assigned_splits().is_empty());
    assert_eq!(queue.poll().unwrap().next_record_from_split(), Some(123));
}
