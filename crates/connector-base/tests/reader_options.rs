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
// Modified for Koral from flink-connector-base reader/SourceReaderOptions.java and
// flink-core configuration/PipelineOptions.java (ALLOW_UNALIGNED_SOURCE_SPLITS) at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The options of a source reader.

use koral_connector_api::config::Configuration;
use koral_connector_base::source::{
    ALLOW_UNALIGNED_SOURCE_SPLITS, ELEMENT_QUEUE_CAPACITY, SOURCE_READER_CLOSE_TIMEOUT,
    SourceReaderContext, SourceReaderOptions,
};
use koral_connector_base::source::{Records, RecordsWithSplitIds, SplitReader, SplitsChange};
use koral_connector_base::test_utils::{
    HookLog, MockReader, RecordingReaderContext, Split, TestEmitter, TestHooks, TestReader,
    TestRecord,
};
use std::collections::HashSet;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[test]
fn the_options_have_flinks_keys_and_defaults() {
    assert_eq!(
        SOURCE_READER_CLOSE_TIMEOUT.key(),
        "source.reader.close.timeout"
    );
    assert_eq!(
        ELEMENT_QUEUE_CAPACITY.key(),
        "source.reader.element.queue.capacity"
    );
    assert_eq!(
        ALLOW_UNALIGNED_SOURCE_SPLITS.key(),
        "pipeline.watermark-alignment.allow-unaligned-source-splits"
    );
    let config = Configuration::new();
    assert_eq!(
        config.get(&SOURCE_READER_CLOSE_TIMEOUT).unwrap(),
        Some(30000)
    );
    assert_eq!(config.get(&ELEMENT_QUEUE_CAPACITY).unwrap(), Some(2));
    assert_eq!(
        config.get(&ALLOW_UNALIGNED_SOURCE_SPLITS).unwrap(),
        Some(false)
    );
    assert_eq!(
        SourceReaderOptions::new(&config).unwrap(),
        SourceReaderOptions {
            source_reader_close_timeout: 30000,
            element_queue_capacity: 2,
        }
    );
}

#[test]
fn the_options_are_read_from_the_configuration() {
    let mut config = Configuration::new();
    config.set_string("source.reader.close.timeout", "5");
    config.set_string("source.reader.element.queue.capacity", "7");
    assert_eq!(
        SourceReaderOptions::new(&config).unwrap(),
        SourceReaderOptions {
            source_reader_close_timeout: 5,
            element_queue_capacity: 7,
        }
    );
}

#[test]
fn an_unparsable_option_is_an_error() {
    let mut config = Configuration::new();
    config.set_string("source.reader.element.queue.capacity", "many");
    let error = SourceReaderOptions::new(&config).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("source.reader.element.queue.capacity"),
        "{error}"
    );
}

fn reader_from(config: &Configuration) -> Result<TestReader, koral_connector_api::ConfigError> {
    let (mock, _events) = MockReader::new();
    let context = Rc::new(RecordingReaderContext::new()) as Rc<dyn SourceReaderContext>;
    let hooks = TestHooks {
        log: Arc::new(Mutex::new(HookLog::default())),
        context: Rc::clone(&context),
    };
    TestReader::from_configuration(
        tokio::runtime::Handle::current(),
        move || mock.clone(),
        TestEmitter::new(),
        hooks,
        config,
        context,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_is_built_from_the_configuration() {
    let reader = reader_from(&Configuration::new()).unwrap();
    assert_eq!(reader.get_number_of_currently_assigned_splits(), 0);

    let mut config = Configuration::new();
    config.set_string("source.reader.element.queue.capacity", "5");
    config.set_string("source.reader.close.timeout", "1");
    config.set_string(
        "pipeline.watermark-alignment.allow-unaligned-source-splits",
        "true",
    );
    assert!(reader_from(&config).is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_needs_a_positive_queue_capacity() {
    for capacity in ["0", "-1"] {
        let mut config = Configuration::new();
        config.set_string("source.reader.element.queue.capacity", capacity);
        let error = reader_from(&config).err().expect("the capacity is refused");
        assert_eq!(error.to_string(), "capacity must be > 0", "{capacity}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_with_an_unparsable_option_is_refused() {
    let mut config = Configuration::new();
    config.set_string(
        "pipeline.watermark-alignment.allow-unaligned-source-splits",
        "maybe",
    );
    assert!(reader_from(&config).is_err());
}

/// A batch without records.
struct EmptyRecords(HashSet<String>);

impl RecordsWithSplitIds<TestRecord> for EmptyRecords {
    fn next_split(&mut self) -> Option<&str> {
        None
    }

    fn next_record_from_split(&mut self) -> Option<TestRecord> {
        None
    }

    fn finished_splits(&self) -> &HashSet<String> {
        &self.0
    }
}

/// A split reader that cannot pause or resume splits, like the default of Flink's
/// `SplitReader`.
struct CannotPause {
    woken: AtomicBool,
}

impl SplitReader<TestRecord, Split> for CannotPause {
    fn fetch(&self) -> io::Result<Records<TestRecord>> {
        while !self.woken.swap(false, Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(Box::new(EmptyRecords(HashSet::new())))
    }

    fn handle_splits_changes(&self, _changes: SplitsChange<'_, Split>) -> io::Result<()> {
        Ok(())
    }

    fn wake_up(&self) {
        self.woken.store(true, Ordering::SeqCst);
    }

    fn close(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Adds a split, asks to pause it and reports whether the fetcher failed within a second.
async fn pausing_fails(config: &Configuration) -> bool {
    let context = Rc::new(RecordingReaderContext::new()) as Rc<dyn SourceReaderContext>;
    let hooks = TestHooks {
        log: Arc::new(Mutex::new(HookLog::default())),
        context: Rc::clone(&context),
    };
    let mut reader = TestReader::from_configuration(
        tokio::runtime::Handle::current(),
        || {
            Arc::new(CannotPause {
                woken: AtomicBool::new(false),
            })
        },
        TestEmitter::new(),
        hooks,
        config,
        context,
    )
    .unwrap();
    reader.add_splits(vec![Split::new("a", 0)]);
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut failed = false;
    while !failed && Instant::now() < deadline {
        // The fetcher knows the split once its assignment task ran; ask until then.
        reader.pause_or_resume_splits(&["a".to_owned()], &[]);
        failed = reader.split_fetcher_manager().check_errors().is_err();
        std::thread::sleep(Duration::from_millis(5));
    }
    reader.close().await;
    failed
}

#[tokio::test(flavor = "multi_thread")]
async fn pausing_with_a_reader_that_cannot_pause_fails_unless_unaligned_splits_are_allowed() {
    assert!(pausing_fails(&Configuration::new()).await);
    let mut config = Configuration::new();
    config.set_string(
        "pipeline.watermark-alignment.allow-unaligned-source-splits",
        "true",
    );
    assert!(!pausing_fails(&config).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_negative_close_timeout_is_accepted_and_acts_as_zero() {
    for (timeout, expected) in [("-1", 0), ("-30000", 0), ("0", 0), ("250", 250), ("1", 1)] {
        let mut config = Configuration::new();
        config.set_string("source.reader.close.timeout", timeout);
        let mut reader = reader_from(&config).unwrap();
        assert_eq!(
            reader.close_timeout(),
            Duration::from_millis(expected),
            "{timeout}"
        );
        // Closing with no time to wait returns at once.
        let started = Instant::now();
        reader.close().await;
        assert!(started.elapsed() < Duration::from_secs(5), "{timeout}");
    }
}
