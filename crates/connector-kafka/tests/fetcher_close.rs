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
// Ported from flink-connector-kafka src/test/.../source/KafkaSourceBuilderTest.java,
// Tests of this port; Flink closes the consumer in KafkaPartitionSplitReader.close(), which the
// split fetcher calls when it shuts down.

//! Every retired fetcher closes the consumer of its reader.
//!
//! Creating a consumer connects to nothing, so no broker is needed.

use koral_connector_kafka::reader::{
    KafkaPartitionSplitReader, KafkaSourceFetcherManager, closed_consumers, live_consumers,
    live_readers,
};
use koral_connector_kafka::types::Properties;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

/// The consumer count is process-wide, so the tests of this file run one at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn properties() -> Properties {
    let mut props = Properties::new();
    props.set_property("bootstrap.servers", "127.0.0.1:1");
    props.set_property("group.id", "fetcher-close");
    props
}

#[test]
fn retired_fetchers_close_their_consumers() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let baseline = live_consumers();
    let readers_baseline = live_readers();
    let closed_baseline = closed_consumers();
    let props = properties();
    let (mut manager, _committer) = KafkaSourceFetcherManager::create(
        runtime.handle().clone(),
        move || KafkaPartitionSplitReader::new(&props, 0, None).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        false,
        |_| {},
    );
    for generation in 1..=6usize {
        let fetcher = manager.start_fetcher(Vec::new());
        assert_eq!(
            live_consumers(),
            baseline + 1,
            "generation {generation} is open"
        );
        // retire the fetcher, as the manager does when it closes
        fetcher.shutdown();
        drop(fetcher);
        let deadline = Instant::now() + Duration::from_secs(30);
        while live_consumers() != baseline || live_readers() != readers_baseline {
            assert!(
                Instant::now() < deadline,
                "generation {generation}: the retired fetcher did not close its consumer and release its reader"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        // the fetcher closed the consumer itself, once, when it shut down
        assert_eq!(
            closed_consumers() - closed_baseline,
            generation,
            "generation {generation}: close was not called on the retired fetcher's reader"
        );
    }
    runtime.block_on(manager.close(Duration::from_secs(10)));
    assert_eq!(live_consumers(), baseline);
    assert_eq!(live_readers(), readers_baseline);
}

#[test]
fn a_reader_dropped_without_running_releases_its_consumer() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let before = live_consumers();
    let reader = KafkaPartitionSplitReader::new(&properties(), 0, None).unwrap();
    assert!(live_consumers() > before);
    drop(reader);
    assert_eq!(live_consumers(), before);
}
