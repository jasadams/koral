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
// Modified for Koral from flink-connector-base
// src/test/java/org/apache/flink/connector/base/source/reader/
// SourceReaderBaseTest.java#testPerSplitWatermark at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Cross-crate conformance: `SourceReaderBase`'s per-split watermarks behind
//! `SourceOperator` and the progressive event-time logic.

use koral_connector_api::eventtime::Watermark;
use koral_connector_api::{SimpleVersionedSerializer, SourceReaderContext};
use koral_connector_base::test_utils::{
    Batch, DEADLINE, HookLog, MockReader, OnEventWatermarkGenerator, RecordTimestampAssigner,
    RecordingReaderContext, Split, TestEmitter, TestHooks, TestReader, TestRecord, values,
};
use koral_runtime::coordination::OperatorEvent;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    OperatorEventHandler, Output, StreamOperator, StreamOperatorParameters,
};
use koral_runtime::source::operator::{DataInputStatus, OperatorEventGateway, SourceOperator};
use koral_runtime::source::output::{DataOutput, SharedDataOutput};
use koral_runtime::source::timestamps::{
    ProgressiveTimestampsAndWatermarks, WatermarkGeneratorFactory,
};
use koral_runtime::state::{DefaultOperatorStateBackend, StateInitializationContext};
use koral_runtime::streamrecord::StreamRecord;
use koral_runtime::test_utils::{TestProcessingTimeService, blocking_reader_closer};
use koral_runtime::watermarkstatus::WatermarkStatus;
use std::cell::RefCell;
use std::io;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct SplitSerializer;

impl SimpleVersionedSerializer<Split> for SplitSerializer {
    fn version(&self) -> i32 {
        1
    }

    fn serialize(&self, split: &Split) -> io::Result<Vec<u8>> {
        let mut bytes = split.id.as_bytes().to_vec();
        bytes.extend(split.position.to_be_bytes());
        Ok(bytes)
    }

    fn deserialize(&self, _version: i32, bytes: &[u8]) -> io::Result<Split> {
        let (id, position) = bytes.split_at(bytes.len().saturating_sub(8));
        let position = u64::from_be_bytes(
            position
                .try_into()
                .map_err(|_| io::Error::other("the split position is eight bytes"))?,
        );
        Ok(Split::new(
            std::str::from_utf8(id).map_err(|_| io::Error::other("the split id is UTF-8"))?,
            usize::try_from(position).map_err(|_| io::Error::other("the position fits usize"))?,
        ))
    }
}

struct NoopGateway;

impl OperatorEventGateway for NoopGateway {
    fn send_event_to_coordinator(&self, _event: Box<dyn OperatorEvent>) {}
}

struct CollectingOutput {
    records: Rc<RefCell<Vec<i64>>>,
    watermarks: Rc<RefCell<Vec<i64>>>,
}

impl CollectingOutput {
    fn new() -> Self {
        Self {
            records: Rc::new(RefCell::new(Vec::new())),
            watermarks: Rc::new(RefCell::new(Vec::new())),
        }
    }

    fn shared(self) -> SharedDataOutput<koral_connector_base::test_utils::TestRecord> {
        Rc::new(RefCell::new(self))
    }
}

impl DataOutput<koral_connector_base::test_utils::TestRecord> for CollectingOutput {
    fn emit_record(
        &mut self,
        record: &StreamRecord<koral_connector_base::test_utils::TestRecord>,
    ) -> io::Result<()> {
        if let koral_connector_base::test_utils::TestRecord::Value(value) = record.value() {
            self.records.borrow_mut().push(*value);
        }
        Ok(())
    }

    fn emit_watermark(&mut self, watermark: Watermark) -> io::Result<()> {
        self.watermarks.borrow_mut().push(watermark.timestamp());
        Ok(())
    }

    fn emit_watermark_status(&mut self, _status: WatermarkStatus) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn per_split_watermarks_behind_source_operator() {
    for emit_before_split_addition in [false, true] {
        run_scenario(emit_before_split_addition).await;
    }
}

async fn run_scenario(emit_before_split_addition: bool) {
    let (mock, _events) = MockReader::new();
    let factory = mock.clone();
    let context = Rc::new(RecordingReaderContext::new()) as Rc<dyn SourceReaderContext>;
    let hooks = TestHooks {
        log: Arc::new(Mutex::new(HookLog::default())),
        context: context.clone(),
    };
    let reader = TestReader::new(
        tokio::runtime::Handle::current(),
        move || factory.clone(),
        NonZeroUsize::new(2).expect("a non-zero queue capacity"),
        false,
        TestEmitter::new(),
        hooks,
        context,
        DEADLINE,
    );

    let time_service = TestProcessingTimeService::with_current_time(0);
    let generator_factory: Rc<dyn WatermarkGeneratorFactory<TestRecord>> = Rc::new(
        || -> Box<dyn koral_connector_api::eventtime::WatermarkGenerator<TestRecord>> {
            Box::new(OnEventWatermarkGenerator)
        },
    );
    let event_time_logic = ProgressiveTimestampsAndWatermarks::new(
        Rc::new(RefCell::new(RecordTimestampAssigner)),
        generator_factory,
        Rc::new(time_service.clone()),
        0,
    );
    let operator_output: Rc<RefCell<dyn Output<TestRecord>>> =
        Rc::new(RefCell::new(koral_runtime::test_utils::CollectingOutput::<
            TestRecord,
        >::new()));
    let mut operator = SourceOperator::new(
        StreamOperatorParameters::new(OperatorId::new(1), operator_output)
            .with_processing_time_service(Rc::new(time_service)),
        Box::new(reader),
        Rc::new(SplitSerializer),
        Rc::new(NoopGateway),
        Box::new(event_time_logic),
        0,
        "localhost".to_owned(),
        false,
        blocking_reader_closer(),
    );
    let output = CollectingOutput::new();
    let records = output.records.clone();
    let watermarks = output.watermarks.clone();
    let shared = output.shared();
    operator
        .initialize_operator_state(&StateInitializationContext::new(
            None,
            DefaultOperatorStateBackend::new(),
        ))
        .expect("the state initializes");
    operator.open().expect("the operator opens");
    if emit_before_split_addition {
        assert_eq!(
            operator.emit_next(shared.clone()).expect("the first poll"),
            DataInputStatus::NothingAvailable
        );
    }
    operator.handle_operator_event(Box::new(
        koral_runtime::source::event::AddSplitEvent::new(
            &[Split::new("0", 0), Split::new("1", 0)],
            &SplitSerializer,
        )
        .expect("the splits serialize"),
    ));

    mock.emit(
        Batch::empty()
            .with_records("0", &values(&[100, 200, 300]))
            .with_records("1", &values(&[150, 250, 350])),
    );
    mock.stop();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut checked_three = false;
    loop {
        let status = operator
            .emit_next(shared.clone())
            .expect("the source reader polls");
        if !checked_three && records.borrow().len() >= 3 {
            assert!(
                watermarks.borrow().is_empty(),
                "no watermark may be emitted after the first three records while the second split has not reported"
            );
            checked_three = true;
        }
        if records.borrow().len() >= 6 || status == DataInputStatus::EndOfInput {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for records");
        }
        if status == DataInputStatus::NothingAvailable {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    assert!(checked_three, "the three-record phase was observed");

    let mut records = records.borrow().clone();
    records.sort_unstable();
    assert_eq!(records, [100, 150, 200, 250, 300, 350]);
    assert_eq!(*watermarks.borrow(), [150, 250, 300]);

    let mut close = operator.close_reader();
    tokio::time::timeout(Duration::from_secs(5), &mut close)
        .await
        .expect("the reader closes before the test ends");
    drop(close);
}
