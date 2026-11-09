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
// Modified for Koral from the pinned SourceOperator and SinkWriterOperator
// checkpoint-state wiring at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Source-to-sink checkpoint/restore integration through the operator state
//! backend: source splits, sink-writer states and committer collector state all
//! round-trip through `StateInitializationContext` and list state.

use koral_connector_api::eventtime::TimestampAssigner;
use koral_connector_api::source::{ReaderOutput, SourceReader};
use koral_connector_api::{
    Committer, InputStatus, Sink, SinkError, SinkWriter, SourceError, Watermark, WriterInit,
};
use koral_runtime::committable::CommittableMessage;
use koral_runtime::committer::CommitterOperator;
use koral_runtime::coordination::JobId;
use koral_runtime::coordination::OperatorEvent;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    Input, OperatorEventHandler, Output, StreamOperator, StreamOperatorParameters,
};
use koral_runtime::sink_writer::SinkWriterOperator;
use koral_runtime::source::event::AddSplitEvent;
use koral_runtime::source::operator::{OperatorEventGateway, SourceOperator};
use koral_runtime::source::timestamps::{NoOpTimestampsAndWatermarks, TimestampsAndWatermarks};
use koral_runtime::state::{
    CheckpointStorage, CheckpointStreamFactory, DefaultOperatorStateBackend,
    FunctionSnapshotContext, JobManagerCheckpointStorage, StateInitializationContext,
};
use koral_runtime::streamrecord::{StreamElement, StreamRecord};
use koral_runtime::test_utils::{
    CollectingOutput, TestProcessingTimeService, TestSplit, TestSplitSerializer,
    blocking_reader_closer,
};
use koral_types::Change;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

struct Assigner;

impl TimestampAssigner<i64> for Assigner {
    fn extract_timestamp(&mut self, _element: &i64, record_timestamp: i64) -> i64 {
        record_timestamp
    }
}

struct NoopGateway;

impl OperatorEventGateway for NoopGateway {
    fn send_event_to_coordinator(&self, _event: Box<dyn OperatorEvent>) {}
}

struct TestReader {
    splits: Arc<Mutex<Vec<TestSplit>>>,
    started: Arc<Mutex<bool>>,
}

impl SourceReader<i64, TestSplit> for TestReader {
    fn start(&mut self) {
        *self.started.lock().unwrap() = true;
    }

    fn poll_next(
        &mut self,
        _output: &mut dyn ReaderOutput<i64>,
    ) -> Result<InputStatus, SourceError> {
        Ok(InputStatus::EndOfInput)
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Vec<TestSplit> {
        self.splits.lock().unwrap().clone()
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        Box::pin(std::future::pending())
    }

    fn add_splits(&mut self, splits: Vec<TestSplit>) {
        self.splits.lock().unwrap().extend(splits);
    }

    fn notify_no_more_splits(&mut self) {}

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(async {})
    }
}

struct TestSink {
    inits: Arc<Mutex<Vec<WriterInit>>>,
}

struct TestWriter;

impl SinkWriter for TestWriter {
    fn write(
        &mut self,
        _change: &Change,
        _context: &dyn koral_connector_api::SinkWriterContext,
    ) -> Result<(), SinkError> {
        Ok(())
    }

    fn flush(&mut self, _end_of_input: bool) -> Result<(), SinkError> {
        Ok(())
    }

    fn write_watermark(&mut self, _watermark: Watermark) -> Result<(), SinkError> {
        Ok(())
    }

    fn snapshot_state(&mut self, _checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        Ok(vec![b"writer-state".to_vec()])
    }

    fn prepare_commit(&mut self) -> Result<Vec<Vec<u8>>, SinkError> {
        Ok(vec![b"committable".to_vec()])
    }

    fn close(self: Box<Self>) -> Result<(), SinkError> {
        Ok(())
    }
}

impl Sink for TestSink {
    fn create_writer(
        &self,
        init: WriterInit,
        _processing_time_service: std::rc::Rc<dyn koral_connector_api::ProcessingTimeService>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        self.inits.lock().unwrap().push(init);
        Ok(Box::new(TestWriter))
    }

    fn create_committer(
        &self,
        _init: koral_connector_api::CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError> {
        Ok(None)
    }
}

struct RecordingCommitter {
    committed: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl Committer for RecordingCommitter {
    fn commit(
        &mut self,
        requests: &mut [koral_connector_api::CommitRequest],
    ) -> Result<(), SinkError> {
        self.committed.lock().unwrap().extend(
            requests
                .iter()
                .map(|request| request.committable().to_vec()),
        );
        Ok(())
    }
}

fn source_operator(
    splits: Arc<Mutex<Vec<TestSplit>>>,
    started: Arc<Mutex<bool>>,
) -> SourceOperator<i64, TestSplit> {
    let logic: Box<dyn TimestampsAndWatermarks<i64>> = Box::new(NoOpTimestampsAndWatermarks::new(
        Rc::new(RefCell::new(Assigner)),
    ));
    let output: Rc<RefCell<dyn Output<i64>>> =
        Rc::new(RefCell::new(CollectingOutput::<i64>::new()));
    SourceOperator::new(
        StreamOperatorParameters::new(OperatorId::new(1), output)
            .with_processing_time_service(Rc::new(TestProcessingTimeService::with_current_time(0))),
        Box::new(TestReader { splits, started }),
        Rc::new(TestSplitSerializer),
        Rc::new(NoopGateway),
        logic,
        0,
        "localhost".to_owned(),
        false,
        blocking_reader_closer(),
    )
}

fn writer_operator(
    sink: TestSink,
    out: Rc<RefCell<CollectingOutput<CommittableMessage>>>,
) -> SinkWriterOperator {
    let output: Rc<RefCell<dyn Output<CommittableMessage>>> = out;
    SinkWriterOperator::new(
        StreamOperatorParameters::new(OperatorId::new(2), output)
            .with_processing_time_service(Rc::new(TestProcessingTimeService::new())),
        Arc::new(sink),
        0,
        1,
        true,
    )
}

fn committer_operator(committed: Arc<Mutex<Vec<Vec<u8>>>>) -> CommitterOperator {
    let output: Rc<RefCell<dyn Output<CommittableMessage>>> =
        Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new()));
    CommitterOperator::new(
        StreamOperatorParameters::new(OperatorId::new(3), output),
        Box::new(RecordingCommitter { committed }),
        0,
        true,
    )
}

#[test]
fn source_writer_and_committer_state_round_trip_through_the_backend() {
    let storage = JobManagerCheckpointStorage::new()
        .create_checkpoint_storage(JobId::new(1))
        .unwrap();
    let location = storage.initialize_location_for_checkpoint(4).unwrap();
    let stream_factory: &dyn CheckpointStreamFactory = &*location;

    // Source: the assigned split is written to the SourceReaderState list and
    // restored into a fresh operator.
    let source_splits = Arc::new(Mutex::new(Vec::new()));
    let source_started = Arc::new(Mutex::new(false));
    let source_backend = DefaultOperatorStateBackend::new();
    let source_context = StateInitializationContext::new(Some(4), source_backend);
    let mut source = source_operator(source_splits.clone(), source_started.clone());
    source.initialize_operator_state(&source_context).unwrap();
    source.open().unwrap();
    source.handle_operator_event(Box::new(
        AddSplitEvent::new(&[TestSplit::new("split-1")], &TestSplitSerializer).unwrap(),
    ));
    source
        .snapshot_operator_state(&FunctionSnapshotContext::new(4, 0))
        .unwrap();
    let source_state = source_context
        .operator_state_store()
        .snapshot(stream_factory)
        .unwrap()
        .expect("source state");

    let restored_backend = DefaultOperatorStateBackend::restore(Some(&source_state)).unwrap();
    let restored_context = StateInitializationContext::new(Some(4), restored_backend);
    let restored_splits = Arc::new(Mutex::new(Vec::new()));
    let restored_started = Arc::new(Mutex::new(false));
    let mut restored_source = source_operator(restored_splits.clone(), restored_started);
    restored_source
        .initialize_operator_state(&restored_context)
        .unwrap();
    restored_source.open().unwrap();
    assert_eq!(
        *restored_splits.lock().unwrap(),
        vec![TestSplit::new("split-1")]
    );

    // Sink writer: writer state is written to writer_raw_states and restored
    // into WriterInit on the next open.
    let writer_inits = Arc::new(Mutex::new(Vec::new()));
    let sink = TestSink {
        inits: writer_inits.clone(),
    };
    let writer_backend = DefaultOperatorStateBackend::new();
    let writer_context = StateInitializationContext::new(Some(4), writer_backend);
    let writer_output = Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new()));
    let mut writer = writer_operator(sink, writer_output.clone());
    writer.initialize_operator_state(&writer_context).unwrap();
    writer.prepare_snapshot_pre_barrier(4).unwrap();
    let committables: Vec<CommittableMessage> = writer_output
        .borrow_mut()
        .take()
        .into_iter()
        .map(|element| match element {
            StreamElement::Record(record) => record.into_value(),
            other => panic!("the writer emitted {other:?} instead of a committable"),
        })
        .collect();
    writer
        .snapshot_operator_state(&FunctionSnapshotContext::new(4, 0))
        .unwrap();
    let writer_state = writer_context
        .operator_state_store()
        .snapshot(stream_factory)
        .unwrap()
        .expect("writer state");

    let restored_writer_backend =
        DefaultOperatorStateBackend::restore(Some(&writer_state)).unwrap();
    let restored_writer_context = StateInitializationContext::new(Some(4), restored_writer_backend);
    let restored_inits = Arc::new(Mutex::new(Vec::new()));
    let restored_sink = TestSink {
        inits: restored_inits.clone(),
    };
    writer_operator(
        restored_sink,
        Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new())),
    )
    .initialize_operator_state(&restored_writer_context)
    .unwrap();
    assert_eq!(
        restored_inits.lock().unwrap()[0].restored,
        vec![b"writer-state".to_vec()]
    );

    // Committer: feed the writer's committables through the operator, snapshot
    // the collector through its list state, restore and re-commit at checkpoint 4.
    let committer_backend = DefaultOperatorStateBackend::new();
    let committer_context = StateInitializationContext::new(None, committer_backend);
    let committed = Arc::new(Mutex::new(Vec::new()));
    let mut committer = committer_operator(committed.clone());
    committer
        .initialize_operator_state(&committer_context)
        .unwrap();
    for message in committables {
        committer
            .process_element(&StreamRecord::new(message))
            .unwrap();
    }
    committer
        .snapshot_operator_state(&FunctionSnapshotContext::new(4, 0))
        .unwrap();
    let committer_state = committer_context
        .operator_state_store()
        .snapshot(stream_factory)
        .unwrap()
        .expect("committer state");
    let restored_committer_backend =
        DefaultOperatorStateBackend::restore(Some(&committer_state)).unwrap();
    let restored_committer_context =
        StateInitializationContext::new(Some(4), restored_committer_backend);
    let restored_committed = Arc::new(Mutex::new(Vec::new()));
    committer_operator(restored_committed.clone())
        .initialize_operator_state(&restored_committer_context)
        .unwrap();
    assert_eq!(
        *restored_committed.lock().unwrap(),
        vec![b"committable".to_vec()]
    );
}
