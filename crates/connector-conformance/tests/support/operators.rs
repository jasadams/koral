//! The operators of a sink as the sink conformance tests drive them, through the operator
//! contract. The test is the task: what the writer emits is read from its output and handed to the
//! committer, and what a checkpoint writes is read back from the state context. The chain that
//! links them in a job is exercised by `koral-runtime`'s operator chain tests and by the job.
#![allow(dead_code)]

use koral_connector_api::io::SimpleVersionedSerializer;
use koral_connector_api::{Committer, Sink};
use koral_runtime::committable::{
    CommittableCollector, CommittableCollectorSerializer, CommittableMessage,
};
use koral_runtime::committer::CommitterOperator;
use koral_runtime::jobgraph::OperatorId;
use koral_runtime::operators::{
    BoundedOneInput, Input, OperatorError, Output, StreamOperator, StreamOperatorParameters,
};
use koral_runtime::sink_writer::SinkWriterOperator;
use koral_runtime::state::{
    DefaultOperatorStateBackend, FunctionSnapshotContext, StateInitializationContext,
};
use koral_runtime::streamrecord::{StreamElement, StreamRecord};
use koral_runtime::test_utils::{CollectingOutput, TestProcessingTimeService};
use koral_types::Change;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

struct BytesSerializer;

impl SimpleVersionedSerializer<Vec<u8>> for BytesSerializer {
    fn version(&self) -> i32 {
        0
    }

    fn serialize(&self, value: &Vec<u8>) -> std::io::Result<Vec<u8>> {
        Ok(value.clone())
    }

    fn deserialize(&self, _version: i32, bytes: &[u8]) -> std::io::Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
}

/// A `SinkWriterOperator` and what it emitted downstream.
pub struct WriterHarness {
    op: SinkWriterOperator,
    out: Rc<RefCell<CollectingOutput<CommittableMessage>>>,
    context: StateInitializationContext,
}

impl WriterHarness {
    /// A writer at subtask 0 of 1, restored from `restored_checkpoint` with the writer states
    /// `restored`.
    pub fn open(
        sink: Arc<dyn Sink>,
        restored: &[Vec<u8>],
        restored_checkpoint: Option<u64>,
    ) -> Result<Self, OperatorError> {
        let backend = DefaultOperatorStateBackend::new();
        backend
            .get_list_state("writer_raw_states", Rc::new(BytesSerializer))
            .update(restored)?;
        let context = StateInitializationContext::new(
            restored_checkpoint.and_then(|checkpoint| i64::try_from(checkpoint).ok()),
            backend,
        );
        Self::open_with_context(sink, context)
    }

    pub fn open_with_context(
        sink: Arc<dyn Sink>,
        context: StateInitializationContext,
    ) -> Result<Self, OperatorError> {
        let out = Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new()));
        let output: Rc<RefCell<dyn Output<CommittableMessage>>> = out.clone();
        let mut op = SinkWriterOperator::new(
            StreamOperatorParameters::new(OperatorId::new(2), output)
                .with_processing_time_service(Rc::new(TestProcessingTimeService::new())),
            sink,
            0,
            1,
            true,
        );
        op.initialize_operator_state(&context)?;
        Ok(Self { op, out, context })
    }

    fn drain(&self) -> Vec<CommittableMessage> {
        let elements = self.out.borrow_mut().take();
        elements
            .into_iter()
            .map(|element| match element {
                StreamElement::Record(record) => record.into_value(),
                other => panic!("the writer emitted {other:?} instead of a committable"),
            })
            .collect()
    }

    pub fn process_element(
        &mut self,
        change: &Change,
        timestamp: Option<i64>,
    ) -> Result<(), OperatorError> {
        let record = match timestamp {
            Some(timestamp) => StreamRecord::with_timestamp(change.clone(), timestamp),
            None => StreamRecord::new(change.clone()),
        };
        self.op.process_element(&record)
    }

    /// Flink's `prepareSnapshotPreBarrier`; returns what the writer emitted.
    pub fn prepare_snapshot_pre_barrier(
        &mut self,
        checkpoint: u64,
    ) -> Result<Vec<CommittableMessage>, OperatorError> {
        self.op
            .prepare_snapshot_pre_barrier(i64::try_from(checkpoint)?)?;
        Ok(self.drain())
    }

    /// Flink's `endInput`; returns what the writer emitted.
    pub fn end_input(&mut self) -> Result<Vec<CommittableMessage>, OperatorError> {
        self.op.end_input()?;
        Ok(self.drain())
    }

    /// Flink's `snapshotState` hook; returns the writer states that the hook wrote to the
    /// `writer_raw_states` list.
    pub fn snapshot_state(&mut self, checkpoint: u64) -> Result<Vec<Vec<u8>>, OperatorError> {
        self.snapshot_state_to_context(checkpoint)?;
        self.context
            .operator_state_store()
            .get_list_state("writer_raw_states", Rc::new(BytesSerializer))
            .get()
            .collect::<Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Flink's `snapshotState` hook alone, for a task that writes the context through its own
    /// checkpoint stream.
    pub fn snapshot_state_to_context(&mut self, checkpoint: u64) -> Result<(), OperatorError> {
        self.op
            .snapshot_operator_state(&FunctionSnapshotContext::new(i64::try_from(checkpoint)?, 0))
    }

    pub fn close(mut self) -> Result<(), OperatorError> {
        self.op.close()
    }
}

/// A `CommitterOperator`.
pub struct CommitterHarness {
    op: CommitterOperator,
}

impl CommitterHarness {
    /// A committer restored from `restored`: its collector and the checkpoint it was written at,
    /// which the committer commits up to as it initializes.
    pub fn open(
        committer: Box<dyn Committer>,
        retries: u32,
        commit_at_end_of_input: bool,
        restored: Option<(CommittableCollector, u64)>,
    ) -> Result<Self, OperatorError> {
        let backend = DefaultOperatorStateBackend::new();
        let checkpoint = restored.map(|(collector, checkpoint)| {
            backend
                .get_list_state(
                    "streaming_committer_raw_states",
                    Rc::new(CommittableCollectorSerializer::new()),
                )
                .add(&collector)
                .expect("the collector is written to the list state");
            i64::try_from(checkpoint).expect("a checkpoint id fits")
        });
        Self::open_with_context(
            committer,
            retries,
            commit_at_end_of_input,
            &StateInitializationContext::new(checkpoint, backend),
        )
    }

    pub fn open_with_context(
        committer: Box<dyn Committer>,
        retries: u32,
        commit_at_end_of_input: bool,
        context: &StateInitializationContext,
    ) -> Result<Self, OperatorError> {
        let output: Rc<RefCell<dyn Output<CommittableMessage>>> =
            Rc::new(RefCell::new(CollectingOutput::<CommittableMessage>::new()));
        let mut op = CommitterOperator::new(
            StreamOperatorParameters::new(OperatorId::new(3), output),
            committer,
            retries,
            commit_at_end_of_input,
        );
        op.initialize_operator_state(context)?;
        Ok(Self { op })
    }

    pub fn process_message(&mut self, message: CommittableMessage) -> Result<(), OperatorError> {
        self.op.process_element(&StreamRecord::new(message))
    }

    pub fn notify_checkpoint_complete(&mut self, checkpoint: u64) -> Result<(), OperatorError> {
        self.op
            .notify_checkpoint_complete(i64::try_from(checkpoint)?)
    }

    pub fn end_input(&mut self) -> Result<(), OperatorError> {
        self.op.end_input()
    }

    /// The collector as a checkpoint would write it.
    pub fn snapshot_state(&self) -> CommittableCollector {
        self.op.collector().clone()
    }

    /// Flink's `snapshotState` hook, for a task that writes the context through its own
    /// checkpoint stream.
    pub fn snapshot_state_to_context(&mut self) -> Result<(), OperatorError> {
        self.op
            .snapshot_operator_state(&FunctionSnapshotContext::new(0, 0))
    }

    pub fn close(mut self) -> Result<(), OperatorError> {
        self.op.close()
    }
}
