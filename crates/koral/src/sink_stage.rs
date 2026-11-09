//! The sink side of a job as operators of the chain: the projection, the sink writer and the
//! committer, each emitting into the next through a chaining output.
//!
//! The composition root assembles them because the executable job graph that would build them
//! from the plan is a later ticket. They are given to the source stage, which makes the head of
//! the chain and drives the chain's lifecycle.

use crate::adapt::{EdgeAdapter, ProjectionOperator};
use crate::error::{RunError, SinkFailure};
use crate::task::{COMMITTER_OPERATOR, PROJECTION_OPERATOR, WRITER_OPERATOR};
use koral_connector_api::sink::{CommitterInit, Sink, WriterInit};
use koral_connector_api::{
    CommitRequest, Committer, ProcessingTimeService as ConnectorProcessingTime, SinkError,
    SinkWriter, SinkWriterContext, Watermark,
};
use koral_runtime::chain::{BroadcastingOutputCollector, ChainingOutput, CountingOutput};
use koral_runtime::committable::CommittableMessage;
use koral_runtime::committer::CommitterOperator;
use koral_runtime::operators::{Input, Output, StreamOperator, StreamOperatorParameters};
use koral_runtime::processing_time::ProcessingTimeService;
use koral_runtime::sink_writer::SinkWriterOperator;
use koral_types::Change;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

/// How often the committer retries a `retry_later` request.
pub const COMMIT_RETRIES: u32 = 3;

/// What follows the head of the chain.
pub struct Downstream {
    /// The operators after the head, the last first, as the chain takes them.
    pub operators: Vec<Rc<RefCell<dyn StreamOperator>>>,
    /// What the head emits into.
    pub output: Rc<RefCell<dyn Output<Change>>>,
    /// The committer, when the sink has one: the job reads what it still holds after the final
    /// checkpoint.
    pub committer: Option<Rc<RefCell<CommitterOperator>>>,
    /// How many records the head emitted (Flink's `numRecordsOut` of the main operator).
    pub records_out: Rc<Cell<u64>>,
}

/// Builds the projection, writer and committer of `sink` and links them.
///
/// The committer is created first and is the last operator, as Flink initializes a chain from its
/// last operator to its first: the chain initializes the committer first, so a restored committer
/// commits everything up to the restored checkpoint before the writer, and then any input,
/// exists. `restored_checkpoint` is the checkpoint the job restores, given to the sink's
/// committer.
pub fn build_downstream(
    sink: Arc<dyn Sink>,
    adapter: EdgeAdapter,
    restored_checkpoint: Option<u64>,
    processing_time: Rc<dyn ProcessingTimeService>,
) -> Result<Downstream, RunError> {
    let committer = sink
        .create_committer(CommitterInit {
            restored_checkpoint,
        })
        .map_err(|error| RunError::Sink(error.to_string()))?;
    // An operator without an output downstream has an empty broadcast, as in Flink's chain.
    let end: Rc<RefCell<dyn Output<CommittableMessage>>> =
        Rc::new(RefCell::new(BroadcastingOutputCollector::new(Vec::new())));
    let mut operators: Vec<Rc<RefCell<dyn StreamOperator>>> = Vec::new();

    let committer = committer.map(|committer| {
        let operator = Rc::new(RefCell::new(CommitterOperator::new(
            StreamOperatorParameters::new(COMMITTER_OPERATOR, Rc::clone(&end)),
            Box::new(ClassifyingCommitter(committer)),
            COMMIT_RETRIES,
            false,
        )));
        operators.push(Rc::clone(&operator) as Rc<RefCell<dyn StreamOperator>>);
        operator
    });
    let writer_output: Rc<RefCell<dyn Output<CommittableMessage>>> = match &committer {
        Some(committer) => {
            let input: Rc<RefCell<dyn Input<CommittableMessage>>> = committer.clone();
            Rc::new(RefCell::new(ChainingOutput::new(input)))
        }
        None => end,
    };
    let writer = Rc::new(RefCell::new(SinkWriterOperator::new(
        StreamOperatorParameters::new(WRITER_OPERATOR, writer_output)
            .with_processing_time_service(processing_time),
        Arc::new(ClassifyingSink(sink)),
        0,
        1,
        committer.is_some(),
    )));
    operators.push(Rc::clone(&writer) as Rc<RefCell<dyn StreamOperator>>);

    let writer_input: Rc<RefCell<dyn Input<Change>>> = writer;
    let projection = Rc::new(RefCell::new(ProjectionOperator::new(
        StreamOperatorParameters::new(
            PROJECTION_OPERATOR,
            Rc::new(RefCell::new(ChainingOutput::new(writer_input))),
        ),
        adapter,
    )));
    operators.push(Rc::clone(&projection) as Rc<RefCell<dyn StreamOperator>>);

    // The head's output counts what it emits, as Flink's `CountingOutput` does for the main
    // operator of a chain.
    let projection_input: Rc<RefCell<dyn Input<Change>>> = projection;
    let records_out = Rc::new(Cell::new(0));
    let into_projection: Rc<RefCell<dyn Output<Change>>> =
        Rc::new(RefCell::new(ChainingOutput::new(projection_input)));
    Ok(Downstream {
        operators,
        output: Rc::new(RefCell::new(CountingOutput::new(
            into_projection,
            Rc::clone(&records_out),
        ))),
        committer,
        records_out,
    })
}

/// A sink whose writers say that their failures are the writer's.
struct ClassifyingSink(Arc<dyn Sink>);

impl Sink for ClassifyingSink {
    fn create_writer(
        &self,
        init: WriterInit,
        processing_time_service: Rc<dyn ConnectorProcessingTime>,
    ) -> Result<Box<dyn SinkWriter>, SinkError> {
        self.0
            .create_writer(init, processing_time_service)
            .map(|writer| Box::new(ClassifyingWriter(writer)) as Box<dyn SinkWriter>)
            .map_err(writer_failure)
    }

    fn create_committer(
        &self,
        init: CommitterInit,
    ) -> Result<Option<Box<dyn Committer>>, SinkError> {
        self.0.create_committer(init)
    }
}

fn writer_failure(cause: SinkError) -> SinkError {
    Box::new(SinkFailure::Writer(cause))
}

struct ClassifyingWriter(Box<dyn SinkWriter>);

impl SinkWriter for ClassifyingWriter {
    fn write(&mut self, change: &Change, context: &dyn SinkWriterContext) -> Result<(), SinkError> {
        self.0.write(change, context).map_err(writer_failure)
    }

    fn flush(&mut self, end_of_input: bool) -> Result<(), SinkError> {
        self.0.flush(end_of_input).map_err(writer_failure)
    }

    fn write_watermark(&mut self, watermark: Watermark) -> Result<(), SinkError> {
        self.0.write_watermark(watermark).map_err(writer_failure)
    }

    fn snapshot_state(&mut self, checkpoint: u64) -> Result<Vec<Vec<u8>>, SinkError> {
        self.0.snapshot_state(checkpoint).map_err(writer_failure)
    }

    fn prepare_commit(&mut self) -> Result<Vec<Vec<u8>>, SinkError> {
        self.0.prepare_commit().map_err(writer_failure)
    }

    fn close(self: Box<Self>) -> Result<(), SinkError> {
        self.0.close().map_err(writer_failure)
    }
}

/// A committer whose failures are the committer's.
struct ClassifyingCommitter(Box<dyn Committer>);

fn committer_failure(cause: SinkError) -> SinkError {
    Box::new(SinkFailure::Committer(cause))
}

impl Committer for ClassifyingCommitter {
    fn commit(&mut self, requests: &mut [CommitRequest]) -> Result<(), SinkError> {
        self.0.commit(requests).map_err(committer_failure)
    }

    fn close(self: Box<Self>) -> Result<(), SinkError> {
        self.0.close().map_err(committer_failure)
    }
}
