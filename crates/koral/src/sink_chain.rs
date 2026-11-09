//! The operators after the source, created into the task's chain: projection, sink writer and
//! committer.

use crate::adapt::{EdgeAdapter, ProjectionOperator};
use crate::runner::{COMMITTER_OPERATOR, PROJECTION_OPERATOR, WRITER_OPERATOR};
use koral_connector_api::sink::{Committer, Sink};
use koral_runtime::chain::{BroadcastingOutputCollector, ChainingOutput};
use koral_runtime::committable::CommittableMessage;
use koral_runtime::committer::CommitterOperator;
use koral_runtime::operators::{Input, Output};
use koral_runtime::sink_writer::SinkWriterOperator;
use koral_runtime::tasks::ChainSetup;
use koral_types::Change;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

/// How often the committer retries a commit.
pub const COMMIT_RETRIES: u32 = 3;

/// What the source emits into, and the committer of the chain.
pub struct Downstream {
    pub output: Rc<RefCell<dyn Output<Change>>>,
    pub committer: Option<Rc<RefCell<CommitterOperator>>>,
}

/// Creates the committer (when the sink has one), the writer and the projection, in this order
/// (the chain is created from its last operator), into `setup`.
pub fn create_downstream(
    setup: &mut ChainSetup,
    sink: Arc<dyn Sink>,
    committer: Option<Box<dyn Committer>>,
    adapter: EdgeAdapter,
) -> Downstream {
    // An operator without an output downstream has an empty broadcast, as in Flink's chain.
    let end: Rc<RefCell<dyn Output<CommittableMessage>>> =
        Rc::new(RefCell::new(BroadcastingOutputCollector::new(Vec::new())));
    let has_committer = committer.is_some();
    let committer = committer.map(|committer| {
        setup.chained_operator(COMMITTER_OPERATOR, Rc::clone(&end), |parameters| {
            CommitterOperator::new(parameters, committer, COMMIT_RETRIES, false)
        })
    });
    let writer_output: Rc<RefCell<dyn Output<CommittableMessage>>> = match &committer {
        Some(committer) => {
            let input: Rc<RefCell<dyn Input<CommittableMessage>>> = committer.clone();
            Rc::new(RefCell::new(ChainingOutput::new(input)))
        }
        None => end,
    };
    let writer = setup.chained_operator(WRITER_OPERATOR, writer_output, |parameters| {
        SinkWriterOperator::new(parameters, sink, 0, 1, has_committer)
    });
    let writer_input: Rc<RefCell<dyn Input<Change>>> = writer;
    let projection = setup.chained_operator(
        PROJECTION_OPERATOR,
        Rc::new(RefCell::new(ChainingOutput::new(writer_input))),
        |parameters| ProjectionOperator::new(parameters, adapter),
    );
    let projection_input: Rc<RefCell<dyn Input<Change>>> = projection;
    Downstream {
        output: Rc::new(RefCell::new(ChainingOutput::new(projection_input))),
        committer,
    }
}
