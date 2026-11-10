//! Translation of a planned job into the runtime's executable graph: the table planner's
//! `ExecNode`-to-`Transformation` translation, and `SinkTransformationTranslator`.
//!
//! Each node of the [`OperatorGraph`] is translated by the [`OperatorTranslator`] registered for
//! its kind, from the transformation of the node it reads, into a [`Transformation`] of
//! `koral-runtime`. The translators of the connector nodes are here, because the runtime
//! owns what they create (the source, writer and committer operator factories); the
//! composition root registers the translators of the operators it owns, as it registers factories
//! in the `FactoryRegistry`. The result is a [`StreamGraph`], from which the runtime's job graph
//! generator makes the vertices, operator ids and chains. A connector needs no registration here:
//! the source's `ErasedSource` and the sink's `SupportsCommitter` say how to run it.
//!
//! How the Java maps:
//!
//! - `SinkTransformationTranslator` expands a sink into a writer and, for a sink that
//!   `SupportsCommitter`, a committer; the writer takes the sink's `uid` and the committer
//!   `"Sink Committer: <uid>"` (`concatUid`), and both take the sink's name as a prefix. Pre-write, pre-commit and
//!   post-commit topologies, the global committer, `SupportsConcurrentExecutionAttempts` and
//!   batch execution are not ported (none of the sinks has them).
//! - Checkpointing is always enabled and the job is streaming, so the committer commits on
//!   checkpoints (`isBatchMode || !isCheckpointingEnabled` is false).

use crate::job_plan::JobPlan;
use koral_plan::{NodeId, OperatorBinding, OperatorGraph, OperatorNode};
use koral_runtime::committer::CommitterOperatorFactory;
use koral_runtime::graph::{
    GraphConfig, GraphError, StreamGraph, StreamGraphGenerator, Transformation,
};
use koral_runtime::sink_writer::SinkWriterOperatorFactory;
use koral_runtime::source::operator_factory::SourceOperatorFactory;
use koral_table_factory::connector::sink::DynamicTableSinkContext;
use koral_table_factory::connector::source::{DynamicTableSourceContext, ScanContext};
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;

/// How often the committer retries a commit.
const COMMIT_RETRIES: u32 = 3;

/// Flink `ConfigConstants.WRITER_NAME`.
const WRITER_NAME: &str = "Writer";
/// Flink `ConfigConstants.COMMITTER_NAME`.
const COMMITTER_NAME: &str = "Committer";

/// Why a plan could not be translated.
#[derive(Debug)]
pub enum TranslateError {
    /// A connector's created source or sink cannot be run.
    Binding {
        identifier: String,
        reason: &'static str,
    },
    /// No translator is registered for a kind of node.
    NoTranslator(&'static str),
    /// A translator was given a node it does not translate, or a node without its input.
    Invalid(&'static str),
    /// The runtime refused the graph.
    Graph(GraphError),
}

impl fmt::Display for TranslateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Binding { identifier, reason } => {
                write!(formatter, "connector '{identifier}': {reason}")
            }
            Self::NoTranslator(kind) => write!(formatter, "no translator for a {kind}"),
            Self::Invalid(what) => write!(formatter, "invalid node: {what}"),
            Self::Graph(cause) => write!(formatter, "the job graph is invalid: {cause}"),
        }
    }
}

impl Error for TranslateError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Graph(cause) => Some(cause),
            _ => None,
        }
    }
}

impl From<GraphError> for TranslateError {
    fn from(cause: GraphError) -> Self {
        Self::Graph(cause)
    }
}

/// What a translator may read about the job.
pub struct TranslationContext<'a> {
    graph: &'a OperatorGraph,
    bounded: BTreeMap<NodeId, bool>,
}

impl TranslationContext<'_> {
    /// The operator graph being translated.
    pub fn graph(&self) -> &OperatorGraph {
        self.graph
    }

    /// Whether the changes `node` emits come from a bounded source.
    pub fn is_bounded(&self, node: NodeId) -> bool {
        self.bounded.get(&node).copied().unwrap_or(false)
    }
}

/// Flink's `TransformationTranslator`, for the planner's nodes: translates one node into the
/// transformation that emits its output (the last of its expansion), given the transformation of
/// the node it reads.
pub trait OperatorTranslator: Send + Sync {
    fn translate(
        &self,
        node: &OperatorNode,
        input: Option<Arc<Transformation>>,
        context: &TranslationContext<'_>,
    ) -> Result<Arc<Transformation>, TranslateError>;
}

/// The translators by kind of node. The source and the sink translators are the connector
/// translators of this crate; those of the projection, the Calc and the watermark assigner are
/// registered by whoever owns those operators.
pub struct OperatorTranslators {
    source: Arc<dyn OperatorTranslator>,
    projection: Option<Arc<dyn OperatorTranslator>>,
    calc: Option<Arc<dyn OperatorTranslator>>,
    watermark_assigner: Option<Arc<dyn OperatorTranslator>>,
    sink: Arc<dyn OperatorTranslator>,
}

impl Default for OperatorTranslators {
    fn default() -> Self {
        Self {
            source: Arc::new(SourceTranslator),
            projection: None,
            calc: None,
            watermark_assigner: None,
            sink: Arc::new(SinkTranslator),
        }
    }
}

impl OperatorTranslators {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers the translator of the projection node.
    pub fn with_projection(mut self, translator: Arc<dyn OperatorTranslator>) -> Self {
        self.projection = Some(translator);
        self
    }

    /// Registers the translator of the Calc node.
    pub fn with_calc(mut self, translator: Arc<dyn OperatorTranslator>) -> Self {
        self.calc = Some(translator);
        self
    }

    /// Registers the translator of the watermark assigner node.
    pub fn with_watermark_assigner(mut self, translator: Arc<dyn OperatorTranslator>) -> Self {
        self.watermark_assigner = Some(translator);
        self
    }

    fn of(
        &self,
        binding: &OperatorBinding,
    ) -> Result<&Arc<dyn OperatorTranslator>, TranslateError> {
        match binding {
            OperatorBinding::Source(_) => Ok(&self.source),
            OperatorBinding::Projection(_) => self
                .projection
                .as_ref()
                .ok_or(TranslateError::NoTranslator("projection")),
            OperatorBinding::Calc(_) => self
                .calc
                .as_ref()
                .ok_or(TranslateError::NoTranslator("calc")),
            OperatorBinding::WatermarkAssigner(_) => self
                .watermark_assigner
                .as_ref()
                .ok_or(TranslateError::NoTranslator("watermark assigner")),
            OperatorBinding::Sink(_) => Ok(&self.sink),
        }
    }
}

/// Translates the plan into a stream graph: each node through its translator, in data-flow
/// order, then Flink's `StreamGraphGenerator` over the transformations the sinks end in.
pub fn translate(
    plan: &JobPlan,
    translators: &OperatorTranslators,
    config: GraphConfig,
) -> Result<StreamGraph, TranslateError> {
    let graph = plan.graph();
    let mut bounded: BTreeMap<NodeId, bool> = BTreeMap::new();
    for node in graph.nodes() {
        let is_bounded = match node.binding() {
            OperatorBinding::Source(source) => source_is_bounded(source),
            _ => node
                .input()
                .and_then(|input| bounded.get(&input))
                .copied()
                .unwrap_or(false),
        };
        bounded.insert(node.id(), is_bounded);
    }
    let context = TranslationContext { graph, bounded };
    let mut translated: BTreeMap<NodeId, Arc<Transformation>> = BTreeMap::new();
    let mut leaves = Vec::new();
    for node in graph.nodes() {
        let input = node.input().map(|input| {
            Arc::clone(
                translated
                    .get(&input)
                    .expect("a node is translated after the node it reads"),
            )
        });
        let transformation = translators
            .of(node.binding())?
            .translate(node, input, &context)?;
        if matches!(node.binding(), OperatorBinding::Sink(_)) {
            leaves.push(Arc::clone(&transformation));
        }
        translated.insert(node.id(), transformation);
    }
    Ok(StreamGraphGenerator::new(leaves, config).generate()?)
}

struct TranslateScanContext;
impl DynamicTableSourceContext for TranslateScanContext {}
impl ScanContext for TranslateScanContext {}

struct TranslateSinkContext {
    bounded: bool,
}
impl DynamicTableSinkContext for TranslateSinkContext {
    fn is_bounded(&self) -> bool {
        self.bounded
    }
}

fn source_is_bounded(source: &koral_plan::SourceNode) -> bool {
    source.source().as_scan_table_source().is_some_and(|scan| {
        scan.scan_runtime_provider(&TranslateScanContext)
            .is_bounded()
    })
}

/// Flink's `SourceTransformationTranslator` for a `SourceProvider`: a source transformation over
/// the source operator factory, with the source `uid` of the plan.
struct SourceTranslator;

impl OperatorTranslator for SourceTranslator {
    fn translate(
        &self,
        node: &OperatorNode,
        _input: Option<Arc<Transformation>>,
        _context: &TranslationContext<'_>,
    ) -> Result<Arc<Transformation>, TranslateError> {
        let OperatorBinding::Source(source) = node.binding() else {
            return Err(TranslateError::Invalid("not a source"));
        };
        let binding = |reason| TranslateError::Binding {
            identifier: source.binding().component.clone(),
            reason,
        };
        let scan = source
            .source()
            .as_scan_table_source()
            .ok_or_else(|| binding("the source is not a scan source"))?;
        let provider = scan.scan_runtime_provider(&TranslateScanContext);
        let provider = provider
            .as_source_provider()
            .ok_or_else(|| binding("the source has no source provider"))?;
        let factory = SourceOperatorFactory::new(provider.create_source().erased());
        let transformation =
            Transformation::source(source.source().as_summary_string(), Box::new(factory));
        Ok(Arc::new(with_uid(transformation, node.uid(), "")))
    }
}

/// Flink's `SinkTransformationTranslator`: the sink expands into a writer and, if the sink
/// `SupportsCommitter`, a committer. Returns the last of them.
struct SinkTranslator;

impl OperatorTranslator for SinkTranslator {
    fn translate(
        &self,
        node: &OperatorNode,
        input: Option<Arc<Transformation>>,
        context: &TranslationContext<'_>,
    ) -> Result<Arc<Transformation>, TranslateError> {
        let OperatorBinding::Sink(sink_node) = node.binding() else {
            return Err(TranslateError::Invalid("not a sink"));
        };
        let input = input.ok_or(TranslateError::Invalid("a sink without an input"))?;
        let bounded = node.input().is_some_and(|input| context.is_bounded(input));
        let sink = sink_node
            .sink()
            .sink_runtime_provider(&TranslateSinkContext { bounded })
            .as_sink_v2_provider()
            .map(|provider| provider.create_sink())
            .ok_or_else(|| TranslateError::Binding {
                identifier: sink_node.binding().component.clone(),
                reason: "the sink has no sink provider",
            })?;
        let name = sink_node.sink().as_summary_string();
        let has_committer = sink.as_supports_committer().is_some();

        let writer = Transformation::one_input(
            input,
            format!("{name}: {WRITER_NAME}"),
            Box::new(SinkWriterOperatorFactory::new(
                Arc::clone(&sink),
                has_committer,
            )),
        )?;
        let writer = Arc::new(with_uid(writer, node.uid(), WRITER_NAME));
        if !has_committer {
            return Ok(writer);
        }
        // Streaming with checkpointing: the committer commits on checkpoints.
        let committer = Transformation::one_input(
            writer,
            format!("{name}: {COMMITTER_NAME}"),
            Box::new(CommitterOperatorFactory::new(sink, COMMIT_RETRIES, false)),
        )?;
        Ok(Arc::new(with_uid(committer, node.uid(), COMMITTER_NAME)))
    }
}

/// Flink `SinkExpander.concatUid`: the writer takes the sink's `uid` as it is, and the committer
/// `"Sink Committer: <uid>"`. A source or a one-operator node has the node's `uid` as it is.
fn with_uid(transformation: Transformation, uid: Option<&str>, role: &str) -> Transformation {
    match (uid, role) {
        (None, _) => transformation,
        (Some(uid), COMMITTER_NAME) => transformation.with_uid(format!("Sink Committer: {uid}")),
        (Some(uid), _) => transformation.with_uid(uid),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use koral_runtime::graph::{ChainingStrategy, ElementType, StreamOperatorFactory};
    use koral_runtime::operators::OperatorError;
    use koral_runtime::tasks::{
        CreatedOperator, ErasedInput, ErasedOutput, OperatorFactoryContext,
    };
    use std::cell::Cell;
    use std::rc::Rc;

    struct Described;
    impl StreamOperatorFactory for Described {
        fn chaining_strategy(&self) -> ChainingStrategy {
            ChainingStrategy::Always
        }
        fn set_chaining_strategy(&mut self, _: ChainingStrategy) {}
        fn input_type(&self) -> Option<ElementType> {
            None
        }
        fn output_type(&self) -> ElementType {
            ElementType::of::<u8>()
        }
        fn create_output(
            &self,
            _: &[ErasedInput],
            _: Option<Rc<Cell<u64>>>,
        ) -> Result<ErasedOutput, OperatorError> {
            Err("described only".into())
        }
        fn create_stream_operator(
            &self,
            _: &OperatorFactoryContext<'_>,
            _: ErasedOutput,
        ) -> Result<CreatedOperator, OperatorError> {
            Err("described only".into())
        }
    }

    /// Flink `SinkTransformationTranslator.concatUid`.
    #[test]
    fn an_expanded_sinks_uids_follow_flinks_rule() {
        let uid_of = |uid, role| {
            with_uid(Transformation::source("t", Box::new(Described)), uid, role)
                .uid()
                .map(str::to_owned)
        };
        assert_eq!(uid_of(None, WRITER_NAME), None);
        assert_eq!(uid_of(Some("sink"), WRITER_NAME).as_deref(), Some("sink"));
        assert_eq!(
            uid_of(Some("sink"), COMMITTER_NAME).as_deref(),
            Some("Sink Committer: sink")
        );
        assert_eq!(uid_of(Some("src"), "").as_deref(), Some("src"));
    }
}
