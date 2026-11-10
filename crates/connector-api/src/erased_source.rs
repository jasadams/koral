//! A [`Source`] seen without its split and enumerator checkpoint types.
//!
//! Flink's `Source<T, SplitT, EnumChkT>` is used by the runtime through its type parameters, and
//! Java erases them when a `SourceTransformation` holds a `Source<?, ?, ?>`. Rust cannot hold a
//! source without naming its associated types, so a runtime that takes any connector's source (a
//! source operator factory in a job graph) takes it through [`ErasedSourceAdapter`]: a `Source`
//! whose split is an [`ErasedSplit`] and whose enumerator checkpoint is an
//! [`ErasedEnumCheckpoint`], each of which carries the connector's own value.
//!
//! This is Rust-forced (`dyn` hides associated types) and additive: a connector implements
//! `Source` with its own types and does not know the adapter exists. The adapter converts at the
//! boundary only: splits and checkpoints are downcast to the connector's types before the
//! connector sees them, and a value that is not the connector's own is a programming error that
//! panics (the runtime hands a source only what the same source produced).

use crate::io::{InputStatus, SimpleVersionedSerializer};
use crate::source::{
    Boundedness, BoxedCallable, BoxedHandler, BoxedPeriodicCallable, ReaderInfo, ReaderOutput,
    Source, SourceError, SourceEvent, SourceReader, SourceReaderContext, SourceSplit,
    SplitEnumerator, SplitEnumeratorContext, SplitsAssignment,
};
use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

trait SplitValue: Send + Sync {
    fn id(&self) -> &str;
    fn split_any(&self) -> &dyn Any;
    fn equals(&self, other: &dyn SplitValue) -> bool;
}

impl<S: SourceSplit + PartialEq> SplitValue for S {
    fn id(&self) -> &str {
        self.split_id()
    }

    fn split_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, other: &dyn SplitValue) -> bool {
        other
            .split_any()
            .downcast_ref::<S>()
            .is_some_and(|other| self == other)
    }
}

/// A connector's split with its type erased. It is cloned, compared and identified as the
/// connector's split is.
#[derive(Clone)]
pub struct ErasedSplit(Arc<dyn SplitValue>);

impl ErasedSplit {
    pub fn new<S: SourceSplit + PartialEq>(split: S) -> Self {
        Self(Arc::new(split))
    }

    /// The connector's split, `None` when it is not an `S`.
    pub fn downcast_ref<S: SourceSplit>(&self) -> Option<&S> {
        self.0.split_any().downcast_ref::<S>()
    }

    fn expect<S: SourceSplit + Clone>(&self) -> S {
        self.downcast_ref::<S>().cloned().unwrap_or_else(|| {
            panic!(
                "the split {:?} is not a {}",
                self.0.id(),
                std::any::type_name::<S>()
            )
        })
    }
}

impl SourceSplit for ErasedSplit {
    fn split_id(&self) -> &str {
        self.0.id()
    }
}

impl PartialEq for ErasedSplit {
    fn eq(&self, other: &Self) -> bool {
        self.0.equals(&*other.0)
    }
}

impl fmt::Debug for ErasedSplit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "ErasedSplit({:?})", self.0.id())
    }
}

/// A connector's enumerator checkpoint with its type erased.
pub struct ErasedEnumCheckpoint(Box<dyn Any + Send + Sync>);

impl ErasedEnumCheckpoint {
    pub fn new<C: Any + Send + Sync>(checkpoint: C) -> Self {
        Self(Box::new(checkpoint))
    }

    /// The connector's checkpoint, `None` when it is not a `C`.
    pub fn downcast_ref<C: Any>(&self) -> Option<&C> {
        self.0.downcast_ref::<C>()
    }

    fn expect<C: Any>(self) -> C {
        *self.0.downcast::<C>().unwrap_or_else(|_| {
            panic!(
                "the enumerator checkpoint is not a {}",
                std::any::type_name::<C>()
            )
        })
    }
}

/// A [`Source`] of `S` as a source of [`ErasedSplit`]s and [`ErasedEnumCheckpoint`]s. See the
/// [module documentation](self).
pub struct ErasedSourceAdapter<S: Source> {
    source: Arc<S>,
}

impl<S: Source> ErasedSourceAdapter<S> {
    pub fn new(source: Arc<S>) -> Self {
        Self { source }
    }
}

impl<S> Source for ErasedSourceAdapter<S>
where
    S: Source + 'static,
    S::Record: 'static,
    S::Split: SourceSplit + Clone + PartialEq,
    S::EnumCheckpoint: Send + Sync + 'static,
{
    type Record = S::Record;
    type Split = ErasedSplit;
    type EnumCheckpoint = ErasedEnumCheckpoint;

    fn boundedness(&self) -> Boundedness {
        self.source.boundedness()
    }

    fn create_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<ErasedSplit>>,
    ) -> Result<Box<dyn SplitEnumerator<ErasedSplit, ErasedEnumCheckpoint>>, SourceError> {
        let enumerator = self
            .source
            .create_enumerator(Arc::new(TypedContext::<S::Split>::new(context)))?;
        Ok(Box::new(ErasedEnumerator {
            inner: enumerator,
            _types: PhantomData,
        }))
    }

    fn restore_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<ErasedSplit>>,
        checkpoint: ErasedEnumCheckpoint,
    ) -> Result<Box<dyn SplitEnumerator<ErasedSplit, ErasedEnumCheckpoint>>, SourceError> {
        let enumerator = self.source.restore_enumerator(
            Arc::new(TypedContext::<S::Split>::new(context)),
            checkpoint.expect::<S::EnumCheckpoint>(),
        )?;
        Ok(Box::new(ErasedEnumerator {
            inner: enumerator,
            _types: PhantomData,
        }))
    }

    fn create_reader(
        &self,
        context: Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<S::Record, ErasedSplit>>, SourceError> {
        Ok(Box::new(ErasedReader {
            inner: self.source.create_reader(context)?,
        }))
    }

    fn split_serializer(&self) -> Arc<dyn SimpleVersionedSerializer<ErasedSplit> + Send + Sync> {
        Arc::new(ErasedSplitSerializer {
            inner: self.source.split_serializer(),
        })
    }

    fn enumerator_checkpoint_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<ErasedEnumCheckpoint> + Send + Sync> {
        Arc::new(ErasedCheckpointSerializer {
            inner: self.source.enumerator_checkpoint_serializer(),
        })
    }
}

struct ErasedSplitSerializer<S: SourceSplit> {
    inner: Arc<dyn SimpleVersionedSerializer<S> + Send + Sync>,
}

impl<S: SourceSplit + Clone + PartialEq> SimpleVersionedSerializer<ErasedSplit>
    for ErasedSplitSerializer<S>
{
    fn version(&self) -> i32 {
        self.inner.version()
    }

    fn serialize(&self, value: &ErasedSplit) -> io::Result<Vec<u8>> {
        let split = value.downcast_ref::<S>().ok_or_else(|| {
            io::Error::other(format!(
                "the split {:?} is not a {}",
                value.split_id(),
                std::any::type_name::<S>()
            ))
        })?;
        self.inner.serialize(split)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<ErasedSplit> {
        Ok(ErasedSplit::new(self.inner.deserialize(version, bytes)?))
    }
}

struct ErasedCheckpointSerializer<C> {
    inner: Arc<dyn SimpleVersionedSerializer<C> + Send + Sync>,
}

impl<C: Any + Send + Sync> SimpleVersionedSerializer<ErasedEnumCheckpoint>
    for ErasedCheckpointSerializer<C>
{
    fn version(&self) -> i32 {
        self.inner.version()
    }

    fn serialize(&self, value: &ErasedEnumCheckpoint) -> io::Result<Vec<u8>> {
        let checkpoint = value.downcast_ref::<C>().ok_or_else(|| {
            io::Error::other(format!(
                "the enumerator checkpoint is not a {}",
                std::any::type_name::<C>()
            ))
        })?;
        self.inner.serialize(checkpoint)
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<ErasedEnumCheckpoint> {
        Ok(ErasedEnumCheckpoint::new(
            self.inner.deserialize(version, bytes)?,
        ))
    }
}

fn erase_all<S: SourceSplit + PartialEq>(splits: Vec<S>) -> Vec<ErasedSplit> {
    splits.into_iter().map(ErasedSplit::new).collect()
}

fn unerase_all<S: SourceSplit + Clone>(splits: Vec<ErasedSplit>) -> Vec<S> {
    splits.iter().map(ErasedSplit::expect::<S>).collect()
}

fn unerase_reader<S: SourceSplit + Clone>(info: ReaderInfo<ErasedSplit>) -> ReaderInfo<S> {
    ReaderInfo::create_reader_info(
        info.subtask_id(),
        info.location().to_owned(),
        info.reported_splits_on_registration()
            .iter()
            .map(ErasedSplit::expect::<S>)
            .collect(),
    )
}

/// The enumerator context the connector sees: the coordinator's, with splits unerased.
struct TypedContext<S> {
    outer: Arc<dyn SplitEnumeratorContext<ErasedSplit>>,
    _split: PhantomData<fn() -> S>,
}

impl<S> TypedContext<S> {
    fn new(outer: Arc<dyn SplitEnumeratorContext<ErasedSplit>>) -> Self {
        Self {
            outer,
            _split: PhantomData,
        }
    }
}

impl<S: SourceSplit + Clone + PartialEq> SplitEnumeratorContext<S> for TypedContext<S> {
    fn send_event_to_source_reader(&self, subtask_id: usize, event: Box<dyn SourceEvent>) {
        self.outer.send_event_to_source_reader(subtask_id, event);
    }

    fn send_event_to_source_reader_attempt(
        &self,
        subtask_id: usize,
        attempt_number: usize,
        event: Box<dyn SourceEvent>,
    ) {
        self.outer
            .send_event_to_source_reader_attempt(subtask_id, attempt_number, event);
    }

    fn current_parallelism(&self) -> usize {
        self.outer.current_parallelism()
    }

    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<S>> {
        self.outer
            .registered_readers()
            .into_iter()
            .map(|(subtask, info)| (subtask, unerase_reader(info)))
            .collect()
    }

    fn registered_readers_of_attempts(&self) -> BTreeMap<usize, BTreeMap<usize, ReaderInfo<S>>> {
        self.outer
            .registered_readers_of_attempts()
            .into_iter()
            .map(|(subtask, attempts)| {
                (
                    subtask,
                    attempts
                        .into_iter()
                        .map(|(attempt, info)| (attempt, unerase_reader(info)))
                        .collect(),
                )
            })
            .collect()
    }

    fn assign_splits(&self, assignment: SplitsAssignment<S>) {
        self.outer.assign_splits(SplitsAssignment::new(
            assignment
                .into_assignment()
                .into_iter()
                .map(|(subtask, splits)| (subtask, erase_all(splits)))
                .collect(),
        ));
    }

    fn signal_no_more_splits(&self, subtask: usize) {
        self.outer.signal_no_more_splits(subtask);
    }

    fn run_in_coordinator_thread(&self, runnable: Box<dyn FnOnce() + Send + 'static>) {
        self.outer.run_in_coordinator_thread(runnable);
    }

    fn set_is_processing_backlog(&self, is_processing_backlog: bool) {
        self.outer.set_is_processing_backlog(is_processing_backlog);
    }

    fn call_async_boxed(&self, callable: BoxedCallable, handler: BoxedHandler) {
        self.outer.call_async_boxed(callable, handler);
    }

    fn call_async_periodic_boxed(
        &self,
        callable: BoxedPeriodicCallable,
        handler: BoxedHandler,
        initial_delay: Duration,
        period: Duration,
    ) {
        self.outer
            .call_async_periodic_boxed(callable, handler, initial_delay, period);
    }
}

struct ErasedEnumerator<S: SourceSplit, C> {
    inner: Box<dyn SplitEnumerator<S, C>>,
    _types: PhantomData<fn() -> C>,
}

impl<S, C> SplitEnumerator<ErasedSplit, ErasedEnumCheckpoint> for ErasedEnumerator<S, C>
where
    S: SourceSplit + Clone + PartialEq,
    C: Any + Send + Sync,
{
    fn start(&mut self) {
        self.inner.start();
    }

    fn handle_split_request(&mut self, subtask_id: usize, requester_hostname: Option<&str>) {
        self.inner
            .handle_split_request(subtask_id, requester_hostname);
    }

    fn add_splits_back(&mut self, splits: Vec<ErasedSplit>, subtask_id: usize) {
        self.inner.add_splits_back(unerase_all(splits), subtask_id);
    }

    fn add_reader(&mut self, subtask_id: usize) {
        self.inner.add_reader(subtask_id);
    }

    fn snapshot_state(&mut self, checkpoint_id: u64) -> Result<ErasedEnumCheckpoint, SourceError> {
        Ok(ErasedEnumCheckpoint::new(
            self.inner.snapshot_state(checkpoint_id)?,
        ))
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<(), SourceError> {
        self.inner.notify_checkpoint_complete(checkpoint_id)
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<(), SourceError> {
        self.inner.notify_checkpoint_aborted(checkpoint_id)
    }

    fn handle_source_event(&mut self, subtask_id: usize, source_event: Box<dyn SourceEvent>) {
        self.inner.handle_source_event(subtask_id, source_event);
    }

    fn close(&mut self) -> io::Result<()> {
        self.inner.close()
    }
}

struct ErasedReader<T, S: SourceSplit> {
    inner: Box<dyn SourceReader<T, S>>,
}

impl<T, S> SourceReader<T, ErasedSplit> for ErasedReader<T, S>
where
    S: SourceSplit + Clone + PartialEq,
{
    fn start(&mut self) {
        self.inner.start();
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<T>) -> Result<InputStatus, SourceError> {
        self.inner.poll_next(output)
    }

    fn snapshot_state(&mut self, checkpoint_id: u64) -> Vec<ErasedSplit> {
        erase_all(self.inner.snapshot_state(checkpoint_id))
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        self.inner.is_available()
    }

    fn add_splits(&mut self, splits: Vec<ErasedSplit>) {
        self.inner.add_splits(unerase_all(splits));
    }

    fn notify_no_more_splits(&mut self) {
        self.inner.notify_no_more_splits();
    }

    fn handle_source_events(&mut self, source_event: Box<dyn SourceEvent>) -> io::Result<()> {
        self.inner.handle_source_events(source_event)
    }

    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> io::Result<()> {
        self.inner.notify_checkpoint_complete(checkpoint_id)
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> io::Result<()> {
        self.inner.notify_checkpoint_aborted(checkpoint_id)
    }

    fn pause_or_resume_splits(&self, splits_to_pause: &[String], splits_to_resume: &[String]) {
        self.inner
            .pause_or_resume_splits(splits_to_pause, splits_to_resume);
    }

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        self.inner.close()
    }
}
