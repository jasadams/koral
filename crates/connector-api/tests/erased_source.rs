//! A source driven through its erased view converts splits and checkpoints at the boundary and
//! otherwise behaves as the typed source does.

use koral_connector_api::erased_source::{ErasedEnumCheckpoint, ErasedSourceAdapter, ErasedSplit};
use koral_connector_api::source::{
    Boundedness, BoxedCallable, BoxedHandler, BoxedPeriodicCallable, ReaderInfo, ReaderOutput,
    Source, SourceError, SourceEvent, SourceReader, SourceReaderContext, SourceSplit,
    SplitEnumerator, SplitEnumeratorContext, SplitsAssignment,
};
use koral_connector_api::{InputStatus, SimpleVersionedSerializer};
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Numbered(u32);

impl SourceSplit for Numbered {
    fn split_id(&self) -> &str {
        match self.0 {
            0 => "zero",
            _ => "many",
        }
    }
}

struct NumberedSerializer;

impl SimpleVersionedSerializer<Numbered> for NumberedSerializer {
    fn version(&self) -> i32 {
        7
    }

    fn serialize(&self, value: &Numbered) -> io::Result<Vec<u8>> {
        Ok(value.0.to_be_bytes().to_vec())
    }

    fn deserialize(&self, version: i32, bytes: &[u8]) -> io::Result<Numbered> {
        assert_eq!(version, 7);
        Ok(Numbered(u32::from_be_bytes(bytes.try_into().unwrap())))
    }
}

struct CheckpointSerializer;

impl SimpleVersionedSerializer<Vec<u32>> for CheckpointSerializer {
    fn version(&self) -> i32 {
        3
    }

    fn serialize(&self, value: &Vec<u32>) -> io::Result<Vec<u8>> {
        Ok(value.iter().flat_map(|n| n.to_be_bytes()).collect())
    }

    fn deserialize(&self, _version: i32, bytes: &[u8]) -> io::Result<Vec<u32>> {
        Ok(bytes
            .chunks(4)
            .map(|chunk| u32::from_be_bytes(chunk.try_into().unwrap()))
            .collect())
    }
}

/// An enumerator that hands out its remaining numbers to a requesting subtask.
struct Enumerator {
    context: Arc<dyn SplitEnumeratorContext<Numbered>>,
    remaining: Vec<u32>,
}

impl SplitEnumerator<Numbered, Vec<u32>> for Enumerator {
    fn handle_split_request(&mut self, subtask_id: usize, _hostname: Option<&str>) {
        if let Some(next) = self.remaining.pop() {
            self.context.assign_split(Numbered(next), subtask_id);
        }
    }

    fn add_splits_back(&mut self, splits: Vec<Numbered>, _subtask_id: usize) {
        self.remaining
            .extend(splits.into_iter().map(|split| split.0));
    }

    fn add_reader(&mut self, subtask_id: usize) {
        let registered = self.context.registered_readers();
        assert_eq!(
            registered[&subtask_id].reported_splits_on_registration(),
            [Numbered(5)]
        );
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Result<Vec<u32>, SourceError> {
        Ok(self.remaining.clone())
    }

    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Reader {
    held: Vec<Numbered>,
}

impl SourceReader<String, Numbered> for Reader {
    fn start(&mut self) {}

    fn poll_next(
        &mut self,
        _output: &mut dyn ReaderOutput<String>,
    ) -> Result<InputStatus, SourceError> {
        Ok(InputStatus::NothingAvailable)
    }

    fn snapshot_state(&mut self, _checkpoint_id: u64) -> Vec<Numbered> {
        self.held.clone()
    }

    fn is_available(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        Box::pin(std::future::ready(()))
    }

    fn add_splits(&mut self, splits: Vec<Numbered>) {
        self.held.extend(splits);
    }

    fn notify_no_more_splits(&mut self) {}

    fn close(&mut self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        Box::pin(std::future::ready(()))
    }
}

struct NumberSource;

impl Source for NumberSource {
    type Record = String;
    type Split = Numbered;
    type EnumCheckpoint = Vec<u32>;

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn create_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<Numbered>>,
    ) -> Result<Box<dyn SplitEnumerator<Numbered, Vec<u32>>>, SourceError> {
        Ok(Box::new(Enumerator {
            context,
            remaining: vec![1, 2, 3],
        }))
    }

    fn restore_enumerator(
        &self,
        context: Arc<dyn SplitEnumeratorContext<Numbered>>,
        checkpoint: Vec<u32>,
    ) -> Result<Box<dyn SplitEnumerator<Numbered, Vec<u32>>>, SourceError> {
        Ok(Box::new(Enumerator {
            context,
            remaining: checkpoint,
        }))
    }

    fn create_reader(
        &self,
        _context: Rc<dyn SourceReaderContext>,
    ) -> Result<Box<dyn SourceReader<String, Numbered>>, SourceError> {
        Ok(Box::new(Reader { held: Vec::new() }))
    }

    fn split_serializer(&self) -> Arc<dyn SimpleVersionedSerializer<Numbered> + Send + Sync> {
        Arc::new(NumberedSerializer)
    }

    fn enumerator_checkpoint_serializer(
        &self,
    ) -> Arc<dyn SimpleVersionedSerializer<Vec<u32>> + Send + Sync> {
        Arc::new(CheckpointSerializer)
    }
}

/// The coordinator's side: it sees only erased splits.
#[derive(Default)]
struct Context {
    assigned: Mutex<Vec<(usize, ErasedSplit)>>,
}

impl SplitEnumeratorContext<ErasedSplit> for Context {
    fn send_event_to_source_reader(&self, _subtask_id: usize, _event: Box<dyn SourceEvent>) {}

    fn current_parallelism(&self) -> usize {
        1
    }

    fn registered_readers(&self) -> BTreeMap<usize, ReaderInfo<ErasedSplit>> {
        BTreeMap::from([(
            0,
            ReaderInfo::create_reader_info(
                0,
                "host".to_owned(),
                vec![ErasedSplit::new(Numbered(5))],
            ),
        )])
    }

    fn assign_splits(&self, assignment: SplitsAssignment<ErasedSplit>) {
        for (subtask, splits) in assignment.into_assignment() {
            for split in splits {
                self.assigned.lock().unwrap().push((subtask, split));
            }
        }
    }

    fn signal_no_more_splits(&self, _subtask: usize) {}

    fn run_in_coordinator_thread(&self, runnable: Box<dyn FnOnce() + Send + 'static>) {
        runnable();
    }

    fn call_async_boxed(&self, _callable: BoxedCallable, _handler: BoxedHandler) {}

    fn call_async_periodic_boxed(
        &self,
        _callable: BoxedPeriodicCallable,
        _handler: BoxedHandler,
        _initial_delay: Duration,
        _period: Duration,
    ) {
    }
}

fn adapter() -> ErasedSourceAdapter<NumberSource> {
    ErasedSourceAdapter::new(Arc::new(NumberSource))
}

#[test]
fn an_erased_split_is_cloned_compared_and_identified_as_the_connectors_is() {
    #[derive(PartialEq)]
    struct Other;
    impl SourceSplit for Other {
        fn split_id(&self) -> &str {
            "zero"
        }
    }
    let split = ErasedSplit::new(Numbered(0));
    assert_eq!(split.split_id(), "zero");
    assert_eq!(split.clone(), split);
    assert_ne!(split, ErasedSplit::new(Numbered(1)));
    assert_eq!(split.downcast_ref::<Numbered>(), Some(&Numbered(0)));
    assert!(split.downcast_ref::<Other>().is_none());
    // Another type with an equal-looking value is another split.
    assert_ne!(split, ErasedSplit::new(Other));
}

#[test]
fn the_connectors_enumerator_assigns_through_the_erased_context() {
    let context = Arc::new(Context::default());
    let mut enumerator = adapter()
        .create_enumerator(Arc::clone(&context) as _)
        .unwrap();
    // The registered readers reach the connector as its own split type.
    enumerator.add_reader(0);
    enumerator.handle_split_request(0, None);
    enumerator.handle_split_request(0, None);
    let assigned = context.assigned.lock().unwrap();
    let numbers: Vec<_> = assigned
        .iter()
        .map(|(subtask, split)| (*subtask, split.downcast_ref::<Numbered>().unwrap().0))
        .collect();
    assert_eq!(numbers, vec![(0, 3), (0, 2)]);
}

#[test]
fn the_enumerator_checkpoint_round_trips_through_the_erased_serializer() {
    let source = adapter();
    let context = Arc::new(Context::default());
    let mut enumerator = source.create_enumerator(Arc::clone(&context) as _).unwrap();
    enumerator.handle_split_request(0, None);
    let checkpoint = enumerator.snapshot_state(1).unwrap();
    assert_eq!(checkpoint.downcast_ref::<Vec<u32>>(), Some(&vec![1, 2]));

    let serializer = source.enumerator_checkpoint_serializer();
    assert_eq!(serializer.version(), 3);
    let bytes = serializer.serialize(&checkpoint).unwrap();
    let restored = serializer.deserialize(3, &bytes).unwrap();
    let mut enumerator = source.restore_enumerator(context, restored).unwrap();
    assert_eq!(
        enumerator
            .snapshot_state(2)
            .unwrap()
            .downcast_ref::<Vec<u32>>(),
        Some(&vec![1, 2])
    );
}

#[test]
fn splits_round_trip_through_the_erased_serializer_and_a_foreign_one_is_refused() {
    let serializer = adapter().split_serializer();
    assert_eq!(serializer.version(), 7);
    let bytes = serializer
        .serialize(&ErasedSplit::new(Numbered(9)))
        .unwrap();
    assert_eq!(bytes, 9u32.to_be_bytes());
    assert_eq!(
        serializer
            .deserialize(7, &bytes)
            .unwrap()
            .downcast_ref::<Numbered>(),
        Some(&Numbered(9))
    );

    #[derive(PartialEq)]
    struct Foreign;
    impl SourceSplit for Foreign {
        fn split_id(&self) -> &str {
            "foreign"
        }
    }
    let error = serializer
        .serialize(&ErasedSplit::new(Foreign))
        .unwrap_err();
    assert!(error.to_string().contains("is not a"), "{error}");
}

#[test]
fn the_reader_takes_and_snapshots_erased_splits() {
    struct NoContext;
    impl SourceReaderContext for NoContext {
        fn local_host_name(&self) -> &str {
            "host"
        }
        fn index_of_subtask(&self) -> usize {
            0
        }
        fn send_split_request(&self) {}
        fn send_source_event_to_coordinator(&self, _event: Box<dyn SourceEvent>) {}
        fn configuration(&self) -> koral_connector_api::config::Configuration {
            koral_connector_api::config::Configuration::new()
        }
    }
    let mut reader = adapter().create_reader(Rc::new(NoContext)).unwrap();
    reader.add_splits(vec![
        ErasedSplit::new(Numbered(4)),
        ErasedSplit::new(Numbered(8)),
    ]);
    let held: Vec<_> = reader
        .snapshot_state(1)
        .iter()
        .map(|split| split.downcast_ref::<Numbered>().unwrap().0)
        .collect();
    assert_eq!(held, vec![4, 8]);
}

#[test]
#[should_panic(expected = "is not a")]
fn a_split_of_another_source_is_a_programming_error() {
    #[derive(PartialEq)]
    struct Foreign;
    impl SourceSplit for Foreign {
        fn split_id(&self) -> &str {
            "foreign"
        }
    }
    let context = Arc::new(Context::default());
    let mut enumerator = adapter().create_enumerator(context).unwrap();
    enumerator.add_splits_back(vec![ErasedSplit::new(Foreign)], 0);
}

#[test]
fn a_checkpoint_of_another_source_cannot_restore_the_enumerator() {
    let result = std::panic::catch_unwind(|| {
        let _ = adapter().restore_enumerator(
            Arc::new(Context::default()),
            ErasedEnumCheckpoint::new("not a checkpoint of this source".to_owned()),
        );
    });
    assert!(result.is_err());
}
