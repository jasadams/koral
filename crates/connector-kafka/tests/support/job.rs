//! A job: the enumerator and the reader of one `KafkaSource` driven directly through their public
//! interfaces with a recording coordinator context, with checkpoints as bytes.
#![allow(dead_code)]

use super::context::{MockSplitEnumeratorContext, TestingReaderContext};
use super::output::RecordingOutput;
use super::runtime::TestRuntime;
use koral_connector_api::config::Configuration;
use koral_connector_api::io::InputStatus;
use koral_connector_api::source::{Source, SourceReader, SourceReaderContext, SplitEnumerator};
use koral_connector_kafka::enumerator::KafkaSourceEnumState;
use koral_connector_kafka::source::KafkaSource;
use koral_connector_kafka::split::KafkaPartitionSplit;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

const READER: usize = 0;

/// What a checkpoint holds, as bytes.
#[derive(Clone)]
pub struct Checkpoint {
    pub id: u64,
    pub enumerator_state: Vec<u8>,
    pub reader_splits: Vec<Vec<u8>>,
}

impl Checkpoint {
    pub fn to_text(&self) -> String {
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let mut lines = vec![self.id.to_string(), hex(&self.enumerator_state)];
        lines.extend(self.reader_splits.iter().map(|s| hex(s)));
        lines.join("\n")
    }

    pub fn from_text(text: &str) -> Self {
        let unhex = |text: &str| -> Vec<u8> {
            (0..text.len() / 2)
                .map(|i| u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).unwrap())
                .collect()
        };
        let mut lines = text.lines();
        let id = lines.next().unwrap().parse().unwrap();
        let enumerator_state = unhex(lines.next().unwrap());
        Self {
            id,
            enumerator_state,
            reader_splits: lines.map(unhex).collect(),
        }
    }
}

pub struct Job<T: 'static> {
    pub source: Arc<KafkaSource<T>>,
    runtime: Option<TestRuntime>,
    context: Arc<MockSplitEnumeratorContext<KafkaPartitionSplit>>,
    enumerator: Box<dyn SplitEnumerator<KafkaPartitionSplit, KafkaSourceEnumState>>,
    reader: Box<dyn SourceReader<T, KafkaPartitionSplit>>,
    output: RecordingOutput<T>,
    forwarded_assignments: usize,
    forwarded_no_more_splits: usize,
}

impl<T: Clone + Send + 'static> Job<T> {
    /// Starts a job, from a checkpoint when given.
    pub fn start(
        source: impl Into<Arc<KafkaSource<T>>>,
        runtime: TestRuntime,
        restore: Option<&Checkpoint>,
    ) -> Self {
        let source: Arc<KafkaSource<T>> = source.into();
        let context = Arc::new(MockSplitEnumeratorContext::<KafkaPartitionSplit>::new(1));
        let state_serializer = source.enumerator_checkpoint_serializer();
        let split_serializer = source.split_serializer();
        let mut enumerator = match restore {
            Some(checkpoint) => {
                let state = state_serializer
                    .deserialize(state_serializer.version(), &checkpoint.enumerator_state)
                    .unwrap();
                source.restore_enumerator(context.clone(), state).unwrap()
            }
            None => source.create_enumerator(context.clone()).unwrap(),
        };
        enumerator.start();
        let reader_context: Rc<dyn SourceReaderContext> =
            Rc::new(TestingReaderContext::new(READER, Configuration::new()));
        let reader = source.create_reader(reader_context).unwrap();
        let mut job = Self {
            source,
            runtime: Some(runtime),
            context,
            enumerator,
            reader,
            output: RecordingOutput::new(),
            forwarded_assignments: 0,
            forwarded_no_more_splits: 0,
        };
        job.reader.start();
        if let Some(checkpoint) = restore {
            let splits: Vec<KafkaPartitionSplit> = checkpoint
                .reader_splits
                .iter()
                .map(|bytes| {
                    split_serializer
                        .deserialize(split_serializer.version(), bytes)
                        .unwrap()
                })
                .collect();
            job.reader.add_splits(splits);
        }
        // discovery: the partitions, then their offsets
        job.context.run_next_one_time_callable();
        if job.context.number_of_one_time_callables() > 0 {
            job.context.run_next_one_time_callable();
        }
        job.context.register_reader(READER, "localhost");
        job.enumerator.add_reader(READER);
        job.forward();
        job
    }

    /// Delivers the enumerator's assignments and end-of-splits signal to the reader.
    pub fn forward(&mut self) {
        let assignments = self.context.get_splits_assignment_sequence();
        for assignment in &assignments[self.forwarded_assignments..] {
            for splits in assignment.values() {
                self.reader.add_splits(splits.clone());
            }
        }
        self.forwarded_assignments = assignments.len();
        let signals = self.context.get_no_more_splits_signals();
        if signals.len() > self.forwarded_no_more_splits {
            self.reader.notify_no_more_splits();
            self.forwarded_no_more_splits = signals.len();
        }
    }

    pub fn runtime(&self) -> &TestRuntime {
        self.runtime
            .as_ref()
            .expect("the runtime is present until the job is closed")
    }

    /// Polls until `count` records were emitted or the input ends; returns whether it ended.
    pub fn emit_until(&mut self, count: usize) -> bool {
        let deadline = Instant::now() + Duration::from_secs(120);
        while Instant::now() < deadline {
            if self.output.len() >= count {
                return false;
            }
            match self.reader.poll_next(&mut self.output).unwrap() {
                InputStatus::MoreAvailable => {}
                InputStatus::NothingAvailable => {
                    let available = self.reader.is_available();
                    let _ = self.runtime().block_on(async {
                        tokio::time::timeout(Duration::from_millis(500), available).await
                    });
                }
                InputStatus::EndOfInput => return true,
            }
        }
        panic!("the source did not emit {count} records");
    }

    pub fn emit_all(&mut self) {
        assert!(self.emit_until(usize::MAX), "the input ends");
    }

    /// The records with the timestamps they were emitted with.
    pub fn records_with_timestamps(&self) -> Vec<(T, Option<i64>)> {
        self.output.records.borrow().clone()
    }

    pub fn records(&self) -> Vec<T> {
        self.output.values()
    }

    /// Takes a checkpoint and completes it.
    pub fn checkpoint(&mut self, id: u64) -> (Checkpoint, Vec<T>) {
        let delivered = self.records();
        let state_serializer = self.source.enumerator_checkpoint_serializer();
        let split_serializer = self.source.split_serializer();
        let state = self.enumerator.snapshot_state(id).unwrap();
        let enumerator_state = state_serializer.serialize(&state).unwrap();
        let reader_splits: Vec<Vec<u8>> = self
            .reader
            .snapshot_state(id)
            .iter()
            .map(|split| split_serializer.serialize(split).unwrap())
            .collect();
        self.enumerator.notify_checkpoint_complete(id).unwrap();
        self.reader.notify_checkpoint_complete(id).unwrap();
        (
            Checkpoint {
                id,
                enumerator_state,
                reader_splits,
            },
            delivered,
        )
    }

    pub fn close(mut self) {
        let runtime = self.runtime.take().expect("the runtime is present");
        runtime.block_on(self.reader.close());
        let _ = self.enumerator.close();
    }
}
