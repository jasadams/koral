//! The Kafka table connector against a real broker: a source and a sink created from DDL options
//! through the factory registry, the ChangeBatch bridge between them, and the sink's
//! exactly-once commit.
//!
//! These tests need podman and the `apache/kafka` image; see `broker-tests`. The engine runtime
//! is not a dependency of this crate, so the source is driven by the same enumerator/reader job
//! as the other source tests and the sink through the public `Sink`, `SinkWriter` and
//! `Committer` traits, in the order the runtime calls them. The runtime-driven fault scenarios
//! of the source and the sink are in the conformance crate.

mod support;
mod table_support;

use arrow_array::{Array, Date32Array, Decimal128Array, Int64Array, RecordBatch, StringArray};
use koral_connector_api::RowKind;
use koral_connector_api::processing_time::{
    ProcessingTimeCallback, ProcessingTimeService, TimerHandle,
};
use koral_connector_api::sink::{
    CommitRequest, CommitState, CommitterInit, SinkWriterContext, WriterInit,
};
use koral_connector_kafka::source::KafkaSource;
use koral_connector_kafka::table::{
    KafkaDynamicTableFactory, OffsetIdentity, RecordIdentityMapper, RowCodec,
};
use koral_connector_kafka::test_utils::{Broker, SharedBroker};
use koral_table_factory::data::days_from_civil;
use koral_types::{
    AcceptedChange, BoundSchema, ChangeBatch, LogicalChangeId, LogicalOrder, LogicalRowId,
    RowImage, RowRef, RowTransition, TriggerContext,
};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use support::job::Job;
use support::runtime::TestRuntime;
use table_support::*;

static BROKER: SharedBroker = SharedBroker::new();

fn unique(prefix: &str) -> String {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

struct NoClock;

struct NoTimer;
impl TimerHandle for NoTimer {
    fn cancel(&self) -> bool {
        false
    }
    fn is_cancelled(&self) -> bool {
        true
    }
}

impl ProcessingTimeService for NoClock {
    fn get_current_processing_time(&self) -> i64 {
        0
    }
    fn register_timer(
        &self,
        _timestamp: i64,
        _target: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn TimerHandle> {
        Box::new(NoTimer)
    }
}

struct Context;
impl SinkWriterContext for Context {
    fn current_watermark(&self) -> i64 {
        i64::MIN
    }
    fn timestamp(&self) -> Option<i64> {
        None
    }
}

fn read_source(
    runtime: TestRuntime,
    registry: Arc<koral_table_factory::FactoryRegistry>,
    schema: koral_table_factory::DataType,
    options: std::collections::BTreeMap<String, String>,
) -> Vec<ChangeBatch> {
    let source = create_source_in(registry, schema, options, &[]).unwrap();
    let provider = source
        .as_scan_table_source()
        .unwrap()
        .scan_runtime_provider(&NoSourceContext);
    assert!(provider.is_bounded());
    let typed = provider
        .as_source_provider()
        .unwrap()
        .typed_source::<KafkaSource<ChangeBatch>>()
        .expect("the engine path recovers the concrete source");
    let mut job = Job::start(typed, runtime, None);
    job.emit_all();
    let batches = job.records();
    job.close();
    batches
}

fn sink_writer_init() -> WriterInit {
    WriterInit {
        subtask: 0,
        parallelism: 1,
        restored_checkpoint: None,
        restored: Vec::new(),
    }
}

fn text(
    record: &koral_connector_kafka::test_utils::DrainedRecord,
) -> (Option<String>, Option<String>) {
    let utf8 = |b: &Option<Vec<u8>>| b.as_ref().map(|b| String::from_utf8(b.clone()).unwrap());
    (utf8(&record.key), utf8(&record.value))
}

/// The batch with only the columns at `columns`, the ids of the kept columns unchanged: the
/// projection the engine puts between a source and a sink.
fn project(batch: &ChangeBatch, columns: &[usize]) -> ChangeBatch {
    let schema = batch.schema();
    let fields: Vec<_> = columns
        .iter()
        .map(|c| Arc::new(schema.arrow().field(*c).clone()))
        .collect();
    let ids = columns.iter().map(|c| schema.fields()[*c]).collect();
    let bound =
        Arc::new(BoundSchema::new(Arc::new(arrow_schema::Schema::new(fields)), ids).unwrap());
    let values: Vec<RecordBatch> = batch
        .values()
        .iter()
        .map(|v| v.project(columns).unwrap())
        .collect();
    ChangeBatch::new(bound, values, batch.changes().to_vec()).unwrap()
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn csv_rows_travel_from_one_topic_to_another_projected_and_exactly_once() {
    let broker: Arc<Broker> = BROKER.acquire();
    let input = unique("orders-in");
    let output = unique("orders-out");
    broker.create_topic(&input, 1);
    broker.create_topic(&output, 1);
    let producer = broker.producer(&[]);
    let lines = [
        "1,apple,3.50,2024-05-17",
        "2,\"pear, ripe\",0.05,2024-05-18",
        "3,,12.00,1970-01-01",
        "4,plum,99999.99,1969-12-31",
        "5,fig,-1.25,2000-02-29",
        "6,kiwi,7.00,2024-12-31",
    ];
    for line in lines {
        broker.produce(&producer, &input, 0, None, None, line.as_bytes());
    }

    let source_schema = schema(&[
        ("id", arrow_schema::DataType::Int64, false),
        ("name", arrow_schema::DataType::Utf8, true),
        ("price", arrow_schema::DataType::Decimal128(8, 2), true),
        ("day", arrow_schema::DataType::Date32, true),
    ]);
    let runtime = TestRuntime::new();
    let registry = registry_with(
        KafkaDynamicTableFactory::new().with_runtime_handle(runtime.handle().clone()),
    );
    let source_options = options(&[
        ("connector", "kafka"),
        ("topic", &input),
        ("properties.bootstrap.servers", &broker.bootstrap_servers()),
        ("properties.group.id", "e2e"),
        ("scan.startup.mode", "earliest-offset"),
        ("scan.bounded.mode", "latest-offset"),
        ("format", "csv"),
    ]);

    // ---- source: records to change batches --------------------------------------------------
    let batches = read_source(
        runtime,
        Arc::clone(&registry),
        source_schema.clone(),
        source_options.clone(),
    );
    assert_eq!(batches.len(), lines.len());
    for (offset, batch) in batches.iter().enumerate() {
        let identity = OffsetIdentity.identify(&input, 0, offset as i64).unwrap();
        let [change] = batch.changes() else {
            panic!("one change")
        };
        assert_eq!(change.id, identity.change_id);
        assert_eq!(change.order, identity.order);
        let [transition] = change.transitions.as_slice() else {
            panic!("one transition")
        };
        assert_eq!(transition.row_id, identity.row_id);
        assert!(transition.before.is_none() && transition.after.is_some());
        assert_eq!(change.trigger, TriggerContext::None);
        assert_eq!(
            batch.schema().fields(),
            source_schema.fields(),
            "field ids kept"
        );
    }
    let column = |batch: &ChangeBatch, c: usize| batch.values()[0].column(c).clone();
    let ids: Vec<i64> = batches
        .iter()
        .map(|b| {
            column(b, 0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        })
        .collect();
    assert_eq!(ids, [1, 2, 3, 4, 5, 6]);
    let names: Vec<Option<String>> = batches
        .iter()
        .map(|b| {
            let c = column(b, 1);
            let a = c.as_any().downcast_ref::<StringArray>().unwrap();
            (!a.is_null(0)).then(|| a.value(0).to_owned())
        })
        .collect();
    assert_eq!(
        names,
        [
            Some("apple".into()),
            Some("pear, ripe".into()),
            // An empty CSV field is the empty string unless a null literal is configured.
            Some(String::new()),
            Some("plum".into()),
            Some("fig".into()),
            Some("kiwi".into())
        ]
    );
    let unscaled: Vec<i128> = batches
        .iter()
        .map(|b| {
            column(b, 2)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(0)
        })
        .collect();
    assert_eq!(unscaled, [350, 5, 1200, 9_999_999, -125, 700]);
    let days: Vec<i32> = batches
        .iter()
        .map(|b| {
            column(b, 3)
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap()
                .value(0)
        })
        .collect();
    assert_eq!(
        days,
        [
            days_from_civil(2024, 5, 17),
            days_from_civil(2024, 5, 18),
            0,
            -1,
            days_from_civil(2000, 2, 29),
            days_from_civil(2024, 12, 31)
        ]
        .map(|d| d as i32)
    );

    // Reading the topic again gives every record the identity it had.
    let second_runtime = TestRuntime::new();
    let second_registry = registry_with(
        KafkaDynamicTableFactory::new().with_runtime_handle(second_runtime.handle().clone()),
    );
    let again = read_source(
        second_runtime,
        second_registry,
        source_schema.clone(),
        source_options,
    );
    assert_eq!(
        again
            .iter()
            .map(|b| b.changes().to_vec())
            .collect::<Vec<_>>(),
        batches
            .iter()
            .map(|b| b.changes().to_vec())
            .collect::<Vec<_>>()
    );

    // ---- sink: the projection (id, price) written with exactly-once ---------------------------
    let projected: Vec<ChangeBatch> = batches.iter().map(|b| project(b, &[0, 2])).collect();
    let sink_schema = projected[0].schema().clone();
    let sink_table = create_sink_in(
        Arc::clone(&registry),
        sink_schema,
        options(&[
            ("connector", "kafka"),
            ("topic", &output),
            ("properties.bootstrap.servers", &broker.bootstrap_servers()),
            ("sink.delivery-guarantee", "exactly-once"),
            ("sink.transactional-id-prefix", &unique("e2e-tx")),
            ("format", "csv"),
        ]),
        &[],
    )
    .unwrap();
    let provider = sink_table.sink_runtime_provider(&NoSinkContext);
    let sink = provider.as_sink_v2_provider().unwrap().create_sink();
    let mut writer = sink
        .create_writer(sink_writer_init(), Rc::new(NoClock))
        .unwrap();
    for batch in &projected {
        writer.write(batch, &Context).unwrap();
    }
    // The order of a checkpoint barrier: flush, the committables of the checkpoint, then the
    // writer state (which starts the transaction of the next checkpoint).
    writer.flush(false).unwrap();
    let committables = writer.prepare_commit().unwrap();
    let states = writer.snapshot_state(1).unwrap();
    assert_eq!(committables.len(), 1, "one transaction for the checkpoint");
    assert!(!states.is_empty());

    // The transaction is open: a read-committed consumer sees nothing, an uncommitted reader
    // sees every record.
    assert!(broker.drain_topic(&output, true).is_empty());
    assert_eq!(broker.drain_topic(&output, false).len(), lines.len());

    let mut committer = sink
        .create_committer(CommitterInit {
            restored_checkpoint: None,
        })
        .unwrap()
        .expect("an exactly-once sink has a committer");
    let mut requests: Vec<CommitRequest> = committables
        .iter()
        .cloned()
        .map(CommitRequest::new)
        .collect();
    committer.commit(&mut requests).unwrap();
    assert!(requests.iter().all(|r| r.state() != CommitState::Failed));
    let expected: Vec<String> = [
        "1,3.50",
        "2,0.05",
        "3,12.00",
        "4,99999.99",
        "5,-1.25",
        "6,7.00",
    ]
    .iter()
    .map(|l| (*l).to_owned())
    .collect();
    let committed = |broker: &Broker| -> Vec<String> {
        broker
            .drain_topic(&output, true)
            .iter()
            .map(|r| {
                let (key, value) = text(r);
                assert_eq!(key, None, "no key format, no key");
                value.unwrap()
            })
            .collect()
    };
    assert_eq!(committed(&broker), expected);

    // Committing the same checkpoint again (a retry after a restart) changes nothing.
    let mut again: Vec<CommitRequest> = committables
        .iter()
        .cloned()
        .map(CommitRequest::new)
        .collect();
    committer.commit(&mut again).unwrap();
    assert_eq!(committed(&broker), expected);
    assert_eq!(broker.drain_topic(&output, false).len(), lines.len());
    writer.close().unwrap();
}

// ---- a changelog with a key ----------------------------------------------------------------

fn kv_batch(
    codec: &RowCodec,
    index: u128,
    before: Option<(&str, &str)>,
    after: Option<(&str, &str)>,
) -> ChangeBatch {
    let mut rows = Vec::new();
    let mut image = |pair: (&str, &str)| {
        rows.push(string_row(RowKind::Insert, &[Some(pair.0), Some(pair.1)]));
        RowImage {
            value: RowRef {
                batch: 0,
                row: rows.len() - 1,
            },
            original_clock: None,
            order: LogicalOrder(index),
        }
    };
    let before = before.map(&mut image);
    let after = after.map(&mut image);
    ChangeBatch::new(
        Arc::clone(codec.schema()),
        vec![codec.rows_to_batch(&rows).unwrap()],
        vec![AcceptedChange {
            id: LogicalChangeId(index),
            trigger: TriggerContext::None,
            order: LogicalOrder(index),
            transitions: vec![RowTransition {
                row_id: LogicalRowId(index),
                before,
                after,
            }],
        }],
    )
    .unwrap()
}

#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_keyed_changelog_is_written_with_its_kinds_and_read_back_with_its_images() {
    let broker: Arc<Broker> = BROKER.acquire();
    let topic = unique("changelog");
    broker.create_topic(&topic, 1);
    let table_schema = strings(&["k", "v"]);
    let codec = RowCodec::new(&table_schema).unwrap();
    let common = |extra: &[(&str, &str)]| {
        let mut all = options(&[
            ("connector", "kafka"),
            ("topic", &topic),
            ("properties.bootstrap.servers", &broker.bootstrap_servers()),
            ("properties.group.id", "e2e-changelog"),
            ("format", "stub-all"),
            ("key.format", "stub"),
            ("key.fields", "k"),
            ("value.fields-include", "EXCEPT_KEY"),
        ]);
        all.extend(options(extra));
        all
    };

    // Insert, update (both images), delete: the sink writes +I, -U, +U, -D, each with the key.
    let sink = create_sink(table_schema.clone(), common(&[]), &[]).unwrap();
    let provider = sink.sink_runtime_provider(&NoSinkContext);
    let sink = provider.as_sink_v2_provider().unwrap().create_sink();
    let mut writer = sink
        .create_writer(sink_writer_init(), Rc::new(NoClock))
        .unwrap();
    for batch in [
        kv_batch(&codec, 1, None, Some(("a", "1"))),
        kv_batch(&codec, 2, Some(("a", "1")), Some(("a", "2"))),
        kv_batch(&codec, 3, Some(("a", "2")), None),
    ] {
        writer.write(&batch, &Context).unwrap();
    }
    writer.flush(false).unwrap();
    writer.close().unwrap();
    let written: Vec<(Option<String>, Option<String>)> =
        broker.drain_topic(&topic, false).iter().map(text).collect();
    // The key row is always an INSERT; the value excludes the key column.
    let key = Some("+I|a".to_owned());
    assert_eq!(
        written,
        [
            (key.clone(), Some("+I|1".to_owned())),
            (key.clone(), Some("-U|1".to_owned())),
            (key.clone(), Some("+U|2".to_owned())),
            (key.clone(), Some("-D|2".to_owned())),
        ]
    );

    // Read back: the key and the value are put together, and the kind chooses the image.
    let runtime = TestRuntime::new();
    let registry = registry_with(
        KafkaDynamicTableFactory::new().with_runtime_handle(runtime.handle().clone()),
    );
    let batches = read_source(
        runtime,
        registry,
        table_schema,
        common(&[
            ("scan.startup.mode", "earliest-offset"),
            ("scan.bounded.mode", "latest-offset"),
        ]),
    );
    assert_eq!(batches.len(), 4);
    let shape: Vec<(bool, bool, String, String)> = batches
        .iter()
        .map(|b| {
            let t = &b.changes()[0].transitions[0];
            let values = &b.values()[0];
            let s = |c: usize| {
                values
                    .column(c)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0)
                    .to_owned()
            };
            (t.before.is_some(), t.after.is_some(), s(0), s(1))
        })
        .collect();
    assert_eq!(
        shape,
        [
            (false, true, "a".into(), "1".into()),
            (true, false, "a".into(), "1".into()),
            (false, true, "a".into(), "2".into()),
            (true, false, "a".into(), "2".into()),
        ]
    );
    // And they are in log order.
    let orders: Vec<_> = batches.iter().map(|b| b.changes()[0].order).collect();
    assert!(orders.windows(2).all(|w| w[0] < w[1]));
}

fn csv_batches(codec: &RowCodec, from: i64, count: i64) -> Vec<ChangeBatch> {
    use koral_table_factory::data::{GenericRowData, Value};
    (from..from + count)
        .map(|n| {
            let mut row = GenericRowData::of_kind(RowKind::Insert, 1);
            row.set_field(0, Some(Value::BigInt(n)));
            let id = OffsetIdentity.identify("restore", 0, n).unwrap();
            koral_connector_kafka::table::change_batch_of_row(codec, &row, id).unwrap()
        })
        .collect()
}

/// A writer dies after a checkpoint; a new writer restored from that checkpoint's state commits the
/// checkpoint's committable, and the records of the transaction no checkpoint completed are aborted:
/// every record of the completed checkpoint is on the topic once, the others not at all.
#[test]
#[ignore = "needs podman and the apache/kafka image"]
fn a_restored_table_sink_commits_the_completed_checkpoint_once_and_aborts_the_rest() {
    let broker: Arc<Broker> = BROKER.acquire();
    let output = unique("restore-out");
    broker.create_topic(&output, 1);
    let schema = schema(&[("id", arrow_schema::DataType::Int64, false)]);
    let codec = RowCodec::new(&schema).unwrap();
    let prefix = unique("restore-tx");
    let sink_table = create_sink(
        schema,
        options(&[
            ("connector", "kafka"),
            ("topic", &output),
            ("properties.bootstrap.servers", &broker.bootstrap_servers()),
            ("sink.delivery-guarantee", "exactly-once"),
            ("sink.transactional-id-prefix", &prefix),
            ("format", "csv"),
        ]),
        &[],
    )
    .unwrap();
    let provider = sink_table.sink_runtime_provider(&NoSinkContext);
    let sink = provider.as_sink_v2_provider().unwrap().create_sink();
    let values = |broker: &Broker| -> Vec<String> {
        broker
            .drain_topic(&output, true)
            .iter()
            .map(|r| String::from_utf8(r.value.clone().unwrap()).unwrap())
            .collect()
    };

    // Checkpoint 1 completes its barrier (committable and state taken); then two more records are
    // written into the next transaction and the writer dies with no checkpoint for them.
    let mut first = sink
        .create_writer(sink_writer_init(), Rc::new(NoClock))
        .unwrap();
    for batch in csv_batches(&codec, 0, 3) {
        first.write(&batch, &Context).unwrap();
    }
    first.flush(false).unwrap();
    let committables = first.prepare_commit().unwrap();
    let states = first.snapshot_state(1).unwrap();
    for batch in csv_batches(&codec, 3, 2) {
        first.write(&batch, &Context).unwrap();
    }
    first.flush(false).unwrap();
    drop(first);
    assert!(values(&broker).is_empty(), "nothing is committed yet");
    // The transaction of checkpoint 2 holds the two records and is open on the broker.
    let lingering = koral_connector_kafka::sink::build_transactional_id(&prefix, 0, 2);
    let before = broker.transaction_state(&lingering);
    assert_eq!(before.as_deref(), Some("Ongoing"), "{before:?}");

    // The restored writer takes over: the lingering transaction is aborted, the committable of
    // checkpoint 1 is committed (twice: a retry changes nothing).
    let mut second = sink
        .create_writer(
            WriterInit {
                subtask: 0,
                parallelism: 1,
                restored_checkpoint: Some(1),
                restored: states,
            },
            Rc::new(NoClock),
        )
        .unwrap();
    let mut committer = sink
        .create_committer(CommitterInit {
            restored_checkpoint: Some(1),
        })
        .unwrap()
        .unwrap();
    for _ in 0..2 {
        let mut requests: Vec<CommitRequest> = committables
            .iter()
            .cloned()
            .map(CommitRequest::new)
            .collect();
        committer.commit(&mut requests).unwrap();
    }
    assert_eq!(values(&broker), ["0", "1", "2"]);
    // The two records of the open transaction are gone: the coordinator no longer has it ongoing.
    let after = broker.transaction_state(&lingering);
    assert_ne!(after.as_deref(), Some("Ongoing"), "{after:?}");

    // And it continues: its own checkpoint adds exactly its record.
    for batch in csv_batches(&codec, 10, 1) {
        second.write(&batch, &Context).unwrap();
    }
    second.flush(false).unwrap();
    let next = second.prepare_commit().unwrap();
    second.snapshot_state(2).unwrap();
    let mut requests: Vec<CommitRequest> = next.into_iter().map(CommitRequest::new).collect();
    committer.commit(&mut requests).unwrap();
    assert_eq!(values(&broker), ["0", "1", "2", "10"]);
    second.close().unwrap();
}
