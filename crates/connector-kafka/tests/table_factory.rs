//! The `kafka` table factory: DDL options to a source and a sink, through the factory
//! registry, with a stub format and with the CSV format.
//!
//! The messages are Flink's (`KafkaConnectorOptionsUtil`, `KafkaDynamicTableFactory`); the
//! differential against the Flink classes themselves is `flink_table_differential.rs`.

mod table_support;

use arrow_schema::DataType;
use koral_connector_api::source::Boundedness;
use koral_connector_kafka::sink::{DeliveryGuarantee, TransactionNamingStrategy};
use koral_connector_kafka::source::KafkaSource;
use koral_connector_kafka::table::options::{BoundedMode, StartupMode};
use koral_connector_kafka::table::{KafkaDynamicSink, KafkaDynamicSource};
use koral_connector_kafka::types::TopicPartition;
use koral_table_factory::ChangelogMode;
use koral_table_factory::connector::sink::DynamicTableSink;
use koral_table_factory::connector::source::DynamicTableSource;
use koral_types::Change;
use std::any::Any;
use table_support::*;

fn source_of(
    options: &[(&str, &str)],
) -> Box<dyn koral_table_factory::connector::source::DynamicTableSource> {
    create_source(strings(&["k", "v"]), base_options(options), &[]).unwrap()
}

fn kafka_source(options: &[(&str, &str)]) -> KafkaDynamicSource {
    let source = source_of(options);
    let any: &dyn Any = &*source;
    any.downcast_ref::<KafkaDynamicSource>().unwrap().clone()
}

fn kafka_sink(options: &[(&str, &str)]) -> KafkaDynamicSink {
    let sink = create_sink(strings(&["k", "v"]), base_options(options), &[]).unwrap();
    let any: &dyn Any = &*sink;
    any.downcast_ref::<KafkaDynamicSink>().unwrap().clone()
}

fn source_error(options: &[(&str, &str)]) -> String {
    match create_source(strings(&["k", "v"]), base_options(options), &[]) {
        Ok(_) => panic!("{options:?} should be refused"),
        Err(e) => chain(&e),
    }
}

fn sink_error(options: &[(&str, &str)]) -> String {
    match create_sink(strings(&["k", "v"]), base_options(options), &[]) {
        Ok(_) => panic!("{options:?} should be refused"),
        Err(e) => chain(&e),
    }
}

#[test]
fn a_minimal_table_becomes_a_source_with_flinks_defaults() {
    let source = kafka_source(&[]);
    assert_eq!(source.topics(), ["orders"]);
    assert_eq!(
        source.startup_options().startup_mode,
        StartupMode::GroupOffsets
    );
    assert_eq!(
        source.bounded_options().bounded_mode,
        BoundedMode::Unbounded
    );
    assert_eq!(source.key_projection(), &[] as &[usize]);
    assert_eq!(source.value_projection(), [0, 1]);
    let properties = source.properties();
    assert_eq!(
        properties.get_property("bootstrap.servers"),
        Some("localhost:9092")
    );
    assert_eq!(properties.get_property("group.id"), Some("g"));
    // The partition discovery interval defaults to five minutes, in milliseconds.
    assert_eq!(
        properties.get_property("partition.discovery.interval.ms"),
        Some("300000")
    );
    assert!(source.table_identifier().contains('t'));
}

#[test]
fn the_properties_prefix_is_passed_to_the_client_without_the_prefix() {
    let source = kafka_source(&[
        ("properties.group.id", "g"),
        ("properties.fetch.min.bytes", "7"),
        ("scan.topic-partition-discovery.interval", "30 s"),
    ]);
    assert_eq!(source.properties().get_property("group.id"), Some("g"));
    assert_eq!(
        source.properties().get_property("fetch.min.bytes"),
        Some("7")
    );
    assert_eq!(
        source
            .properties()
            .get_property("partition.discovery.interval.ms"),
        Some("30000")
    );
}

#[test]
fn every_startup_mode_is_read() {
    for (mode, expected) in [
        ("earliest-offset", StartupMode::Earliest),
        ("latest-offset", StartupMode::Latest),
        ("group-offsets", StartupMode::GroupOffsets),
    ] {
        let source = kafka_source(&[("scan.startup.mode", mode), ("properties.group.id", "g")]);
        assert_eq!(source.startup_options().startup_mode, expected, "{mode}");
    }
    let timestamp = kafka_source(&[
        ("scan.startup.mode", "timestamp"),
        ("scan.startup.timestamp-millis", "1234"),
        ("properties.group.id", "g"),
    ]);
    assert_eq!(
        timestamp.startup_options().startup_mode,
        StartupMode::Timestamp
    );
    assert_eq!(timestamp.startup_options().startup_timestamp_millis, 1234);
    let specific = kafka_source(&[
        ("scan.startup.mode", "specific-offsets"),
        (
            "scan.startup.specific-offsets",
            "partition:0,offset:42;partition:1,offset:300",
        ),
        ("properties.group.id", "g"),
    ]);
    let offsets = &specific.startup_options().specific_offsets;
    assert_eq!(offsets.get(&TopicPartition::new("orders", 0)), Some(&42));
    assert_eq!(offsets.get(&TopicPartition::new("orders", 1)), Some(&300));
    assert_eq!(offsets.len(), 2);
}

#[test]
fn every_bounded_mode_is_read_and_a_bounded_source_reports_it() {
    for (mode, expected) in [
        ("latest-offset", BoundedMode::Latest),
        ("group-offsets", BoundedMode::GroupOffsets),
        ("unbounded", BoundedMode::Unbounded),
    ] {
        let source = kafka_source(&[("scan.bounded.mode", mode), ("properties.group.id", "g")]);
        assert_eq!(source.bounded_options().bounded_mode, expected, "{mode}");
    }
    let timestamp = kafka_source(&[
        ("scan.bounded.mode", "timestamp"),
        ("scan.bounded.timestamp-millis", "99"),
    ]);
    assert_eq!(timestamp.bounded_options().bounded_timestamp_millis, 99);
    let specific = kafka_source(&[
        ("scan.bounded.mode", "specific-offsets"),
        ("scan.bounded.specific-offsets", "partition:2,offset:5"),
    ]);
    assert_eq!(
        specific
            .bounded_options()
            .specific_offsets
            .get(&TopicPartition::new("orders", 2)),
        Some(&5)
    );
}

#[test]
fn the_runtime_provider_wraps_a_kafka_source_of_changes_a_runtime_can_recover() {
    let bounded = source_of(&[
        ("scan.startup.mode", "earliest-offset"),
        ("scan.bounded.mode", "latest-offset"),
    ]);
    let scan = bounded.as_scan_table_source().unwrap();
    assert_eq!(scan.changelog_mode(), ChangelogMode::insert_only());
    let provider = scan.scan_runtime_provider(&NoSourceContext);
    assert!(provider.is_bounded());
    let source_provider = provider.as_source_provider().unwrap();
    // The typed accessor of the table-factory contract: the concrete source, shared.
    let typed = source_provider
        .typed_source::<KafkaSource<Change>>()
        .unwrap();
    assert_eq!(typed.boundedness_for_test(), Boundedness::Bounded);
    assert_eq!(
        typed.properties().get_property("bootstrap.servers"),
        Some("localhost:9092")
    );
    assert_eq!(
        typed.get_kafka_subscriber().simple_name(),
        "TopicListSubscriber"
    );
    // A bounded source does not run partition discovery.
    assert_eq!(
        typed
            .properties()
            .get_property("partition.discovery.interval.ms"),
        Some("-1")
    );
    // A source of another record type is not recoverable as this one.
    assert!(source_provider.typed_source::<KafkaSource<u8>>().is_none());

    let unbounded = source_of(&[("scan.startup.mode", "earliest-offset")]);
    let provider = unbounded
        .as_scan_table_source()
        .unwrap()
        .scan_runtime_provider(&NoSourceContext);
    assert!(!provider.is_bounded());
}

trait BoundednessForTest {
    fn boundedness_for_test(&self) -> Boundedness;
}
impl BoundednessForTest for KafkaSource<Change> {
    fn boundedness_for_test(&self) -> Boundedness {
        koral_connector_api::source::Source::boundedness(self)
    }
}

#[test]
fn the_source_changelog_mode_is_the_formats() {
    for (format, expected) in [
        ("stub", ChangelogMode::insert_only()),
        ("stub-all", ChangelogMode::all()),
        ("stub-upsert", ChangelogMode::upsert()),
    ] {
        let source = source_of(&[("format", format)]);
        assert_eq!(
            source.as_scan_table_source().unwrap().changelog_mode(),
            expected,
            "{format}"
        );
        let sink = create_sink(
            strings(&["k", "v"]),
            base_options(&[("format", format)]),
            &[],
        )
        .unwrap();
        assert_eq!(
            sink.changelog_mode(&ChangelogMode::all()),
            expected,
            "{format}"
        );
    }
}

#[test]
fn key_and_value_formats_split_the_columns_like_flink() {
    let source = kafka_source(&[
        ("key.format", "stub"),
        ("key.fields", "k"),
        ("value.format", "stub"),
        ("value.fields-include", "EXCEPT_KEY"),
    ]);
    assert_eq!(source.key_projection(), [0]);
    assert_eq!(source.value_projection(), [1]);
    // `format` and `value.format` are alternatives; `value.fields-include` defaults to ALL.
    let all = kafka_source(&[("key.format", "stub"), ("key.fields", "v")]);
    assert_eq!(all.key_projection(), [1]);
    assert_eq!(all.value_projection(), [0, 1]);
    let sink = kafka_sink(&[("key.format", "stub"), ("key.fields", "k")]);
    assert_eq!(sink.key_projection(), [0]);
    assert_eq!(sink.value_projection(), [0, 1]);
}

#[test]
fn a_key_prefix_requires_except_key_and_prefixed_fields() {
    let schema = strings(&["k_id", "v"]);
    let mut options = base_options(&[
        ("key.format", "stub"),
        ("key.fields", "k_id"),
        ("key.fields-prefix", "k_"),
        ("value.fields-include", "EXCEPT_KEY"),
    ]);
    let source = create_source(schema.clone(), options.clone(), &[]).unwrap();
    let any: &dyn Any = &*source;
    let source = any.downcast_ref::<KafkaDynamicSource>().unwrap();
    assert_eq!(source.key_projection(), [0]);
    assert_eq!(source.value_projection(), [1]);
    options.remove("value.fields-include");
    let error = create_source(schema, options, &[]).err().unwrap();
    assert!(
        chain(&error).contains("A key prefix is not allowed when option 'value.fields-include' is set to 'ALL'. Set it to 'EXCEPT_KEY' instead to avoid field overlaps."),
        "{}",
        chain(&error)
    );
}

#[test]
fn topic_options_are_validated_with_flinks_messages() {
    let mut neither = base_options(&[]);
    neither.remove("topic");
    let error = create_source(strings(&["k"]), neither.clone(), &[])
        .err()
        .unwrap();
    assert!(chain(&error).contains("Either 'topic' or 'topic-pattern' must be set."));
    neither.insert("topic".into(), "a".into());
    neither.insert("topic-pattern".into(), "a.*".into());
    let error = create_source(strings(&["k"]), neither, &[]).err().unwrap();
    assert!(
        chain(&error).contains("Option 'topic' and 'topic-pattern' shouldn't be set together.")
    );
    // A pattern alone needs a regular expression engine, which the workspace does not have.
    let mut pattern = base_options(&[("topic-pattern", "a.*")]);
    pattern.remove("topic");
    let error = create_source(strings(&["k"]), pattern, &[]).err().unwrap();
    assert!(
        chain(&error).contains("Option 'topic-pattern' is not supported by this Kafka connector")
    );
}

#[test]
fn startup_and_bounded_options_are_validated_with_flinks_messages() {
    assert!(
        source_error(&[("scan.startup.mode", "timestamp")]).contains(
            "'scan.startup.timestamp-millis' is required in 'timestamp' startup mode but missing."
        )
    );
    assert!(source_error(&[("scan.startup.mode", "specific-offsets")]).contains(
        "'scan.startup.specific-offsets' is required in 'specific-offsets' startup mode but missing."
    ));
    assert!(
        source_error(&[
            ("scan.startup.mode", "specific-offsets"),
            ("scan.startup.specific-offsets", "partition:0,offset:1"),
            ("topic", "a;b"),
        ])
        .contains("Currently Kafka source only supports specific offset for single topic.")
    );
    assert!(
        source_error(&[
            ("scan.startup.mode", "specific-offsets"),
            ("scan.startup.specific-offsets", "partition:0"),
        ])
        .contains("Invalid properties 'scan.startup.specific-offsets' should follow the format 'partition:0,offset:42;partition:1,offset:300', but is 'partition:0'.")
    );
    assert!(
        source_error(&[("scan.bounded.mode", "timestamp")]).contains(
            "'scan.bounded.timestamp-millis' is required in 'timestamp' bounded mode but missing."
        )
    );
    assert!(source_error(&[("scan.bounded.mode", "specific-offsets")]).contains(
        "'scan.bounded.specific-offsets' is required in 'specific-offsets' bounded mode but missing."
    ));
    assert!(source_error(&[("scan.startup.mode", "sometimes")]).contains("sometimes"));
}

#[test]
fn key_options_are_validated_with_flinks_messages() {
    assert!(source_error(&[("key.fields", "k")]).contains(
        "The option 'key.fields' can only be declared if a key format is defined using 'key.format'."
    ));
    assert!(source_error(&[("key.format", "stub")]).contains(
        "A key format 'key.format' requires the declaration of one or more of key fields using 'key.fields'."
    ));
    assert!(source_error(&[("key.format", "stub"), ("key.fields", "nope")]).contains(
        "Could not find the field 'nope' in the table schema for usage in the key format. A key field must be a regular, physical column. The following columns can be selected in the 'key.fields' option:\n[k, v]"
    ));
    assert!(
        source_error(&[
            ("key.format", "stub"),
            ("key.fields", "k"),
            ("key.fields-prefix", "p_"),
            ("value.fields-include", "EXCEPT_KEY"),
        ])
        .contains("All fields in 'key.fields' must be prefixed with 'p_' when option 'key.fields-prefix' is set but field 'k' is not prefixed.")
    );
    let error = source_error(&[("key.format", "stub-all"), ("key.fields", "k")]);
    assert!(
        error.contains("A key format should only deal with INSERT-only records. But stub-all has a changelog mode of [INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE]."),
        "{error}"
    );
}

#[test]
fn a_primary_key_needs_a_format_that_can_guarantee_it() {
    let error = create_source(strings(&["k", "v"]), base_options(&[]), &["k"])
        .err()
        .unwrap();
    assert!(
        chain(&error).contains("The Kafka table 'default_catalog.default_database.t' with 'stub' format doesn't support defining PRIMARY KEY constraint on the table, because it can't guarantee the semantic of primary key."),
        "{}",
        chain(&error)
    );
    assert!(create_sink(strings(&["k", "v"]), base_options(&[]), &["k"]).is_err());
    // A format with updates and deletes can.
    assert!(
        create_source(
            strings(&["k", "v"]),
            base_options(&[("format", "stub-all")]),
            &["k"]
        )
        .is_ok()
    );
}

#[test]
fn unknown_missing_and_unsupported_options_fail_when_the_table_is_created() {
    let error = source_error(&[("scan.startup.modes", "earliest-offset")]);
    assert!(
        error.contains("Unsupported options found for 'kafka'"),
        "{error}"
    );
    assert!(error.contains("scan.startup.modes"), "{error}");
    let mut missing = base_options(&[]);
    missing.remove("properties.bootstrap.servers");
    let error = create_source(strings(&["k"]), missing, &[]).err().unwrap();
    assert!(
        chain(&error).contains("properties.bootstrap.servers"),
        "{}",
        chain(&error)
    );
    assert!(source_error(&[("format", "nonexistent")]).contains("nonexistent"));
    // One subtask: any other parallelism is refused rather than ignored.
    assert!(source_error(&[("scan.parallelism", "2")]).contains("the engine runs one subtask"));
    assert!(
        create_source(
            strings(&["k", "v"]),
            base_options(&[("scan.parallelism", "1")]),
            &[]
        )
        .is_ok()
    );
    assert!(sink_error(&[("sink.parallelism", "3")]).contains("the engine runs one subtask"));
}

#[test]
fn a_group_offsets_start_without_a_group_id_is_a_validation_error_not_a_panic() {
    // Flink's source builder fails with this message when the source is built.
    let mut options = base_options(&[]);
    options.remove("properties.group.id");
    let error = chain(
        &create_source(strings(&["k", "v"]), options, &[])
            .err()
            .unwrap(),
    );
    assert!(
        error.contains("Property group.id is required when"),
        "{error}"
    );
}

#[test]
fn a_column_the_bridge_cannot_convert_is_refused_when_the_table_is_created() {
    let list = schema_with_list();
    let error = create_source(
        list,
        base_options(&[("scan.startup.mode", "earliest-offset")]),
        &[],
    )
    .err()
    .unwrap();
    assert!(chain(&error).contains("Column 'xs'"), "{}", chain(&error));
}

fn schema_with_list() -> koral_table_factory::DataType {
    schema(&[
        ("k", DataType::Utf8, true),
        (
            "xs",
            DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
                "item",
                DataType::Int32,
                true,
            ))),
            true,
        ),
    ])
}

#[test]
fn a_table_with_the_csv_format_is_created_through_the_registry() {
    let schema = schema(&[
        ("id", DataType::Int64, false),
        ("name", DataType::Utf8, true),
        ("price", DataType::Decimal128(8, 2), true),
    ]);
    let options = base_options(&[
        ("format", "csv"),
        ("csv.field-delimiter", ";"),
        ("scan.startup.mode", "earliest-offset"),
    ]);
    let source = create_source(schema.clone(), options.clone(), &[]).unwrap();
    assert_eq!(
        source.as_scan_table_source().unwrap().changelog_mode(),
        ChangelogMode::insert_only()
    );
    let sink = create_sink(schema, options, &[]).unwrap();
    assert_eq!(
        sink.changelog_mode(&ChangelogMode::insert_only()),
        ChangelogMode::insert_only()
    );
    // An unknown format option is reported under the format's prefix.
    let error = create_source(
        strings(&["k"]),
        base_options(&[
            ("format", "csv"),
            ("csv.no-such-option", "x"),
            ("scan.startup.mode", "earliest-offset"),
        ]),
        &[],
    )
    .err()
    .unwrap();
    assert!(
        chain(&error).contains("csv.no-such-option"),
        "{}",
        chain(&error)
    );
}

#[test]
fn sink_options_map_to_the_kafka_sink() {
    let sink = kafka_sink(&[]);
    assert_eq!(sink.topic(), "orders");
    assert_eq!(sink.delivery_guarantee(), DeliveryGuarantee::AtLeastOnce);
    assert_eq!(sink.transactional_id_prefix(), None);
    assert!(!sink.uses_fixed_partitioner());
    assert!(!sink.upsert_mode());
    assert_eq!(
        sink.transaction_naming_strategy(),
        TransactionNamingStrategy::Incrementing
    );
    assert_eq!(
        sink.properties().get_property("bootstrap.servers"),
        Some("localhost:9092")
    );

    let exactly_once = kafka_sink(&[
        ("sink.delivery-guarantee", "exactly-once"),
        ("sink.transactional-id-prefix", "job-1"),
        ("sink.partitioner", "fixed"),
        ("sink.transaction-naming-strategy", "INCREMENTING"),
        ("properties.transaction.timeout.ms", "60000"),
    ]);
    assert_eq!(
        exactly_once.delivery_guarantee(),
        DeliveryGuarantee::ExactlyOnce
    );
    assert_eq!(exactly_once.transactional_id_prefix(), Some("job-1"));
    assert!(exactly_once.uses_fixed_partitioner());
    assert_eq!(
        exactly_once
            .properties()
            .get_property("transaction.timeout.ms"),
        Some("60000")
    );
    for (text, expected) in [
        ("none", DeliveryGuarantee::None),
        ("at-least-once", DeliveryGuarantee::AtLeastOnce),
    ] {
        assert_eq!(
            kafka_sink(&[("sink.delivery-guarantee", text)]).delivery_guarantee(),
            expected
        );
    }
    // As in Flink, round-robin installs no connector partitioner: it is the default.
    assert!(!kafka_sink(&[("sink.partitioner", "round-robin")]).uses_fixed_partitioner());
    assert!(!kafka_sink(&[("sink.partitioner", "default")]).uses_fixed_partitioner());
}

#[test]
fn sink_options_are_validated_with_flinks_messages() {
    assert!(sink_error(&[("sink.delivery-guarantee", "exactly-once")]).contains(
        "sink.transactional-id-prefix must be specified when using DeliveryGuarantee.EXACTLY_ONCE."
    ));
    assert!(
        sink_error(&[
            ("sink.partitioner", "round-robin"),
            ("key.format", "stub"),
            ("key.fields", "k"),
        ])
        .contains("Currently 'round-robin' partitioner only works when option 'key.fields' is not specified.")
    );
    assert!(
        sink_error(&[("sink.partitioner", "")])
            .contains("Option 'sink.partitioner' should be a non-empty string.")
    );
    assert!(sink_error(&[("sink.partitioner", "com.example.Mine")]).contains("not supported"));
    assert!(sink_error(&[("topic", "a;b")]).contains("exactly one topic"));
    assert!(
        sink_error(&[
            ("sink.delivery-guarantee", "exactly-once"),
            ("sink.transactional-id-prefix", "p"),
            ("sink.transaction-naming-strategy", "POOLING"),
        ])
        .contains("POOLING")
    );
    // The strategy is inert without transactions, so Flink accepts it there.
    for guarantee in ["at-least-once", "none"] {
        let sink = kafka_sink(&[
            ("sink.delivery-guarantee", guarantee),
            ("sink.transaction-naming-strategy", "POOLING"),
        ]);
        assert_eq!(
            sink.transaction_naming_strategy(),
            TransactionNamingStrategy::Pooling
        );
    }
    // DEFAULT is a static alias in Flink, not an enum constant: both reject it.
    let error = sink_error(&[("sink.transaction-naming-strategy", "DEFAULT")]);
    assert!(
        error.contains("sink.transaction-naming-strategy"),
        "{error}"
    );
}

#[test]
fn the_sink_provider_creates_a_sink_of_changes() {
    let sink = create_sink(strings(&["k", "v"]), base_options(&[]), &[]).unwrap();
    let provider = sink.sink_runtime_provider(&NoSinkContext);
    let sink_provider = provider.as_sink_v2_provider().unwrap();
    // The same sink every time, as Flink's SinkV2Provider.of.
    assert!(std::sync::Arc::ptr_eq(
        &sink_provider.create_sink(),
        &sink_provider.create_sink()
    ));
}

#[test]
fn a_copy_of_a_source_and_a_sink_is_the_same_table() {
    let source = kafka_source(&[]);
    let copy = source.copy();
    let any: &dyn Any = &*copy;
    let copy = any.downcast_ref::<KafkaDynamicSource>().unwrap();
    assert_eq!(copy.topics(), source.topics());
    assert_eq!(copy.properties(), source.properties());
    let sink = kafka_sink(&[]);
    let copy = sink.copy();
    let any: &dyn Any = &*copy;
    assert_eq!(
        any.downcast_ref::<KafkaDynamicSink>().unwrap().topic(),
        sink.topic()
    );
}

#[test]
fn topics_whose_identity_hash_collides_cannot_share_a_source() {
    // Two names with one FNV-1a 32 hash would give records of different topics one identity.
    let mut by_hash = std::collections::HashMap::new();
    let (a, b) = (0u32..)
        .find_map(|n| {
            let name = format!("topic-{n}");
            by_hash
                .insert(
                    koral_connector_kafka::table::topic_hash(&name),
                    name.clone(),
                )
                .map(|other| (other, name))
        })
        .unwrap();
    let topics = format!("{a};{b}");
    let error = source_error(&[("topic", &topics)]);
    assert!(
        error.contains(&format!(
            "Topics '{a}' and '{b}' have the same identity hash"
        )),
        "{error}"
    );
    // The same topics are fine for a sink-less read of one of them.
    assert!(create_source(strings(&["k", "v"]), base_options(&[("topic", &a)]), &[]).is_ok());
}

mod insert_only_guard {
    use super::*;
    use koral_connector_api::RowKind;
    use koral_connector_api::processing_time::{
        ProcessingTimeCallback, ProcessingTimeService, TimerHandle,
    };
    use koral_connector_api::sink::{SinkWriterContext, WriterInit};
    use koral_connector_kafka::table::{
        OffsetIdentity, RecordIdentityMapper, RowCodec, change_of_row,
    };
    use std::rc::Rc;

    struct Clock;
    struct Timer;
    impl TimerHandle for Timer {
        fn cancel(&self) -> bool {
            false
        }
        fn is_cancelled(&self) -> bool {
            true
        }
    }
    impl ProcessingTimeService for Clock {
        fn get_current_processing_time(&self) -> i64 {
            0
        }
        fn register_timer(
            &self,
            _: i64,
            _: Box<dyn ProcessingTimeCallback>,
        ) -> Box<dyn TimerHandle> {
            Box::new(Timer)
        }
    }
    struct Ctx;
    impl SinkWriterContext for Ctx {
        fn current_watermark(&self) -> i64 {
            i64::MIN
        }
        fn timestamp(&self) -> Option<i64> {
            None
        }
    }

    /// A runtime that bypassed the plan's sink acceptance check must not get a delete written as an
    /// ordinary CSV row: the sink refuses a row kind its format's changelog mode lacks.
    #[test]
    fn a_delete_is_refused_by_an_insert_only_sink_before_anything_is_sent() {
        let schema = strings(&["k", "v"]);
        let sink = create_sink(schema.clone(), base_options(&[]), &[]).unwrap();
        let provider = sink.sink_runtime_provider(&NoSinkContext);
        let sink = provider.as_sink_v2_provider().unwrap().create_sink();
        let mut writer = sink
            .create_writer(
                WriterInit {
                    subtask: 0,
                    parallelism: 1,
                    restored_checkpoint: None,
                    restored: vec![],
                },
                Rc::new(Clock),
            )
            .unwrap();
        let codec = RowCodec::new(&schema).unwrap();
        let id = OffsetIdentity.identify("orders", 0, 0).unwrap();
        let delete = change_of_row(
            &codec,
            &string_row(RowKind::Delete, &[Some("a"), Some("b")]),
            id,
        )
        .unwrap();
        let error = writer.write(&delete, &Ctx).unwrap_err().to_string();
        assert!(error.contains("does not contain DELETE"), "{error}");
    }

    /// POOLING is inert without transactions: a writer is really created (not only accepted by the
    /// table options) for the guarantees that have no transactions.
    #[test]
    fn a_pooling_writer_is_creatable_without_transactions() {
        for guarantee in ["at-least-once", "none"] {
            let sink = create_sink(
                strings(&["k", "v"]),
                base_options(&[
                    ("sink.delivery-guarantee", guarantee),
                    ("sink.transaction-naming-strategy", "POOLING"),
                ]),
                &[],
            )
            .unwrap();
            let provider = sink.sink_runtime_provider(&NoSinkContext);
            let sink = provider.as_sink_v2_provider().unwrap().create_sink();
            let writer = sink.create_writer(
                WriterInit {
                    subtask: 0,
                    parallelism: 1,
                    restored_checkpoint: None,
                    restored: vec![],
                },
                Rc::new(Clock),
            );
            assert!(writer.is_ok(), "{guarantee}");
        }
    }

    /// A write that fails after the change was accepted poisons the writer: nothing after it, a
    /// barrier included, may publish a cut that holds part of a change.
    #[test]
    fn a_failed_write_poisons_the_writer_for_every_later_call() {
        let schema = strings(&["k", "v"]);
        let sink = create_sink(schema.clone(), base_options(&[]), &[]).unwrap();
        let provider = sink.sink_runtime_provider(&NoSinkContext);
        let sink = provider.as_sink_v2_provider().unwrap().create_sink();
        let mut writer = sink
            .create_writer(
                WriterInit {
                    subtask: 0,
                    parallelism: 1,
                    restored_checkpoint: None,
                    restored: vec![],
                },
                Rc::new(Clock),
            )
            .unwrap();
        let codec = RowCodec::new(&schema).unwrap();
        let id = OffsetIdentity.identify("orders", 0, 0).unwrap();
        let bad = change_of_row(
            &codec,
            &string_row(RowKind::Insert, &[Some("FAIL"), Some("b")]),
            id,
        )
        .unwrap();
        let first = writer.write(&bad, &Ctx).unwrap_err().to_string();
        assert!(first.contains("stub serializer failure"), "{first}");
        for later in [
            writer.write(&bad, &Ctx),
            writer.flush(false),
            writer.prepare_commit().map(|_| ()),
            writer.snapshot_state(1).map(|_| ()),
        ] {
            assert!(
                later
                    .unwrap_err()
                    .to_string()
                    .contains("middle of a change")
            );
        }
    }
}
