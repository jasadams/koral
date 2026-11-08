# Kafka connector

A port of Flink's `flink-connector-kafka` (`org.apache.flink.connector.kafka`): the source side
(`source`: `KafkaSource` and its builder, the enumerator with partition discovery, the offsets
initializers and subscribers, the splits and their serializers, the split reader, the source reader with
its offset commits, and the deserialization interface) and the sink side (`sink`: `KafkaSink` and its
builder, the writers for the three delivery guarantees, the committer, the transaction naming, abort and
ownership strategies, the writer state and the committable with their serializers, and the record
serialization interface). The table integration is the `table` module (see "Table connector"); the dynamic
Kafka source (`dynamic/**`) and the lineage and metrics classes are not part of this crate.

The Kafka client is `rdkafka` (the `librdkafka` binding), pinned exactly; it is the only native dependency
the architecture policy lets this crate (and, as a dev-dependency, the conformance crate) have.

## Pin

| What | Pin |
|---|---|
| `apache/flink-connector-kafka` | tag `v5.0.0`: tag object `484bd6c70347281ced1b5336994facc74240aed5`, commit `2960af0eb26dfac3e224f5edf1db6f867888c62f` (built against Flink 2.1.0 and `kafka-clients` 4.2.0) |
| Why this tag | The repository's Flink reference, `apache/flink` `c48b1f1746dfd8d38858fd35468f5ab90797513d`, is 2.5-SNAPSHOT; no connector release targets it. `v5.0.0` is the newest final connector release (`v5.1.0-rc1` is a release candidate for Flink 2.2.1) |
| Taken from after the tag | `01e1a7744ebdb64de3cb00b50d2603e48227a3e0` (FLINK-31006), see the deviations |
| `rdkafka` | `=0.39.0`, with `rdkafka-sys` 4.10.0+2.12.1 and the bundled `librdkafka` 2.12.1; the feature `libz` only (no SSL, SASL, GSSAPI, Zstandard or curl) |

Clone the reference outside the repository (`git clone https://github.com/apache/flink-connector-kafka
/tmp/flink-connector-kafka && git -C /tmp/flink-connector-kafka checkout v5.0.0`); do not work from memory.

## Building

`rdkafka-sys` compiles `librdkafka` with its default configure-and-make build: it needs `make`, a C
compiler and the zlib development files (`/usr/include/zlib.h` on the build machine; `libz-sys` can build
zlib from source when it finds none, which was not exercised). The `cmake-build` feature is not
used: `librdkafka` 2.12.1 includes `<curl/curl.h>` under `#ifdef WITH_OAUTHBEARER_OIDC`, and its CMake
build defines that macro as `0` instead of leaving it undefined when curl is off, so a build without curl
fails to compile `rdkafka_conf.c`.

The tests that need a broker start a single-node KRaft `docker.io/apache/kafka:4.0.0` container with
`podman`. They are ignored by default, because `scripts/check` is Rust-only and starts no containers.
Run them with `crates/connector-kafka/tests/broker-tests`, which also removes the containers of its own run
that a killed test left behind (every container the tests start carries the label
`koral-connector-kafka-tests=1`, and the script adds a label for its run).
The harness removes every container together with the anonymous volumes the image declares, and gives each
broker ports below the kernel's client-socket range, so that a restarted broker finds its port free. The
broker keeps its records without a retention limit: the tests produce records with timestamps in 1970, which
the broker's default retention would delete as expired about 30 s after it started.

## Flink classes

| Flink class | Rust | State |
|---|---|---|
| `KafkaSource` | `source::KafkaSource`, implementing `Source` | Done, without the lineage vertex |
| `KafkaSourceBuilder` | `source::KafkaSourceBuilder` | Done, without `setTopicPattern` |
| `KafkaSourceOptions`, `KafkaPropertiesUtil` | `source::{CLIENT_ID_PREFIX, PARTITION_DISCOVERY_INTERVAL_MS, REGISTER_KAFKA_CONSUMER_METRICS, COMMIT_OFFSETS_ON_CHECKPOINT, get_long_option, get_boolean_option_from_configuration, copy_properties, set_client_id_prefix}` | Done; `register.consumer.metrics` is read by nothing, metrics being deferred |
| `enumerator.KafkaSourceEnumerator` (+ `PartitionChange`, `PartitionOffsetsRetrieverImpl`, `SplitOwnerSelector`) | `enumerator::{KafkaSourceEnumerator, PartitionChange, PartitionOffsetsRetrieverImpl, SplitOwnerSelector}` | Done |
| `enumerator.KafkaSourceEnumState`, `SplitAndAssignmentStatus`, `AssignmentStatus` | `enumerator::{KafkaSourceEnumState, SplitAndAssignmentStatus, AssignmentStatus}` | Done |
| `enumerator.KafkaSourceEnumStateSerializer` | `enumerator::KafkaSourceEnumStateSerializer` | Done: versions 0 to 3 read, version 3 written |
| `enumerator.initializer.OffsetsInitializer` and its implementations | `enumerator::initializer` (`earliest`, `latest`, `committed_offsets`, `timestamp`, `offsets`, `NoStoppingOffsetsInitializer`) | Done; `OffsetsInitializerValidator` is a method of the trait |
| `enumerator.subscriber.KafkaSubscriber`, `TopicListSubscriber`, `PartitionSetSubscriber` | `enumerator::subscriber` | Done |
| `enumerator.subscriber.TopicPatternSubscriber` | not ported | Deferred: it needs a regular-expression engine, which the workspace does not have. Adding one is an owner decision; the same decision covers the file connector's `RegexFileFilter` |
| `util.AdminUtils` (`getTopicMetadata`) | `enumerator::subscriber::get_topic_metadata` | The topic-description part; the producer-state and transaction listings belong to the sink |
| `split.KafkaPartitionSplit`, `KafkaPartitionSplitSerializer`, `KafkaPartitionSplitState` | `split::{KafkaPartitionSplit, KafkaPartitionSplitSerializer, KafkaPartitionSplitState}` | Done |
| `reader.KafkaSourceReader` | `reader::KafkaSourceReader` | Done |
| `reader.KafkaPartitionSplitReader` | `reader::KafkaPartitionSplitReader` | Done |
| `reader.KafkaRecordEmitter` | `reader::KafkaRecordEmitter` | Done |
| `reader.fetcher.KafkaSourceFetcherManager` | `reader::{KafkaSourceFetcherManager, OffsetCommitter}` | Done |
| `reader.deserializer.KafkaRecordDeserializationSchema`, `KafkaValueOnlyDeserializationSchemaWrapper` | `reader::{KafkaRecordDeserializationSchema, KafkaValueOnlyDeserializationSchemaWrapper, value_only}` | Done |
| `reader.deserializer.KafkaValueOnlyDeserializerWrapper` | not ported | Deferred: it instantiates a `kafka-clients` `Deserializer` class by name, which Rust cannot do |
| `metrics.KafkaSourceReaderMetrics` | not ported | Deferred: Koral has no metric groups. The reader keeps the counters of succeeded and failed offset commits that the tests read |
| `lineage` (`KafkaDatasetIdentifierProvider`, `getLineageVertex`) | not ported | Deferred: Koral has no lineage API |
| `dynamic.**` (the dynamic Kafka source) | not ported | Outside the scope of the source port |

`flink-core`'s `Collector` and `DeserializationSchema`, which the deserialization interface needs, and
`flink-connector-base`'s `SerdeUtils` split-assignment serialization, which the version-0 enumerator state
needs, have no counterpart in `koral-connector-api` or `koral-connector-base`. They are defined in this crate
(`Collector` and `DeserializationSchema` in `reader`, `SerdeUtils` crate-private) rather than changing the
shared crates; they belong there if a second connector needs them.

The Rust methods keep Flink's names in snake case.

## Sink classes

The sink is `sink` in this crate; its Flink package is `org.apache.flink.connector.kafka.sink`.

| Flink class | Rust | State |
|---|---|---|
| `KafkaSink` | `sink::KafkaSink<IN>`; `impl Sink for KafkaSink<ChangeBatch>` (an element is a batch, as in the file sink) | Done, without the lineage vertex and the co-location of writer and committer |
| `KafkaSinkBuilder` | `sink::KafkaSinkBuilder` | Done |
| `DeliveryGuarantee` (`flink-connector-base`) | `sink::DeliveryGuarantee` | Done; defined here because `koral-connector-base` has no counterpart |
| `KafkaWriter` | `sink::KafkaWriter` | Done, without metrics |
| `ExactlyOnceKafkaWriter` | `sink::ExactlyOnceKafkaWriter` | Done; runs with the `INCREMENTING` naming strategy (see the deviations) |
| `TwoPhaseCommittingStatefulSink.PrecommittingStatefulSinkWriter` | `sink::PrecommittingStatefulSinkWriter` | Done, as a trait |
| `internal.KafkaCommitter`, `internal.NoopCommitter` | `sink::{KafkaCommitter, NoopCommitter}` | Done; the commit is made by `TransactionCoordinatorClient` (see below) |
| `KafkaCommittable`, `KafkaCommittableSerializer` | `sink::{KafkaCommittable, KafkaCommittableSerializer}` | Done, byte for byte; the writer's live producer is not part of the committable |
| `KafkaWriterState`, `KafkaWriterStateSerializer` | `sink::{KafkaWriterState, KafkaWriterStateSerializer}` | Done: versions 0 to 2 read, version 2 written |
| `internal.CheckpointTransaction`, `internal.TransactionalIdFactory`, `internal.TransactionOwnership` | `sink::{CheckpointTransaction, build_transactional_id, extract_prefix, extract_subtask_id, TransactionOwnership}` | Done |
| `TransactionNamingStrategy`, `internal.TransactionNamingStrategyImpl` and its context | `sink::{TransactionNamingStrategy, TransactionNamingStrategyImpl, TransactionNamingStrategyContext}` | Done; the context is the writer's, `POOLING` is ported and tested but a writer does not run it |
| `internal.TransactionAbortStrategyImpl` and its context | `sink::{TransactionAbortStrategyImpl, TransactionAbortStrategyContext}` | Done; `PROBING` runs, `LISTING` is ported and tested but the listing of open transactions is not available |
| `internal.FlinkKafkaInternalProducer` | `sink::FlinkKafkaInternalProducer` | Done over `rdkafka`'s `ThreadedProducer`, without `resumeTransaction` and the private-field access |
| `internal.ProducerPool`, `internal.ProducerPoolImpl` | `sink::ProducerPool` | The bookkeeping of ongoing transactions only; no producer is pooled |
| `internal.{Backchannel, BackchannelFactory, BackchannelImpl, ReadableBackchannel, WritableBackchannel, TransactionFinished}` | `sink::{BackchannelFactory, ReadableBackchannel, WritableBackchannel, TransactionFinished}` | Done |
| `KafkaRecordSerializationSchema` and its `KafkaSinkContext`, `KafkaPartitioner`, `TopicSelector`, `HeaderProvider`, `DefaultKafkaSinkContext` | `sink::{KafkaRecordSerializationSchema, KafkaSinkContext, KafkaPartitioner, TopicSelector, HeaderProvider, DefaultKafkaSinkContext}` | Done |
| `KafkaRecordSerializationSchemaBuilder` | `sink::KafkaRecordSerializationSchemaBuilder` | Done, without the `Serializer`-class setters |
| `KafkaSerializerWrapper`, `setKafkaKeySerializer`, `setKafkaValueSerializer` | not ported | Deferred: they instantiate a `kafka-clients` `Serializer` class by name, which Rust cannot do |
| `SerializationSchema`, `SimpleStringSchema` (`flink-core`) | `sink::{SerializationSchema, SimpleStringSchema}` | Defined here, as `Collector` and `DeserializationSchema` are on the source side |
| Metrics (`KafkaWriter`'s gauges and counters, `KafkaMetricMutableWrapper`) and lineage (`KafkaDatasetFacetProvider` and the facets) | not ported | Deferred: Koral has no metric groups and no lineage API. The writer keeps the counters of records it wrote and of records acknowledged |
| `streaming.connectors.kafka.table.*` (the table sink factory) | `table` | See "Table connector" |

### Committing a transaction another producer opened

Flink commits a prepared transaction from any process: `FlinkKafkaInternalProducer.resumeTransaction`
writes the producer id and epoch of the committable into the private transaction manager of a
`KafkaProducer` that has the transactional id, and `commitTransaction` sends one `EndTxn` request to the
transaction coordinator. `librdkafka` has no such call: `init_transactions` with the transactional id aborts
the open transaction. This crate therefore does the one thing the client cannot, and nothing more:

- **One producer per transaction.** The writer creates a transactional producer for the transaction of each
  checkpoint (`INCREMENTING` makes a new id per checkpoint anyway). At pre-commit it flushes, reads the
  producer id and epoch, closes the client (a closed client leaves its transaction open on the broker) and
  hands the id, the epoch and the transactional id to the committer as the committable.
- **Producer id and epoch from the statistics.** `librdkafka` exposes them only in its statistics report
  (`eos.producer_id`, `eos.producer_epoch`); the producers ask for a report every 100 ms and the pre-commit
  waits for the first one that arrives after the flush, and requires the client to be `InTransaction`.
- **The commit is `TransactionCoordinatorClient`.** It asks the bootstrap servers for the transaction
  coordinator (`FindCoordinator` v1, key type transaction) and sends `EndTxn` v1 with the transactional id,
  the producer id and the epoch **of the committable**, after `ApiVersions` v0 has shown that the broker
  offers both. It repeats a request that finds the coordinator busy or not loaded
  (`CONCURRENT_TRANSACTIONS`, `COORDINATOR_LOAD_IN_PROGRESS`, `COORDINATOR_NOT_AVAILABLE`,
  `NOT_COORDINATOR`, `REQUEST_TIMED_OUT`) for about `max.block.ms` (60 s by default; a request in progress may take up to 30 s
  longer) and then fails retriably. `KafkaProducer.commitTransaction` is bounded by its own
  deadline, also `max.block.ms`, but the budgets are not the same quantity: the Java client
  counts its own retries and backoff, this one counts attempts of 100 ms apart. Committing a transaction that is committed
  with the same epoch succeeds, which is what a recovery that commits a committable again needs.
- **Flink's error classes.** `KafkaCommitter` keeps `KafkaCommitter`'s decisions: a retriable error retries the
  request later; a fenced producer (`INVALID_PRODUCER_EPOCH`, `PRODUCER_FENCED`), an invalid transaction state
  and an unknown producer id fail the request with a known reason and tell the writer; any other error fails
  the attempt and tells nobody.
- **Plaintext clusters only.** The `librdkafka` of this crate is built without SSL and SASL, and the
  coordinator client speaks plaintext. A `security.protocol` other than `PLAINTEXT` is refused when the
  committer is created, and so is a `bootstrap.servers` entry with another scheme. Exactly-once is qualified
  for plaintext clusters (the tests run an `apache/kafka:4.0.0` broker) and for brokers that offer
  `FindCoordinator` v1 and `EndTxn` v1; the support matrix says so.

## Tests

The Flink tests are ported into `tests/` (and `src/`); every file starts with the Flink files it ports. The
tests that need a broker are marked `#[ignore]`; see "Building".

| Flink test | Rust |
|---|---|
| `KafkaPartitionSplitSerializerTest`, `KafkaSourceBuilderTest` | `tests/builder.rs` |
| `KafkaSourceEnumStateSerializerTest` | `src/enumerator/state_serializer_tests.rs` |
| `OffsetsInitializerTest`, `KafkaSubscriberTest` | `tests/broker_initializers_subscribers.rs` (without the pattern subscriber and the dataset identifiers) |
| `KafkaSourceEnumeratorTest`, and the three FLINK-31006 tests of the commit after the pin | `tests/broker_enumerator.rs` |
| `KafkaPartitionSplitReaderTest` | `tests/broker_split_reader.rs`; the rack-id cases are in `src/client_config.rs`; the two metric cases are not ported |
| `KafkaSourceReaderTest`, `SourceReaderTestBase` | `tests/broker_source_reader.rs`; `testKafkaSourceMetrics` is not ported |
| `KafkaSourceITCase` (`KafkaSpecificTests`) | `tests/broker_source_itcase.rs`; the per-partition watermark test and `IntegrationTests` (the connector testing framework) are not ported, nor are the object-reuse variants |
| `KafkaRecordDeserializationSchemaTest` | `tests/builder.rs` for the value-only wrapper; the JSON and `Deserializer`-class cases are not ported |
| `KafkaSourceTest` | not ported: it tests the lineage vertex |
| `KafkaSourceReaderMetricsTest` | not ported: metrics are deferred |
| `KafkaSourceMigrationITCase` | not ported: it restores savepoints written by other Flink versions, of which Koral has none |

Tests of this port that Flink does not have:

| Test | Rust |
|---|---|
| The splits, the enumerator state serializer, the initializers, the split owner and the partition change against the unmodified Flink classes running on JDK 25 (1,379 recorded cases) | `tests/flink_differential.rs`, `tests/fixtures/flink_source_cases.txt`; `tests/fixtures/DiffGen.java` generates the fixture |
| The earliest and latest offsets with an open and an aborted transaction, and timestamp lookups on a topic without transactions (transaction markers carry wall-clock timestamps, which makes the broker's own timestamp answer depend on timing), against the JDK admin client of the broker's `kafka-get-offsets` tool | `tests/broker_initializers_subscribers.rs` |
| Fault tests on a real broker: restore without loss or duplicates in one process and across a second operating-system process after the first dies by `abort`; a broker restart while reading and between a checkpoint and its restore; offsets committed to the broker after a checkpoint; a commit that fails does not fail the checkpoint | `tests/broker_fault.rs`, `tests/broker_source_reader.rs` |
| The same behind the runtime: `SourceOperator`, `SourceCoordinator`, `CheckpointCoordinator` and a `FileSystemCheckpointStorage` directory, with a real second process and a broker restart | `crates/connector-conformance/tests/kafka_source_end_to_end.rs` |
| Aborted and committed transactions under both isolation levels | `tests/broker_source_itcase.rs` |
| Every retired fetcher closes the consumer of its reader and releases the reader; an admin client closes at once; a closing enumerator closes its admin client | `tests/fetcher_close.rs`, `src/admin.rs`, `tests/broker_enumerator.rs` |
| A failed partition discovery or a failed offset lookup fails the enumerator and tells no reader anything; offsets are committed when the checkpoint completes and not when the state is snapshotted | `tests/broker_enumerator.rs`, `tests/broker_source_reader.rs` |

## Sink tests

The Flink tests of the sink are ported into `src/sink/` (the ones that need no broker) and `tests/`. The
tests that need a broker are marked `#[ignore]`; see "Building".

| Flink test | Rust |
|---|---|
| `KafkaCommittableSerializerTest`, `KafkaWriterStateSerializerTest`, `TransactionIdFactoryTest` (both), `TransactionOwnershipTest`, `TransactionAbortStrategyImplTest`, `BackchannelImplTest`, `KafkaCommitterTest`, `KafkaSinkBuilderTest`, `KafkaRecordSerializationSchemaBuilderTest`, and `ExactlyOnceKafkaWriterTest` | the `tests` modules of `src/sink/{kafka_committable, kafka_writer_state, transactional_id_factory, transaction_ownership, transaction_abort_strategy, backchannel, kafka_committer, kafka_sink_builder, record_serialization_schema_builder, exactly_once_kafka_writer}.rs`. Not ported: the lineage cases of the builder test, the three `Serializer`-class cases, `testInterrupt` and the producer-recycling cases of `KafkaCommitterTest` (there is no committing producer) |
| `KafkaWriterITCase`, `ExactlyOnceKafkaWriterITCase`, `KafkaWriterFaultToleranceITCase` | `tests/broker_sink_writer.rs`. Not ported: the metric cases, `testMetadataPublisher`, the mailbox case, `usePooledProducerForTransactional` and `shouldSkipIdsOfCommitterForPooledTransactions` (pooled producers; the ongoing transactions and their ids are tested instead) and `shouldNotAbortPrecommittedTransactions` for `POOLING` (it is tested for `INCREMENTING`) |
| `KafkaSinkITCase` | `crates/connector-conformance/tests/kafka_sink_end_to_end.rs`: the exactly-once write, the bounded (batch) write, the recovery with the transactions of two outstanding checkpoints (`...AndConcurrentCheckpoints`) and the abort of the transactions after the checkpoint. Not ported: the scale-in and rescaling cases and `checkMigration`'s three jobs (the runtime restores one parallelism), `testRecoveryWithAtLeastOnceGuarantee` and the at-least-once and none cases with a job (an at-least-once writer has no state or committable; the writer tests cover its flush and failures), and `ensureUniqueTransactionalIdPrefixIfNeeded` for those guarantees (the exactly-once check is in the builder tests) |
| `KafkaSinkTest`, `KafkaTransactionLogITCase`, `FlinkKafkaInternalProducerITCase`, `ProducerPoolImplITCase`, `KafkaWriterTestBase`'s metrics | not ported: lineage and co-location, the transaction log reader, `resumeTransaction`, the producer pool |

Tests of this port that Flink does not have:

| Test | Rust |
|---|---|
| The committable and writer state serializers (byte for byte), their text and malformed input, the transactional ids and their errors, the ownership decisions (2,744 cases), the `PROBING` and `LISTING` abort strategies, the naming strategies, the record serialization schema and the sink builder against the unmodified Flink classes running on JDK 25 (4,002 recorded cases), and the partition `murmur2` chooses for a key | `tests/flink_sink_differential.rs`, `tests/broker_sink_writer.rs` (`the_default_partitioner_chooses_the_partition_kafka_clients_would`), `tests/fixtures/flink_sink_cases.txt`; `tests/fixtures/SinkDiffGen.java` generates the fixture |
| The coordinator client against a scripted broker: the producer id and epoch it sends, the retries, every error class, a broker that does not offer the requests, plaintext only | `src/sink/transaction_coordinator_client.rs` |
| Exactly-once under crashes of real processes, against a real broker: death between the pre-commit and the commit, death in the commit before the request and after the broker applied it, a restore from an earlier checkpoint than the last, a second commit of a committed transaction, a committable of a transaction that was taken over, a broker restart between the pre-commit and the commit, a commit while the broker is down | `tests/broker_sink_fault.rs` |
| The same behind the runtime: `SinkWriterOperator`, `CommitterOperator`, the checkpoint coordinator and a `FileSystemCheckpointStorage` directory, with a real second process restoring from the pointer on disk, a committer that dies at the commit, and a broker restart | `crates/connector-conformance/tests/kafka_sink_end_to_end.rs` |

## Table connector

The table integration of `flink-connector-kafka` (`org.apache.flink.streaming.connectors.kafka.table`) is the
`table` module: DDL options to a Kafka source and sink, and the **ChangeBatch record bridge** the engine needs,
because the engine's source and sink records are typed `ChangeBatch`es and Kafka's are bytes.

| Flink class | Rust | State |
|---|---|---|
| `KafkaDynamicTableFactory` | `table::KafkaDynamicTableFactory` | Done: identifier `kafka`, a source and a sink factory. It discovers the key and value formats through the registry as decoders of `RowDeserializer` and encoders of `RowSerializer` (the connector-neutral row schemas of `koral-table-factory`), so the crate names no concrete format. `forwardOptions` is declared, not applied (the registry helper does not apply it) |
| `KafkaConnectorOptions` | `table::options` | Done for `topic`, `properties.*`, `format`/`key.format`/`value.format`, `key.fields`, `key.fields-prefix`, `value.fields-include`, `scan.startup.mode` (all five), `scan.startup.specific-offsets`, `scan.startup.timestamp-millis`, `scan.bounded.mode` (all five) with its offsets and timestamp, `scan.topic-partition-discovery.interval`, `sink.partitioner` (`default`, `fixed`, `round-robin`, which as in Flink installs no connector partitioner and so is the default), `sink.delivery-guarantee`, `sink.transactional-id-prefix`, `sink.transaction-naming-strategy`, `scan.parallelism` and `sink.parallelism` (only 1: the engine runs one subtask). `topic-pattern` is declared and refused with a message (no regular-expression engine); `sink.buffer-flush.*` and the deprecated `sink.semantic` are not declared |
| `KafkaConnectorOptionsUtil` | `table::options` | Done: the validations with Flink's messages, `getStartupOptions`, `getBoundedOptions`, `getKafkaProperties`, `parseSpecificOffsets`, the key and value projections. Not ported: custom partitioner classes (refused), `getTopicPattern`, the schema-registry subject completion |
| `KafkaDynamicSource` | `table::KafkaDynamicSource` (a `ScanTableSource`) | Done to the builder mapping of `createKafkaSource` (startup mode to starting offsets, bounded mode to stopping offsets, `properties.*` to the client, the discovery interval). Its provider is a `SourceProvider` of `KafkaSource<ChangeBatch>`, which a runtime recovers with `typed_source`. Not ported: metadata columns, watermark and projection push-down, `DataStreamScanProvider`, the parallelism |
| `KafkaDynamicSink` | `table::KafkaDynamicSink` (a `DynamicTableSink`) and `table::KafkaTableSink` (its `Sink`) | Done: the sink builder mapping of `getSinkRuntimeProvider`; `getChangelogMode` is the value format's. `KafkaTableSink` turns each change batch into rows (below) and writes them through `KafkaSink<GenericRowData>`. Not ported: writable metadata, the buffered upsert sink, `DataStreamSinkProvider`, a topic list or pattern (a sink writes one topic) |
| `DynamicKafkaDeserializationSchema` | `table::DynamicKafkaDeserializationSchema`, `table::ChangeBatchDeserializationSchema` | Done: key and value rows put together by the projections, tombstones as `DELETE` in upsert mode. The upsert mode is in the class and tested against Flink, but the factory creates no upsert source or sink (`upsert-kafka` is not ported) |
| `DynamicKafkaRecordSerializationSchema` | `table::DynamicKafkaRecordSerializationSchema` | Done: the key projection, `INSERT`-only key rows, upsert tombstones and the forced `INSERT` kind, the partitioner |
| `FlinkFixedPartitioner` | `table::FlinkFixedPartitioner` | Done. `round-robin` is the default, as in Flink's wiring |
| `UpsertKafkaDynamicTableFactory`, `ReducingUpsertSink`, `ReducingUpsertWriter`, `SinkBufferFlushMode`, the dynamic Kafka source (`DynamicKafkaTableSource`, `DynamicKafkaConnectorOptions`), `TableDataTypeUtils` beyond the prefix strip | not ported | Outside this slice |

### The record bridge

- **Source.** One consumed record is at most one row (a format reads one message as one row, see `RowDataDeserializationSchema`) and
  becomes one `ChangeBatch` of one change with one transition. By `RowKind`: `INSERT` and `UPDATE_AFTER` have an after image only (the
  row is the new state), `DELETE` and `UPDATE_BEFORE` a before image only (the row is retracted); an upsert tombstone is a `DELETE`.
  A format that returns no row for a message (a CSV parse error under `ignore-parse-errors`, a record with no value) emits nothing, as in
  Flink.
- **Sink.** Each transition of each change becomes rows in change order: an after image alone is `INSERT`, a before image alone is
  `DELETE`, both are `UPDATE_BEFORE` then `UPDATE_AFTER` (only `UPDATE_AFTER` for an upsert changelog, which has no `UPDATE_BEFORE`).
  The rows are serialized as Flink's `DynamicKafkaRecordSerializationSchema` does. The sink's changelog mode is the value format's, so a
  plan that sends updates or deletes to an insert-only format (CSV) is refused by the sink acceptance check of `koral-plan`, before any
  job runs.
- **Round trip: row kinds that change.** Reading a changelog from Kafka and writing it back to Kafka changes exactly two kinds:
  `UPDATE_BEFORE` (`-U`) is written as `DELETE` (`-D`), and `UPDATE_AFTER` (`+U`) is written as `INSERT` (`+I`). `INSERT` and `DELETE`
  survive unchanged. The cause: the engine's transition carries no marker that a pair was an update beyond having both images, and a
  record is one change with one image. Row values are exact. A consumer of the written topic that reads the kinds literally sees a
  delete followed by an insert where the source topic had an update; an insert-only format (CSV) carries no kinds at all and is
  unaffected.
- **Key handling.** Exactly Flink's: a key is defined only by `key.format` and `key.fields` (a `PRIMARY KEY` alone defines none, and a
  primary key on an insert-only format is refused). The key columns are projected, encoded as an `INSERT` row by the key format and
  written as the record key; on the source the key columns are filled from the decoded key. `value.fields-include` and
  `key.fields-prefix` decide the value columns.
- **Identity** (a connector-owned mapping). A `ChangeBatch` needs a `LogicalRowId`, a `LogicalChangeId` and a `LogicalOrder`, and a Kafka
  record has only its position. All three are the position packed into 128 bits (`OffsetIdentity`):

  ```text
  bits 127..96  FNV-1a 32 of the topic name's UTF-8 bytes
  bits  95..64  partition (a non-negative 32-bit number)
  bits  63..0   offset (a non-negative 64-bit number)
  ```

  It is a pure function of the position, so a replay after recovery gives a record the identity it had; it is injective within a topic;
  two topics of one table whose names hash alike are refused when the table is created; the order within one partition is its offset
  order. The order between partitions and topics is a stable but arbitrary rule and carries no meaning, an `EventClock` is never set and
  the trigger context is `None`: Kafka gives the engine no event-time lineage. Uniqueness is per table, not per job: two tables on topics whose hashes collide, or one topic read by two tables, yield equal ids in
  different sources; that is safe while a plan reads one source per change stream, and a plan that merges sources would need an
  identity that includes the source. A key-based identity (the primary key of an upsert table,
  so that an update of a key is the same logical row over time) would replace `OffsetIdentity` behind `RecordIdentityMapper` and nowhere
  else. The first scope is the insert-only CSV format: with it a row is never updated, so a position is the right identity of the row it
  created.
- **Types.** `Boolean`, `Int8`..`Int64`, `Float32`, `Float64`, `Utf8`, `Binary`, `Decimal128`, `Date32`, `Time32(Millisecond)` and
  `Timestamp` of any unit, with or without a time zone. Any other column makes the table refused when it is created, naming the column.
  A timestamp finer than the Arrow unit of its column, or out of its range, is an error rather than a rounding.
- **Errors.** The codec's and the bridge's errors name the column or the option and never contain a row value. A format's own error is
  passed on as the format wrote it, and Flink's CSV format quotes the failing record in `Failed to deserialize CSV row '...'`.

### Table connector tests

| Test | Rust |
|---|---|
| `parseSpecificOffsets`, the source, sink and delivery-guarantee validations, the key and value projections, `DynamicKafkaRecordSerializationSchema` and `DynamicKafkaDeserializationSchema` against the unmodified Flink classes running on JDK 25 (657 + 863 + 802 + 743 + 1,319 recorded cases). The cases the port answers differently on purpose are counted in the test: `topic-pattern` alone (178), a message that holds several rows (the format interface reads one) and a format that collects a null row (a null message is no row) | `tests/flink_table_differential.rs`, `tests/fixtures/flink_table_cases.txt`; `tests/fixtures/TableDiffGen.java` generates the fixture |
| The factory: options to source and sink, every startup and bounded mode, the key and value split, Flink's messages, the primary key rule, parallelism, unsupported columns, colliding topic hashes, the typed source recovered from the provider, the stub and the CSV format discovered through the registry | `tests/table_factory.rs`, `tests/table_support/mod.rs` |
| The codec and the bridge: every column type and null, exact values, refusals that do not echo values, the packing and uniqueness of the identity, kinds to transitions and back, the fixed partitioner | `tests/table_bridge.rs`, `src/table/serialization.rs`, `src/table/deserialization.rs` |
| Against a real broker: CSV rows from one topic to another through a projection with the exactly-once sink (nothing visible before the commit, a repeated commit changes nothing, identities stable across reads); a keyed changelog written as `+I`/`-U`/`+U`/`-D` and read back as images; a restored table sink that commits the completed checkpoint once (a retry changes nothing) while the open transaction that no checkpoint completed is aborted, then continues. Needs podman | `tests/broker_table_end_to_end.rs` |

To regenerate `flink_table_cases.txt`: check out `apache/flink-connector-kafka` `v5.0.0` outside the repository, download the
Flink 2.1.0 jars `flink-core`, `flink-core-api`, `flink-annotations`, `flink-metrics-core`, `flink-table-common`,
`flink-connector-base` (and, to compile the connector's table classes, `flink-streaming-java`, `flink-runtime`, `flink-rpc-core`,
`flink-table-api-java`, `flink-table-api-java-bridge` and `flink-table-api-bridge-base`), `kafka-clients` 4.2.0, `flink-shaded-guava`
33.4.0-jre-20.0, `flink-shaded-jackson` 2.18.2-20.0, `flink-shaded-asm-9` 9.6-20.0, `snakeyaml-engine` 2.6, `kryo` 5.6.2, `minlog` 1.3.1,
`objenesis` 3.4, `commons-lang3` 3.12.0, `commons-text` 1.10.0, `commons-collections` 3.2.2, `commons-compress` 1.26.0, `slf4j-api` 1.7.36
and `jsr305` 1.3.9, each into a directory of its own, then (`$S` is the checkout's `flink-connector-kafka/src/main/java`, `$T` its
`org/apache/flink/streaming/connectors/kafka/table`):

```sh
CP=$(ls /path/to/jars/*/*.jar | tr '\n' ':')
javac -nowarn -proc:none -d classes -cp "$CP" -sourcepath $S \
  $T/KafkaConnectorOptionsUtil.java $T/DynamicKafkaRecordSerializationSchema.java $T/DynamicKafkaDeserializationSchema.java
javac -nowarn -proc:none -d driver -cp "classes:$CP" tests/fixtures/TableDiffGen.java
java -cp "driver:classes:$CP" org.apache.flink.streaming.connectors.kafka.table.TableDiffGen > tests/fixtures/flink_table_cases.txt
```

The driver is deterministic (fixed seed), so a second run reproduces the file byte for byte. Its families are `P` (`parseSpecificOffsets`),
`V` (option validation), `K` (projections), `S` (record serialization) and `D`/`D2` (record deserialization).

## What happens when an offset commit fails

Flink commits the offsets of a completed checkpoint back to Kafka for external monitoring, and does not wait
for it: `notifyCheckpointComplete` queues the commit on the fetcher thread and returns, and a commit that
fails is logged, counted and otherwise ignored ("it won't break Flink job's correctness if we fail to commit
the offset"). This port matches that: a failed commit does not fail the checkpoint; the offsets stay in
`offsetsToCommit` until a later checkpoint's commit succeeds, which removes everything up to its own id.
Recovery never reads the committed offsets; it restores the offsets in the checkpoint.
`tests/broker_source_reader.rs` stops the broker, completes a checkpoint, sees the commit fail and the
offsets stay, restarts the broker and sees the next checkpoint commit them.

## Deviations and deferrals

Every difference from Flink, with the reason. Each is also in the deviations table of
[`docs/flink-port.md`](../../docs/flink-port.md).

| Difference | Reason |
|---|---|
| The client is `librdkafka` through `rdkafka`, not `kafka-clients`. The part of `Admin` the source calls (`describeTopics`, `listConsumerGroupOffsets`, `listOffsets`) is the `Admin` trait; `RdKafkaAdmin` implements it with a consumer-type client that never subscribes: `fetch_metadata`, `fetch_watermarks`, `offsets_for_times` and `committed_offsets` | `librdkafka` has no admin call for these. The answers are compared with the JDK admin client in `broker_initializers_subscribers.rs` |
| `ListOffsetsResultInfo.timestamp` for a timestamp lookup is the timestamp searched for | `librdkafka` returns only the offset. No initializer uses the timestamp of the record found; `PartitionOffsetsRetrieverImpl.offsets_for_times` passes it into `OffsetAndTimestamp`, so the `OffsetAndTimestamp` it returns carries the timestamp searched for |
| `ConsumerRecord.leader_epoch` and `OffsetAndTimestamp.leader_epoch` are always `None` | `rdkafka` 0.39 exposes neither the leader epoch of a message nor that of a looked-up offset. A custom deserialization schema or initializer that reads them sees `None` where Flink may have a value |
| `RdKafkaAdmin` sets `isolation.level=read_uncommitted`; the source's consumers default to it unless the property says otherwise | `kafka-clients`' admin `listOffsets` is always `READ_UNCOMMITTED` and its consumer defaults to it, where `librdkafka`'s clients default to `read_committed` |
| `KafkaConsumer.wakeup()` is a flag the poll loop checks every 50 ms | `librdkafka` cannot interrupt a poll. A `wake_up` is seen within 50 ms |
| The starting offsets `EARLIEST`, `LATEST` and `COMMITTED` are resolved when the split is added, and the consumer is assigned the resulting offsets; a partition with no committed offset and `auto.offset.reset=none` fails the split change | `kafka-clients` resolves lazily in `position()`, which the reader calls right after assigning. `librdkafka` reports no position for a partition it has not started to fetch, and an incremental assignment needs concrete offsets |
| Partitions are assigned with `incremental_assign`/`incremental_unassign`, and the consumer is created with `partition.assignment.strategy=cooperative-sticky` | `assign` replaces the assignment and restarts the partitions already fetching, where `KafkaConsumer.assign(old + new)` keeps their positions |
| A reader created without `group.id` gets a placeholder group id | `librdkafka` assigns and fetches only with a group. The consumer never subscribes or commits, so the placeholder names nothing on the cluster |
| `max.poll.records` (default 500) bounds the records of one `fetch`; the property is read by the reader and not given to `librdkafka` | `librdkafka` has no such property |
| `key.deserializer`, `value.deserializer`, `client.id.prefix`, `partition.discovery.interval.ms`, `register.consumer.metrics`, `commit.offsets.on.checkpoint` and `max.poll.records` are not given to `librdkafka`; `auto.offset.reset=none` is given as `error` | `librdkafka` rejects unknown properties and spells "none" `error`. Any other property is passed on, and an unknown one fails when the client is created |
| `KafkaSourceBuilder` accepts `key.deserializer`/`value.deserializer` only as `ByteArrayDeserializer` and judges every other class name from a table (the `kafka-clients` deserializers: "does not deserialize byte[]"; `java.lang`/`java.util` names: "not a subclass"; anything else: "not found") | Rust cannot load a class by name, so it cannot tell a user's class that does implement `Deserializer<byte[]>` (which Flink accepts) from a class that does not exist: both are rejected as "not found". The property reaches nothing in `librdkafka`, so accepting an unknown name would only hide a deserializer that is never called. The messages are Flink's |
| `commitAsync` is a synchronous `commit` on the fetcher thread, between two fetches, whose callback runs at once | `librdkafka` reports the result of an explicit asynchronous commit only to an offset-commit callback configured on the client, which `rust-rdkafka` never sets (its commit events carry only automatic commits), so the completion of an asynchronous commit cannot be observed. Flink does not wait for the commit either: the checkpoint completes before the offsets are durable on the broker, in both. What differs is that the fetch loop pauses for the commit round trip, and that the callback runs on the commit task rather than on a later poll |
| Broker queries that fail with a retriable error (`NotLeaderForPartition`, `LeaderNotAvailable`, a down connection, a coordinator that is loading, and the like) are retried for 60 s | `kafka-clients` retries these inside a call for `default.api.timeout.ms`; `librdkafka` returns the first failure of its synchronous queries. A restore right after a broker restart failed without it |
| Poll errors that name a transient broker condition are skipped; any other fails the fetch | `librdkafka` reports through `poll` conditions that `kafka-clients` retries internally |
| Enumerator state is kept in ordered maps, and `KafkaSourceEnumState` holds a list of `SplitAndAssignmentStatus` | Flink's `HashMap` and `HashSet` iterate in an unspecified order, and `SplitAndAssignmentStatus` has no `equals`; one deterministic order makes snapshots reproducible |
| A negative count, a bad status code or an invalid offset in a serialized enumerator state is an `io::Error`; so is an invalid split offset | Flink throws `IllegalArgumentException` and `FlinkRuntimeException`, which a corrupt checkpoint reaches through `IOException`-returning deserializers, and which the enumerator's `callAsync` callables deliver to their handlers |
| An invalid builder setting, a missing required property, an owner outside `0..parallelism`, a reader that is not registered and an unreachable admin client are panics | Flink throws `IllegalStateException`, `NullPointerException` and `KafkaException`; nothing ported catches them |
| The partition-discovery failure and the split-initialization failure are panics in the handler | Flink throws `FlinkRuntimeException` from the `callAsync` handler, which fails the job; the runtime documents a handler panic as doing the same |
| `KafkaSource` shares one `KafkaRecordDeserializationSchema` between its readers, so `open` takes `&self` and the trait is `Send + Sync`; `open` takes no context | Flink serializes a copy to every task. The context holds a metric group and a class loader, which Koral has not |
| `KafkaPartitionSplitState` holds a split instead of extending it | Rust has no inheritance |
| `KafkaSourceFetcherManager` is created together with an `OffsetCommitter` | A fetcher does not hand out its concrete reader, so the committer keeps the readers a manager creates, numbered like its fetchers |
| The bounded enumerator signals `NoMoreSplits` after a one-time discovery that finds no change (FLINK-31006), from `01e1a774` after the `v5.0.0` pin | At the pin the empty change returns early, so a restored bounded source never finishes: its readers wait for a signal that never comes. The restore tests of this port hang without it. The fix is Flink's own, with its three tests |
| `OffsetsInitializer::validate` is a method of the trait | Java's `instanceof OffsetsInitializerValidator` |
| The test data's first record has timestamp 1 where Flink has 0 | `librdkafka` reads a producer timestamp of 0 as "use the current time" |
| `KafkaSourceEnumeratorTest` subscribes with an `ExistingTopicsSubscriber`, not a pattern | The pattern subscriber is deferred; the test helper does what the exact-name pattern does |
| `testRedundantParallelism` runs at the enumerator | The job runtime is not in this crate |
| Of the changes to the static source after `v5.0.0` only `01e1a774` is adopted. Not adopted: `8ddcc090` (FLINK-33484, committed offsets reconcile with the consumer position: it only changes the offsets reported to external monitoring, recovery does not read them), `eb8ff700` (FLINK-39728, pause/resume of an unassigned partition: the `rdkafka` pause call does not throw for an unassigned partition), `9c0ccf3b` (FLINK-36434, consumer created lazily on the fetcher thread: a `librdkafka` client may be created on one thread and used on another), and the new options and features `dc707db6` (offset reset strategy option), `6540503d` (configurable poll timeout) and `564ad828`, `9cc364d8`, `a5b7bc38`, `db222b3c` (topic integrity), which are not part of the surface this port covers; the dynamic source's changes are outside the port | The adopted commit is needed for a restored bounded source to terminate; the others are not |

### Sink

| Difference | Reason |
|---|---|
| `FlinkKafkaInternalProducer` wraps `rdkafka`'s `ThreadedProducer`, and has no `resumeTransaction`, `setTransactionId` or `flushNewPartitions`; a committable does not carry the writer's live producer and the committer never commits through it | `librdkafka` gives no access to its transaction state: the Java class sets private fields of the client's transaction manager. A transaction is committed from its committable alone, in every case, which is what a restart needs and makes the in-process path the same as the recovery path. `librdkafka` adds a partition to the transaction before it sends the first record to it, so there is nothing to flush |
| The committer commits with `TransactionCoordinatorClient`: `FindCoordinator` v1 and `EndTxn` v1 over a plain TCP connection, after `ApiVersions` v0, with the producer id and epoch of the committable; it repeats busy-coordinator answers until `max.block.ms` and maps the answers to Flink's error classes (retriable; fenced, invalid state, unknown producer id; anything else). No TLS or SASL; a `security.protocol` other than `PLAINTEXT` is refused. Exactly-once is qualified for plaintext clusters only | The recoverable commit of a transaction that another producer opened is unsupported by the public `rdkafka` and `librdkafka` APIs (`docs/support-matrix.md`, "Kafka client feasibility"), and the owner approved this extension: one request, in this crate, with no new dependency. The pinned `librdkafka` is built without SSL and SASL, so the producers cannot speak to such a cluster either. The encoded requests are compared with a scripted broker and the commits with a real one, including a committer in a second process |
| The producer id and epoch of a transaction are read from `librdkafka`'s statistics report (`eos.producer_id`, `eos.producer_epoch`, every 100 ms): a pre-commit and each probe of the abort strategy wait for a report that arrives after the flush or after `init_transactions`, and a pre-commit requires the client to be in transaction | `librdkafka` exposes them nowhere else; `FlinkKafkaInternalProducer.getProducerId` and `getEpoch` read the private `producerIdAndEpoch`. They are fixed from the end of `init_transactions` until the transaction ends, so the wait is for a report that cannot predate them. The report interval is 100 ms, the smallest `librdkafka` allows, which adds up to that much to a pre-commit and to each probe at a restart |
| Each transaction has a producer of its own, closed when the writer pre-commits it, and `ProducerPool` only tracks the ongoing transactions; `usePooledProducerForTransactional`, `shouldSkipIdsOfCommitterForPooledTransactions`, `ProducerPoolImplITCase` and the pooled `shouldNotAbortPrecommittedTransactions` are not ported | A `librdkafka` producer has its transactional id for its whole life, and the transaction of a pre-committed producer is ended by someone else, so it cannot be reused for a later transaction. The ongoing transactions, which are what the writer state records, and their subsumption by a later finished checkpoint are Flink's and are tested. The price is a new client, with its threads and connections, and an `init_transactions` for every checkpoint, and a statistics report (which `librdkafka` builds with all partitions) ten times a second |
| The `POOLING` naming strategy and the `LISTING` abort strategy are ported and tested through their contexts, but a writer with `EXACTLY_ONCE` and `POOLING` fails when it is created | `LISTING` needs the open transactions of the target topics (`Admin.describeProducers` and `listTransactions`), which `librdkafka` cannot ask for, and the owner approval covers `EndTxn` only. `KafkaSinkBuilder` accepts the strategy and its check, as Flink's does, so that the failure is reported where the writer is created |
| The backchannel is keyed by the subtask and the transactional id prefix, without the attempt number, and the committer sends a finished transaction to the channel of the subtask named by the transactional id | `CommitterInit` carries neither the subtask nor the attempt number, so the committer cannot hold the one channel of its subtask that Flink's does. The id names the subtask that opened the transaction, which is the writer that waits for the message. The channel keeps the messages that are sent before its reader opens, as Flink's does; without the attempt number a writer or committer of an earlier attempt that is slow to close makes the next attempt fail on the duplicate prefix check, and messages for a subtask without a reader accumulate until the committer is closed |
| Java-only producer properties (`key.serializer`, `value.serializer`, `max.block.ms`, `flink.disable-metrics`, `register.producer.metrics`) are not given to `librdkafka`; `enable.idempotence` is `true` and `partitioner` is `murmur2_random` unless the user sets them (idempotence stays off when `retries`/`message.send.max.retries` is 0, `acks` is not `all` or `-1`, or `max.in.flight.requests.per.connection` is above 5); `statistics.interval.ms` is 100 for a transactional producer; `delivery.timeout.ms` is 120 s unless `delivery.timeout.ms` or `message.timeout.ms` is set. Any other property is passed on, and an unknown one fails when the producer is created | `librdkafka` rejects unknown properties and defaults to neither idempotence nor `kafka-clients`' partitioner (`murmur2_random` hashes a key to the partition `Utils.murmur2` would choose, compared on a real broker; a record without a key goes to a random partition, where `kafka-clients` sticks to one per batch) nor its 120 s record timeout (`librdkafka` uses the transaction timeout, an hour here, and a flush would wait that long for a broker that is down). `kafka-clients` turns idempotence off silently where the user's settings conflict with it, which the port repeats. `max.block.ms` is read by the connector |
| `KafkaRecordSerializationSchema::open` has no `InitializationContext`, `serialize` and `getPartitionsForTopic` return a `Result`, and the `Serializer`-class setters, `KafkaSerializerWrapper` and the topic selector's cache are not ported | The context holds a metric group and a class loader, which Koral has not; the schema is shared by the writers, so it is `Send + Sync` and takes `&self`. A serializer that fails fails the writer that called it. Rust cannot instantiate a `Serializer` class by name. Flink's cache evaluates the selector as the default of the lookup, so it never saves a call |
| A record's timestamp of 0 is not kept: the broker gets the current time | `librdkafka` reads a producer timestamp of 0 as "use the current time", as it does on the source side |
| A failed `send` that is not a full queue is reported through the writer's delivery callback instead of being returned, a full queue blocks for `max.block.ms`; a record that `librdkafka` purged because the producer failed fatally carries the producer's error as its cause | `KafkaProducer.doSend` completes the callback with an `ApiException` and does not throw it; `librdkafka` fails the purged records with "purged" and reports the fatal error separately, on its own thread |
| The sink's `checkNotNull` and `checkState` failures in the builders are panics, and those of the ownership strategies, the pool and the writer's restore are `Err`s of the writer's creation | Nothing in the port catches the builder's exceptions. The writer's are thrown out of `createWriter`/`restoreWriter`, which return a `Result` in the sink contract |
| `extract_subtask_id` accepts ASCII digits only, where `Integer.parseInt` accepts every Unicode decimal digit; the committer writes the text of Flink's fenced-request warning to the error stream when a transaction is lost for good, and the other warnings and errors that Flink logs (the lingering transactions, the prefixes) are not logged | A transactional id is written by the sink, with ASCII digits. The crate has no logging dependency; the lost transaction is the one message an operator must see |
| There is no `InterruptedException`: `KafkaCommitter`'s interrupt case, and the sink's mailbox executor (the "Update error metric" mail of the delivery callback) are not ported | A Rust thread cannot be interrupted, and the mail only updates a metric |
| The sink's metrics (`KafkaWriter` gauges and counters, `currentSendTime`, `numBytesOut`), `LineageVertexProvider`, the table sink factory and `addPostCommitTopology`'s co-location of writer and committer are not ported; `KafkaSinkITCase`'s scaling cases, `KafkaTransactionLogITCase`, `FlinkKafkaInternalProducerITCase` and `KafkaSinkTest` are not ported | Koral has no metric groups, lineage API or job graph to co-locate in; the table integration is outside the scope of the sink port. The runtime restores one parallelism (see the restore rows), and the others test `resumeTransaction`, the transaction log reader and lineage |
| `KafkaSink<ChangeBatch>` is the Koral `Sink`: an element is a whole batch, and the record serialization schema turns it into at most one record; the transaction timeout of 1 h needs a broker whose `transaction.max.timeout.ms` allows it | Format codecs are not defined yet (`CONTRACTS.md`), and the file sink treats a batch as one element as well. The test brokers set `transaction.max.timeout.ms` to two hours, as Flink's test brokers do |
| The coordinator client's connections use fixed 30 s socket timeouts and resolve host names outside the `max.block.ms` budget, accept IPv6 literals in brackets only, and no test kills a committer between sending `EndTxn` and reading its answer (the kill tests die before the request or after the whole exchange) | The commit is bounded by about `max.block.ms` (a request in progress may take up to 30 s longer); the retry of a commit after a lost answer is the same request with the same producer id and epoch, which the double-commit test shows is accepted |
| The table factory builds one source (or sink) when the table is created, and returns an invalid configuration (a committed-offset start without `group.id`, a column type no conversion exists for) as a `ValidationException`; the builders panic as Flink's throw, and the runtime provider builds its own source from the same inputs | Flink fails when the planner asks for the runtime provider, an unchecked exception no later step catches. Here the table is refused where it is declared, and `ScanTableSource::scan_runtime_provider` cannot return an error |
| A format reads one message as one row (`RowDataDeserializationSchema`) and a consumed record is one `ChangeBatch` of one change; Flink's `Collector` may take any number of rows per message, and a format may collect a null row | The identity of a change is the position of one record, so one record cannot be several changes, and no ported format emits several rows. A message with no row emits nothing; the "Invalid null value received in non-upsert mode" error of the collector is kept and tested at `emit_row`, but no format can reach it |
| The table sink refuses (fails the write) a row whose kind its format's changelog mode lacks, and a sink writer that failed in the middle of a batch refuses every later call; the creation-time probe of the factory builds with a stand-in context and the default panic hook still prints a refused builder's message | Flink relies on the planner alone, and CSV would write a delete as an ordinary row if a runtime bypassed the plan. A batch is converted to all its rows before the first is sent, but a serializer failure on a later row leaves earlier rows sent, which for `none` and `at-least-once` is delivered: the writer is poisoned so the attempt fails. The contexts are empty markers today; a format that read one would need the probe changed |
| The upsert paths (`upsert_mode` of the record schemas, the `upsert` argument of `rows_of_change_batch`) are reached only by direct construction (compared with Flink and unit tested); no DDL creates an upsert table | `upsert-kafka` is not ported |
| Enum option values are matched case-insensitively against Flink's `toString` text (`earliest-offset`, `exactly-once`, `ALL`/`EXCEPT_KEY`), as Flink's configuration does (probed against the pinned classes) | -- |
| `topic-pattern`, custom partitioner classes, the `POOLING` naming strategy with exactly-once (refused; it is accepted without transactions, where it is inert), `sink.semantic`, `sink.buffer-flush.*`, metadata columns, watermark and projection push-down, a topic list on a sink, `scan.parallelism` and `sink.parallelism` other than 1, and `upsert-kafka` are refused or not ported | A pattern needs a regular-expression engine (an owner decision); a class cannot be instantiated by name; `POOLING` needs the listing of open transactions the client cannot make; the engine has no metadata columns, push-down or parallelism yet; the upsert table is outside this slice (the row classes already implement its serialization and deserialization, tested against Flink) |
| `DynamicKafkaRecordSerializationSchema` asks for the partitions of the topic only when a partitioner is set | Flink evaluates `getPartitionsForTopic` for every record and ignores it without a partitioner; the answer is cached by `DefaultKafkaSinkContext`, so the difference is a missing call that cannot change a record |
| `KafkaSink::create_batch_writer` is the shared body of the Koral `Sink`: `KafkaSink<ChangeBatch>` converts a batch to the element it clones, the table sink to rows. The writer clones the `ChangeBatch` handle of the first | Both need the same versioned bytes for states and committables; the clone is a few `Arc` counts and a vector of changes |
| The identity of a change, the insert-only first scope and the `-U`/`+U` to `-D`/`+I` round trip are connector-owned mappings, see "The record bridge" | A Kafka record has no row identity or event clock |
