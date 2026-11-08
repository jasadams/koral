# Kafka connector, source side

A port of the source side of Flink's `flink-connector-kafka` (`org.apache.flink.connector.kafka.source`):
`KafkaSource` and its builder, the enumerator with partition discovery, the offsets initializers and
subscribers, the splits and their serializers, the split reader, the source reader with its offset
commits, and the deserialization interface. The sink (`sink/**`), the table integration, the dynamic
source (`dynamic/**`) and the lineage and metrics classes are not part of this crate.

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
