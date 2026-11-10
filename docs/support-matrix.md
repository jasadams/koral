# Current implementation support

The repository contains Flink connector-infrastructure ports, a sink contract in
Flink sink2 shape, an in-memory sink conformance model, the SQL value model, a SQL front end that
plans one linear job, and a composition root (`koral`, library and thin CLI) that runs that job
at parallelism one in one process. **The CLI's built-in engine links one connector pair: the
Kafka table source and sink with the CSV record format (insert-only).** One real query is proved
end to end against a real broker, `INSERT INTO sink SELECT attr_1, attr_2 FROM source` (KP1 to
KP3), with the exactly-once sink; everything else in the engine is proved only against test-only
connector models. The file connector is not linked, so a script naming it fails binding. There
is a Cargo workspace, architecture checker, CI workflow and test suite, but no state backend
behind a SQL job. Test models are not production delivery evidence.

Each requirement must acquire an owning component, concrete test IDs and
source-bound validation before its status changes.

Run `RUSTC_WRAPPER= scripts/check` for the full gate.

## Implemented

| ID | Slice | Executable evidence |
|---|---|---|
| V1 | Typed changes (one change per stream element) over Arrow values with before/after row images, original clocks, change order, exact decimal precision and the SQL type vocabulary | `crates/types/tests/change.rs` |
| CI1 | Bounded reader/fetcher data handover (`FutureCompletingBlockingQueue`) | `crates/connector-base/tests/handover.rs` |
| CI3 | Split fetcher and manager: native wakeup, retained batches, retirement and owned timeout/join | `crates/connector-base/tests/fetcher.rs` |
| CI4 | Source reader base: per-split state, record emission, finish ordering, availability/End, snapshot, per-split watermarks, rate limiting | `crates/connector-base/tests/reader.rs` |
| CI5 | Source-coordination contexts (in `koral-connector-api`) and executor notifier | `crates/connector-base/tests/context.rs`, `crates/runtime/tests/executor_notifier.rs` |
| ET1 | Event-time watermark generators and per-output watermark multiplexing | `crates/connector-api/tests/eventtime.rs`, `crates/connector-base/tests/reader.rs` |
| ET2 | Absolute and relative clock readings on one process timeline | `crates/connector-api/tests/clock.rs` |
| ET3 | Source output: record before generated watermark, no-timestamp value, watermark/idleness delegation, periodic emit | `crates/runtime/tests/source_output.rs` |
| ET4 | Watermark-to-data-output adapter: monotonic watermarks, idle/active status transitions, effective-watermark/idleness listener callbacks | `crates/runtime/tests/watermark_to_data_output.rs` |
| ET5 | Processing-time service: one-shot, cancelled, fixed-rate and fixed-delay timers, deadline order, quiesce suppression | `crates/runtime/tests/processing_time.rs` |
| ET6 | Source operator on the operator contract: restored splits, registration, add-splits events, snapshots, checkpoint notifications, stop/drain, cached availability and the reader's close | `crates/runtime/tests/source_operator.rs` |
| ET7 | Progressive/no-op source event time: main and per-split watermarks, periodic emission, idleness and per-partition recovery | `crates/runtime/tests/source_operator_event_time.rs` |
| ET8 | Cross-crate conformance: `SourceReaderBase` per-split watermarks behind `SourceOperator` | `crates/connector-conformance/tests/source_operator_watermarks.rs` |
| OC1 | Operator contract and chain (`OperatorChainTest`, `ChainingOutputIdleMaxWatermarkTest`, `StreamOperatorWrapperTest` ported, plus Koral lifecycle-order cases): `prepareSnapshotPreBarrier` and `finish` head to tail; initialization with opening, `snapshotState`, completion, abort and closing tail to head; the first failure thrown after every operator is notified or closed; `endInput` for every operator after the head; the chaining output's status deduplication and idle drop; a failure wrapped as `ExceptionInChainedOperatorException`; barriers and cancellations broadcast in-band to non-chained outputs; the coordinator acknowledged once every operator has snapshotted; the state handler's empty and registered snapshots | `crates/runtime/tests/operator_chain.rs` |
| OC2 | Operator contract against the Flink classes: the same operators and scenarios traced through Flink's `RegularOperatorChain` machinery (`flink-runtime` 2.1.0, with the pinned data-path classes; the source, writer and committer operators are not traced), with the traces compared (call order, element order, wrapped failures) | `crates/runtime/tests/operator_chain_differential.rs` |
| SA1 | Versioned serialization layout: version+length header, empty datum, lists, underflow rejection | `crates/connector-api/tests/serialization.rs` |
| CO1 | Split-assignment history: incremental records, checkpoint snapshot/restore, completion pruning and failed-subtask return | `crates/runtime/tests/tracker.rs` |
| CO2 | Hand-rolled future and injected-executor closing: callbacks, cross-thread wake, panic isolation, timeout, exceptional completion | `crates/runtime/tests/coordination.rs` |
| CO3 | Standard source events: serializer version, raw split bytes, hostname, marker | `crates/runtime/tests/source_events.rs` |
| CO4 | Source coordinator and context: reader registration/failure, split assignment and no-more-splits events, checkpoint/restore, subtask reset and split redistribution, job failure on enumerator errors | `crates/runtime/src/source/coordinator_tests.rs` |
| CO5 | Recreate-on-reset coordinator and provider: deferred calls, quiescing, async close/reset, timeout failure, consecutive resets, provider checkpoint/restore and executor-factory naming | `crates/runtime/src/coordination_recreate_tests.rs`, `crates/runtime/src/source/provider_tests.rs` |
| CO6 | Future continuations: map, executor dispatch, compose, accept/handle, ordered all-of and first-error propagation | `crates/runtime/tests/concurrent_helpers.rs` |
| CF1 | Configuration value utilities: duration parsing/formatting with Java `Duration.parse` forms, memory-size parsing/formatting and quote-aware option splitting/escaping | `crates/connector-api/tests/config_values.rs` |
| CF2 | String-backed configuration model: typed options, defaults/fallback keys, prefix maps, legacy list/map conversions, delegating/readable configuration, sensitive-key redaction | `crates/connector-api/tests/configuration.rs` |
| TF1 | Table factory interfaces: `ChangelogMode` (every kind set with both key-only-delete flags against the pinned Java), `ObjectIdentifier` escaping and anonymous identifiers, `RowKind` | `crates/table-factory/tests/changelog_mode.rs`, `crates/table-factory/tests/object_identifier.rs`, `crates/connector-api/tests/row_kind.rs` |
| TF2 | Factory, source, sink and format interfaces whose fixtures record the arguments they receive, `SourceProvider`/`SinkV2Provider` wrapping and their use through the parent provider traits, option handles (fallback keys, prefix maps), exception causes, and the explicit `FactoryRegistry` with type names and duplicates carried on the context | `crates/table-factory/tests/factory_interfaces.rs` |
| TF3 | `FactoryUtil`: discovery messages and ambiguity, option and unconsumed-key validation, format prefixes, secret-hiding option listing, watermark options, table source and sink creation with wrapping, `TableFactoryHelper` format discovery; 23 of the 40 pinned `FactoryUtilTest` cases (the rest skipped with reasons), and an embedded 810-case sample plus regression rows of a separate, not checked-in, 22,500-input comparison of the pure helpers with the pinned Java | `crates/table-factory/tests/factory_util.rs`, `crates/table-factory/tests/factory_util_corpus.rs` |
| CF3 | Checkpointing and state-recovery options, `SavepointRestoreSettings` configuration conversions, `CheckpointConfig`, `TernaryBoolean`, the externalized snapshot location and the storage `configure`/`create_from_config` and loader paths | `crates/runtime/tests/checkpoint_options.rs`, `crates/runtime/tests/savepoint_restore_settings.rs`, `crates/runtime/tests/ternary_boolean.rs`, `crates/runtime/tests/checkpoint_config.rs`, `crates/runtime/tests/checkpoint_storage_loader.rs` |
| CP1 | Checkpoint value types: retention-property table, all failure reason messages/pre-flight flags, exception formatting, configuration defaults/validation/clamping/sentinel | `crates/runtime/tests/checkpoint_values.rs` |
| CP2 | Checkpoint id counter and failure accounting: atomic serial/concurrent ids, no negative ids, continuous-failure threshold, ignored reasons, success reset, one-count-per-checkpoint, full reason sweep | `crates/runtime/tests/checkpoint_id_counter.rs`, `crates/runtime/tests/checkpoint_failure_manager.rs` |
| CP3 | In-memory checkpoint storage: HA/savepoint flags, exclusive/shared state streams, close-time bound (Flink text), empty-stream null, metadata byte retention, memory pointer, pointer resolution, task-owned streams and cross-thread handles | `crates/runtime/tests/checkpoint_storage.rs` |
| CP4 | Completed checkpoint and subsumption: marked/discarded state, ordered release with first-error collection, concurrent single release, retry after failure, async error propagation, retention-property shutdown decisions, identity/job matching, restored properties and debug text, latest/non-savepoint protection, savepoint subsumption and action-failure behaviour | `crates/runtime/tests/checkpoint_completed.rs` |
| CP5 | Completed-checkpoint store and cleaner: retention bound, subsumption/discard, subsumed-cleanup bounds and still-in-use set, shutdown discard/retain by policy and status, failed-storing cleanup, close waiting/rejection | `crates/runtime/tests/checkpoint_store.rs` |
| CP6 | Operator list state and checkpoint hooks: named list registration/sharing, update/add/clear, versioned element bytes, deterministic snapshot/restore envelope, corrupt-state rejection, task-restore context, initialize/snapshot hooks and listener notifications | `crates/runtime/tests/operator_state_backend.rs` |
| CP7 | Subtask checkpointing: ordered snapshot/report, aborted-id expiry and bounding, cancel-marker routing, chain and state-manager notification fallbacks, async discard/report-failure/materialization-failure paths | `crates/runtime/tests/subtask_checkpoint_coordinator.rs` |
| CP8 | Committer state: version-2 collector round-trip, per-subtask requests, checkpoint ids, empty state, magic/version/truncation rejection, retry and failure states | `crates/runtime/tests/committable_serializer.rs` |
| CP9 | Operator checkpoint wiring: source splits, sink-writer states and committer collector state round-trip through list state and the operator starts restore at the checkpoint id | `crates/runtime/tests/operator_checkpoint_pipeline.rs`, `crates/runtime/tests/source_operator.rs`, `crates/runtime/tests/sink_operators.rs` |
| CP10 | Pending checkpoint lifecycle: acknowledgement/finalize/abort/dispose, operator-state capture, completion and duplicate handling | `crates/runtime/tests/checkpoint_pending.rs` |
| CP11 | Request decider: priority, force/savepoint, pending/clean bounds, minimum pause and queue-full decisions | `crates/runtime/tests/checkpoint_request_decider.rs` |
| CP12 | Checkpoint plan calculator: all-tasks-running plan, the FLIP-147 after-tasks-finish plan (trigger/wait/commit/finished sets and fully finished job vertices over `ALL_TO_ALL`/`POINTWISE` edges), and typed failures | `crates/runtime/tests/checkpoint_plan_calculator.rs` |
| CP13 | Checkpoint coordinator: trigger, scheduler, abort, acknowledgement, completion, restoration and notification | `crates/runtime/tests/checkpoint_coordinator.rs` |
| CP14 | Operator coordinator holder: snapshot/abort/reset hooks, gateways and event valves | `crates/runtime/tests/operator_coordinator_holder.rs` |
| CP15 | Aligned barrier handler: trigger, alignment, cancellation, subsumption, end-of-partition and gate sequences | `crates/runtime/tests/aligned_barrier_handler.rs`, `crates/runtime/tests/checkpointed_input_gate.rs` |
| CP16 | Fully/partially finished operator state: `OperatorState::new_fully_finished` rejects `put_state`/`set_coordinator_state`, and `DefaultCheckpointPlan::fulfill_finished_task_status` fills in fully finished, finished-on-restore and partially finished operator states | `crates/runtime/tests/checkpoint_plan_calculator.rs`, `crates/runtime/tests/checkpoint_pending.rs` |
| CP17 | Pending-checkpoint/coordinator finished-task wiring: a deployed-as-finished or task-finished acknowledgement reports to the plan; finalize fulfils finished operator states before writing metadata and surfaces a fulfil failure (exceptional, undisposed, no metadata stream opened); a real finished-task plan triggers and completes end to end through the coordinator from only the running tasks (exactly the running tasks triggered); a finished-trigger-vertex plan failure (flag off) never touches a failing storage or the id counter | `crates/runtime/tests/checkpoint_pending.rs`, `crates/runtime/tests/checkpoint_coordinator.rs` |
| CP18 | Restore of finished operators: a fully finished vertex is deployed as finished on restore on every subtask, skipping the parallelism checks; a vertex mixing a fully finished operator with a running or checkpoint-absent one panics with Flink's `checkState` message | `crates/runtime/tests/checkpoint_coordinator.rs` |
| CP19 | Task-side finished-state plumbing: `checkpoint_state`'s `is_task_finished` argument and the operator chain's `is_task_deployed_as_finished()` both reach the reported snapshot; a deployed-as-finished `AsyncCheckpointRunnable` reports `FINISHED_ON_RESTORE` directly without collecting operator state | `crates/runtime/tests/subtask_checkpoint_coordinator.rs` |
| CP20 | Barrier handler end-of-partition with `enable_checkpoints_after_tasks_finish` set: a finished channel counts as aligned for a pending checkpoint instead of aborting it (`testTriggerCheckpointsWithEndOfPartition`), is deduplicated against a channel that already aligned by barrier (`testDeduplicateChannelsWithBothBarrierAndEndOfPartition`), shrinks later checkpoints' target channel count when finished before any checkpoint starts (`testTriggerCheckpointsAfterReceivedEndOfPartition`), and is dropped from the handler's own blocked-channel bookkeeping so a later abort does not try to resume it | `crates/runtime/tests/aligned_barrier_handler.rs`, `crates/runtime/tests/checkpointed_input_gate.rs` |
| ID1 | Abstract ids: bytes/parts/hex round-trips with a known layout vector, signed upper-then-lower ordering and vertex-id parsing | `crates/runtime/tests/abstract_id.rs` |
| ID2 | Execution-state lifecycle parsing, display, ordering and terminality | `crates/runtime/tests/execution_state.rs` |
| SA2 | `SourceReader` contract over the reader base: start, object-safe poll, snapshot, add/no-more-splits, events and checkpoint ids, plus a registered availability waiter completing without a lost signal | `crates/connector-base/tests/reader.rs` |
| SK1 | Sink contract (`Sink`, `SinkWriter`, `Committer`, `CommitRequest`) with an in-memory transactional model: commit publishes exactly the written rows, replay does not duplicate, writer state round-trips, retry, exhausted retries, known and unknown failure | `crates/connector-conformance/tests/contracts.rs` |
| SK2 | Sink writer and committer operators: flush and prepare at barriers, watermark, end of input, checkpoint-ordered commit with retries, all-subtasks-arrived rule, restore | `crates/runtime/tests/sink_operators.rs` |
| FS1 | `Path` and its URI logic: parsing, normalization, resolution, name, parent, suffix, depth, absoluteness, qualification, `toString` and serialization (2,218 inputs compared with the logic of `Path` running on OpenJDK 25's `URI`, and the pinned `PathTest`) | `crates/connector-api/tests/fs_path.rs`, `crates/connector-api/tests/fs_path_corpus.rs`, `crates/connector-api/tests/fs_local.rs` |
| FS2 | Local file system and registry: status, listing, block locations, seekable streams, `FileSystem.get` resolution, factory registration and caching by scheme and authority | `crates/connector-api/tests/fs_local.rs` |
| FS3 | In-memory data serializers: big-endian primitives, `writeUTF` and `StringValue` strings against the bytes of the JDK and Flink, nullable strings, end of data and malformed input | `crates/connector-api/tests/data.rs` |
| FS4 | Source reader options and the reader constructor that takes a configuration | `crates/connector-base/tests/reader_options.rs` |
| FS5 | Write side of the file system: `create`, `delete`, `mkdirs`, `rename`, the recoverable writer through `FileSystem` (Flink's `AbstractRecoverableWriterTest` and `LocalFileSystemTest` write cases) | `crates/connector-api/tests/fs_write.rs` |
| FS6 | Local file operations and the local recoverable writer with fault injection: staging file, persist, resume, no-replace commit, commit after recovery | `crates/connector-api/tests/file_operations.rs`, `crates/connector-api/tests/local_recoverable_writer.rs` |
| FF1 | File source splits: serializers (byte layout against Flink's), split state, pending-splits checkpoint serializer and its cache | `crates/connector-files/tests/split.rs` |
| FF2 | Split assigners: locality-aware and simple assignment, host normalization, remaining splits | `crates/connector-files/tests/assigners.rs` |
| FF3 | File enumerators: nested and hidden paths, blocks and hosts, non-splittable suffixes, split ids, filters, all-directories variants | `crates/connector-files/tests/enumerate.rs`, `crates/connector-files/tests/enumerate_all_dir.rs` |
| FF4 | Static and continuous split enumerators: requests from registered and unregistered readers, discovery, processed paths, taken-back splits, failed discovery | `crates/connector-files/tests/enumerators.rs` |
| FF5 | Formats and reader: stream-format adapter batching and recovery, stream closing on failure, line-text format, file records, file source reader requests, checkpoint and restore | `crates/connector-files/tests/stream_format_adapter.rs`, `crates/connector-files/tests/text_line.rs`, `crates/connector-files/tests/reader.rs`, `crates/connector-files/tests/utf8_string.rs` (18,722 byte sequences against `new String(bytes, UTF_8)`) |
| FF6 | File source and builder: boundedness, default enumerator and assigner, enumerator creation and restore, serializers, parallelism inference | `crates/connector-files/tests/file_source.rs`, `crates/connector-files/tests/util.rs` |
| FF7 | File source end to end behind `SourceOperator`, `SourceCoordinator` and the checkpoint coordinator: every line exactly once across a checkpoint and a restore, in one process and across a real second OS process after the first is killed; a continuous source rereads nothing it processed | `crates/connector-conformance/tests/file_source_end_to_end.rs` |
| KF1 | Kafka source splits, enumerator state (versions 0 to 3), offsets initializers, split owner and partition change against the unmodified Flink classes on JDK 25 (1,379 recorded cases), plus the ported serializer and builder tests | `crates/connector-kafka/tests/flink_differential.rs`, `crates/connector-kafka/tests/builder.rs`, `crates/connector-kafka/src/enumerator/state_serializer_tests.rs` |
| KF2 | Kafka initializers, subscribers and enumerator against a real broker: discovery, assignment, add-back, snapshot, migration, bounded signalling after a restore (FLINK-31006), failed discovery; earliest and latest offsets (with an open and an aborted transaction) and timestamp lookups compared with the JDK admin client. Needs podman | `crates/connector-kafka/tests/broker_initializers_subscribers.rs`, `crates/connector-kafka/tests/broker_enumerator.rs` |
| KF3 | Kafka split reader and source reader against a real broker: fetch to a stopping offset, empty splits, wakeup, committed-offset starts, pause and resume, offset commit at checkpoint completion and not at the snapshot, a failed commit; retired fetchers close their consumers (no broker needed) | `crates/connector-kafka/tests/broker_split_reader.rs`, `crates/connector-kafka/tests/broker_source_reader.rs`, `crates/connector-kafka/tests/fetcher_close.rs` |
| KF4 | Kafka source end to end against a real broker: timestamps, value-only deserialization, empty topics and partitions, committed and aborted transactions under both isolation levels | `crates/connector-kafka/tests/broker_source_itcase.rs` |
| KF5 | Kafka source fault tests against a real broker: restore without loss or duplicates in one process and across a second operating-system process killed by `abort`, a broker restart while reading and between checkpoint and restore, offsets committed after a checkpoint | `crates/connector-kafka/tests/broker_fault.rs` |
| KF6 | Kafka source behind `SourceOperator`, `SourceCoordinator` and the checkpoint coordinator with a checkpoint directory on disk: every record exactly once across a restore, a real second process and a broker restart. Needs podman | `crates/connector-conformance/tests/kafka_source_end_to_end.rs` |
| KF7 | Kafka sink building blocks against the unmodified Flink classes on JDK 25 (4,002 recorded cases: committable and writer-state serializers byte for byte, transactional ids and their errors, ownership, `PROBING` and `LISTING`, naming, record serialization schema, builder messages), the ported unit tests of the sink, and the plaintext coordinator client against a scripted broker | `crates/connector-kafka/tests/flink_sink_differential.rs`, `crates/connector-kafka/src/sink/`, `crates/connector-kafka/tests/fixtures/flink_sink_cases.txt` |
| KF8 | Kafka writers against a real broker: at-least-once and none flushing and failing like Flink's writer, the exactly-once writer's lingering transactions, async error propagation and close, abort on close, the broker going away, and the partition a key is written to against `kafka-clients`. Needs podman | `crates/connector-kafka/tests/broker_sink_writer.rs` |
| KF9 | Kafka sink exactly-once fault tests against a real broker and real processes: death between pre-commit and commit, in the commit before the request and after the broker applied it, a restore from an earlier checkpoint, a second commit, a taken-over transaction, a broker restart and a broker that is down at the commit; no record lost or duplicated and only the lingering transactions aborted. Needs podman | `crates/connector-kafka/tests/broker_sink_fault.rs` |
| KF10 | Kafka sink behind `SinkWriterOperator`, `CommitterOperator` and the checkpoint coordinator with a checkpoint directory on disk: every record of a completed checkpoint exactly once, a real second process restoring from the pointer on disk, a committer that dies at the commit, a bounded job, a broker restart. Needs podman | `crates/connector-conformance/tests/kafka_sink_end_to_end.rs` |
| FF8 | Sink building blocks against the Flink classes on OpenJDK 25: `SimpleVersionedStringSerializer`, `DefaultRollingPolicy`, `SimpleStringEncoder` | `crates/connector-files/tests/sink_common.rs` |
| FF9 | `DateTimeBucketAssigner`, `ZoneId.of` and the `DateTimeFormatter` pattern letters that need no locale against the Flink class and OpenJDK 25, with the differences of the bundled time zone database pinned | `crates/connector-files/tests/date_time_bucket_assigner.rs` |
| FF10 | File sink writer and buckets: `FileWriterBucket`, `FileWriter` (rolling, restore, merge for rescaling, processing time, context) | `crates/connector-files/tests/sink_writer.rs` |
| FF11 | File sink serializers and committer: committable and bucket state serializers byte for byte against the Flink classes, Flink-written snapshots of old versions, `FileCommitter` | `crates/connector-files/tests/sink_serializers.rs`, `crates/connector-files/tests/sink_serializers_differential.rs`, `crates/connector-files/tests/sink_migration.rs` |
| FF12 | File sink builders and formats on real files: timer registration, row format with state restore, bulk format flush and finish, unpausable bulk writer | `crates/connector-files/tests/file_sink.rs` |
| FF13 | File sink end to end behind `SinkWriterOperator` and `CommitterOperator`, killed by `abort` between the write and the commit, between the commit and the notification and in the middle of a commit (the restored committer commits both committables once each): every row is published exactly once in order and no staging file is left; the commit's cleanup of an earlier checkpoint's in-progress file | `crates/connector-conformance/tests/file_sink_end_to_end.rs` |
| TF4 | Row data types and logical types: `GenericRowData`, `GenericArrayData`, `StringData` order, Java equality and hashing of rows and decimals, `TimestampData` against 4,360 inputs of `LocalDateTime.of` and Flink `TimestampData.fromLocalDateTime`, `DecimalData` against 5,762 inputs of Java `BigDecimal(String)` and Flink `DecimalData.fromBigDecimal`, and the Arrow-to-logical-type mapping | `crates/table-factory/tests/row_data.rs` |
| CSV1 | CSV tokenizer, parser and iterator: 9,066 cases compared with `jackson-dataformat-csv` 2.22.2 (rows, errors with kind, line, column and message; byte-array and stream sources; chunked reads; malformed UTF-8; UTF-16/32) | `crates/format-csv/src/jackson/tests.rs` |
| CSV2 | `CsvRowDataDeserializationSchema` and the row converters: about 14,000 cases compared with the real Flink class, whole exception chains included; Commons Text `unescapeJava` on 4,032 inputs | `crates/format-csv/tests/deserialization_schema.rs`, `crates/format-csv/tests/unescape.rs` |
| CSV3 | Ported Flink tests of the CSV format: type, option and error cases of `CsvRowDataSerDeSchemaTest`, `CsvFormatFactoryTest` (both sides), `CsvBulkWriterITCase`, `CsvReaderFormatTest`, `DataStreamCsvITCase` and `CsvFormatStatisticsReportTest`; bulk format with `ignore-first-line` | `crates/format-csv/tests/flink_ported.rs` |
| CSV4 | `CsvRowDataSerializationSchema` and the bulk writer: 19,009 cases compared with the real Flink classes (bytes, stream position after every step, exception chains, buffer boundaries); `Double.toString`, `Float.toString`, ISO date and time, SQL timestamps and base64 on about 34,000 inputs; `BigDecimal` string forms on 6,188 | `crates/format-csv/tests/serialization_schema.rs`, `crates/format-csv/src/java_format.rs`, `crates/table-factory/tests/row_data.rs` |
| PL1 | Typed plan: column projection (order, field ids, ambiguity, duplicates), schema mapping to external fields, connector definitions frozen against the factory registry (duplicate, missing, ambiguous and role-wrong factories), source and sink resolution through the table factory model with binding identity (component, capability, layout versions, a stable configuration fingerprint that leaves out sensitive options, and a schema/mapping fingerprint), restore identity checks, the source's own change-mode answer, and the operator graph (any number of operators, one node feeding several, `uid`s; schema and nullability across each edge added, every operator but a sink read). | `crates/plan/tests/projection_and_mapping.rs`, `crates/plan/tests/binding.rs`, `crates/plan/tests/operator_graph.rs` |
| SQ1 | SQL front end for one linear job: statement splitting, `CREATE TEMPORARY TABLE` with typed columns (exact Arrow types, `NOT NULL`) and a `WITH` map of string options, exactly one `INSERT INTO ... SELECT` of column references with aliases, quoted identifiers and one aliased source table, a session-local catalog (atomic per script), and binding to the `koral-plan` operator graph with connector, schema and nullability checks, then changelog-mode inference over it (the source's answer through the projection to the sink's acceptance; no connector declares a mode). Everything else (expressions, `*`, `WHERE`, joins, set operations, constraints, watermarks, other statements) fails with a named planning error. Parsing is `sqlparser` 0.62.0. No SQL is executed | `crates/sql/tests/script.rs`, `crates/sql/tests/session.rs` |
| KF11 | Kafka table connector against the unmodified Flink v5.0.0 classes on JDK 25 (4,384 recorded cases: `parseSpecificOffsets`, the source, sink and delivery validations, the key and value projections, `DynamicKafkaRecordSerializationSchema`, `DynamicKafkaDeserializationSchema`), the factory from DDL options through the registry (all startup and bounded modes, key/value split, messages, primary-key rule, parallelism, unsupported columns, the typed source), the row/Arrow codec for every supported type, and the Change bridge (identity packing, uniqueness, replay stability, kinds to transitions and back) | `crates/connector-kafka/tests/flink_table_differential.rs`, `crates/connector-kafka/tests/table_factory.rs`, `crates/connector-kafka/tests/table_bridge.rs`, `crates/connector-kafka/tests/fixtures/flink_table_cases.txt` |
| KF12 | Kafka table source and sink against a real broker, created from DDL options: CSV rows read, projected and written with the exactly-once sink (invisible before the commit, a repeated commit changes nothing, stable identities across reads), a keyed changelog written and read back, and a restored table sink (commit of the completed checkpoint, abort of the rest). Needs podman. The engine runtime is not a dependency of the crate: the source is driven by the source test job and the sink by the public `Sink` traits in barrier order | `crates/connector-kafka/tests/broker_table_end_to_end.rs` |
| TF5 | Connector-neutral row schemas and discovery of a format by them; the typed source accessor (shared allocation, wrong type, borrowed view) | `crates/table-factory/tests/row_schemas.rs`, `crates/table-factory/tests/factory_interfaces.rs` |
| CSV5 | The CSV format under the connector-neutral types equals the typed format message for message and byte for byte | `crates/format-csv/tests/row_schemas.rs` |
| RN1 | Composition root and runner for one linear job (`koral`): script bound through the frozen connector registrations and translated into the runtime's job graph (a source without a provider or a sink without a provider fails the job before it runs; a graph that does not chain into one task is refused); the source run through its erased view and the sink through `SinkV2Provider` and `SupportsCommitter`, with no per-connector registration; checkpoint coordinator over file-system checkpoint storage with the chain `source -> writer -> committer` as one task; commit only on the coordinator's completion notification; a checkpoint-storage, write or commit failure fails the job; restore through the coordinator with the committer committing the restored checkpoint before the writer or reader exist; bounded input ends through a final checkpoint; a stop requests a final checkpoint and commits it; no state carried between runs. Proved against test-only source and sink models, not a real connector | `crates/koral/tests/job.rs`, `crates/koral/tests/support/mod.rs` |
| JD1 | Durable job identity and exclusive local ownership: advisory lock, generation advanced durably (temporary file, sync, rename, directory sync) before the attempt runs, corrupt identity refused, leftover temporary ignored, restore refused when the named checkpoint is outside the job directory, of another job or unpublished, one checkpoint directory per generation. A local lock is not a distributed lease | `crates/koral/tests/job_dir.rs`, `crates/koral/tests/job.rs` |
| CL1 | `koral run` argument parsing and exit codes over the same engine API; `--restore latest`; the last completed checkpoint is named on failure | `crates/koral/tests/cli.rs` |
| SG1 | Graceful stop on SIGINT/SIGTERM (`signal-hook` 0.3.18, flag handlers only): input stops, the final checkpoint is taken and committed after publication, the lock is released and the process exits 0; repeated signals change nothing. Proved with a real child process signalled with TERM, INT and a repeated signal, plus the flag path in-process; against the test-only models. The child tests wait on process timing (each bounded at 60 s) and run with periodic checkpointing off, so only the stop's checkpoint can satisfy them | `crates/koral/tests/signal.rs` |
| KP1 | The built-in engine registers the Kafka table factory (source and sink) and the CSV row format and defines the connector without a declared change mode (the runtime the Kafka source runs on is proved by KP2); a Kafka passthrough script binds without a broker, a sink missing its transactional-id prefix and an unknown connector are refused at planning | `crates/koral/tests/builtin.rs` |
| KP2 | The first real query through the engine against a real Apache Kafka broker (podman): `INSERT INTO sink SELECT attr_1, attr_2 FROM source` over two source partitions with CSV quoting in the data: the sink topic holds exactly the projected values, each once, in order per source partition (the sink records are keyless, so that is the order there is), one value per record and no row-kind marker (CSV carries none); an empty bounded source finishes and writes nothing; with a long checkpoint interval nothing is visible to a read-committed consumer until the stop's final checkpoint completes, which commits it (exit 0, `stopped:`); the real `koral` binary killed with SIGKILL while a transaction is open between two checkpoints and restarted with `--restore latest` loses and duplicates nothing, including records produced while it was down, and the aborted transaction's records never become visible | `crates/koral/tests/kafka_passthrough.rs` |
| KP3 | The benchmark of that job: throughput of a bounded run of a fixed record count and end-to-end latency (produce to visible, read-committed and read-uncommitted) at a fixed rate, each checked against exact sink contents; reproducible command and the baseline of this machine in [`crates/koral/README.md`](../crates/koral/README.md#benchmark). A measurement, not a gate | `crates/koral/tests/kafka_benchmark.rs` |
| OG1 | The executable graph of `koral-runtime`: `Transformation`, `StreamGraph`, `StreamGraphGenerator`, the chaining decision, `StreamGraphHasherV2` (with its own Murmur3), `StreamGraphUserHashHasher`, `StreamingJobGraphGenerator`, `JobGraph`, `JobVertex`, `OperatorIDPair` and `StreamConfig` against the real Flink 2.1.0 classes: 13 pipelines (chains, a new chain, no chaining, fan-out, two sources, `uid`, `uidHash`) compared line for line (hashes, user hashes, vertices and their order, operator pairs, parallelism, job edges) and 13 Murmur3 inputs through `generateUserSpecifiedHash`; Flink's refusals (hash collision on a `uid`, a malformed `uidHash`, parallelism bounds); an edge between different parallelisms is refused (Flink makes it a network edge) | `crates/runtime/tests/stream_graph.rs`, `crates/runtime/tests/stream_graph_differential.rs`, `crates/runtime/tests/job_graph.rs` |
| OG2 | Restore by `OperatorIDPair`: a state stored under the user-defined id goes to the operator under its generated id and wins when both have state; state no operator maps to fails the restore with Flink's message unless allowed; an added operator does not invalidate the others; `load_and_validate_checkpoint` maps both ids | `crates/runtime/src/checkpoint/restore.rs`, `crates/runtime/tests/checkpoints_load_and_validate.rs`, `crates/runtime/src/checkpoint/finished_state_checker.rs` |
| OG3 | The task builds its chain from the head's `StreamConfig` and the operators' factories; the source, sink writer and committer operator factories; the `ErasedSource` view of a source (splits and enumerator checkpoint converted at the boundary, serializers, reader, enumerator context) and the `SupportsCommitter` capability (it agrees with `create_committer` for the file, Kafka and model sinks) | `crates/runtime/tests/stream_task.rs`, `crates/connector-api/tests/erased_source.rs`, `crates/connector-conformance/tests/contracts.rs`, `crates/koral/tests/job.rs` |
| OG4 | The operator graph of `koral-plan` (any number of operators, edges checked as added, dangling operators and sinks as inputs refused, `uid`s), changelog-mode inference in `koral-sql` (a sink's acceptance, the mode through the projection, the error naming both modes) and the translation into the runtime graph (sink expansion into writer and committer; a graph of five operators, bound, translated and run) | `crates/plan/tests/operator_graph.rs`, `crates/sql/tests/changelog.rs`, `crates/koral/tests/job.rs` |
| OG5 | Restore compatibility of the engine: the ids of the operators of the standard job are pinned; a restore is accepted when the operators keep their ids (another sink path, a table alias), fails with Flink's message when state maps to no operator, and succeeds with `allow_non_restored_state` / `--allow-non-restored-state`. | `crates/koral/tests/job.rs`, `crates/koral/tests/cli.rs` |
| DP1 | Dependency roles and the resolved dependency graph, including the native allowance of the Kafka connector (two packages, three names) and the same allowance for the composition root, which links it and the `dev_allows` key (a local crate allowed to a package from its tests only, in the declared and the resolved layer) | `scripts/architecture.py`, `scripts/tests/test_architecture.py` |

Mappings to the pinned Flink files are in the
[connector-base](../crates/connector-base/README.md) README and the
[connector-api](../crates/connector-api/src/source.rs) source and
[`io`](../crates/connector-api/src/io.rs) serializer, and
[runtime](../crates/runtime/README.md) sources. Fetcher tests use mock readers and
real native task execution. The supplied Tokio runtime and manager must stay alive
until tasks are joined.

The Kafka tests that need a broker (KF2 to KF6, KF8 to KF10, KF12 and KP2) start an Apache Kafka container with
podman and are `#[ignore]`d, because `scripts/check` is Rust-only; run them with
`crates/connector-kafka/tests/broker-tests`, which also runs KP2. They are not part of the Rust-only gate.

Not implemented: connector definitions and configuration for any connector but Kafka with CSV (the composition root registers that pair and test models), a file table factory, a record format that carries updates or deletes to a Kafka table (the built-in engine is insert-only), retention across job generations, the stream task and mailbox (the composition root's runner still takes the checkpoint steps and calls the chain), operator-identity restore, changelog-mode inference in the planner (the composition root still declares each connector's change mode statically in `crates/koral/src/lib.rs`), record formats
other than the line-text format and CSV (JSON, Avro, Parquet, ORC), backpressure through bounded row queues and the mailbox,
post-commit topology, the compaction of the file sink, decompression of compressed files,
the Kafka sink's `POOLING` naming strategy, metrics and lineage, and the Kafka source's topic-pattern subscriber, metrics and lineage, `topic-pattern` tables, `upsert-kafka`, Kafka metadata columns and Change bridging of nested column types.

## Kafka client feasibility

The inspected baseline is rust-rdkafka 0.39.0 / rdkafka-sys 4.10.0+2.12.1 / bundled
librdkafka 2.12.1; librdkafka 2.16.0 was also inspected. These APIs expose ordinary
transactions, but no supported public export/import/resume lifecycle for fresh-process
commitment of an authorized pending transaction without row replay. Ordinary
initialization aborts a previous in-progress transaction; it can await completion if
commit had already begun, which does not close the publication-before-first-commit
crash window.

Primary API evidence:

- [Rust producer lifecycle](https://github.com/fede1024/rust-rdkafka/blob/598ac4ba1f714852bdf4e5685fe10cf5a66e947c/src/producer/mod.rs#L313-L442).
- [Bundled initialization semantics](https://github.com/confluentinc/librdkafka/blob/e1db7eaa517f0a6438bc846a9c49ede73b9ea211/src/rdkafka.h#L10354-L10370).
- [Newer public C lifecycle](https://github.com/confluentinc/librdkafka/blob/c6c9973cf1b25394c58e0cade13a36f386856f77/src/rdkafka.h#L11340-L11723).
- [Flink's private Java-client recovery technique](https://github.com/apache/flink-connector-kafka/blob/2960af0eb26dfac3e224f5edf1db6f867888c62f/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/sink/internal/FlinkKafkaInternalProducer.java#L249-L339)
  is not a supported public Rust recovery API.

The pinned Rust pair is adopted for the Kafka source (owner decision; the source reads,
commits offsets and recovers from its checkpoint, which needs no transaction) and for the
writing side of the Kafka sink. The owner approved one extension for the sink, which closes
the gap above without weakening the recovery guarantee and without a new dependency:

- **What it is.** `koral-connector-kafka` sends the one request the client cannot: `EndTxn`
  (after `FindCoordinator` for the transaction coordinator and `ApiVersions`), with the
  transactional id, producer id and epoch **recorded in the committable by the writer at
  pre-commit**, over a plain TCP connection. The writer uses one `librdkafka` transactional
  producer per transaction and closes it at pre-commit; the producer id and epoch come from
  `librdkafka`'s statistics report, which is the only place it exposes them.
  A committable can then be committed by any process, and a committed transaction can be
  committed again. Flink's error classes are kept: retriable errors retry the request later,
  fenced, invalid-state and unknown-producer errors fail the request, anything else fails the
  attempt.
- **What it qualifies.** Exactly-once delivery of the Kafka sink is qualified for **plaintext
  clusters** (no TLS, no SASL: the pinned `librdkafka` is built without them and the coordinator
  client does not speak them; a `security.protocol` other than `PLAINTEXT` is refused), with
  the `INCREMENTING` naming strategy and the `PROBING` abort strategy, on brokers that offer
  `FindCoordinator` v1 and `EndTxn` v1 (tested on `apache/kafka:4.0.0`). The `POOLING` naming
  strategy needs the listing of open transactions, which the approval does not cover.
- **What it costs.** A producer per transaction (no producer pool), up to 100 ms added to a
  pre-commit and to each probe of the abort strategy while the statistics report arrives, and a
  connection per commit.
- **How it is tested.** KF7 to KF10: the scripted broker, real-broker crash tests with real
  processes between pre-commit and commit and in the commit, restores from earlier
  checkpoints, a broker restart, and the runtime end to end with a checkpoint directory on disk.

Recorded in the [deviations table](flink-port.md) and the
[crate README](../crates/connector-kafka/README.md).

## SQL runtime requirements

| ID | Required capability | Intended owner | Status |
|---|---|---|---|
| SC1 | Conditions, arithmetic, CASE, casts and NULL expressions | SQL/native expressions | Not implemented |
| SC2 | String expressions in projection and bounded state updates | Native expressions/state owner | Not implemented |
| SC3 | LIKE_REGEX | SQL/native regex feature | Not implemented |
| AR1 | Typed arrays, cardinality and concatenation | SQL/native array feature | Not implemented |
| JS1 | SQL/JSON extraction and paths | Native SQL/JSON feature | Not implemented |
| JS2 | JSON_OBJECT construction | Native SQL/JSON feature | Not implemented |
| JS3 | JSON_OBJECTAGG | Aggregate JSON-object feature | Not implemented |
| JS4 | Typed JSON_TABLE expansion | Native rowset feature | Not implemented |
| LQ1 | Correlated finite UNNEST | SQL/local-query | Not implemented |
| LQ2 | ARRAY query construction | SQL/local-query | Not implemented |
| LQ3 | Correlated EXISTS/scalar queries | SQL/local-query | Not implemented |
| LQ4 | Finite sets, joins, sorting, VALUES and WITH | SQL/local-query | Not implemented |
| AG1 | Scalar GROUP BY and FILTER | Aggregate features/execution | Not implemented |
| AG2 | Grouped ordered FIRST_VALUE/LAST_VALUE | Selector feature | Not implemented |
| AG3 | Event-time ordering, ties and coherent selectors | Selector feature/clock binding | Not implemented |
| TM1 | UTC date and interval expressions | Native time expressions | Not implemented |
| TM2 | WATERMARK FOR/AS and time lineage | SQL/plan/watermark operator | Not implemented |
| TM3 | EVENT_DATE/EVENT_TIMESTAMP | SQL/trigger-clock expressions | Not implemented |
| TM4 | Maintained calendar FILTER | Calendar/aggregate lifecycle | Not implemented |
| TM5 | Watermark-driven quiet-key updates | Calendar/aggregate lifecycle | Not implemented |
| TM6 | Indefinite retention | Retention/state owner | Not implemented |
| RL1 | Views, CTEs and declared aliases | SQL | Not implemented |
| RL2 | Typed state tables and primary keys | State-table operator on the runtime state SPI | Not implemented |
| RL3 | Keyed lookups, MERGE and captured changes | Serial state owner | Not implemented |
| RL4 | Bounded expressions/local queries inside state updates | Serial state owner/local-query | Not implemented |
| RL5 | Coherent accepted-event result application | Shared change contracts/state owner | Not implemented |
| RL6 | Maintained joins and bounded fanout | Join operator/indexes | Not implemented |
| ST1 | Durable string arrays | Typed state codecs | Not implemented |
| IN1 | Stable CDC and retractions | Input/change contracts/operators | Not implemented |
| AP1 | Externally supplied typed scalar enrichment | Expression registration | Not implemented |

## Additional engine requirements

The file sink at the engine level, TUMBLE/HOP/SESSION lifecycle, bounded backend resources, RocksDB capture/restore, state larger than RAM, changelog-mode inference for operators that change the kinds of change, and watermark strategies from DDL are also **not implemented or validated**. The runtime-owned stream task (mailbox, timers, `Task`, subtask checkpointing) runs the one linear job; the composition root owns the threads and builds the checkpoint coordinator for it (CP1 to CP20, RN1). Actual process recovery of that composed job is validated only by KP2, an ignored podman test run outside `scripts/check`. Restore matches state to operators by identity (OG1 to OG5): checkpoints of the earlier engine (fixed operator ids 1 to 4, a plan fingerprint) are not restorable, and state no operator maps to fails the restore unless `--allow-non-restored-state` skips it for the whole job. A failed checkpoint fails the task with its cause and the coordinator disposes the checkpoint's partial files; the target rule is in CONTRACTS.md section 9. Executable architecture enforcement exists for the populated contract workspace only. Feature-level checks do not replace
composed-query or actual-executable qualification. Application-specific acceptance
remains external and does not define engine business rules.
