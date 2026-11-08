# Graph Report - flink-layer-map  (2026-11-09)

## Corpus Check
- 485 files · ~967,470 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 49 file(s) not represented in the graph (top: (none) 20, .a88d5993-77bc-44ce-880b-9f2a43b59ab4 1, .7c0f2bd7-3078-48e8-9af2-d8773fb949c5 1)

## Summary
- 14821 nodes · 39674 edges · 313 communities (264 shown, 49 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 1448 edges (avg confidence: 0.71)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `e07223c7`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- sink_operators.rs
- DynamicTableSource
- DynamicTableFactoryContext
- coordination_recreate_tests.rs
- source/tracker.rs
- .fixture
- coordinator_tests.rs
- WatermarkOutputMultiplexer
- SourceCoordinatorContext<S>
- broker_sink_fault.rs
- future
- row_data.rs
- OperatorId
- TestSplit
- tests/context.rs
- FileSourceSplit
- flink_ported.rs
- checkpoint_coordinator.rs
- sink_support/mod.rs
- connector-base/src/test_utils/mod.rs
- provider_tests.rs
- ReadableConfig
- steps
- T
- SinkError
- source_operator.rs
- runner.rs
- hashset
- Interface contracts
- CommitRequest
- connector-files/src/lib.rs
- state/filesystem_checkpoint_storage.rs
- factory_interfaces.rs
- FileStateHandle
- file_sink_end_to_end.rs
- Configuration
- SourceReader
- FileSystem
- GenericRowData
- tests/operator_state_backend.rs
- transactional_sink.rs
- src/coordination.rs
- broker_enumerator.rs
- checkpoint_metadata.rs
- Koral SQL contract
- T
- Koral architecture
- RowKind
- CheckpointStreamFactory
- operator.rs
- source_operator_watermarks.rs
- CompletedCheckpointStore
- Watermark
- ExecutionAttemptId
- README.md
- broker_initializers_subscribers.rs
- OperatorStatePartitions
- CheckpointException
- LocalFileSystem
- BucketWriter
- Contributing
- tests/handover.rs
- SourceError
- TestProcessingTimeService
- tests/checkpoint_storage_loader.rs
- Flink port strategy
- tests/configuration.rs
- option.rs
- file_source.rs
- kafka_source_end_to_end.rs
- koral-connector-api
- connector-files/tests/support/mod.rs
- koral-connector-conformance
- source_operator_event_time.rs
- tests/factory_util.rs
- generator.rs
- ConfigOption
- Properties
- PendingFileRecoverable
- PartFileInfo
- StreamRecord<T>
- InputChannelInfo
- flink_kafka_internal_producer.rs
- CsvSchema
- Handover
- src/script.rs
- checkpoint_plan_calculator.rs
- restore_vertex
- sql/tests/support/mod.rs
- connector-kafka/src/sink/mod.rs
- DynamicTableSink
- Parser
- CompletableFuture
- TopicPartition
- flink_sink_differential.rs
- ProgressiveState<T>
- transaction_coordinator_client.rs
- Connector-base source infrastructure
- super
- checkpoint_pending.rs
- kafka_sink_end_to_end.rs
- KafkaPartitionSplit
- io
- broker_sink_writer.rs
- review_regressions.rs
- fetcher_support/mod.rs
- OffsetsInitializer
- connector-files/tests/reader.rs
- sink_migration.rs
- Runtime connector coordination
- SourceEvent
- broker_split_reader.rs
- reader/split_reader.rs
- connector-base/tests/reader.rs
- CollisionFs
- admin.rs
- rate_limit.rs
- checkpoint_completed.rs
- tests/job.rs
- OperatorCoordinatorHolder
- tests/binding.rs
- RunError
- file_source_end_to_end.rs
- tests/file_sink.rs
- table_bridge.rs
- tests/executor_notifier.rs
- checkpointed_input_gate.rs
- fs_local.rs
- local_recoverable_writer.rs
- sink/file_sink.rs
- uri.rs
- transaction_abort_strategy.rs
- ChangeBatch
- TestInProgressFileRecoverable
- tests/sink_writer.rs
- CsvRowDataDeserializationSchemaBuilder
- runtime/src/options.rs
- StdFileSystem
- row_arrow.rs
- externalized_snapshot_location.rs
- subtask_checkpoint_coordinator.rs
- config_values.rs
- checkpoint_store.rs
- checkpoint/mod.rs
- checkpoint/coordinator.rs
- tests/filesystem.rs
- CheckpointTriggerRequest
- tests/session.rs
- kafka_committer.rs
- CsvParser
- savepoint_restore_settings.rs
- table_support/mod.rs
- ProcessingTimeCallback
- JavaError
- operator_coordinator_holder.rs
- tests/filesystem_checkpoint_storage.rs
- MemorySize
- support/context.rs
- types/src/lib.rs
- FsOutputStream
- tests/split.rs
- broker_source_reader.rs
- format-csv/tests/row_schemas.rs
- aligned_barrier_handler.rs
- standardcharsets
- text_line.rs
- src/session.rs
- broker_fault.rs
- CharSource
- CsvGenerator<W>
- SystemClock
- ChangelogMode
- committable_serializer.rs
- tests/script.rs
- ValueKind
- KafkaSourceReader<T>
- fs/mod.rs
- fs_write.rs
- sink_serializers.rs
- DiffGen
- TableDiffGen
- CsvError
- CheckpointFailureReason
- RecordingFs
- Path
- ToConfigString
- process_restart.rs
- RowCodec
- checkpoints_load_and_validate.rs
- Parser
- ConfigOption<T>
- SimpleVersionedSerializer
- ListSplit
- tests/metadata_output_stream.rs
- BigDecimal
- SinkDiffGen
- Expected
- ZoneId
- random
- state/mod.rs
- Item
- NullListing
- concurrent.rs
- MockSplitEnumeratorContext<S>
- CompletableFuture<T>
- Broker
- source_output.rs
- SqlError
- config/time.rs
- CsvRowDataSerializationSchemaBuilder
- pathbuf
- FailingMkdirsForPathFs
- LogicalType
- E
- T
- source/coordinator.rs
- tests/enumerate.rs
- src/time.rs
- concurrent_helpers.rs
- kafka_passthrough.rs
- tests/checkpoint_config.rs
- DataOutputSerializer
- PendingSplitsCheckpoint
- SerRun
- Run.java
- BulkPartWriter<IN, BucketId>
- World
- tests/assigners.rs
- fs_path.rs
- Field
- ReaderRegistrationEvent
- tests/data.rs
- TrackingHandle
- org.apache.flink.table.data.RowData
- Class
- NamedFileSystem
- T
- arc
- Utf8Reader
- test_architecture.py
- gen_ser_cases.py
- Run
- sql/src/types.rs
- change_batch.rs
- NativeAllowanceTests
- ForeignStatus
- CsvError
- tests.rs
- CountingFileSystem
- DateTimeBucketAssigner<T>
- Charset
- Kafka connector
- SourceError
- operator_stream_state_handle.rs
- fs_path_corpus.rs
- tests/builder.rs
- tests/reader_options.rs
- object_identifier.rs
- unescape_java
- parser.rs
- tests/job_dir.rs
- ConfigOption<T>
- FutureError
- CheckpointedPosition
- CheckLauncherTests
- S
- block.rs
- ReadableAdapter<'_, C>
- PanicHandle
- Connector contracts
- btreeset
- File connector
- RecordingReaderContext
- PhysicalStateHandleId
- DeserRun
- ConfigError
- CSV format
- Plan
- PanicExecutor
- tests/date_time_bucket_assigner.rs
- SQL front end
- Class
- BackchannelFactory<TransactionFinished>
- OpenPart<W>
- decoder.rs
- checkpoint_options.rs
- format_items
- .create_writer
- koral
- Current implementation support
- SplitEnumerator
- duration
- Fault
- RecordingFs
- DocumentationPolicyTests

## God Nodes (most connected - your core abstractions)
1. `SinkError` - 200 edges
2. `OperatorId` - 160 edges
3. `FileSourceSplit` - 159 edges
4. `CompletableFuture` - 159 edges
5. `ConfigOption` - 157 edges
6. `Configuration` - 153 edges
7. `SimpleVersionedSerializer` - 134 edges
8. `SourceError` - 134 edges
9. `TopicPartition` - 130 edges
10. `CheckpointException` - 119 edges

## Surprising Connections (you probably didn't know these)
- `How the port is checked` --references--> `S()`  [INFERRED]
  crates/format-csv/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `Registering a connector` --references--> `S()`  [INFERRED]
  crates/koral/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `Tests` --references--> `F()`  [INFERRED]
  crates/connector-files/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `Table connector tests` --references--> `S()`  [INFERRED]
  crates/connector-kafka/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `Table connector tests` --references--> `D()`  [INFERRED]
  crates/connector-kafka/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py

## Import Cycles
- 1-file cycle: `crates/koral/tests/support/mod.rs -> crates/koral/tests/support/mod.rs`
- 1-file cycle: `crates/runtime/src/streamrecord.rs -> crates/runtime/src/streamrecord.rs`
- 1-file cycle: `crates/runtime/src/watermarkstatus.rs -> crates/runtime/src/watermarkstatus.rs`
- 2-file cycle: `crates/runtime/src/checkpointing/async_checkpoint.rs -> crates/runtime/src/checkpointing/subtask.rs -> crates/runtime/src/checkpointing/async_checkpoint.rs`
- 2-file cycle: `crates/connector-files/src/util/mod.rs -> crates/connector-files/src/util/result_iterators.rs -> crates/connector-files/src/util/mod.rs`
- 2-file cycle: `crates/connector-files/src/reader/bulk_format.rs -> crates/connector-files/src/util/mod.rs -> crates/connector-files/src/reader/bulk_format.rs`
- 2-file cycle: `crates/connector-kafka/src/reader/source_reader.rs -> crates/connector-kafka/src/source/kafka_source.rs -> crates/connector-kafka/src/reader/source_reader.rs`
- 2-file cycle: `crates/connector-kafka/src/source/builder.rs -> crates/connector-kafka/src/source/kafka_source.rs -> crates/connector-kafka/src/source/builder.rs`
- 2-file cycle: `crates/connector-kafka/src/sink/kafka_writer_state.rs -> crates/connector-kafka/src/sink/transaction_ownership.rs -> crates/connector-kafka/src/sink/kafka_writer_state.rs`
- 2-file cycle: `crates/connector-kafka/src/sink/kafka_sink.rs -> crates/connector-kafka/src/sink/kafka_sink_builder.rs -> crates/connector-kafka/src/sink/kafka_sink.rs`
- 2-file cycle: `crates/connector-kafka/src/sink/kafka_sink.rs -> crates/connector-kafka/src/sink/mod.rs -> crates/connector-kafka/src/sink/kafka_sink.rs`
- 2-file cycle: `crates/connector-kafka/src/sink/mod.rs -> crates/connector-kafka/src/sink/transaction_ownership.rs -> crates/connector-kafka/src/sink/mod.rs`
- 2-file cycle: `crates/connector-kafka/src/sink/backchannel.rs -> crates/connector-kafka/src/sink/mod.rs -> crates/connector-kafka/src/sink/backchannel.rs`
- 2-file cycle: `crates/connector-kafka/src/sink/exactly_once_kafka_writer.rs -> crates/connector-kafka/src/sink/mod.rs -> crates/connector-kafka/src/sink/exactly_once_kafka_writer.rs`
- 2-file cycle: `crates/connector-kafka/src/sink/mod.rs -> crates/connector-kafka/src/sink/producer_pool.rs -> crates/connector-kafka/src/sink/mod.rs`
- 2-file cycle: `crates/koral/src/engine.rs -> crates/koral/src/runner.rs -> crates/koral/src/engine.rs`
- 2-file cycle: `crates/runtime/src/source/output.rs -> crates/runtime/src/source/timestamps.rs -> crates/runtime/src/source/output.rs`
- 2-file cycle: `crates/runtime/src/checkpoint/plan.rs -> crates/runtime/src/checkpoint/restore.rs -> crates/runtime/src/checkpoint/plan.rs`
- 2-file cycle: `crates/runtime/src/core/metadata_output_stream.rs -> crates/runtime/src/state/storage.rs -> crates/runtime/src/core/metadata_output_stream.rs`
- 2-file cycle: `crates/runtime/src/state/filesystem.rs -> crates/runtime/src/state/storage.rs -> crates/runtime/src/state/filesystem.rs`

## Communities (313 total, 49 thin omitted)

### Community 0 - "sink_operators.rs"
Cohesion: 0.08
Nodes (47): already_committed_counts_as_committed(), barrier_after_end_of_input_emits_nothing(), barrier_flushes_then_emits_summary_and_committables(), batch(), checkpoint_with_missing_subtask_is_not_committed(), committable(), committable_before_its_summary_is_rejected(), committer_context_closes_the_committer_when_recommit_fails() (+39 more)

### Community 1 - "DynamicTableSource"
Cohesion: 0.03
Nodes (48): NoSourceContext, BoundedMode, GroupOffsets, Latest, SpecificOffsets, Timestamp, Unbounded, BoundedOptions (+40 more)

### Community 2 - "DynamicTableFactoryContext"
Cohesion: 0.03
Nodes (72): KafkaDynamicTableFactory, kind_of(), kind_short(), registry(), registry_with(), row_text(), StubCodec, StubFormat (+64 more)

### Community 3 - "coordination_recreate_tests.rs"
Cohesion: 0.10
Nodes (27): a_blocking_replay_does_not_block_close(), a_failing_inner_provider_fails_the_job(), a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed(), a_panicking_inner_provider_fails_the_job(), a_panicking_replayed_call_fails_the_job(), a_panicking_reset_fails_the_job(), a_quiesce_that_wins_suppresses_a_later_failure(), a_replayed_checkpoint_callback_can_reenter_the_wrapper() (+19 more)

### Community 4 - "source/tracker.rs"
Cohesion: 0.11
Nodes (11): SplitsAssignment, add_split_assignment(), corrupt(), i32_field(), read_i32(), remove_from_assignment(), SourceCoordinatorSerdeUtils, .CURRENT_VERSION (+3 more)

### Community 6 - "coordinator_tests.rs"
Cohesion: 0.05
Nodes (51): context_assigns_splits_from_an_external_thread(), context_assigns_splits_from_the_coordinator_thread(), context_async_error_after_close_does_not_fail_the_job(), context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator(), context_recovers_after_a_panic_while_holding_the_state_lock(), context_registers_readers_and_sends_them_to_the_enumerator(), context_rejects_attemptless_events_when_attempts_are_supported(), context_rejects_splits_for_an_unregistered_reader() (+43 more)

### Community 7 - "WatermarkOutputMultiplexer"
Cohesion: 0.07
Nodes (18): AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, CombinedWatermarkStatus, DeferredOutput, IdlenessState, Active, Idle, Unknown (+10 more)

### Community 8 - "SourceCoordinatorContext<S>"
Cohesion: 0.08
Nodes (6): ContextState<S>, CoordinatorState, SourceCoordinator<S, C, R>, SourceCoordinatorContext<S>, write_checkpoint_bytes(), SplitAssignmentTracker

### Community 9 - "broker_sink_fault.rs"
Cohesion: 0.07
Nodes (41): KafkaCommittable, KafkaCommittableSerializer, test_committable_ser_de(), the_layout_is_the_epoch_then_the_producer_id_then_the_id(), a_broker_restart_between_precommit_and_commit_loses_nothing(), a_commit_while_the_broker_is_down_is_retried(), a_committable_of_a_transaction_that_was_taken_over_fails_with_a_known_reason(), a_restore_aborts_only_the_transactions_after_the_restored_checkpoint() (+33 more)

### Community 10 - "future"
Cohesion: 0.07
Nodes (7): Reenter, Batch, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split, RecordsWithSplitIds

### Community 11 - "row_data.rs"
Cohesion: 0.05
Nodes (33): convert_type(), CsvToRowDataConverters, illegal_argument(), is_boolean(), is_number(), is_string(), NodeConverter, validate_arity() (+25 more)

### Community 12 - "OperatorId"
Cohesion: 0.02
Nodes (70): SOURCE_OP, SourceVertex, SinkVertex, SourceVertex, ChainTask, ChainVertex, COMMITTER_OPERATOR, RecordedFailures (+62 more)

### Community 13 - "TestSplit"
Cohesion: 0.05
Nodes (20): MockSplitEnumerator, read_i32(), TestCheckpointSerializer, splits_assignment(), TestSplit, TestSplitSerializer, TestReader, ReaderAction (+12 more)

### Community 14 - "tests/context.rs"
Cohesion: 0.07
Nodes (15): DefaultsEnumeratorContext, enumerator_assign_split_delegates_to_assign_splits(), enumerator_context_routes_events_no_more_splits_and_registrations(), enumerator_coordinator_thread_and_backlog_routing(), enumerator_processing_backlog_default_is_unsupported(), NonCloneSplit, reader_context_current_parallelism_default_is_unsupported(), reader_context_emit_watermark_default_is_unsupported() (+7 more)

### Community 15 - "FileSourceSplit"
Cohesion: 0.03
Nodes (41): SplitEnumeratorContext, SplitSerializer, FileSplitAssigner, FileSplitAssignerProvider, SimpleSplitAssigner, FileEnumerator, FileEnumeratorProvider, ContinuousFileSplitEnumerator (+33 more)

### Community 16 - "flink_ported.rs"
Cohesion: 0.04
Nodes (103): CsvReaderFormat, open_dyn_part(), a_failing_has_next_is_not_ignored_when_parse_errors_are_ignored(), a_null_literal_longer_than_the_encoder_buffer_is_an_io_error(), a_value_of_the_wrong_class_is_a_panic_not_an_io_error(), all_options(), all_options_with(), an_array_without_an_element_separator_is_an_io_error() (+95 more)

### Community 17 - "checkpoint_coordinator.rs"
Cohesion: 0.03
Nodes (127): OperatorCoordinatorCheckpointContext, TestExecutor, TestTimer, a_checkpoint_expires_when_the_canceller_fires(), a_completed_checkpoint_is_stored_before_the_committing_tasks_are_notified(), a_completed_checkpoint_reports_the_store_subsumed_id_to_the_committing_tasks(), a_completed_checkpoint_subsumes_older_pending_checkpoints(), a_completion_callback_may_reenter_the_coordinator() (+119 more)

### Community 18 - "sink_support/mod.rs"
Cohesion: 0.02
Nodes (36): cast_to_local_recoverable(), LOCAL_RECOVERABLE_MAGIC_NUMBER, LOCAL_RECOVERABLE_SERIALIZER_VERSION, LocalCommitter, LocalRecoverable, .SERIALIZER_VERSION, LocalRecoverableFsDataOutputStream, LocalRecoverableSerializer (+28 more)

### Community 19 - "connector-base/src/test_utils/mod.rs"
Cohesion: 0.03
Nodes (42): Batch, bounded(), ControlledPermit, ControlledRateLimiter, ControlledRateLimiterStrategy, CustomEvent, DEADLINE, Event (+34 more)

### Community 20 - "provider_tests.rs"
Cohesion: 0.11
Nodes (17): CoordinatorExecutorFactory, ScheduledExecutorFactory, ExecutorNotifier, ScheduledExecutor, Harness, harness(), NUM_SUBTASKS, OPERATOR_NAME (+9 more)

### Community 21 - "ReadableConfig"
Cohesion: 0.02
Nodes (67): ResolvedCatalogTable, all_keys(), all_keys_expanded(), Arc<dyn DecodingFormatFactory<I>>, Arc<dyn EncodingFormatFactory<I>>, AsFactory, check_watermark_options(), CONNECTOR (+59 more)

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "T"
Cohesion: 0.06
Nodes (6): DelegatingConfiguration, ParseValue, TypedConfigOptionBuilder<T>, AscendingTimestampsWatermarks<T>, BoundedOutOfOrdernessWatermarks<T>, T

### Community 24 - "SinkError"
Cohesion: 0.04
Nodes (14): SinkError, SinkWriter, WriterInit, Writer, ChangeBatchFileWriter, BatchKafkaWriter<IN>, KafkaWriter<IN>, PrecommittingStatefulSinkWriter (+6 more)

### Community 25 - "source_operator.rs"
Cohesion: 0.11
Nodes (31): a_finished_operator_does_not_transition_to_drained(), a_reader_that_rejects_an_abort_notification_fails_the_operator(), a_split_state_update_failure_is_returned(), add_splits_after_stop_before_first_emit_queues_without_panic(), add_splits_event_reaches_the_reader_and_the_snapshot(), an_unrestored_empty_context_starts_with_no_splits(), availability_ready(), close_delegates_to_the_reader() (+23 more)

### Community 26 - "runner.rs"
Cohesion: 0.08
Nodes (26): parse(), run(), run_until_signalled(), run_with_stop(), RunCommand, stop_on_signals(), USAGE, Engine (+18 more)

### Community 27 - "hashset"
Cohesion: 0.04
Nodes (34): ProducerControl, ErrorHandler, FetcherResult, FetchTask, FetchTask<E>, FinishedHook, Inner, native_call() (+26 more)

### Community 28 - "Interface contracts"
Cohesion: 0.11
Nodes (18): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 4. Connectors and the engine, 5. Record formats and connector transport (+10 more)

### Community 29 - "CommitRequest"
Cohesion: 0.03
Nodes (46): CommitRequest, CommitState, Committed, Failed, Received, Retry, Committer, CommitterInit (+38 more)

### Community 30 - "connector-files/src/lib.rs"
Cohesion: 0.04
Nodes (32): FileRecords, EmptyFormat, EmptyReader, BulkFormatReader, RecordIterator, NO_OFFSET, Closeable, do_with_cleanup_on_exception() (+24 more)

### Community 31 - "state/filesystem_checkpoint_storage.rs"
Cohesion: 0.05
Nodes (15): CHECKPOINT_DIR_PREFIX, checkpoint_directory_for_job(), CHECKPOINT_SHARED_STATE_DIR, CHECKPOINT_TASK_OWNED_STATE_DIR, create_checkpoint_directory(), DEFAULT_FILE_STATE_THRESHOLD, DEFAULT_WRITE_BUFFER_SIZE, FileSystemCheckpointStorage (+7 more)

### Community 32 - "factory_interfaces.rs"
Cohesion: 0.08
Nodes (15): erase(), context(), context_defaults_derive_from_the_catalog_table(), FakeContext, format_factories_pass_the_format_options_and_formats_get_the_row_type(), option_handles_expose_keys_fallbacks_defaults_and_prefix_maps(), option_handles_validate_values_like_get(), schema() (+7 more)

### Community 33 - "FileStateHandle"
Cohesion: 0.06
Nodes (7): FileStateHandle, FsCheckpointStateOutputStream, RelativeFileStateHandle, MemoryCheckpointOutputStream, MemoryCompletedCheckpointStorageLocation, MemoryMetadataOutputStream, random_handle_name()

### Community 34 - "file_sink_end_to_end.rs"
Cohesion: 0.08
Nodes (55): a_failed_commit_is_finished_by_the_restore_in_one_process(), a_kill_between_the_commit_and_the_notification_publishes_every_row_once(), a_kill_between_the_write_and_the_commit_publishes_every_row_once(), a_kill_in_the_middle_of_a_commit_is_finished_by_the_restore(), assert_killed_by_abort(), assert_published_once_after_a_kill_before_notification(), assert_restored_exactly_once_after_a_kill_before_commit(), child_commit_one_file_then_die() (+47 more)

### Community 35 - "Configuration"
Cohesion: 0.03
Nodes (56): Configuration, FsDataInputStream, get_common_suffixes(), get_decompressor_suffix_for_file_name(), AdapterReader, AdapterReader<T>, BatchTracker, checked_down_cast() (+48 more)

### Community 36 - "SourceReader"
Cohesion: 0.11
Nodes (3): DatastreamWatermark, SourceReader, unsupported_operation()

### Community 37 - "FileSystem"
Cohesion: 0.02
Nodes (30): LocalBlockLocation, LocalDataInputStream, LocalFileStatus, regular_move_failure(), same_file(), BlockLocation, directly_supported_plugins(), dyn FileSystem (+22 more)

### Community 38 - "GenericRowData"
Cohesion: 0.04
Nodes (53): BulkWriter, BulkWriterFactory, texts(), BulkWriteError, Io, Json, Unchecked, CsvBulkWriter (+45 more)

### Community 39 - "tests/operator_state_backend.rs"
Cohesion: 0.04
Nodes (41): open_committer(), CheckpointedFunction, CheckpointFunctionError, CheckpointListener, FunctionSnapshotContext, StateInitializationContext, DefaultOperatorStateBackend, RawList (+33 more)

### Community 40 - "transactional_sink.rs"
Cohesion: 0.10
Nodes (32): checkpoint(), commit_all(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_counted_and_not_retried(), new_external(), NoContext, restored_writer_state_round_trips_buffered_rows_and_batch_identity() (+24 more)

### Community 41 - "src/coordination.rs"
Cohesion: 0.07
Nodes (17): Context, CoordinatorHandle, DeferrableCoordinator, DeferrableState, DrainGuard, InnerCoordinatorProvider, NamedCall, NO_CHECKPOINT (+9 more)

### Community 42 - "broker_enumerator.rs"
Cohesion: 0.07
Nodes (69): as_enum_state(), assert_in_any_order(), Context, counting_admin_factory(), create_enumerator(), create_enumerator_bounded(), create_enumerator_full(), create_enumerator_with() (+61 more)

### Community 43 - "checkpoint_metadata.rs"
Cohesion: 0.06
Nodes (95): BYTE_STREAM_STATE_HANDLE, decode_modified_utf8(), DeserializationContext, deserialize_coordinator_state(), deserialize_metadata(), deserialize_operator_state(), deserialize_operator_state_handle(), deserialize_properties() (+87 more)

### Community 44 - "Koral SQL contract"
Cohesion: 0.17
Nodes (12): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+4 more)

### Community 45 - "T"
Cohesion: 0.05
Nodes (33): WatermarkGenerator, T, clock_processing_time(), ProcessingTimeService, SharedDataOutput, SharedTimestampAssigner, SharedWatermarkOutput, SourceOutputWithWatermarks (+25 more)

### Community 46 - "Koral architecture"
Cohesion: 0.17
Nodes (12): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Flink layer map, Koral architecture, Module model (+4 more)

### Community 47 - "RowKind"
Cohesion: 0.05
Nodes (34): RowKind, Delete, Insert, UpdateAfter, UpdateBefore, UnsupportedRowKindByte, ALL, CASES (+26 more)

### Community 48 - "CheckpointStreamFactory"
Cohesion: 0.02
Nodes (31): FinalizedCheckpointMetadataFile, FsCheckpointMetadataOutputStream, FsCheckpointStorageLocation, external_pointer(), FsCheckpointStreamFactory, FsCompletedCheckpointStorageLocation, resolve_checkpoint_pointer(), CheckpointedStateScope (+23 more)

### Community 49 - "operator.rs"
Cohesion: 0.06
Nodes (18): AvailabilityFuture, AvailabilityState, DataInputStatus, EndOfData, EndOfInput, MoreAvailable, NothingAvailable, Stopped (+10 more)

### Community 50 - "source_operator_watermarks.rs"
Cohesion: 0.03
Nodes (33): RecordCollector, RecordCollector, CollectingOutput, NoopGateway, per_split_watermarks_behind_source_operator(), run_scenario(), SplitSerializer, Collector (+25 more)

### Community 51 - "CompletedCheckpointStore"
Cohesion: 0.02
Nodes (41): CheckpointsCleaner, CleanerState, DEFAULT_PARALLEL_MODE, Checkpoint, CompletedCheckpoint, CompletedCheckpointDiscardObject, DiscardObject, DiscardPhase (+33 more)

### Community 52 - "Watermark"
Cohesion: 0.04
Nodes (19): Watermark, .MAX_WATERMARK, WatermarkOutput, ReaderOutput, SourceOutput, Object, TestingWatermarkOutput, CollectingOutput<T> (+11 more)

### Community 53 - "ExecutionAttemptId"
Cohesion: 0.02
Nodes (28): SourceTask, SourceTask, COMMIT_RETRIES, context(), JobManagerTaskRestore, ExecutionAttemptId, ExecutionState, Canceled (+20 more)

### Community 54 - "README.md"
Cohesion: 0.19
Nodes (7): Koral agent instructions, Differences from Flink, Not ported, Table factory interfaces, Check the contracts, Koral, Project contracts

### Community 55 - "broker_initializers_subscribers.rs"
Cohesion: 0.06
Nodes (32): ENV, EMPTY_TOPIC3, ENV, env(), partition_set(), PATTERN_TOPIC, retriever(), test_committed_group_offsets_initializer() (+24 more)

### Community 57 - "CheckpointException"
Cohesion: 0.05
Nodes (17): CheckpointException, CheckpointMetaData, AsyncCheckpointRunnable, AsyncCheckpointState, Completed, Discarded, Running, COMPLETED (+9 more)

### Community 58 - "LocalFileSystem"
Cohesion: 0.09
Nodes (5): delete_file_or_directory(), LocalFileSystem, LocalFileSystemFactory, mkdirs_internal(), JobManagerCheckpointStorage

### Community 59 - "BucketWriter"
Cohesion: 0.05
Nodes (18): BucketWriter, OutputFileConfig, OutputFileConfigBuilder, .DEFAULT_PART_PREFIX, .DEFAULT_PART_SUFFIX, RollingPolicy, DefaultFileWriterBucketFactory, FileWriterBucketFactory (+10 more)

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.17
Nodes (20): after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription(), basics_fifo_capacity_and_empty_poll(), cancellation_returns_registration_and_drops_only_unqueued_owned_item(), cancelled_parked_or_signalled_putter_does_not_strand_another(), concurrent_empty_poll_subscription_race_never_loses_a_wake(), concurrent_producers_and_consumers_deliver_every_value_once() (+12 more)

### Community 62 - "SourceError"
Cohesion: 0.05
Nodes (8): CheckpointIdCounter, INITIAL_CHECKPOINT_ID, StandaloneCheckpointIdCounter, EndToEndCoordinator, EndToEndResets, FailingCounter, HolderCoordinator, OrderCounter

### Community 63 - "TestProcessingTimeService"
Cohesion: 0.10
Nodes (4): RecordingWatermarkOutput, TestClock, TestProcessingTimeService, TestTimerHandle

### Community 64 - "tests/checkpoint_storage_loader.rs"
Cohesion: 0.08
Nodes (36): CheckpointStorageFactory, config(), ConfigurableMock, configure_file_system_uses_cluster_config(), configure_job_manager_storage(), configure_job_manager_uses_cluster_config(), configured_checkpoint_directories_reject_what_flink_rejects(), CountingFileSystem (+28 more)

### Community 65 - "Flink port strategy"
Cohesion: 0.22
Nodes (9): Flink port strategy, How to port a unit, Next steps, Not ported, on purpose, Planned: one change per element, Rules, The strategy in one paragraph, What deviates from Flink, and why (+1 more)

### Community 67 - "tests/configuration.rs"
Cohesion: 0.03
Nodes (12): check_spec(), configuration_invalid_enum_message(), configuration_option_with_no_default(), configuration_parse_valid_enum(), configuration_parse_valid_enum_ignoring_case(), hostile_configuration_inputs_do_not_panic(), readable_writable_specs(), string_option() (+4 more)

### Community 68 - "option.rs"
Cohesion: 0.17
Nodes (8): CheckedFormat, ElementParse, FormatValue, ListConfigOptionBuilder, OptionBuilder, prefixed_fallback_keys_are_deprecated(), ScalarParse, TypedConfigOptionBuilder

### Community 69 - "file_source.rs"
Cohesion: 0.11
Nodes (21): a_bounded_source_assigns_the_files_it_found_and_then_signals_no_more_splits(), a_continuous_source_starts_with_the_files_found_and_discovers_new_ones(), a_file_enumerator_provider_creates_independent_enumerators(), a_reader_needs_a_tokio_runtime(), a_reader_runs_on_the_supplied_runtime(), a_restored_bounded_enumerator_assigns_the_checkpointed_splits(), a_restored_enumerator_continues_from_the_checkpoint(), a_source_is_bounded_unless_it_monitors_continuously() (+13 more)

### Community 70 - "kafka_source_end_to_end.rs"
Cohesion: 0.05
Nodes (42): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_record_exactly_once() (+34 more)

### Community 71 - "koral-connector-api"
Cohesion: 0.55
Nodes (11): koral, koral-connector-api, koral-connector-base, koral-connector-files, koral-connector-kafka, koral-format-csv, koral-plan, koral-runtime (+3 more)

### Community 72 - "connector-files/tests/support/mod.rs"
Cohesion: 0.11
Nodes (7): CloseTestingInputStream, lock(), PeriodicAction, SplitAssignmentState, TestingFileEnumerator, TestingSplitEnumeratorContext, TestingSplitEnumeratorContext<S>

### Community 75 - "source_operator_event_time.rs"
Cohesion: 0.11
Nodes (28): OperatorEventGateway, SourceOperator, CollectingDataOutput, DataOutputEvent, Assigner, NoopGateway, RecordingCommitter, source_operator() (+20 more)

### Community 76 - "tests/factory_util.rs"
Cohesion: 0.04
Nodes (68): DataType, create_table_factory_helper(), create_table_context(), create_table_sink(), create_table_sink_with_partition_keys(), create_table_source(), create_table_source_with_config(), identifier() (+60 more)

### Community 77 - "generator.rs"
Cohesion: 0.07
Nodes (25): Buffered, Bool, Double, Float, Int, Long, Null, Number (+17 more)

### Community 78 - "ConfigOption"
Cohesion: 0.04
Nodes (79): R, raw_value_from_option(), ReadableConfig, ReadableConfigOptions, ConfigOption, ConfigurationUtils, catch(), check_key_format() (+71 more)

### Community 79 - "Properties"
Cohesion: 0.06
Nodes (33): DeliveryGuarantee, AtLeastOnce, ExactlyOnce, None, a_prefix_of_64000_bytes_is_accepted(), a_prefix_of_more_than_64000_bytes_is_too_long(), assert_default_keys(), basic_builder() (+25 more)

### Community 80 - "PendingFileRecoverable"
Cohesion: 0.03
Nodes (35): RecoverableFsDataOutputStream, PendingFile, BulkBucketWriter, BulkPartWriter, BulkPartWriterFactory, InProgressFileRecoverable, InProgressFileWriter, PendingFileRecoverable (+27 more)

### Community 81 - "PartFileInfo"
Cohesion: 0.04
Nodes (22): EachBatchRollingPolicy, PartFileInfo, CheckpointRollingPolicy, DEFAULT_INACTIVITY_INTERVAL, DEFAULT_MAX_PART_SIZE, DEFAULT_ROLLOVER_INTERVAL, DefaultRollingPolicy, DefaultRollingPolicy<IN, BucketId> (+14 more)

### Community 82 - "StreamRecord<T>"
Cohesion: 0.20
Nodes (5): a_set_timestamp_survives_a_value_copy(), an_unset_timestamp_reads_as_no_timestamp(), copying_an_unset_timestamp_keeps_it_unset(), setting_and_erasing_a_timestamp_round_trips(), StreamRecord<T>

### Community 83 - "InputChannelInfo"
Cohesion: 0.06
Nodes (13): AbstractAlignedBarrierHandlerState, BarrierHandlerState, ChannelState, CheckpointableInput, CheckpointableTask, CheckpointBarrier, CollectingBarriers, Controller (+5 more)

### Community 84 - "flink_kafka_internal_producer.rs"
Cohesion: 0.03
Nodes (47): a_failure_to_open_the_serializer_is_cannot_initialize_schema(), AbortContext, ExactlyOnceKafkaWriter<IN>, failure(), get_transactional_producer(), INITIAL_CHECKPOINT_ID, is_fenced(), NamingContext (+39 more)

### Community 85 - "CsvSchema"
Cohesion: 0.04
Nodes (18): Column, ColumnType, Array, Boolean, Number, NumberOrString, String, StringOrLiteral (+10 more)

### Community 86 - "Handover"
Cohesion: 0.11
Nodes (14): ActivePut, Availability, Available, Handover, Handover<T>, Inner, Lifecycle, Producer (+6 more)

### Community 87 - "src/script.rs"
Cohesion: 0.10
Nodes (16): column_definition(), ColumnDefinition, create_table(), insert_select(), is_reserved(), join(), name(), option_map() (+8 more)

### Community 88 - "checkpoint_plan_calculator.rs"
Cohesion: 0.05
Nodes (51): ByteStreamStateHandle, a_failed_fulfill_precondition_does_not_poison_the_plan(), a_finished_task_fails_the_plan_when_after_finish_checkpointing_is_disabled(), a_non_running_task_fails_the_plan_for_every_vertex_kind(), a_non_running_task_fails_the_plan_for_every_vertex_kind_with_the_after_finish_flag_on(), a_panicking_plan_calculation_fails_the_future(), a_pointwise_edge_with_divisible_deficient_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_divisible_excess_producer_parallelism_triggers_by_range() (+43 more)

### Community 89 - "restore_vertex"
Cohesion: 0.08
Nodes (58): CheckpointStorage, a_restore_with_a_real_holder_resets_the_coordinator_on_its_thread(), coordinator_state_handle(), FailingMetadataAccess, FailingMetadataStorage, MetadataFailure, Error, Panic (+50 more)

### Community 90 - "sql/tests/support/mod.rs"
Cohesion: 0.09
Nodes (14): ConfigOptions, a_connector_that_is_only_a_sink_cannot_be_read(), Bounded, Connector, freeze(), PASSWORD, PATH, path() (+6 more)

### Community 91 - "connector-kafka/src/sink/mod.rs"
Cohesion: 0.06
Nodes (42): RowSerializer, Fixed, builder(), ConstantPartitioner, DEFAULT_TOPIC, KafkaRecordSerializationSchemaBuilder, KafkaRecordSerializationSchemaBuilder<IN>, KafkaRecordSerializationSchemaWrapper (+34 more)

### Community 92 - "DynamicTableSink"
Cohesion: 0.03
Nodes (35): NoSinkContext, Encoding, KafkaDynamicSink, NoSinkContext, Sink, ModelTableSink, NoProvider, NoSinkProvider (+27 more)

### Community 93 - "Parser"
Cohesion: 0.28
Nodes (4): Parser, units_to_string(), UriError, UriResult

### Community 94 - "CompletableFuture"
Cohesion: 0.03
Nodes (35): SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, ChainPlan, ChainPlanCalculator (+27 more)

### Community 95 - "TopicPartition"
Cohesion: 0.07
Nodes (21): Admin, AdminFactory, get_split_owner(), index_by_partition(), KafkaSourceEnumerator, lock(), PartitionChange, rdkafka_admin_factory() (+13 more)

### Community 96 - "flink_sink_differential.rs"
Cohesion: 0.04
Nodes (46): a_name_without_dashes_is_a_string_index_error(), a_subtask_that_is_not_a_number_is_a_number_format_error(), build_transactional_id(), extract_prefix(), extract_subtask_id(), parse_int(), separators(), substring() (+38 more)

### Community 98 - "transaction_coordinator_client.rs"
Cohesion: 0.06
Nodes (51): TransactionCoordinatorClient, a_broker_without_end_txn_is_a_failure_that_is_not_retried(), a_busy_coordinator_is_asked_again_until_it_is_done(), a_commit_sends_the_producer_id_and_epoch_of_the_committable(), a_coordinator_lookup_that_is_not_ready_is_asked_again(), a_coordinator_that_stays_busy_is_a_retriable_timeout_after_max_block(), a_negative_producer_id_or_epoch_is_refused_before_anything_is_sent(), an_unreachable_cluster_is_retriable() (+43 more)

### Community 99 - "Connector-base source infrastructure"
Cohesion: 0.25
Nodes (8): API and ownership, Connector-base source infrastructure, Integration gaps, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Test support, Upstream test mapping

### Community 100 - "super"
Cohesion: 0.05
Nodes (37): CheckpointTransaction, orders_by_checkpoint_then_transactional_id(), BatchConverter, BatchKafkaWriter, a_version_one_state_has_only_its_prefix(), collection_to_string(), KafkaWriterState, KafkaWriterStateSerializer (+29 more)

### Community 102 - "checkpoint_pending.rs"
Cohesion: 0.07
Nodes (63): ImmediateTimer, InlineExecutor, a_failing_metadata_write_stops_the_stream_there(), a_fully_finished_operator_state_rejects_put_state_and_coordinator_state(), a_non_null_subtask_state_is_stored_for_the_subtask(), a_null_subtask_state_leaves_the_operator_stateless(), a_panic_during_the_metadata_write_fails_the_promise(), a_panicking_canceller_does_not_skip_cleanup() (+55 more)

### Community 103 - "kafka_sink_end_to_end.rs"
Cohesion: 0.06
Nodes (40): a_bounded_job_commits_at_the_end_of_the_input(), a_job_without_a_restore_publishes_every_checkpoint_exactly_once(), a_restore_in_one_process_commits_the_checkpoint_and_aborts_the_rest(), a_second_os_process_after_a_broker_restart_between_the_checkpoint_and_the_restore(), a_second_os_process_after_the_committer_died_after_the_broker_applied_the_commit(), a_second_os_process_after_the_committer_died_before_the_commit_request(), a_second_os_process_commits_the_prepared_checkpoint_and_aborts_the_rest(), a_second_os_process_commits_the_transactions_of_two_outstanding_checkpoints() (+32 more)

### Community 104 - "KafkaPartitionSplit"
Cohesion: 0.04
Nodes (36): SplitSerializer, AssignmentStatus, Assigned, Unassigned, KafkaSourceEnumState, check_no_trailing_bytes(), CURRENT_VERSION, deserialize_version0() (+28 more)

### Community 105 - "io"
Cohesion: 0.03
Nodes (33): InputStatus, EndOfInput, MoreAvailable, NothingAvailable, SourceReaderContext, SourceSplit, FetcherErrors, SingleThreadFetcherManager (+25 more)

### Community 106 - "broker_sink_writer.rs"
Cohesion: 0.08
Nodes (44): ExactlyOnceKafkaWriter, KafkaSink, CONTEXT, BROKER, close_ignores_the_failure_of_the_records_it_aborts(), commit(), CONTEXT, eos_writer_with_transaction_id() (+36 more)

### Community 107 - "review_regressions.rs"
Cohesion: 0.08
Nodes (16): SplitsChange, Addition, Removal, SplitsChange<'_, S>, GatedBatch, GatedReader, isolated(), ReentrantReader (+8 more)

### Community 108 - "fetcher_support/mod.rs"
Cohesion: 0.04
Nodes (41): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_fetch_and_close_errors_preserve_first_and_suppressed_failures(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() (+33 more)

### Community 109 - "OffsetsInitializer"
Cohesion: 0.06
Nodes (20): committed_offsets(), committed_offsets_with(), earliest(), format_partitions(), latest(), LatestOffsetsInitializer, NoStoppingOffsetsInitializer, offsets() (+12 more)

### Community 110 - "connector-files/tests/reader.rs"
Cohesion: 0.06
Nodes (22): Base, FileSourceReader, FileSourceReader<T, SplitT>, FileSourceReaderHooks, FileSourceRecordEmitter, FileSourceRecordEmitter<T, SplitT>, FileSourceSplitState, a_checkpoint_restores_without_loss_or_duplicates() (+14 more)

### Community 111 - "sink_migration.rs"
Cohesion: 0.12
Nodes (22): RowWiseBucketWriter, SimpleStringEncoder, base(), BUCKET_ID, bucket_path(), bucket_writer(), copy_tree(), flink_written_snapshots_are_read_and_restored() (+14 more)

### Community 112 - "Runtime connector coordination"
Cohesion: 0.12
Nodes (16): Aligned checkpoint barriers, Checkpoint coordination, Commit semantics (Flink `CommittableManager`), Committer state, Coordinator contracts, Deliberately not ported, Dependencies, File-system checkpoint storage (+8 more)

### Community 114 - "SourceEvent"
Cohesion: 0.08
Nodes (3): SourceEvent, TestingReaderContext, SourceEventWrapper

### Community 115 - "broker_split_reader.rs"
Cohesion: 0.07
Nodes (53): COMMITTED_OFFSET, EARLIEST_OFFSET, is_valid_starting_marker(), is_valid_stopping_marker(), LATEST_OFFSET, MIGRATED, NO_STOPPING_OFFSET, verify_initial_offset() (+45 more)

### Community 116 - "reader/split_reader.rs"
Cohesion: 0.04
Nodes (39): PartitionOffsetsRetriever, PartitionOffsetsRetrieverImpl, CommitOffsetsTask, KafkaSourceFetcherManager, Manager, OffsetCommitter, Readers, client_error() (+31 more)

### Community 117 - "connector-base/tests/reader.rs"
Cohesion: 0.06
Nodes (46): values(), EndOfStreamAt, Fence, FirstPoll, FirstPoll<F>, flink_add_split_to_existing_fetcher(), flink_add_splits_initializes_state_and_hands_to_manager(), flink_all_fetchers_shutdown_with_leftover_queue_element_reports_more_available() (+38 more)

### Community 118 - "CollisionFs"
Cohesion: 0.04
Nodes (8): LocalFileOperations, CollisionFs, ExistsGuardFs, FailingDeleteFs, FailingMoveFs, NeverExistsFs, open_and_commit_pass_the_exact_expected_paths_and_mode(), RecordingArgsFs

### Community 119 - "admin.rs"
Cohesion: 0.06
Nodes (36): admin_client_config(), ADMIN_TIMEOUT, any_cause_is(), client_error(), ClientError, ClientErrorKind, Other, UnknownTopicOrPartition (+28 more)

### Community 120 - "rate_limit.rs"
Cohesion: 0.13
Nodes (9): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+1 more)

### Community 121 - "checkpoint_completed.rs"
Cohesion: 0.04
Nodes (40): can_subsume(), subsume(), CheckpointProperties, StreamStateHandle, a_failed_retry_does_not_discard_operator_state_handles_again(), a_failed_retry_does_not_discard_the_state_handles_again(), BlockingLocation, checkpoint_with() (+32 more)

### Community 122 - "tests/job.rs"
Cohesion: 0.12
Nodes (55): a_failed_run_names_the_last_checkpoint_it_completed(), a_failing_job_exits_nonzero_and_says_why_on_stderr(), a_missing_script_file_exits_nonzero(), a_relative_job_directory_runs_instead_of_panicking(), a_restore_path_that_is_not_a_checkpoint_of_the_job_exits_nonzero(), a_script_file_runs_through_the_engine_and_reports_its_checkpoint(), an_empty_job_directory_exits_nonzero_with_a_configuration_error(), args() (+47 more)

### Community 123 - "OperatorCoordinatorHolder"
Cohesion: 0.04
Nodes (20): EventQueue, OperatorAccess, OperatorAccessFactory, OperatorGateway, ReaderContext, TypedSourceStage, AcknowledgeCheckpointEvent, BlockedEvent (+12 more)

### Community 124 - "tests/binding.rs"
Cohesion: 0.07
Nodes (57): a_connector_cannot_serve_a_role_it_is_not_defined_for(), a_created_connector_must_have_the_capability_its_definition_declares(), a_declaration_does_not_print_secrets(), a_definition_needs_an_identifier(), a_malformed_additional_sensitive_keys_value_fails_at_freeze(), a_restored_plan_finds_a_changed_mapping_or_schema(), a_restored_plan_must_find_the_identity_it_was_made_with(), a_second_definition_of_one_connector_fails_at_construction() (+49 more)

### Community 125 - "RunError"
Cohesion: 0.07
Nodes (20): RunError, Binding, Checkpoint, Commit, Config, Internal, Ownership, Restore (+12 more)

### Community 126 - "file_source_end_to_end.rs"
Cohesion: 0.05
Nodes (32): a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_continuous_source_does_not_read_files_it_already_processed_again(), a_job_without_a_restore_reads_every_line_exactly_once(), a_restored_job_reads_every_line_exactly_once(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_line_exactly_once(), CHILD_DIR_ENV_VAR, child_phase_one() (+24 more)

### Community 127 - "tests/file_sink.rs"
Cohesion: 0.11
Nodes (14): a_bulk_format_sink_flushes_and_finishes_a_file_when_it_closes_it(), a_bulk_part_writer_cannot_be_paused(), a_new_bucket_assigner_is_refused_only_after_a_customized_bucket_factory(), a_row_format_sink_writes_commits_and_restores_through_serialized_state(), a_write_to_a_part_file_after_it_was_closed_fails(), base(), bulk_builder(), file_contents() (+6 more)

### Community 128 - "table_bridge.rs"
Cohesion: 0.16
Nodes (22): change_batch_of_row(), a_null_in_a_not_null_column_is_refused_by_the_change_batch(), a_sink_writes_each_transition_in_change_order_with_the_kind_it_implies(), a_source_row_becomes_one_change_by_its_kind(), a_transition_without_images_is_refused_by_the_change_batch_so_the_sink_never_sees_one(), an_empty_batch_has_the_table_schema_and_no_rows(), every_type(), Fields (+14 more)

### Community 129 - "tests/executor_notifier.rs"
Cohesion: 0.13
Nodes (15): Delivered, ErrorDelivery, flink_basic_result_runs_callable_on_worker_and_handler_on_notify(), flink_exception_in_callable_is_delivered_to_the_handler(), flink_handler_panic_while_handling_a_result_reaches_the_notify_executor(), flink_handler_panic_while_handling_an_error_reaches_the_notify_executor(), flink_periodic_callable_errors_are_delivered_and_later_ticks_continue(), flink_periodic_registration_preserves_initial_delay_and_period() (+7 more)

### Community 130 - "checkpointed_input_gate.rs"
Cohesion: 0.09
Nodes (27): BufferOrEvent, CancelCheckpointMarker, CheckpointedInputGate, InputEvent, Barrier, Cancellation, EndOfPartition, InputGate (+19 more)

### Community 131 - "fs_local.rs"
Cohesion: 0.15
Nodes (17): a_directory_cannot_be_opened_for_reading(), a_directory_status_is_a_directory_without_a_trailing_slash(), a_file_status_describes_the_file(), a_file_uri_and_a_scheme_less_uri_resolve_to_the_local_file_system(), a_missing_file_is_not_found_with_flinks_message(), a_modification_time_before_1970_is_negative(), an_opened_stream_reads_seeks_and_reports_its_position(), block_locations_of_a_foreign_status_are_refused() (+9 more)

### Community 132 - "local_recoverable_writer.rs"
Cohesion: 0.06
Nodes (34): a_commit_whose_unlink_fails_is_completed_by_the_recovery(), cleanup_recoverable_state_never_deletes_the_staging_file(), close_with_no_data_still_commits_an_empty_file(), commit_after_normal_close_publishes_the_written_bytes(), commit_after_persist_includes_data_written_after_persist(), commit_after_recovery_completes_a_commit_interrupted_after_the_link(), commit_after_recovery_errors_on_a_shorter_staging_file(), commit_after_recovery_finishes_an_interrupted_commit() (+26 more)

### Community 133 - "sink/file_sink.rs"
Cohesion: 0.05
Nodes (20): ProcessingTimeService, F, FileCommitter, BucketsBuilder, BulkFormatBuilder, create_recoverable_writer(), DEFAULT_BUCKET_CHECK_INTERVAL, DefaultBulkFormatBuilder (+12 more)

### Community 134 - "uri.rs"
Cohesion: 0.14
Nodes (18): append_escape(), decode(), define_string(), is_iso_control(), is_space_char(), is_windows_root_dir(), join(), maybe_add_leading_dot() (+10 more)

### Community 135 - "transaction_abort_strategy.rs"
Cohesion: 0.08
Nodes (23): abort_transaction_of_subtask(), abort_transactions_with_prefix(), an_abort_that_fails_fails_the_strategy(), has_known_prefix(), INITIAL_CHECKPOINT_ID, listing_ignores_transactions_of_other_applications(), listing_test_downscale(), listing_test_downscale_with_intermediate_upscale() (+15 more)

### Community 136 - "ChangeBatch"
Cohesion: 0.13
Nodes (16): a_keyed_changelog_is_written_with_its_kinds_and_read_back_with_its_images(), a_restored_table_sink_commits_the_completed_checkpoint_once_and_aborts_the_rest(), Context, csv_batches(), csv_rows_travel_from_one_topic_to_another_projected_and_exactly_once(), kv_batch(), project(), read_source() (+8 more)

### Community 137 - "TestInProgressFileRecoverable"
Cohesion: 0.14
Nodes (4): InProgressWrapperSerializer, PendingWrapperSerializer, TestInProgressFileRecoverable, TestPendingFileRecoverable

### Community 138 - "tests/sink_writer.rs"
Cohesion: 0.12
Nodes (46): FileWriter, ManuallyTriggeredProcessingTimeService, Timer, a_bucket_check_interval_that_is_not_positive_is_refused(), a_pending_file_has_the_size_of_what_was_written(), a_restored_bucket_with_only_pending_files_is_kept_until_they_are_committables(), BUCKET_ID, bucket_is_removed_when_not_active() (+38 more)

### Community 139 - "CsvRowDataDeserializationSchemaBuilder"
Cohesion: 0.13
Nodes (7): CsvRowDataDeserializationSchemaBuilder, Feature, AllowTrailingComma, EmptyStringAsNull, FailOnMissingColumns, IgnoreTrailingUnmappable, TrimSpaces

### Community 140 - "runtime/src/options.rs"
Cohesion: 0.15
Nodes (7): check_at_least_minimal(), check_max_concurrent(), check_min_pause(), check_tolerable(), CheckpointConfig, duration_to_millis(), millis_to_duration()

### Community 141 - "StdFileSystem"
Cohesion: 0.05
Nodes (9): same_entry(), same_file(), StateInputStream, StdFileSystem, StdInputStream, StdOutputStream, ByteStateHandleInputStream, NoopStateInputStream (+1 more)

### Community 142 - "row_arrow.rs"
Cohesion: 0.07
Nodes (21): build(), Column, BigInt, Binary, Boolean, Date, Decimal, Double (+13 more)

### Community 143 - "externalized_snapshot_location.rs"
Cohesion: 0.05
Nodes (42): CheckpointStorageKind, ConfigurableCustom, Custom, FileSystem, JobManager, CheckpointStorageLoader, ConfigurableCheckpointStorage, FILE_SYSTEM_STORAGE_NAME (+34 more)

### Community 144 - "subtask_checkpoint_coordinator.rs"
Cohesion: 0.11
Nodes (43): a_chain_abort_error_still_notifies_the_state_manager(), a_chain_completion_error_still_notifies_the_state_manager(), a_deployed_as_finished_runnable_reports_finished_on_restore(), a_deployed_as_finished_runnable_skips_the_operator_loop(), a_stateless_snapshot_is_reported_as_none(), abort_barrier_does_not_lower_the_last_checkpoint_id(), abort_checkpoint_on_barrier_declines_and_broadcasts_marker(), abort_declines_before_aborting_the_chain() (+35 more)

### Community 145 - "config_values.rs"
Cohesion: 0.05
Nodes (5): remove_option_key(), remove_prefix_map(), StoredValue, enum_variants_string(), panic_message()

### Community 146 - "checkpoint_store.rs"
Cohesion: 0.19
Nodes (22): a_closed_cleaner_rejects_new_cleanups(), a_panicking_discard_completes_and_does_not_hang_close(), a_panicking_serial_discard_completes_and_does_not_hang_close(), a_panicking_subsumed_checkpoint_does_not_drop_the_others(), add_returns_the_subsumed_checkpoint_and_runs_post_cleanup(), adding_checkpoints_returns_the_latest(), an_executor_panic_after_the_increment_decrements_and_posts(), checkpoint() (+14 more)

### Community 147 - "checkpoint/mod.rs"
Cohesion: 0.03
Nodes (41): DEFAULT_MAX_QUEUED_REQUESTS, CheckpointFailureManager, EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE, FailJobCallback, UNKNOWN_CHECKPOINT_ID, UNLIMITED_TOLERABLE_FAILURE_NUMBER, CheckpointCoordinatorConfiguration, CheckpointCoordinatorConfigurationBuilder (+33 more)

### Community 148 - "checkpoint/coordinator.rs"
Cohesion: 0.03
Nodes (30): Clock, JOB_ID, JOB_ID, JOB_ID, JobContext, CheckpointCoordinator, CoordinatorInner, CoordinatorRestoreBehavior (+22 more)

### Community 149 - "tests/filesystem.rs"
Cohesion: 0.05
Nodes (27): a_create_failure_never_calls_delete_and_leaves_the_directory_alone(), a_failing_close_deletes_exactly_the_created_path_and_fails(), a_failing_sync_fails_close_and_get_handle(), a_write_at_or_above_threshold_flushes_immediately(), a_zero_threshold_always_produces_a_file(), allow_relative_paths_false_produces_an_absolute_file_handle(), an_inline_handles_name_is_the_full_would_be_path(), create_stream_gives_up_after_ten_attempts() (+19 more)

### Community 150 - "CheckpointTriggerRequest"
Cohesion: 0.08
Nodes (36): a_full_non_periodic_queue_rejects_the_new_request_without_completing_it(), a_minimum_pause_drop_is_returned_for_completion(), CheckpointTriggerRequest, decider(), FixedClock, NEXT_REQUEST_SEQUENCE, request(), RequestDecision (+28 more)

### Community 151 - "tests/session.rs"
Cohesion: 0.10
Nodes (38): a_column_selected_twice_is_refused_by_the_projection(), a_column_type_the_sink_does_not_have_is_a_schema_mismatch(), a_different_column_count_is_a_schema_mismatch(), a_duplicate_table_name_is_refused(), a_nullable_column_cannot_feed_a_not_null_column(), a_script_becomes_a_source_projection_sink_plan(), a_script_that_fails_leaves_the_catalog_as_it_was(), a_script_with_two_inserts_is_refused() (+30 more)

### Community 152 - "kafka_committer.rs"
Cohesion: 0.10
Nodes (25): TransactionFinished, a_committable_that_cannot_be_read_fails_the_attempt(), a_fenced_request_is_described_for_both_naming_strategies(), Calls, committer(), drain(), EPOCH, KafkaCommitter (+17 more)

### Community 153 - "CsvParser"
Cohesion: 0.14
Nodes (9): CsvParser, Token, EndArray, EndObject, FieldName, StartArray, StartObject, ValueNull (+1 more)

### Community 154 - "savepoint_restore_settings.rs"
Cohesion: 0.14
Nodes (3): explicit(), to_configuration_with_partial_settings(), to_configuration_writes_explicit_values()

### Community 156 - "table_support/mod.rs"
Cohesion: 0.09
Nodes (40): a_column_the_bridge_cannot_convert_is_refused_when_the_table_is_created(), a_copy_of_a_source_and_a_sink_is_the_same_table(), a_delete_is_refused_by_an_insert_only_sink_before_anything_is_sent(), a_failed_write_poisons_the_writer_for_every_later_call(), a_group_offsets_start_without_a_group_id_is_a_validation_error_not_a_panic(), a_key_prefix_requires_except_key_and_prefixed_fields(), a_minimal_table_becomes_a_source_with_flinks_defaults(), a_pooling_writer_is_creatable_without_transactions() (+32 more)

### Community 157 - "ProcessingTimeCallback"
Cohesion: 0.04
Nodes (29): ProcessingTimeCallback, TimerHandle, BucketInspection<IN>, NoHandle, NoClock, NoTimer, Clock, Timer (+21 more)

### Community 158 - "JavaError"
Cohesion: 0.07
Nodes (69): io_of(), GeneratorError, Io, base64_encode(), check_nano_of_day(), civil_from_days(), date_time_exception(), double_to_string() (+61 more)

### Community 159 - "operator_coordinator_holder.rs"
Cohesion: 0.14
Nodes (31): a_checkpoint_waits_for_pending_events_before_completing(), a_checkpoint_whose_gateways_were_reopened_fails(), a_coordinator_checkpoint_error_fails_the_result(), a_failed_attempt_fails_tracked_events_and_forwards_the_failure(), a_failing_pending_event_fails_the_checkpoint(), a_later_running_attempt_is_announced_to_the_coordinator(), a_partial_gateway_close_panics(), a_regressing_checkpoint_id_fails_the_checkpoint() (+23 more)

### Community 161 - "tests/filesystem_checkpoint_storage.rs"
Cohesion: 0.07
Nodes (18): a_directory_pointer_missing_metadata_names_the_file_and_tells_the_caller_to_use_it_directly(), a_relative_pointer_resolves_to_the_qualified_absolute_pointer(), checkpoint_id_zero_and_the_maximum_threshold_are_both_legal(), directory_layout_uses_the_exact_flink_names(), dispose_on_failure_is_idempotent_on_a_missing_directory(), dispose_on_failure_removes_the_whole_checkpoint_directory(), dispose_storage_location_refuses_non_empty_succeeds_once_empty_and_is_idempotent(), empty_pointer_error_text_is_pinned() (+10 more)

### Community 162 - "MemorySize"
Cohesion: 0.08
Nodes (15): decimal_digits(), leading_ascii_digits(), MemorySize, .MAX_VALUE, .ZERO, MemoryUnit, Bytes, GigaBytes (+7 more)

### Community 163 - "support/context.rs"
Cohesion: 0.17
Nodes (6): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, SplitEnumeratorContextExt, MockSplitEnumeratorContext, PeriodicCall

### Community 164 - "types/src/lib.rs"
Cohesion: 0.07
Nodes (20): AcceptedChange, BoundSchema, check_nulls(), EventClock, Invalid, Change, Nullability, Reference (+12 more)

### Community 165 - "FsOutputStream"
Cohesion: 0.06
Nodes (6): FsOutputStream, WriteMode, NoOverwrite, Overwrite, DeleteAlwaysFailsFs, RecordingDeleteFs

### Community 166 - "tests/split.rs"
Cohesion: 0.12
Nodes (34): PendingSplitsCheckpointSerializer, a_checkpoint_prints_its_splits_and_paths(), a_checkpoint_with_a_wrong_magic_number_is_refused(), a_position_of_no_offset_and_zero_records_is_no_position(), a_split_describes_a_region_of_a_file(), a_truncated_checkpoint_is_an_end_of_file(), assert_checkpoints_equal(), assert_splits_equal() (+26 more)

### Community 167 - "broker_source_reader.rs"
Cohesion: 0.14
Nodes (34): DeserializationSchema, KafkaValueOnlyDeserializationSchemaWrapper, KafkaSourceReader, consume_records(), env(), get_split(), get_splits(), Harness (+26 more)

### Community 168 - "format-csv/tests/row_schemas.rs"
Cohesion: 0.12
Nodes (15): GlobalConfiguration, .HIDDEN_CONTENT, .SENSITIVE_KEYS, both_decoders_read_every_message_alike(), both_encoders_write_every_row_alike(), config(), context(), MESSAGES (+7 more)

### Community 169 - "aligned_barrier_handler.rs"
Cohesion: 0.09
Nodes (28): a_cancellation_barrier_aborts_the_pending_checkpoint(), a_cancellation_for_a_completed_checkpoint_is_ignored(), a_cancellation_future_carries_the_typed_failure(), a_duplicate_barrier_on_one_channel_does_not_advance_the_alignment(), a_future_for_an_unstarted_checkpoint_panics(), a_late_barrier_for_a_completed_checkpoint_resumes_the_channel(), a_multi_channel_checkpoint_blocks_until_every_barrier_is_aligned(), a_multi_checkpoint_barrier_sequence_triggers_in_order() (+20 more)

### Community 170 - "standardcharsets"
Cohesion: 0.08
Nodes (6): Utf8StringRun, FormatRun, UnescapeRun, BigDecimalStringRun, DecimalRun, TimestampRun

### Community 171 - "text_line.rs"
Cohesion: 0.07
Nodes (16): TextLineInputFormat, .DEFAULT_CHARSET_NAME, a_carriage_return_line_feed_pair_across_the_read_size_is_one_terminator(), a_charset_name_that_is_not_supported_fails_with_the_name_as_java_does(), a_closed_reader_releases_its_stream_and_cannot_read(), a_multi_byte_character_across_the_read_size_is_decoded_whole(), a_simple_format_refuses_a_stream_that_does_not_start_at_zero(), an_unknown_character_set_fails_when_the_reader_is_created() (+8 more)

### Community 172 - "src/session.rs"
Cohesion: 0.18
Nodes (13): Catalog, CatalogTable, DEFAULT_CATALOG, DEFAULT_DATABASE, CreateTemporaryTable, InsertSelect, SelectColumn, Statement (+5 more)

### Community 173 - "broker_fault.rs"
Cohesion: 0.08
Nodes (39): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_completed_checkpoint_commits_its_offsets_to_the_broker(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates() (+31 more)

### Community 174 - "CharSource"
Cohesion: 0.12
Nodes (12): Bootstrapper, conversion_error(), Encoding, Utf16, Utf32, Utf8, open_stream(), Utf16Reader (+4 more)

### Community 175 - "CsvGenerator<W>"
Cohesion: 0.18
Nodes (6): CsvGenerator<W>, Java, illegal_surrogate(), Result, units(), Utf8Writer<W>

### Community 176 - "SystemClock"
Cohesion: 0.11
Nodes (11): random_uuid_string(), relative_nanos(), RELATIVE_ORIGIN, SystemClock, end_to_end_latency(), env_number(), micros_now(), report() (+3 more)

### Community 177 - "ChangelogMode"
Cohesion: 0.03
Nodes (64): EngineBuilder, V1, BindingIdentity, BindingRegistry, BindingRegistryBuilder, capability_mismatch(), check_identity(), ConfigurationFingerprint (+56 more)

### Community 178 - "committable_serializer.rs"
Cohesion: 0.08
Nodes (42): CollectorError, DuplicateSummary, IncompleteBatch, RetriesExhausted, TooManyCommittables, UnknownCheckpoint, UnknownSubtask, CommittableMessage (+34 more)

### Community 179 - "tests/script.rs"
Cohesion: 0.11
Nodes (28): parse_script(), a_clause_that_is_not_looked_at_is_not_dropped(), a_duplicate_option_key_is_refused_by_name(), a_large_table_is_checked_in_linear_time(), a_script_splits_into_its_statements_in_order(), a_syntax_error_names_the_position_not_the_text(), aliases_qualifiers_and_quoted_names(), column() (+20 more)

### Community 180 - "ValueKind"
Cohesion: 0.11
Nodes (15): ConfigValue, Map, Scalar, ValueKind, Boolean, Double, Duration, Enum (+7 more)

### Community 182 - "fs/mod.rs"
Cohesion: 0.12
Nodes (5): compare_ignoring_case(), compare_optional(), compare_utf16(), Uri, CountingFactory

### Community 183 - "fs_write.rs"
Cohesion: 0.15
Nodes (32): a_recoverable_of_another_writer_is_refused(), close_with_no_data(), commit_after_normal_close(), commit_after_persist(), commit_after_recovery(), concurrent_mkdirs(), create_without_overwrite_refuses_an_existing_file(), creating_file_in_current_directory_with_relative_path() (+24 more)

### Community 184 - "sink_serializers.rs"
Cohesion: 0.07
Nodes (23): FileSinkCommittable, a_failure_of_the_file_committer_is_returned(), assert_bucket_state_equals(), assert_committable_equals(), cleanup_in_progress_files(), commit_multiple(), commit_pending_file(), committable_round_trip() (+15 more)

### Community 185 - "DiffGen"
Cohesion: 0.15
Nodes (3): DiffGen, FakeRetriever, Thrower

### Community 187 - "CsvError"
Cohesion: 0.17
Nodes (4): CsvDecoder, finish(), Utf8Reader, Location

### Community 188 - "CheckpointFailureReason"
Cohesion: 0.06
Nodes (27): CheckpointFailureReason, .ALL, BlockingOutputExist, ChannelStateSharedStreamException, CheckpointAsyncException, CheckpointCoordinatorShutdown, CheckpointCoordinatorSuspend, CheckpointDeclined (+19 more)

### Community 189 - "RecordingFs"
Cohesion: 0.09
Nodes (3): FailingCloseFs, FirstPosFailsFs, RecordingFs

### Community 190 - "Path"
Cohesion: 0.09
Nodes (9): DataOutputSerializer, check_path_arg(), has_windows_drive(), io::Error, Path, PathError, resolve(), build_server_uri() (+1 more)

### Community 191 - "ToConfigString"
Cohesion: 0.09
Nodes (14): bool, Duration, f32, f64, format_java_number(), i32, i64, java_double_to_string() (+6 more)

### Community 193 - "process_restart.rs"
Cohesion: 0.03
Nodes (29): OperatorSubtaskState, TaskStateSnapshot, OperatorStreamStateHandle, subtask_state_bytes(), subtask_state_bytes(), operator_subtask_state(), subtask_state_bytes(), a_fresh_set_of_objects_restores_a_real_checkpoint_from_an_explicit_path() (+21 more)

### Community 194 - "RowCodec"
Cohesion: 0.09
Nodes (16): BridgeError, check_topic_hashes(), OffsetIdentity, RecordIdentity, RecordIdentityMapper, rows_of_change_batch(), topic_hash(), a_null_value_row_is_an_error_without_upsert_and_a_delete_with_it() (+8 more)

### Community 195 - "checkpoints_load_and_validate.rs"
Cohesion: 0.17
Nodes (28): CheckpointMetadata, load_and_validate_checkpoint(), a_byte_flip_and_truncation_sweep_never_panics_with_an_unexpected_message(), a_changed_max_parallelism_is_accepted_when_the_vertex_can_rescale(), a_corrupt_metadata_file_is_a_clean_error_not_a_panic(), a_later_vertex_claiming_the_same_operator_id_overwrites_the_earlier_one(), a_mapped_coordinator_only_state_is_kept(), a_mapped_fully_finished_operator_is_kept_intact() (+20 more)

### Community 196 - "Parser"
Cohesion: 0.28
Nodes (3): Parser, UriError, UriResult

### Community 198 - "ConfigOption<T>"
Cohesion: 0.13
Nodes (3): ConfigOption<T>, ListConfigOptionBuilder<E>, display_list()

### Community 199 - "SimpleVersionedSerializer"
Cohesion: 0.06
Nodes (20): DataInputDeserializer, read_i32(), SimpleVersionedSerialization, SimpleVersionedSerializer, TestStringSerializer, VERSION, FileSinkCommittableSerializer, .MAGIC_NUMBER (+12 more)

### Community 200 - "ListSplit"
Cohesion: 0.05
Nodes (20): AssignedSerializer, EnumState, Event, Prepare, Read, SourceNotified, Write, WriterCreated (+12 more)

### Community 201 - "tests/metadata_output_stream.rs"
Cohesion: 0.09
Nodes (11): an_empty_stream_still_creates_a_file_and_handle(), constructing_over_an_existing_target_is_rejected(), dropping_without_finalizing_leaves_the_target_absent_and_the_staging_file_in_place(), exclusive_checkpoint_dir_returns_the_constructor_argument(), FailingCloseOutputStream, FirstPosFailsOutputStream, NoExclusiveDirStream, std_fs() (+3 more)

### Community 202 - "BigDecimal"
Cohesion: 0.06
Nodes (16): ArithmeticError, BIG_INTEGER_MAX_POWER_TEN, BigDecimal, character_digit(), DIGIT_BLOCKS, increment(), NumberFormatError, parse_exponent() (+8 more)

### Community 203 - "SinkDiffGen"
Cohesion: 0.08
Nodes (7): Native split fetchers, Ctx, NamingCtx, Range, Sc, SinkDiffGen, KafkaPartitioner<String>

### Community 204 - "Expected"
Cohesion: 0.11
Nodes (20): Accessor, Boolean, Bytes, Double, Float, Int, accessor_key(), Long (+12 more)

### Community 205 - "ZoneId"
Cohesion: 0.18
Nodes (9): date_time_exception(), NOT_IN_JAVA, offset_id(), Rules, Fixed, Region, ZoneId, ZoneIdError (+1 more)

### Community 206 - "random"
Cohesion: 0.13
Nodes (10): main(), hx(), main(), main(), case(), config(), hexunits(), main() (+2 more)

### Community 207 - "state/mod.rs"
Cohesion: 0.11
Nodes (37): MAX_FILE_STATE_THRESHOLD, OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION, push_string(), push_u16_len(), read_operator_backend_serialization_proxy(), read_operator_backend_serialization_proxy_header(), read_string(), read_u16_len() (+29 more)

### Community 208 - "Item"
Cohesion: 0.18
Nodes (17): DateTimeFormatter, illegal(), Item, Fraction, Literal, Offset, Optional, Pad (+9 more)

### Community 210 - "concurrent.rs"
Cohesion: 0.29
Nodes (5): Callback, Inner, State, Pending, Ready

### Community 212 - "CompletableFuture<T>"
Cohesion: 0.36
Nodes (4): CompletableFuture<T>, Failed, panic_message(), F

### Community 213 - "Broker"
Cohesion: 0.07
Nodes (12): Broker, CONTAINER_LABEL, CONTAINER_PREFIX, DrainedRecord, free_port(), IMAGE, podman(), podman_ok() (+4 more)

### Community 214 - "source_output.rs"
Cohesion: 0.18
Nodes (9): delegates_watermarks_idleness_and_periodic_emission(), EmitEventTimestamp, events_are_before_watermarks(), OutputSequence, RecordTimestampAssigner, sequence_output(), SequenceWatermarkOutput, shared() (+1 more)

### Community 215 - "SqlError"
Cohesion: 0.12
Nodes (14): SqlError, DuplicateColumn, DuplicateOption, DuplicateTable, InvalidOption, MultipleInserts, NoInsert, Plan (+6 more)

### Community 216 - "config/time.rs"
Cohesion: 0.13
Nodes (18): duration_overflow(), NANOS_PER_SECOND, nanos_per_unit(), parse_iso_component(), parse_iso_duration(), parse_iso_number(), parse_iso_total_nanos(), parse_unit() (+10 more)

### Community 218 - "pathbuf"
Cohesion: 0.11
Nodes (17): OwnershipError, CorruptIdentity, ForeignCheckpoint, GenerationExhausted, Io, MissingPlanRecord, NoCheckpoint, Owned (+9 more)

### Community 220 - "LogicalType"
Cohesion: 0.05
Nodes (36): arrow_type(), chain(), deserialization_matches_flink(), dump(), hex_units(), logical(), normalize(), run() (+28 more)

### Community 221 - "E"
Cohesion: 0.13
Nodes (3): MutableRecordAndPosition<E>, RecordAndPosition<E>, .NO_OFFSET

### Community 222 - "T"
Cohesion: 0.05
Nodes (34): Collector, KafkaValueOnlyDeserializationSchemaWrapper<T>, KafkaRecordEmitter<T>, SourceOutputWrapper<'_, T>, a_channel_exists_until_both_ends_are_closed_and_a_duplicate_does_not_keep_it(), BackchannelFactory, BackchannelFactory<T>, BackchannelImpl (+26 more)

### Community 223 - "source/coordinator.rs"
Cohesion: 0.07
Nodes (17): Source, CoordinatorExecutor, ContextState, ErrorHandlingExecutor, FailureSink, SourceCoordinator, SourceCoordinatorContext, CoordinatorServices (+9 more)

### Community 224 - "tests/enumerate.rs"
Cohesion: 0.05
Nodes (43): a_custom_file_filter_decides_what_is_enumerated(), a_directory_that_cannot_be_listed_fails_the_enumeration(), a_local_directory_is_enumerated_with_real_metadata(), a_path_that_does_not_exist_is_an_error(), create_enumerator(), enumerate(), Kind, BlockSplitting (+35 more)

### Community 225 - "src/time.rs"
Cohesion: 0.07
Nodes (12): LoopExecutor, LoopTimer, Periodic, Queued, ServiceInner, State, Cancelled, Created (+4 more)

### Community 227 - "concurrent_helpers.rs"
Cohesion: 0.16
Nodes (3): all_of(), all_of_fails_after_a_success_even_when_another_input_fails(), all_of_preserves_input_order_and_fails_on_the_first_error()

### Community 228 - "kafka_passthrough.rs"
Cohesion: 0.14
Nodes (23): builtin_engine(), a_sink_that_needs_a_transactional_prefix_is_refused_at_planning(), an_unknown_connector_still_fails_binding(), SCRIPT, the_built_in_engine_binds_a_kafka_passthrough(), a_bounded_passthrough_writes_exactly_the_projected_columns_once(), a_job_killed_between_checkpoints_restores_without_loss_or_duplicates(), an_empty_bounded_source_finishes_and_writes_nothing() (+15 more)

### Community 229 - "tests/checkpoint_config.rs"
Cohesion: 0.23
Nodes (10): configuration(), configure_applies_the_checkpoint_directory(), configure_reports_invalid_values_without_panicking(), externalized_retention_row(), hostile_values_never_panic(), panic_text(), Spec, spec_rows_are_not_overridden_when_unset() (+2 more)

### Community 230 - "DataOutputSerializer"
Cohesion: 0.20
Nodes (4): DataInputDeserializer<'a>, eof(), HIGH_BIT, invalid()

### Community 231 - "PendingSplitsCheckpoint"
Cohesion: 0.13
Nodes (10): Cursor, Cursor<'a>, length_field(), PendingSplitsCheckpoint, PendingSplitsCheckpoint<SplitT>, PendingSplitsCheckpointSerializer<SplitT>, VERSION, VERSION_1_MAGIC_NUMBER (+2 more)

### Community 234 - "BulkPartWriter<IN, BucketId>"
Cohesion: 0.20
Nodes (3): BulkBucketWriter<IN, BucketId>, BulkPartWriter<IN, BucketId>, BulkPartWriterFactory<IN>

### Community 235 - "World"
Cohesion: 0.07
Nodes (9): a_second_signal_during_the_final_checkpoint_changes_nothing(), a_sigterm_takes_and_commits_a_final_checkpoint_releases_the_lock_and_exits_cleanly(), CHILD_ENV, Guard, run_child_and_signal(), sigint_stops_the_job_the_same_way(), signal(), wait_for() (+1 more)

### Community 236 - "tests/assigners.rs"
Cohesion: 0.10
Nodes (18): is_local(), is_null_or_whitespace_only(), LocalityAwareSplitAssigner, LocatableSplitChooser, normalize_host_name(), SplitWithInfo, create_split(), ids() (+10 more)

### Community 237 - "fs_path.rs"
Cohesion: 0.14
Nodes (6): child_paths_resolve_like_flinks_path_constructor(), make_qualified(), parsing(), path(), path_from_string(), suffix_checks_the_child_before_the_parent_like_flink()

### Community 238 - "Field"
Cohesion: 0.11
Nodes (18): Field, AlignedWeekOfMonth, ClockHourOfAmPm, ClockHourOfDay, DayOfMonth, DayOfYear, HourOfAmPm, HourOfDay (+10 more)

### Community 239 - "ReaderRegistrationEvent"
Cohesion: 0.10
Nodes (4): AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent

### Community 240 - "tests/data.rs"
Cohesion: 0.08
Nodes (5): STRING_CASE_COUNT, STRING_CASES, STRINGS, UTF_CASE_COUNT, UTF_CASES

### Community 241 - "TrackingHandle"
Cohesion: 0.15
Nodes (4): Fixture, PanicOnceExecutor, TrackingHandle, TrackingLocation

### Community 242 - "org.apache.flink.table.data.RowData"
Cohesion: 0.19
Nodes (3): RowDeStub, RowSerStub, Collector<RowData>

### Community 243 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 245 - "T"
Cohesion: 0.05
Nodes (21): FileRecords<T>, a_failed_close_keeps_the_reader_for_the_next_fetch(), FileSourceSplitReader, FileSourceSplitReader<T, SplitT>, State, StreamFormatAdapter<T>, BulkFormat, T (+13 more)

### Community 246 - "arc"
Cohesion: 0.04
Nodes (27): SinkWriterContext, BasePathBucketAssigner, BasePathBucketAssigner<T>, BucketAssignerContext, BucketIdSerializer, DateTimeBucketAssigner, DEFAULT_FORMAT_STRING, deserialize_v1() (+19 more)

### Community 247 - "Utf8Reader"
Cohesion: 0.29
Nodes (3): conversion_error(), read_java(), Utf8Reader

### Community 248 - "test_architecture.py"
Cohesion: 0.18
Nodes (3): audit(), check(), FixtureCase

### Community 249 - "gen_ser_cases.py"
Cohesion: 0.29
Nodes (10): Table connector tests, D(), F(), long_text(), main(), opt(), R(), S() (+2 more)

### Community 251 - "sql/src/types.rs"
Cohesion: 0.23
Nodes (4): arrow_type(), decimal(), refuse(), UNBOUNDED

### Community 252 - "change_batch.rs"
Cohesion: 0.24
Nodes (6): accepts_complete_changes(), change_order_must_increase_and_ids_must_be_unique(), decimal_value_beyond_its_precision_is_refused(), ints(), reference_outside_the_values_is_refused(), schema()

### Community 255 - "CsvError"
Cohesion: 0.12
Nodes (15): as_text(), convert_timestamp(), is_null(), CsvError, Io, Mapping, Parse, Node (+7 more)

### Community 256 - "tests.rs"
Cohesion: 0.24
Nodes (11): open_bytes(), Chunked, err(), feature(), hex_units(), lossy_hex(), normalize_lone_surrogates(), run() (+3 more)

### Community 259 - "Charset"
Cohesion: 0.19
Nodes (9): Charset, Iso8859_1, UsAscii, Utf8, decode_utf8(), decode_utf8_like_java(), is_not_continuation(), malformed_utf8_is_replaced_as_the_jdk_does() (+1 more)

### Community 260 - "Kafka connector"
Cohesion: 0.15
Nodes (13): Building, Committing a transaction another producer opened, Deviations and deferrals, Flink classes, Kafka connector, Pin, Sink, Sink classes (+5 more)

### Community 261 - "SourceError"
Cohesion: 0.05
Nodes (9): SourceError, OperatorCoordinator, Provider, SubtaskGateway, RecordingGateway, TestingSplitEnumerator, SourceCoordinatorProvider<R, S, C>, RecordedResets (+1 more)

### Community 262 - "operator_stream_state_handle.rs"
Cohesion: 0.11
Nodes (4): an_operator_stream_state_handle_delegates_to_its_stream_handle(), an_operator_stream_state_handles_discard_delegates_to_its_stream_handle(), partitions_compare_by_key_regardless_of_registration_order(), TrackingDelegate

### Community 263 - "fs_path_corpus.rs"
Cohesion: 0.28
Nodes (8): collection_round_trip_property(), list_of_maps_round_trips_or_is_rejected(), CORPUS, CORPUS_INPUTS, describe(), every_corpus_input_matches_the_reference(), outcome(), text()

### Community 264 - "tests/builder.rs"
Cohesion: 0.05
Nodes (68): Boundedness, Bounded, ContinuousUnbounded, KafkaRecordDeserializationSchema, value_only(), KafkaRecordEmitter, BYTE_ARRAY_DESERIALIZER, DESERIALIZER (+60 more)

### Community 265 - "tests/reader_options.rs"
Cohesion: 0.11
Nodes (11): ALLOW_UNALIGNED_SOURCE_SPLITS, ELEMENT_QUEUE_CAPACITY, SOURCE_READER_CLOSE_TIMEOUT, SourceReaderOptions, TestReader, a_negative_close_timeout_is_accepted_and_acts_as_zero(), a_reader_is_built_from_the_configuration(), a_reader_needs_a_positive_queue_capacity() (+3 more)

### Community 267 - "unescape_java"
Cohesion: 0.29
Nodes (7): digit16(), illegal_argument(), is_octal(), parse_hex4(), unescape_java(), unescape_java_matches_commons_text(), unhex()

### Community 268 - "parser.rs"
Cohesion: 0.10
Nodes (21): IterState, Closed, HasValue, MayHaveValue, NeedResync, java_index_of(), java_substring(), java_substring_from() (+13 more)

### Community 269 - "tests/job_dir.rs"
Cohesion: 0.18
Nodes (17): a_checkpoint_outside_the_job_directory_cannot_be_judged_and_is_refused(), a_checkpoint_without_published_metadata_or_a_plan_record_is_told_apart_from_a_foreign_one(), a_crashed_writers_temporary_file_is_never_read_as_the_identity(), a_directory_has_one_owner_at_a_time_and_dropping_releases_it(), a_restore_is_judged_against_the_plan_of_the_checkpoint_it_names(), an_exhausted_generation_counter_is_refused(), an_identity_that_does_not_parse_is_refused_and_left_alone(), another_process_cannot_take_a_directory_while_a_process_owns_it() (+9 more)

### Community 271 - "FutureError"
Cohesion: 0.22
Nodes (3): FutureError, CheckpointFailure, Timeout

### Community 272 - "CheckpointedPosition"
Cohesion: 0.08
Nodes (9): FileSourceSplitState<SplitT>, deserialize_v1(), FileSourceSplitSerializer, .INSTANCE, read_string_array(), VERSION, write_string_array(), CheckpointedPosition (+1 more)

### Community 274 - "S"
Cohesion: 0.12
Nodes (4): C, ReaderInfo, ReaderInfo<S>, SplitsAssignment<S>

### Community 275 - "block.rs"
Cohesion: 0.15
Nodes (4): a_wake_from_another_thread_completes_the_future_before_the_timeout(), block_on_with_timeout(), Flag, Unpark

### Community 278 - "Connector contracts"
Cohesion: 0.25
Nodes (7): Config utilities, Configuration model, Connector contracts, Data serializers, File systems, Sink writer context and processing time, Source reader context

### Community 279 - "btreeset"
Cohesion: 0.08
Nodes (12): a_producer_that_cannot_be_created_is_the_error(), incrementing_initializes_the_gap_left_by_aborted_checkpoints(), incrementing_requires_a_later_checkpoint(), incrementing_uses_the_next_checkpoint_id(), pooling_takes_the_first_offset_that_is_not_ongoing(), Recorder, recorder(), TransactionNamingStrategyContext (+4 more)

### Community 280 - "File connector"
Cohesion: 0.29
Nodes (6): Deviations and deferrals, File connector, Flink classes, Sink, Sink classes, Tests

### Community 284 - "ConfigError"
Cohesion: 0.06
Nodes (41): ConfigError, is_java_whitespace(), consume_in_quotes(), consume_unquoted(), hostile_splitter_inputs_do_not_panic(), process_tokens(), structured_options_splitter_table(), StructuredOptionsSplitter (+33 more)

### Community 285 - "CSV format"
Cohesion: 0.33
Nodes (5): CSV format, Differences from Flink, Flink classes, How the port is checked, Tests

### Community 286 - "Plan"
Cohesion: 0.40
Nodes (5): Decisions, Flow, Not here, Phases and trust, Plan

### Community 289 - "tests/date_time_bucket_assigner.rs"
Cohesion: 0.14
Nodes (8): CASE_COUNT, CASES, DIFFERENCES, MockedContext, panic_text(), TEST_TIME_IN_MILLIS, unhex(), zone_ids_and_bucket_ids_agree_with_java_on_generated_inputs()

### Community 291 - "SQL front end"
Cohesion: 0.50
Nodes (3): Accepted, Decisions, SQL front end

### Community 292 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 308 - "decoder.rs"
Cohesion: 0.20
Nodes (7): char_desc(), DecoderFeatures, INT_CR, INT_LF, INT_SPACE, is_iso_control(), TOKEN_BUFFER_LEN

### Community 311 - "checkpoint_options.rs"
Cohesion: 0.17
Nodes (3): describe(), keys_defaults_and_deprecated_keys(), row()

### Community 312 - "format_items"
Cohesion: 0.22
Nodes (11): civil_from_days(), days_from_civil(), format_items(), format_offset(), format_value(), Moment, OFFSET_PATTERNS, SignStyle (+3 more)

### Community 316 - "koral"
Cohesion: 0.22
Nodes (8): Benchmark, Job identity and ownership, koral, Not covered, Notes, Registering a connector, The built-in engine, The job

### Community 317 - "Current implementation support"
Cohesion: 0.40
Nodes (5): Additional engine requirements, Current implementation support, Implemented, Kafka client feasibility, SQL runtime requirements

### Community 319 - "SplitEnumerator"
Cohesion: 0.08
Nodes (6): SplitEnumerator, MockSource, BatchSource, Enumerator, Serializer, Split

### Community 323 - "duration"
Cohesion: 0.08
Nodes (27): ConfigEnum, .VARIANTS, CHECKPOINT_STORAGE, CHECKPOINTING_INTERVAL, CHECKPOINTING_TIMEOUT, CHECKPOINTS_DIRECTORY, CREATE_CHECKPOINT_SUB_DIR, ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH (+19 more)

### Community 325 - "Fault"
Cohesion: 0.40
Nodes (5): Fault, NoCommitter, None, NoSinkProvider, NoSourceProvider

### Community 332 - "RecordingFs"
Cohesion: 0.11
Nodes (3): Calls, Recording, RecordingFs

## Knowledge Gaps
- **543 isolated node(s):** `Bytes`, `KiloBytes`, `MegaBytes`, `GigaBytes`, `TeraBytes` (+538 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 3652 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **49 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Path` connect `Path` to `fs_local.rs`, `local_recoverable_writer.rs`, `sink/file_sink.rs`, `fs_path_corpus.rs`, `broker_sink_fault.rs`, `tests/sink_writer.rs`, `StdFileSystem`, `FileSourceSplit`, `CheckpointedPosition`, `flink_ported.rs`, `sink_support/mod.rs`, `externalized_snapshot_location.rs`, `tests/filesystem.rs`, `checkpoint_storage.rs`, `connector-files/src/lib.rs`, `state/filesystem_checkpoint_storage.rs`, `tests/filesystem_checkpoint_storage.rs`, `file_sink_end_to_end.rs`, `Configuration`, `FileSystem`, `tests/split.rs`, `text_line.rs`, `checkpoint_metadata.rs`, `CompletedCheckpointStore`, `fs/mod.rs`, `fs_write.rs`, `sink_serializers.rs`, `BucketWriter`, `tests/checkpoint_storage_loader.rs`, `process_restart.rs`, `file_source.rs`, `SimpleVersionedSerializer`, `connector-files/tests/support/mod.rs`, `tests/metadata_output_stream.rs`, `PendingFileRecoverable`, `pathbuf`, `tests/enumerate.rs`, `kafka_passthrough.rs`, `PendingSplitsCheckpoint`, `World`, `tests/assigners.rs`, `fs_path.rs`, `connector-files/tests/reader.rs`, `sink_migration.rs`, `T`, `arc`, `tests/job.rs`, `file_source_end_to_end.rs`, `tests/file_sink.rs`?**
  _High betweenness centrality (0.039) - this node is a cross-community bridge._
- **Are the 3 inferred relationships involving `OperatorId` (e.g. with `.operator_id()` and `OPERATOR_ID`) actually correct?**
  _`OperatorId` has 3 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Bytes`, `KiloBytes`, `MegaBytes` to the rest of the system?**
  _543 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `sink_operators.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.08289738430583501 - nodes in this community are weakly interconnected._
- **Why does `Configuration` connect `Configuration` to `DynamicTableSource`, `DynamicTableFactoryContext`, `tests/builder.rs`, `tests/reader_options.rs`, `runtime/src/options.rs`, `externalized_snapshot_location.rs`, `flink_ported.rs`, `config_values.rs`, `ReadableConfig`, `T`, `savepoint_restore_settings.rs`, `ConfigError`, `connector-files/src/lib.rs`, `factory_interfaces.rs`, `support/context.rs`, `broker_source_reader.rs`, `format-csv/tests/row_schemas.rs`, `text_line.rs`, `broker_fault.rs`, `RowKind`, `checkpoint_options.rs`, `tests/checkpoint_storage_loader.rs`, `ternary_boolean.rs`, `tests/configuration.rs`, `option.rs`, `file_source.rs`, `kafka_source_end_to_end.rs`, `duration`, `connector-files/tests/support/mod.rs`, `tests/factory_util.rs`, `ConfigOption`, `sql/tests/support/mod.rs`, `tests/checkpoint_config.rs`, `KafkaPartitionSplit`, `io`, `connector-files/tests/reader.rs`, `SourceEvent`, `T`, `arc`, `OperatorCoordinatorHolder`, `tests/binding.rs`, `file_source_end_to_end.rs`?**
  _High betweenness centrality (0.033) - this node is a cross-community bridge._
- **Are the 4 inferred relationships involving `CompletableFuture` (e.g. with `T` and `.checkpoint_coordinator()`) actually correct?**
  _`CompletableFuture` has 4 INFERRED edges - model-reasoned connections that need verification._
- **Should `DynamicTableSource` be split into smaller, more focused modules?**
  _Cohesion score 0.02616279069767442 - nodes in this community are weakly interconnected._