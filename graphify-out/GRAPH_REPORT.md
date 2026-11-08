# Graph Report - koral-kor-20  (2026-11-09)

## Corpus Check
- 481 files · ~959,611 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 49 file(s) not represented in the graph (top: (none) 20, .a88d5993-77bc-44ce-880b-9f2a43b59ab4 1, .7c0f2bd7-3078-48e8-9af2-d8773fb949c5 1)

## Summary
- 14745 nodes · 39531 edges · 321 communities (268 shown, 53 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 1483 edges (avg confidence: 0.71)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `ec4b4a0f`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- sink_operators.rs
- LogicalType
- ReadableConfig
- coordination_recreate_tests.rs
- SplitsAssignment
- .fixture
- coordinator_tests.rs
- WatermarkOutput
- source/coordinator.rs
- tests/executor_notifier.rs
- fetcher_tests.rs
- DynamicTableSource
- OperatorId
- TestSplit
- tests/context.rs
- FileSourceSplit
- flink_ported.rs
- checkpoint_coordinator.rs
- sink_support/mod.rs
- connector-base/src/test_utils/mod.rs
- provider_tests.rs
- src/factory_util.rs
- steps
- Configuration
- SinkError
- source_operator.rs
- runner.rs
- source/fetcher.rs
- Interface contracts
- connector-api/src/lib.rs
- io
- row_data.rs
- CompletedCheckpoint
- LocalFileSystem
- file_sink_end_to_end.rs
- Configuration
- SourceError
- FileSystem
- PendingFileRecoverable
- tests/operator_state_backend.rs
- transactional_sink.rs
- src/coordination.rs
- broker_enumerator.rs
- checkpoint_metadata.rs
- Koral SQL contract
- T
- Koral architecture
- bounded
- CompletedCheckpointStorageLocation
- operator.rs
- watermark_to_data_output.rs
- SourceError
- types/src/lib.rs
- ExecutionAttemptId
- README.md
- TestEnv
- StreamStateHandle
- CheckpointException
- CheckpointCoordinator
- sink/file_sink.rs
- Contributing
- tests/handover.rs
- reader/split_reader.rs
- src/time.rs
- tests/checkpoint_storage_loader.rs
- Flink port strategy
- tests/configuration.rs
- config/value.rs
- source_output.rs
- kafka_source_end_to_end.rs
- koral-connector-api
- TestingFileSystem
- koral-connector-conformance
- rc
- tests/factory_util.rs
- ProcessingTimeCallback
- ConfigOption
- kafka_sink_builder.rs
- SimpleVersionedSerializer
- PartFileInfo
- StreamRecord<T>
- InputChannelInfo
- flink_kafka_internal_producer.rs
- CsvSchema
- Handover<T>
- src/script.rs
- checkpoint_plan_calculator.rs
- SplitFetcherManager<E, S>
- SplitEnumeratorContext
- connector-kafka/src/sink/mod.rs
- OptionRef
- Parser
- CompletableFuture
- KafkaSourceEnumerator
- flink_sink_differential.rs
- ProgressiveState<T>
- transaction_coordinator_client.rs
- Connector-base source infrastructure
- super
- checkpoint_pending.rs
- kafka_sink_end_to_end.rs
- KafkaPartitionSplit
- SourceReaderContext
- Properties
- review_regressions.rs
- fetcher_support/mod.rs
- initializer.rs
- connector-files/tests/reader.rs
- tests/builder.rs
- Runtime connector coordination
- connector-files/src/source.rs
- broker_split_reader.rs
- OperatorSubtaskState
- connector-base/tests/reader.rs
- CollisionFs
- admin.rs
- rate_limit.rs
- checkpoint_completed.rs
- tests/job.rs
- OperatorCoordinatorHolder
- PlanError
- RunError
- file_source_end_to_end.rs
- tests/file_sink.rs
- FactoryRegistry
- FutureError
- checkpointed_input_gate.rs
- fs_local.rs
- local_recoverable_writer.rs
- ProcessingTimeService
- backchannel.rs
- transaction_abort_strategy.rs
- Properties
- broker_sink_fault.rs
- tests/sink_writer.rs
- duration
- CheckpointConfig
- StdFileSystem
- filesystem/mod.rs
- externalized_snapshot_location.rs
- subtask_checkpoint_coordinator.rs
- config_values.rs
- checkpoint_store.rs
- CheckpointProperties
- PendingCheckpoint
- tests/filesystem.rs
- CheckpointTriggerRequest
- tests/session.rs
- kafka_committer.rs
- CsvParser
- KafkaSinkContext
- table_factory.rs
- test_utils.rs
- java_text.rs
- operator_coordinator_holder.rs
- tests/filesystem_checkpoint_storage.rs
- MemorySize
- ChangelogMode
- Value
- FsOutputStream
- tests/split.rs
- broker_source_reader.rs
- StorageConfigError
- aligned_barrier_handler.rs
- standardcharsets
- text_line.rs
- T
- broker_fault.rs
- CharSource
- CsvGenerator<W>
- savepoint_restore_settings.rs
- DateTimeBucketAssigner<T>
- committable_serializer.rs
- tests/script.rs
- factory_interfaces.rs
- option.rs
- Uri
- fs_write.rs
- sink_serializers.rs
- DiffGen
- TableDiffGen
- CsvError
- CheckpointFailureReason
- RecordingFs
- Path
- transaction_naming_strategy.rs
- flink_table_differential.rs
- enumerators.rs
- arc
- checkpoints_load_and_validate.rs
- Parser
- broker_source_itcase.rs
- ListSplit
- checkpoint_request_decider.rs
- tests/metadata_output_stream.rs
- BigDecimal
- SinkDiffGen
- FakeFileSystem
- ZoneId
- random
- write_operator_backend_serialization_proxy
- Item
- NullListing
- connector-files/tests/support/mod.rs
- BlockLocation
- EndTransactionError
- Broker
- flink_differential.rs
- CsvRowDataDeserializationSchemaBuilder
- time.rs
- StateInputStream
- OwnershipError
- FailingMkdirsForPathFs
- tests/processing_time.rs
- E
- Job
- impl_/stream_format_adapter.rs
- enumerate_all_dir.rs
- LoopExecutor
- ReadableConfig
- generator.rs
- btreeset
- ConfigEnum
- DataInputDeserializer<'a>
- SplitT
- SerRun
- Run.java
- splitter.rs
- World
- tests/assigners.rs
- fs_path.rs
- Field
- tests/enumerate.rs
- tests/data.rs
- DataOutputSerializer
- org.apache.flink.table.data.RowData
- CountingFileSystem
- Class
- T
- tests/date_time_bucket_assigner.rs
- Utf8Reader
- test_check.py
- gen_ser_cases.py
- Run
- sql/src/types.rs
- ConfigurationUtils
- TestInProgressFileRecoverable
- parser.rs
- Node
- tests.rs
- CountingFileSystem
- checkpoint_options.rs
- Charset
- Kafka connector
- FileSourceReader<T, SplitT>
- CheckpointTransaction
- TernaryBoolean
- file_source.rs
- object_identifier.rs
- unescape_java
- State
- tests/job_dir.rs
- ConfigError
- Class
- decoder.rs
- CheckLauncherTests
- fs_path_corpus.rs
- support/context.rs
- ReadableAdapter<'_, C>
- Expected
- Connector contracts
- ExactlyOnceKafkaWriter<IN>
- File connector
- MockSplitEnumeratorContext<S>
- tests/serialization_schema.rs
- DeserRun
- SqlError
- Clock
- block.rs
- KafkaCommittable
- signal.rs
- CountingFileSystem
- OperatorAccess
- CSV format
- JobManagerCheckpointStorage
- tests/checkpoint_config.rs
- local.rs
- SimpleStringEncoder
- reader_format.rs
- RecordingFs
- RecordingOutput<T>
- BackchannelFactory<TransactionFinished>
- OpenPart<W>
- tests/deserialization_schema.rs
- sql/src/lib.rs
- SourceTask
- Job<T>
- FileSystemCheckpointStorage
- client_config.rs
- .create_writer
- RecordingReaderContext
- koral
- ReadableBackchannel<T>
- UnescapeRun
- CrashingEnder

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

## Communities (321 total, 53 thin omitted)

### Community 0 - "sink_operators.rs"
Cohesion: 0.08
Nodes (47): already_committed_counts_as_committed(), barrier_after_end_of_input_emits_nothing(), barrier_flushes_then_emits_summary_and_committables(), batch(), checkpoint_with_missing_subtask_is_not_committed(), committable(), committable_before_its_summary_is_rejected(), committer_context_closes_the_committer_when_recommit_fails() (+39 more)

### Community 1 - "LogicalType"
Cohesion: 0.05
Nodes (29): CsvRowDataSerializationSchema, CsvRowDataSerializationSchemaBuilder, field(), Kind, Array, Bigint, Binary, Boolean (+21 more)

### Community 2 - "ReadableConfig"
Cohesion: 0.04
Nodes (68): BulkWriterFactory, StubCodec, StubFormat, StubFormatFactory, StubMode, All, InsertOnly, Upsert (+60 more)

### Community 3 - "coordination_recreate_tests.rs"
Cohesion: 0.10
Nodes (28): a_blocking_replay_does_not_block_close(), a_failing_inner_provider_fails_the_job(), a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed(), a_panicking_inner_provider_fails_the_job(), a_panicking_replayed_call_fails_the_job(), a_panicking_reset_fails_the_job(), a_quiesce_that_wins_suppresses_a_later_failure(), a_replayed_checkpoint_callback_can_reenter_the_wrapper() (+20 more)

### Community 4 - "SplitsAssignment"
Cohesion: 0.06
Nodes (14): C, ReaderInfo<S>, SplitsAssignment, SplitsAssignment<S>, add_split_assignment(), corrupt(), i32_field(), read_i32() (+6 more)

### Community 5 - ".fixture"
Cohesion: 0.07
Nodes (3): ArchitectureTests, FixtureCase, NativeAllowanceTests

### Community 6 - "coordinator_tests.rs"
Cohesion: 0.05
Nodes (52): context_assigns_splits_from_an_external_thread(), context_assigns_splits_from_the_coordinator_thread(), context_async_error_after_close_does_not_fail_the_job(), context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator(), context_recovers_after_a_panic_while_holding_the_state_lock(), context_registers_readers_and_sends_them_to_the_enumerator(), context_rejects_attemptless_events_when_attempts_are_supported(), context_rejects_splits_for_an_unregistered_reader() (+44 more)

### Community 7 - "WatermarkOutput"
Cohesion: 0.04
Nodes (26): CombinedWatermarkStatus, DeferredOutput, IdlenessState, Active, Idle, Unknown, ImmediateOutput, MultiplexerState (+18 more)

### Community 8 - "source/coordinator.rs"
Cohesion: 0.06
Nodes (13): ReaderInfo, SubtaskGateway, ContextState, ContextState<S>, CoordinatorState, ErrorHandlingExecutor, FailureSink, SourceCoordinator (+5 more)

### Community 9 - "tests/executor_notifier.rs"
Cohesion: 0.13
Nodes (15): Delivered, ErrorDelivery, flink_basic_result_runs_callable_on_worker_and_handler_on_notify(), flink_exception_in_callable_is_delivered_to_the_handler(), flink_handler_panic_while_handling_a_result_reaches_the_notify_executor(), flink_handler_panic_while_handling_an_error_reaches_the_notify_executor(), flink_periodic_callable_errors_are_delivered_and_later_ticks_continue(), flink_periodic_registration_preserves_initial_delay_and_period() (+7 more)

### Community 10 - "fetcher_tests.rs"
Cohesion: 0.10
Nodes (6): Reenter, Batch, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split

### Community 11 - "DynamicTableSource"
Cohesion: 0.02
Nodes (59): BoundedMode, GroupOffsets, Latest, SpecificOffsets, Timestamp, Unbounded, BoundedOptions, project_schema() (+51 more)

### Community 12 - "OperatorId"
Cohesion: 0.02
Nodes (69): SourceVertex, SinkVertex, SourceVertex, ChainVertex, a_vertex_with_no_operators_panics_with_an_empty_state_list(), an_all_running_vertex_is_never_checked_against_predecessors(), an_all_to_all_edge_wins_even_when_it_comes_before_a_pointwise_edge_panics(), an_all_to_all_edge_wins_over_a_pointwise_edge_even_with_an_all_running_predecessor_panics() (+61 more)

### Community 13 - "TestSplit"
Cohesion: 0.04
Nodes (21): MockSplitEnumerator, read_i32(), TestCheckpointSerializer, TestingSplitEnumerator, splits_assignment(), TestSplit, TestSplitSerializer, TestReader (+13 more)

### Community 14 - "tests/context.rs"
Cohesion: 0.07
Nodes (15): DefaultsEnumeratorContext, enumerator_assign_split_delegates_to_assign_splits(), enumerator_context_routes_events_no_more_splits_and_registrations(), enumerator_coordinator_thread_and_backlog_routing(), enumerator_processing_backlog_default_is_unsupported(), NonCloneSplit, reader_context_current_parallelism_default_is_unsupported(), reader_context_emit_watermark_default_is_unsupported() (+7 more)

### Community 15 - "FileSourceSplit"
Cohesion: 0.03
Nodes (22): SplitSerializer, FileSplitAssigner, SimpleSplitAssigner, ContinuousFileSplitEnumerator, lock(), State, StaticFileSplitEnumerator, AsFileSourceSplit (+14 more)

### Community 16 - "flink_ported.rs"
Cohesion: 0.04
Nodes (102): open_dyn_part(), a_failing_has_next_is_not_ignored_when_parse_errors_are_ignored(), a_null_literal_longer_than_the_encoder_buffer_is_an_io_error(), a_value_of_the_wrong_class_is_a_panic_not_an_io_error(), all_options(), all_options_with(), an_array_without_an_element_separator_is_an_io_error(), any_cause_has_message() (+94 more)

### Community 17 - "checkpoint_coordinator.rs"
Cohesion: 0.03
Nodes (166): CompletedCheckpointStore, CheckpointStorage, a_checkpoint_expires_when_the_canceller_fires(), a_completed_checkpoint_is_stored_before_the_committing_tasks_are_notified(), a_completed_checkpoint_reports_the_store_subsumed_id_to_the_committing_tasks(), a_completed_checkpoint_subsumes_older_pending_checkpoints(), a_completion_callback_may_reenter_the_coordinator(), a_completion_panic_fails_the_request_before_removing_the_entry() (+158 more)

### Community 18 - "sink_support/mod.rs"
Cohesion: 0.02
Nodes (40): cast_to_local_recoverable(), LOCAL_RECOVERABLE_MAGIC_NUMBER, LOCAL_RECOVERABLE_SERIALIZER_VERSION, LocalCommitter, LocalRecoverable, .SERIALIZER_VERSION, LocalRecoverableFsDataOutputStream, LocalRecoverableSerializer (+32 more)

### Community 19 - "connector-base/src/test_utils/mod.rs"
Cohesion: 0.03
Nodes (40): Batch, bounded(), ControlledPermit, ControlledRateLimiter, ControlledRateLimiterStrategy, CustomEvent, DEADLINE, Event (+32 more)

### Community 20 - "provider_tests.rs"
Cohesion: 0.13
Nodes (16): CoordinatorExecutor, CoordinatorExecutorFactory, ScheduledExecutorFactory, Harness, harness(), NUM_SUBTASKS, OPERATOR_NAME, provider_async_handler_exception_fails_the_job() (+8 more)

### Community 21 - "src/factory_util.rs"
Cohesion: 0.03
Nodes (56): ResolvedCatalogTable, all_keys(), all_keys_expanded(), Arc<dyn DecodingFormatFactory<I>>, Arc<dyn EncodingFormatFactory<I>>, AsFactory, check_watermark_options(), CONNECTOR (+48 more)

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "Configuration"
Cohesion: 0.04
Nodes (8): Configuration, DelegatingConfiguration, remove_option_key(), remove_prefix_map(), StoredValue, enum_variants_string(), SourceReaderOptions, TestingReaderContext

### Community 24 - "SinkError"
Cohesion: 0.02
Nodes (60): Committer, CommitterInit, Sink, SinkError, SinkWriter, SinkWriterContext, WriterInit, decode_committable() (+52 more)

### Community 25 - "source_operator.rs"
Cohesion: 0.06
Nodes (34): AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent, a_finished_operator_does_not_transition_to_drained(), a_reader_that_rejects_an_abort_notification_fails_the_operator(), a_split_state_update_failure_is_returned(), add_splits_after_stop_before_first_emit_queues_without_panic() (+26 more)

### Community 26 - "runner.rs"
Cohesion: 0.07
Nodes (31): EdgeAdapter, parse(), run(), run_until_signalled(), run_with_stop(), RunCommand, stop_on_signals(), USAGE (+23 more)

### Community 27 - "source/fetcher.rs"
Cohesion: 0.06
Nodes (29): Handover, Producer, Producer<T>, ProducerControl, ErrorHandler, FetchTask, FetchTask<E>, FinishedHook (+21 more)

### Community 28 - "Interface contracts"
Cohesion: 0.11
Nodes (18): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 4. Connectors and the engine, 5. Record formats and connector transport (+10 more)

### Community 29 - "connector-api/src/lib.rs"
Cohesion: 0.05
Nodes (27): CommitRequest, CommitState, Committed, Failed, Received, Retry, publish(), CHECKPOINT_VERSION (+19 more)

### Community 30 - "io"
Cohesion: 0.05
Nodes (29): BulkFormatReader, RecordIterator, NO_OFFSET, Closeable, do_with_cleanup_on_exception(), for_each_remaining(), MutableRecordAndPosition, RecordAndPosition (+21 more)

### Community 31 - "row_data.rs"
Cohesion: 0.05
Nodes (36): as_text(), convert_row_type(), convert_timestamp(), convert_type(), CsvToRowDataConverters, illegal_argument(), is_boolean(), is_number() (+28 more)

### Community 32 - "CompletedCheckpoint"
Cohesion: 0.02
Nodes (36): CheckpointsCleaner, CleanerState, DEFAULT_PARALLEL_MODE, Checkpoint, CompletedCheckpoint, CompletedCheckpointDiscardObject, DiscardObject, DiscardPhase (+28 more)

### Community 33 - "LocalFileSystem"
Cohesion: 0.03
Nodes (27): delete_file_or_directory(), LocalFileSystem, LocalFileSystemFactory, mkdirs_internal(), regular_move_failure(), FinalizedCheckpointMetadataFile, FinalizeError, FsCheckpointMetadataOutputStream (+19 more)

### Community 34 - "file_sink_end_to_end.rs"
Cohesion: 0.07
Nodes (57): a_failed_commit_is_finished_by_the_restore_in_one_process(), a_kill_between_the_commit_and_the_notification_publishes_every_row_once(), a_kill_between_the_write_and_the_commit_publishes_every_row_once(), a_kill_in_the_middle_of_a_commit_is_finished_by_the_restore(), assert_killed_by_abort(), assert_published_once_after_a_kill_before_notification(), assert_restored_exactly_once_after_a_kill_before_commit(), child_commit_one_file_then_die() (+49 more)

### Community 35 - "Configuration"
Cohesion: 0.05
Nodes (43): FsDataInputStream, check_not_split(), F, SimpleStreamFormat, FETCH_IO_SIZE, StreamFormat, StreamFormatReader, READ_SIZE (+35 more)

### Community 36 - "SourceError"
Cohesion: 0.03
Nodes (24): Source, SourceError, SplitEnumerator, KafkaSource<OUT>, OperatorCoordinator, Provider, MockSource, CoordinatorServices (+16 more)

### Community 37 - "FileSystem"
Cohesion: 0.06
Nodes (13): FileStatus, FileSystem, add_splits_for_path_all_dir(), BlockSplittingRecursiveAllDirEnumerator, BlockSplittingRecursiveEnumerator, DefaultFileFilter, get_block_locations_for_file(), get_hosts_from_block_locations() (+5 more)

### Community 38 - "PendingFileRecoverable"
Cohesion: 0.03
Nodes (43): PendingFile, BulkBucketWriter, BulkBucketWriter<IN, BucketId>, BulkPartWriter, BulkPartWriter<IN, BucketId>, BulkPartWriterFactory, BulkPartWriterFactory<IN>, InProgressFileRecoverable (+35 more)

### Community 39 - "tests/operator_state_backend.rs"
Cohesion: 0.06
Nodes (34): CheckpointedFunction, CheckpointFunctionError, CheckpointListener, FunctionSnapshotContext, a_short_element_is_accepted_at_restore_and_fails_when_read(), a_write_failure_during_snapshot_leaves_the_backend_usable(), an_offset_into_the_header_region_is_accepted_at_restore_and_fails_lazily_at_get(), checkpoint_listener_aborted_defaults_to_a_no_op() (+26 more)

### Community 40 - "transactional_sink.rs"
Cohesion: 0.16
Nodes (25): checkpoint(), commit_all(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_counted_and_not_retried(), new_external(), NoContext, restored_writer_state_round_trips_buffered_rows_and_batch_identity() (+17 more)

### Community 41 - "src/coordination.rs"
Cohesion: 0.06
Nodes (20): ComponentClosingUtils, Context, CoordinatorHandle, DeferrableCoordinator, DeferrableState, DrainGuard, InnerCoordinatorProvider, NamedCall (+12 more)

### Community 42 - "broker_enumerator.rs"
Cohesion: 0.07
Nodes (72): NoStoppingOffsetsInitializer, OffsetsInitializer, AdminFactory, as_enum_state(), assert_in_any_order(), Context, counting_admin_factory(), create_enumerator() (+64 more)

### Community 43 - "checkpoint_metadata.rs"
Cohesion: 0.06
Nodes (94): BYTE_STREAM_STATE_HANDLE, CheckpointMetadata, decode_modified_utf8(), DeserializationContext, deserialize_coordinator_state(), deserialize_metadata(), deserialize_operator_state(), deserialize_operator_state_handle() (+86 more)

### Community 44 - "Koral SQL contract"
Cohesion: 0.17
Nodes (12): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+4 more)

### Community 45 - "T"
Cohesion: 0.03
Nodes (44): WatermarkGenerator, RecordCollector, RecordCollector, Collector, T, DataOutput, SharedDataOutput, SharedTimestampAssigner (+36 more)

### Community 46 - "Koral architecture"
Cohesion: 0.20
Nodes (10): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Koral architecture, Module model, Product boundary (+2 more)

### Community 47 - "bounded"
Cohesion: 0.15
Nodes (22): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_fetch_and_close_errors_preserve_first_and_suppressed_failures(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() (+14 more)

### Community 48 - "CompletedCheckpointStorageLocation"
Cohesion: 0.03
Nodes (28): CheckpointedStateScope, Exclusive, Shared, CheckpointMetadataOutputStream, CheckpointStateOutputStream, CheckpointStorageAccess, CheckpointStorageLocation, CheckpointStreamFactory (+20 more)

### Community 49 - "operator.rs"
Cohesion: 0.05
Nodes (42): NoopGateway, AvailabilityFuture, AvailabilityState, DataInputStatus, EndOfData, EndOfInput, MoreAvailable, NothingAvailable (+34 more)

### Community 50 - "watermark_to_data_output.rs"
Cohesion: 0.14
Nodes (11): a_failing_watermark_sink_panics(), becoming_active_emits_status(), becoming_active_emits_status_on_non_advancing_watermark(), collecting_output(), duplicate_idle_and_active_transitions_are_no_ops(), Events, FailingDataOutput, listener_sees_advances_and_idleness_transitions() (+3 more)

### Community 51 - "SourceError"
Cohesion: 0.04
Nodes (10): CheckpointIdCounter, INITIAL_CHECKPOINT_ID, StandaloneCheckpointIdCounter, EndToEndCoordinator, EndToEndResets, FailingCounter, HolderCoordinator, OrderCounter (+2 more)

### Community 52 - "types/src/lib.rs"
Cohesion: 0.07
Nodes (17): check_nulls(), EventClock, Invalid, Change, Nullability, Reference, Schema, Unsupported (+9 more)

### Community 53 - "ExecutionAttemptId"
Cohesion: 0.01
Nodes (52): JOB_ID, JOB_ID, JOB_ID, AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint, JobManagerTaskRestore, ExecutionAttemptId (+44 more)

### Community 54 - "README.md"
Cohesion: 0.09
Nodes (20): Koral agent instructions, Decisions, Flow, Not here, Phases and trust, Plan, Accepted, Decisions (+12 more)

### Community 55 - "TestEnv"
Cohesion: 0.06
Nodes (32): ENV, EMPTY_TOPIC3, ENV, env(), partition_set(), PATTERN_TOPIC, retriever(), test_committed_group_offsets_initializer() (+24 more)

### Community 56 - "StreamStateHandle"
Cohesion: 0.02
Nodes (28): DefaultOperatorStateBackend, RawList, RegisteredStates, SimpleVersionedListState, SimpleVersionedListStateIterator, SimpleVersionedListStateIterator<T>, ByteStreamStateHandle, DEFAULT_MAX_STATE_SIZE (+20 more)

### Community 57 - "CheckpointException"
Cohesion: 0.09
Nodes (6): CheckpointException, OperatorChain, SubtaskCheckpointCoordinator, SubtaskCheckpointCoordinatorImpl, TaskRunning, TestOperatorChain

### Community 58 - "CheckpointCoordinator"
Cohesion: 0.05
Nodes (25): CheckpointCoordinator, CoordinatorRestoreBehavior, RestoreIfCheckpointPresent, RestoreOrReset, Skip, FailJobCallback, TestExecutor, TestTimer (+17 more)

### Community 59 - "sink/file_sink.rs"
Cohesion: 0.04
Nodes (39): FileCommitter, BulkFormatBuilder, DEFAULT_BUCKET_CHECK_INTERVAL, DefaultBulkFormatBuilder, DefaultRowFormatBuilder, FlinkRuntimeException, RowFormatBuilder, BucketAssigner (+31 more)

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.17
Nodes (20): after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription(), basics_fifo_capacity_and_empty_poll(), cancellation_returns_registration_and_drops_only_unqueued_owned_item(), cancelled_parked_or_signalled_putter_does_not_strand_another(), concurrent_empty_poll_subscription_race_never_loses_a_wake(), concurrent_producers_and_consumers_deliver_every_value_once() (+12 more)

### Community 62 - "reader/split_reader.rs"
Cohesion: 0.05
Nodes (34): CommitOffsetsTask, KafkaSourceFetcherManager, Manager, OffsetCommitter, Readers, client_error(), closed_consumers(), CLOSED_CONSUMERS (+26 more)

### Community 63 - "src/time.rs"
Cohesion: 0.12
Nodes (10): random_uuid_string(), relative_nanos(), RELATIVE_ORIGIN, SystemClock, Queued, ServiceInner, State, Cancelled (+2 more)

### Community 64 - "tests/checkpoint_storage_loader.rs"
Cohesion: 0.12
Nodes (32): CheckpointStorageFactory, config(), configure_file_system_uses_cluster_config(), configure_job_manager_storage(), configure_job_manager_uses_cluster_config(), configured_checkpoint_directories_reject_what_flink_rejects(), custom_application_storage_is_used_or_configured(), default_checkpoint_storage() (+24 more)

### Community 65 - "Flink port strategy"
Cohesion: 0.25
Nodes (8): Flink port strategy, How to port a unit, Next steps, Not ported, on purpose, Rules, The strategy in one paragraph, What deviates from Flink, and why, What exists

### Community 67 - "tests/configuration.rs"
Cohesion: 0.03
Nodes (12): check_spec(), configuration_invalid_enum_message(), configuration_option_with_no_default(), configuration_parse_valid_enum(), configuration_parse_valid_enum_ignoring_case(), hostile_configuration_inputs_do_not_panic(), readable_writable_specs(), string_option() (+4 more)

### Community 68 - "config/value.rs"
Cohesion: 0.05
Nodes (36): java_trim(), ListConfigOptionBuilder<E>, bool, convert_to_string(), display_list(), Duration, escape_element(), f32 (+28 more)

### Community 69 - "source_output.rs"
Cohesion: 0.09
Nodes (15): TimestampAssigner, RecordTimestampAssigner, Assigner, RecordTimestampAssigner, RecordTimestampAssigner, delegates_watermarks_idleness_and_periodic_emission(), EmitEventTimestamp, events_are_before_watermarks() (+7 more)

### Community 70 - "kafka_source_end_to_end.rs"
Cohesion: 0.05
Nodes (28): a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), CHILD_BOOTSTRAP_ENV_VAR, CHILD_DIR_ENV_VAR, child_environment(), CHILD_GROUP_ENV_VAR, child_phase_one(), child_phase_two() (+20 more)

### Community 71 - "koral-connector-api"
Cohesion: 0.51
Nodes (11): koral, koral-connector-api, koral-connector-base, koral-connector-files, koral-connector-kafka, koral-format-csv, koral-plan, koral-runtime (+3 more)

### Community 75 - "rc"
Cohesion: 0.04
Nodes (15): SplitsChange, Addition, Removal, SplitsChange<'_, S>, TestReader, a_negative_close_timeout_is_accepted_and_acts_as_zero(), a_reader_is_built_from_the_configuration(), a_reader_needs_a_positive_queue_capacity() (+7 more)

### Community 76 - "tests/factory_util.rs"
Cohesion: 0.06
Nodes (52): create_table_factory_helper(), create_table_context(), create_table_sink(), create_table_sink_with_partition_keys(), create_table_source(), create_table_source_with_config(), identifier(), registry() (+44 more)

### Community 77 - "ProcessingTimeCallback"
Cohesion: 0.08
Nodes (9): ProcessingTimeCallback, TimerHandle, NoHandle, NoClock, NoTimer, Handle, LoopProcessingTime, EmitPeriodicWatermark<T> (+1 more)

### Community 78 - "ConfigOption"
Cohesion: 0.08
Nodes (45): ConfigOption, ALLOW_UNALIGNED_SOURCE_SPLITS, ELEMENT_QUEUE_CAPACITY, SOURCE_READER_CLOSE_TIMEOUT, DELIVERY_GUARANTEE, DeliveryGuaranteeOption, KEY_FIELDS, KEY_FIELDS_PREFIX (+37 more)

### Community 79 - "kafka_sink_builder.rs"
Cohesion: 0.16
Nodes (20): a_prefix_of_64000_bytes_is_accepted(), a_prefix_of_more_than_64000_bytes_is_too_long(), assert_default_keys(), basic_builder(), BYTE_ARRAY_SERIALIZER, config(), DEFAULT_KAFKA_TRANSACTION_TIMEOUT_MS, DEFAULT_KEYS (+12 more)

### Community 80 - "SimpleVersionedSerializer"
Cohesion: 0.06
Nodes (20): DataInputDeserializer, read_i32(), SimpleVersionedSerialization, SimpleVersionedSerializer, TestStringSerializer, VERSION, FileSinkCommittableSerializer, .MAGIC_NUMBER (+12 more)

### Community 81 - "PartFileInfo"
Cohesion: 0.04
Nodes (22): EachBatchRollingPolicy, PartFileInfo, CheckpointRollingPolicy, DEFAULT_INACTIVITY_INTERVAL, DEFAULT_MAX_PART_SIZE, DEFAULT_ROLLOVER_INTERVAL, DefaultRollingPolicy, DefaultRollingPolicy<IN, BucketId> (+14 more)

### Community 82 - "StreamRecord<T>"
Cohesion: 0.18
Nodes (6): NO_TIMESTAMP, a_set_timestamp_survives_a_value_copy(), an_unset_timestamp_reads_as_no_timestamp(), copying_an_unset_timestamp_keeps_it_unset(), setting_and_erasing_a_timestamp_round_trips(), StreamRecord<T>

### Community 83 - "InputChannelInfo"
Cohesion: 0.06
Nodes (13): AbstractAlignedBarrierHandlerState, BarrierHandlerState, CancelCheckpointMarker, ChannelState, CheckpointableInput, CheckpointableTask, CheckpointBarrier, CollectingBarriers (+5 more)

### Community 84 - "flink_kafka_internal_producer.rs"
Cohesion: 0.05
Nodes (21): a_record_times_out_after_two_minutes_unless_the_user_says_otherwise(), ClientError, DEFAULT_MAX_BLOCK_MS, DeliveryFailure, FlinkKafkaInternalProducer, NEXT_IDENTITY, NOT_FOR_LIBRDKAFKA, ProducerEvents (+13 more)

### Community 85 - "CsvSchema"
Cohesion: 0.04
Nodes (18): Column, ColumnType, Array, Boolean, Number, NumberOrString, String, StringOrLiteral (+10 more)

### Community 86 - "Handover<T>"
Cohesion: 0.13
Nodes (11): ActivePut, Availability, Available, Handover<T>, Inner, Lifecycle, ProducerState, PutError (+3 more)

### Community 87 - "src/script.rs"
Cohesion: 0.12
Nodes (14): column_definition(), create_table(), insert_select(), is_reserved(), join(), name(), option_map(), RESERVED (+6 more)

### Community 88 - "checkpoint_plan_calculator.rs"
Cohesion: 0.06
Nodes (49): a_failed_fulfill_precondition_does_not_poison_the_plan(), a_finished_task_fails_the_plan_when_after_finish_checkpointing_is_disabled(), a_non_running_task_fails_the_plan_for_every_vertex_kind(), a_non_running_task_fails_the_plan_for_every_vertex_kind_with_the_after_finish_flag_on(), a_panicking_plan_calculation_fails_the_future(), a_pointwise_edge_with_divisible_deficient_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_divisible_excess_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_excess_producer_parallelism_distinguishes_floor_from_ceiling_ranges() (+41 more)

### Community 89 - "SplitFetcherManager<E, S>"
Cohesion: 0.13
Nodes (3): Shared<E, S>, SingleThreadFetcherManager<E, S>, SplitFetcherManager<E, S>

### Community 90 - "SplitEnumeratorContext"
Cohesion: 0.03
Nodes (16): AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, DatastreamWatermark, SourceEvent, SourceReader, SplitEnumeratorContext, SplitEnumeratorContextExt, unsupported_operation() (+8 more)

### Community 91 - "connector-kafka/src/sink/mod.rs"
Cohesion: 0.09
Nodes (33): RowSerializer, Fixed, builder(), ConstantPartitioner, DEFAULT_TOPIC, KafkaRecordSerializationSchemaBuilder, KafkaRecordSerializationSchemaBuilder<IN>, KafkaRecordSerializationSchemaWrapper (+25 more)

### Community 92 - "OptionRef"
Cohesion: 0.04
Nodes (21): KafkaDynamicTableFactory, Registered, Connector, PASSWORD, PATH, path(), SPECIAL, V1 (+13 more)

### Community 93 - "Parser"
Cohesion: 0.28
Nodes (4): Parser, units_to_string(), UriError, UriResult

### Community 94 - "CompletableFuture"
Cohesion: 0.03
Nodes (33): SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, ChainPlan, ChainPlanCalculator (+25 more)

### Community 95 - "KafkaSourceEnumerator"
Cohesion: 0.04
Nodes (26): Admin, RuntimeError, PartitionOffsetsRetriever, get_split_owner(), index_by_partition(), KafkaSourceEnumerator, lock(), PartitionChange (+18 more)

### Community 96 - "flink_sink_differential.rs"
Cohesion: 0.05
Nodes (44): a_name_without_dashes_is_a_string_index_error(), a_subtask_that_is_not_a_number_is_a_number_format_error(), build_transactional_id(), extract_prefix(), extract_subtask_id(), parse_int(), separators(), substring() (+36 more)

### Community 98 - "transaction_coordinator_client.rs"
Cohesion: 0.09
Nodes (37): a_broker_without_end_txn_is_a_failure_that_is_not_retried(), a_busy_coordinator_is_asked_again_until_it_is_done(), a_commit_sends_the_producer_id_and_epoch_of_the_committable(), a_coordinator_lookup_that_is_not_ready_is_asked_again(), a_coordinator_that_stays_busy_is_a_retriable_timeout_after_max_block(), a_negative_producer_id_or_epoch_is_refused_before_anything_is_sent(), an_unreachable_cluster_is_retriable(), API_KEY_API_VERSIONS (+29 more)

### Community 99 - "Connector-base source infrastructure"
Cohesion: 0.22
Nodes (9): API and ownership, Connector-base source infrastructure, Integration gaps, Native split fetchers, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Test support (+1 more)

### Community 100 - "super"
Cohesion: 0.08
Nodes (24): a_version_one_state_has_only_its_prefix(), collection_to_string(), KafkaWriterState, KafkaWriterStateSerializer, test_state_ser_de(), the_text_of_a_state_is_flinks(), UNKNOWN, IllegalStateException (+16 more)

### Community 102 - "checkpoint_pending.rs"
Cohesion: 0.08
Nodes (61): a_failing_metadata_write_stops_the_stream_there(), a_fully_finished_operator_state_rejects_put_state_and_coordinator_state(), a_non_null_subtask_state_is_stored_for_the_subtask(), a_null_subtask_state_leaves_the_operator_stateless(), a_panic_during_the_metadata_write_fails_the_promise(), a_panicking_canceller_does_not_skip_cleanup(), a_plan_without_tasks_is_rejected(), a_relative_handle_pointing_outside_the_checkpoint_dir_is_persisted_absolute() (+53 more)

### Community 103 - "kafka_sink_end_to_end.rs"
Cohesion: 0.06
Nodes (40): a_bounded_job_commits_at_the_end_of_the_input(), a_job_without_a_restore_publishes_every_checkpoint_exactly_once(), a_restore_in_one_process_commits_the_checkpoint_and_aborts_the_rest(), a_second_os_process_after_a_broker_restart_between_the_checkpoint_and_the_restore(), a_second_os_process_after_the_committer_died_after_the_broker_applied_the_commit(), a_second_os_process_after_the_committer_died_before_the_commit_request(), a_second_os_process_commits_the_prepared_checkpoint_and_aborts_the_rest(), a_second_os_process_commits_the_transactions_of_two_outstanding_checkpoints() (+32 more)

### Community 104 - "KafkaPartitionSplit"
Cohesion: 0.04
Nodes (41): SplitSerializer, AssignmentStatus, Assigned, Unassigned, KafkaSourceEnumState, check_no_trailing_bytes(), CURRENT_VERSION, deserialize_version0() (+33 more)

### Community 105 - "SourceReaderContext"
Cohesion: 0.03
Nodes (41): InputStatus, EndOfInput, MoreAvailable, NothingAvailable, ReaderOutput, SourceOutput, SourceReaderContext, SourceSplit (+33 more)

### Community 106 - "Properties"
Cohesion: 0.08
Nodes (45): ExactlyOnceKafkaWriter, KafkaSinkBuilder, KafkaSink, CONTEXT, BROKER, close_ignores_the_failure_of_the_records_it_aborts(), commit(), CONTEXT (+37 more)

### Community 107 - "review_regressions.rs"
Cohesion: 0.10
Nodes (12): GatedBatch, GatedReader, isolated(), ReentrantReader, ReentrantTask, review_close_drainer_runs_while_retired_fetcher_occupies_supplied_blocking_pool(), review_m1_custom_wake_reenters_controls_and_assignment(), review_m1_reader_wake_reenters_manager_and_fetcher() (+4 more)

### Community 108 - "fetcher_support/mod.rs"
Cohesion: 0.05
Nodes (19): Batch, DEADLINE, Event, Added, Close, Fetch, Paused, Removed (+11 more)

### Community 109 - "initializer.rs"
Cohesion: 0.11
Nodes (16): committed_offsets(), committed_offsets_with(), earliest(), format_partitions(), latest(), LatestOffsetsInitializer, offsets(), offsets_with() (+8 more)

### Community 110 - "connector-files/tests/reader.rs"
Cohesion: 0.12
Nodes (17): Base, FileSourceReader, a_checkpoint_restores_without_loss_or_duplicates(), a_reader_option_that_is_invalid_is_rejected(), a_snapshot_before_any_record_keeps_the_split_without_a_position(), block_on_close(), create_reader(), LINES (+9 more)

### Community 111 - "tests/builder.rs"
Cohesion: 0.03
Nodes (56): Boundedness, Bounded, ContinuousUnbounded, Collector, DeserializationSchema, KafkaRecordDeserializationSchema, KafkaValueOnlyDeserializationSchemaWrapper, KafkaValueOnlyDeserializationSchemaWrapper<T> (+48 more)

### Community 112 - "Runtime connector coordination"
Cohesion: 0.12
Nodes (16): Aligned checkpoint barriers, Checkpoint coordination, Commit semantics (Flink `CommittableManager`), Committer state, Coordinator contracts, Deliberately not ported, Dependencies, File-system checkpoint storage (+8 more)

### Community 114 - "connector-files/src/source.rs"
Cohesion: 0.06
Nodes (13): FileSplitAssignerProvider, FileEnumerator, FileEnumeratorProvider, BulkFormat, AbstractFileSource, AbstractFileSource<T>, ContinuousEnumerationSettings, FileSource (+5 more)

### Community 115 - "broker_split_reader.rs"
Cohesion: 0.14
Nodes (32): COMMITTED_OFFSET, EARLIEST_OFFSET, is_valid_starting_marker(), is_valid_stopping_marker(), LATEST_OFFSET, MIGRATED, verify_initial_offset(), add_splits() (+24 more)

### Community 116 - "OperatorSubtaskState"
Cohesion: 0.04
Nodes (20): OperatorSubtaskState, TaskStateSnapshot, CheckpointMetaData, AsyncCheckpointRunnable, AsyncCheckpointState, Completed, Discarded, Running (+12 more)

### Community 117 - "connector-base/tests/reader.rs"
Cohesion: 0.06
Nodes (46): values(), EndOfStreamAt, Fence, FirstPoll, FirstPoll<F>, flink_add_split_to_existing_fetcher(), flink_add_splits_initializes_state_and_hands_to_manager(), flink_all_fetchers_shutdown_with_leftover_queue_element_reports_more_available() (+38 more)

### Community 118 - "CollisionFs"
Cohesion: 0.05
Nodes (5): CollisionFs, ExistsGuardFs, FailingDeleteFs, FailingMoveFs, NeverExistsFs

### Community 119 - "admin.rs"
Cohesion: 0.07
Nodes (28): admin_client_config(), ADMIN_TIMEOUT, any_cause_is(), client_error(), ClientError, ClientErrorKind, Other, UnknownTopicOrPartition (+20 more)

### Community 120 - "rate_limit.rs"
Cohesion: 0.13
Nodes (9): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+1 more)

### Community 121 - "checkpoint_completed.rs"
Cohesion: 0.06
Nodes (36): can_subsume(), subsume(), a_failed_retry_does_not_discard_operator_state_handles_again(), a_failed_retry_does_not_discard_the_state_handles_again(), BlockingLocation, checkpoint_with(), checkpoint_with_job(), checkpoints_match_compares_ids_and_jobs_in_order() (+28 more)

### Community 122 - "tests/job.rs"
Cohesion: 0.14
Nodes (55): a_failed_run_names_the_last_checkpoint_it_completed(), a_failing_job_exits_nonzero_and_says_why_on_stderr(), a_missing_script_file_exits_nonzero(), a_relative_job_directory_runs_instead_of_panicking(), a_restore_path_that_is_not_a_checkpoint_of_the_job_exits_nonzero(), a_script_file_runs_through_the_engine_and_reports_its_checkpoint(), an_empty_job_directory_exits_nonzero_with_a_configuration_error(), args() (+47 more)

### Community 123 - "OperatorCoordinatorHolder"
Cohesion: 0.06
Nodes (15): AcknowledgeCheckpointEvent, BlockedEvent, CoordinatorState, GatewayState, HolderInner, IncompleteFuturesTracker, IncompleteTrackerState, NO_CHECKPOINT_ID (+7 more)

### Community 124 - "PlanError"
Cohesion: 0.02
Nodes (126): EngineBuilder, V1, BindingIdentity, BindingRegistry, BindingRegistryBuilder, capability_mismatch(), check_identity(), ConfigurationFingerprint (+118 more)

### Community 125 - "RunError"
Cohesion: 0.07
Nodes (21): RunError, Binding, Checkpoint, Commit, Config, Internal, Ownership, Restore (+13 more)

### Community 126 - "file_source_end_to_end.rs"
Cohesion: 0.04
Nodes (35): a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_continuous_source_does_not_read_files_it_already_processed_again(), a_job_without_a_restore_reads_every_line_exactly_once(), a_restored_job_reads_every_line_exactly_once(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_line_exactly_once(), CHILD_DIR_ENV_VAR, child_phase_one() (+27 more)

### Community 127 - "tests/file_sink.rs"
Cohesion: 0.06
Nodes (19): BasePathBucketAssigner, BucketAssignerContext, BucketIdSerializer, a_bulk_format_sink_flushes_and_finishes_a_file_when_it_closes_it(), a_bulk_part_writer_cannot_be_paused(), a_new_bucket_assigner_is_refused_only_after_a_customized_bucket_factory(), a_row_format_sink_writes_commits_and_restores_through_serialized_state(), a_write_to_a_part_file_after_it_was_closed_fails() (+11 more)

### Community 128 - "FactoryRegistry"
Cohesion: 0.07
Nodes (16): dyn DecodingFormatFactory<I>, .NAME, dyn EncodingFormatFactory<I>, .NAME, FactoryInterface, .NAME, table_factory_candidates(), FactoryEntry (+8 more)

### Community 129 - "FutureError"
Cohesion: 0.09
Nodes (15): all_of(), Callback, CompletableFuture<T>, FutureError, CheckpointFailure, Failed, Timeout, Inner (+7 more)

### Community 130 - "checkpointed_input_gate.rs"
Cohesion: 0.08
Nodes (27): BufferOrEvent, CheckpointedInputGate, InputEvent, Barrier, Cancellation, EndOfPartition, InputGate, a_buffer_is_returned_without_reaching_the_handler() (+19 more)

### Community 131 - "fs_local.rs"
Cohesion: 0.07
Nodes (20): a_directory_cannot_be_opened_for_reading(), a_directory_status_is_a_directory_without_a_trailing_slash(), a_file_status_describes_the_file(), a_file_uri_and_a_scheme_less_uri_resolve_to_the_local_file_system(), a_missing_file_is_not_found_with_flinks_message(), a_modification_time_before_1970_is_negative(), an_opened_stream_reads_seeks_and_reports_its_position(), block_locations_of_a_foreign_status_are_refused() (+12 more)

### Community 132 - "local_recoverable_writer.rs"
Cohesion: 0.05
Nodes (35): a_commit_whose_unlink_fails_is_completed_by_the_recovery(), cleanup_recoverable_state_never_deletes_the_staging_file(), close_with_no_data_still_commits_an_empty_file(), commit_after_normal_close_publishes_the_written_bytes(), commit_after_persist_includes_data_written_after_persist(), commit_after_recovery_completes_a_commit_interrupted_after_the_link(), commit_after_recovery_errors_on_a_shorter_staging_file(), commit_after_recovery_finishes_an_interrupted_commit() (+27 more)

### Community 133 - "ProcessingTimeService"
Cohesion: 0.10
Nodes (8): ProcessingTimeService, BucketsBuilder, create_recoverable_writer(), DefaultBulkFormatBuilder<IN>, DefaultRowFormatBuilder<IN>, FileSink<IN>, runtime_exception(), RollOnEveryCheckpoint

### Community 134 - "backchannel.rs"
Cohesion: 0.11
Nodes (27): SourceOutputWrapper<'_, T>, a_channel_exists_until_both_ends_are_closed_and_a_duplicate_does_not_keep_it(), BackchannelFactory, BackchannelFactory<T>, BackchannelImpl, ChannelKey, channels_of_other_subtasks_and_prefixes_are_independent(), ChannelState (+19 more)

### Community 135 - "transaction_abort_strategy.rs"
Cohesion: 0.09
Nodes (20): abort_transaction_of_subtask(), abort_transactions_with_prefix(), an_abort_that_fails_fails_the_strategy(), has_known_prefix(), INITIAL_CHECKPOINT_ID, listing_ignores_transactions_of_other_applications(), listing_test_downscale(), listing_test_downscale_with_intermediate_upscale() (+12 more)

### Community 136 - "Properties"
Cohesion: 0.05
Nodes (31): DeliveryGuarantee, AtLeastOnce, ExactlyOnce, None, a_failure_to_open_the_serializer_is_cannot_initialize_schema(), AbortContext, failure(), get_transactional_producer() (+23 more)

### Community 137 - "broker_sink_fault.rs"
Cohesion: 0.10
Nodes (35): a_broker_restart_between_precommit_and_commit_loses_nothing(), a_commit_while_the_broker_is_down_is_retried(), a_committable_of_a_transaction_that_was_taken_over_fails_with_a_known_reason(), a_restore_aborts_only_the_transactions_after_the_restored_checkpoint(), barrier(), BOOTSTRAP, BROKER, child_commits_and_dies() (+27 more)

### Community 138 - "tests/sink_writer.rs"
Cohesion: 0.12
Nodes (46): FileWriter, ManuallyTriggeredProcessingTimeService, Timer, a_bucket_check_interval_that_is_not_positive_is_refused(), a_pending_file_has_the_size_of_what_was_written(), a_restored_bucket_with_only_pending_files_is_kept_until_they_are_committables(), BUCKET_ID, bucket_is_removed_when_not_active() (+38 more)

### Community 139 - "duration"
Cohesion: 0.07
Nodes (9): EventQueue, JobContext, OperatorAccess, OperatorAccessFactory, OperatorGateway, ReaderContext, TypedSourceStage, Count (+1 more)

### Community 140 - "CheckpointConfig"
Cohesion: 0.15
Nodes (7): check_at_least_minimal(), check_max_concurrent(), check_min_pause(), check_tolerable(), CheckpointConfig, duration_to_millis(), millis_to_duration()

### Community 141 - "StdFileSystem"
Cohesion: 0.06
Nodes (5): LocalFileOperations, same_entry(), same_file(), StdFileSystem, StdOutputStream

### Community 142 - "filesystem/mod.rs"
Cohesion: 0.05
Nodes (29): BulkWriter, closed(), PartOutputStream, texts(), BulkWriteError, Io, Json, Unchecked (+21 more)

### Community 143 - "externalized_snapshot_location.rs"
Cohesion: 0.09
Nodes (25): a_one_letter_scheme_is_a_windows_drive(), build_uri(), build_validates_with_flink_messages(), configured_paths_are_used_only_without_explicit_ones(), decode(), ExternalizedSnapshotLocation, from_local_keeps_the_exact_path(), has_windows_drive() (+17 more)

### Community 144 - "subtask_checkpoint_coordinator.rs"
Cohesion: 0.12
Nodes (43): a_chain_abort_error_still_notifies_the_state_manager(), a_chain_completion_error_still_notifies_the_state_manager(), a_deployed_as_finished_runnable_reports_finished_on_restore(), a_deployed_as_finished_runnable_skips_the_operator_loop(), a_stateless_snapshot_is_reported_as_none(), abort_barrier_does_not_lower_the_last_checkpoint_id(), abort_checkpoint_on_barrier_declines_and_broadcasts_marker(), abort_declines_before_aborting_the_chain() (+35 more)

### Community 146 - "checkpoint_store.rs"
Cohesion: 0.07
Nodes (29): a_closed_cleaner_rejects_new_cleanups(), a_panicking_discard_completes_and_does_not_hang_close(), a_panicking_serial_discard_completes_and_does_not_hang_close(), a_panicking_subsumed_checkpoint_does_not_drop_the_others(), add_returns_the_subsumed_checkpoint_and_runs_post_cleanup(), adding_checkpoints_returns_the_latest(), an_executor_panic_after_the_increment_decrements_and_posts(), checkpoint() (+21 more)

### Community 147 - "CheckpointProperties"
Cohesion: 0.02
Nodes (42): DEFAULT_MAX_QUEUED_REQUESTS, CheckpointFailureManager, EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE, UNKNOWN_CHECKPOINT_ID, UNLIMITED_TOLERABLE_FAILURE_NUMBER, HEADER_MAGIC_NUMBER, METADATA_FORMAT_VERSION, CheckpointCoordinatorConfiguration (+34 more)

### Community 148 - "PendingCheckpoint"
Cohesion: 0.04
Nodes (17): CoordinatorInner, CoordinatorSnapshot, INVALID_CHECKPOINT_ID, NUM_GHOST_CHECKPOINT_IDS, TriggerScheduler, MetadataStreamWriter, now_millis(), PendingCheckpoint (+9 more)

### Community 149 - "tests/filesystem.rs"
Cohesion: 0.08
Nodes (26): a_create_failure_never_calls_delete_and_leaves_the_directory_alone(), a_failing_close_deletes_exactly_the_created_path_and_fails(), a_failing_sync_fails_close_and_get_handle(), a_write_at_or_above_threshold_flushes_immediately(), a_zero_threshold_always_produces_a_file(), allow_relative_paths_false_produces_an_absolute_file_handle(), an_inline_handles_name_is_the_full_would_be_path(), create_stream_gives_up_after_ten_attempts() (+18 more)

### Community 150 - "CheckpointTriggerRequest"
Cohesion: 0.11
Nodes (12): a_full_non_periodic_queue_rejects_the_new_request_without_completing_it(), a_minimum_pause_drop_is_returned_for_completion(), CheckpointRequestDecider, CheckpointTriggerRequest, decider(), FixedClock, NEXT_REQUEST_SEQUENCE, request() (+4 more)

### Community 151 - "tests/session.rs"
Cohesion: 0.09
Nodes (40): a_column_selected_twice_is_refused_by_the_projection(), a_column_type_the_sink_does_not_have_is_a_schema_mismatch(), a_connector_that_is_only_a_sink_cannot_be_read(), a_different_column_count_is_a_schema_mismatch(), a_duplicate_table_name_is_refused(), a_nullable_column_cannot_feed_a_not_null_column(), a_script_becomes_a_source_projection_sink_plan(), a_script_that_fails_leaves_the_catalog_as_it_was() (+32 more)

### Community 152 - "kafka_committer.rs"
Cohesion: 0.10
Nodes (25): TransactionFinished, a_committable_that_cannot_be_read_fails_the_attempt(), a_fenced_request_is_described_for_both_naming_strategies(), Calls, committer(), drain(), EPOCH, KafkaCommitter (+17 more)

### Community 153 - "CsvParser"
Cohesion: 0.14
Nodes (9): CsvParser, Token, EndArray, EndObject, FieldName, StartArray, StartObject, ValueNull (+1 more)

### Community 154 - "KafkaSinkContext"
Cohesion: 0.08
Nodes (12): TestSinkContext, KafkaSinkContext, Constant, Context, DynamicKafkaRecordSerializationSchema, FlinkFixedPartitioner, the_fixed_partitioner_gives_each_instance_one_partition(), the_fixed_partitioner_refuses_a_negative_instance_id() (+4 more)

### Community 156 - "table_factory.rs"
Cohesion: 0.07
Nodes (48): a_column_the_bridge_cannot_convert_is_refused_when_the_table_is_created(), a_copy_of_a_source_and_a_sink_is_the_same_table(), a_delete_is_refused_by_an_insert_only_sink_before_anything_is_sent(), a_failed_write_poisons_the_writer_for_every_later_call(), a_group_offsets_start_without_a_group_id_is_a_validation_error_not_a_panic(), a_key_prefix_requires_except_key_and_prefixed_fields(), a_minimal_table_becomes_a_source_with_flinks_defaults(), a_pooling_writer_is_creatable_without_transactions() (+40 more)

### Community 157 - "test_utils.rs"
Cohesion: 0.08
Nodes (11): NoopStateInputStream, QueuedTimer, RecordingWatermarkOutput, TestClock, TestProcessingTimeService, TestProcessingTimeServiceInner, TestTimerHandle, TestTimerState (+3 more)

### Community 158 - "java_text.rs"
Cohesion: 0.07
Nodes (66): base64_encode(), check_nano_of_day(), civil_from_days(), date_time_exception(), double_to_string(), float_to_string(), formatting_matches_java(), iso_local_date() (+58 more)

### Community 159 - "operator_coordinator_holder.rs"
Cohesion: 0.15
Nodes (31): a_checkpoint_waits_for_pending_events_before_completing(), a_checkpoint_whose_gateways_were_reopened_fails(), a_coordinator_checkpoint_error_fails_the_result(), a_failed_attempt_fails_tracked_events_and_forwards_the_failure(), a_failing_pending_event_fails_the_checkpoint(), a_later_running_attempt_is_announced_to_the_coordinator(), a_partial_gateway_close_panics(), a_regressing_checkpoint_id_fails_the_checkpoint() (+23 more)

### Community 161 - "tests/filesystem_checkpoint_storage.rs"
Cohesion: 0.07
Nodes (18): a_directory_pointer_missing_metadata_names_the_file_and_tells_the_caller_to_use_it_directly(), a_relative_pointer_resolves_to_the_qualified_absolute_pointer(), checkpoint_id_zero_and_the_maximum_threshold_are_both_legal(), directory_layout_uses_the_exact_flink_names(), dispose_on_failure_is_idempotent_on_a_missing_directory(), dispose_on_failure_removes_the_whole_checkpoint_directory(), dispose_storage_location_refuses_non_empty_succeeds_once_empty_and_is_idempotent(), empty_pointer_error_text_is_pinned() (+10 more)

### Community 162 - "MemorySize"
Cohesion: 0.08
Nodes (14): decimal_digits(), leading_ascii_digits(), MemorySize, .MAX_VALUE, .ZERO, MemoryUnit, Bytes, GigaBytes (+6 more)

### Community 163 - "ChangelogMode"
Cohesion: 0.02
Nodes (34): RowKind, Delete, Insert, UpdateAfter, UpdateBefore, UnsupportedRowKindByte, ALL, Encoding (+26 more)

### Community 164 - "Value"
Cohesion: 0.04
Nodes (44): build(), Column, BigInt, Binary, Boolean, Date, Decimal, Double (+36 more)

### Community 165 - "FsOutputStream"
Cohesion: 0.14
Nodes (5): FsOutputStream, WriteMode, NoOverwrite, Overwrite, RecordingArgsFs

### Community 166 - "tests/split.rs"
Cohesion: 0.12
Nodes (34): PendingSplitsCheckpointSerializer, a_checkpoint_prints_its_splits_and_paths(), a_checkpoint_with_a_wrong_magic_number_is_refused(), a_position_of_no_offset_and_zero_records_is_no_position(), a_split_describes_a_region_of_a_file(), a_truncated_checkpoint_is_an_end_of_file(), assert_checkpoints_equal(), assert_splits_equal() (+26 more)

### Community 167 - "broker_source_reader.rs"
Cohesion: 0.17
Nodes (32): Base, KafkaSourceReader, consume_records(), env(), get_split(), get_splits(), Harness, NUM_RECORDS_PER_SPLIT (+24 more)

### Community 168 - "StorageConfigError"
Cohesion: 0.08
Nodes (15): CheckpointStorageKind, ConfigurableCustom, Custom, FileSystem, JobManager, CheckpointStorageLoader, ConfigurableCheckpointStorage, FILE_SYSTEM_STORAGE_NAME (+7 more)

### Community 169 - "aligned_barrier_handler.rs"
Cohesion: 0.09
Nodes (28): a_cancellation_barrier_aborts_the_pending_checkpoint(), a_cancellation_for_a_completed_checkpoint_is_ignored(), a_cancellation_future_carries_the_typed_failure(), a_duplicate_barrier_on_one_channel_does_not_advance_the_alignment(), a_future_for_an_unstarted_checkpoint_panics(), a_late_barrier_for_a_completed_checkpoint_resumes_the_channel(), a_multi_channel_checkpoint_blocks_until_every_barrier_is_aligned(), a_multi_checkpoint_barrier_sequence_triggers_in_order() (+20 more)

### Community 170 - "standardcharsets"
Cohesion: 0.08
Nodes (5): Utf8StringRun, FormatRun, BigDecimalStringRun, DecimalRun, TimestampRun

### Community 171 - "text_line.rs"
Cohesion: 0.08
Nodes (15): TextLineInputFormat, .DEFAULT_CHARSET_NAME, a_carriage_return_line_feed_pair_across_the_read_size_is_one_terminator(), a_charset_name_that_is_not_supported_fails_with_the_name_as_java_does(), a_closed_reader_releases_its_stream_and_cannot_read(), a_multi_byte_character_across_the_read_size_is_decoded_whole(), a_simple_format_refuses_a_stream_that_does_not_start_at_zero(), an_unknown_character_set_fails_when_the_reader_is_created() (+7 more)

### Community 172 - "T"
Cohesion: 0.08
Nodes (6): ConfigOption<T>, ParseValue, TypedConfigOptionBuilder<T>, AscendingTimestampsWatermarks<T>, BoundedOutOfOrdernessWatermarks<T>, T

### Community 173 - "broker_fault.rs"
Cohesion: 0.10
Nodes (34): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_completed_checkpoint_commits_its_offsets_to_the_broker(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates() (+26 more)

### Community 174 - "CharSource"
Cohesion: 0.13
Nodes (10): Bootstrapper, conversion_error(), Encoding, Utf16, Utf32, Utf8, Utf16Reader, Utf32Reader (+2 more)

### Community 175 - "CsvGenerator<W>"
Cohesion: 0.18
Nodes (6): CsvGenerator<W>, Java, illegal_surrogate(), Result, units(), Utf8Writer<W>

### Community 176 - "savepoint_restore_settings.rs"
Cohesion: 0.14
Nodes (3): explicit(), to_configuration_with_partial_settings(), to_configuration_writes_explicit_values()

### Community 178 - "committable_serializer.rs"
Cohesion: 0.13
Nodes (32): a_huge_list_count_is_rejected_without_allocating_it(), checkpoint_ids_survive_the_round_trip(), collector_with(), committable(), corrupt_inner_versions_and_fields_are_rejected(), frame(), frame_error(), frame_with_extra() (+24 more)

### Community 179 - "tests/script.rs"
Cohesion: 0.11
Nodes (28): parse_script(), a_clause_that_is_not_looked_at_is_not_dropped(), a_duplicate_option_key_is_refused_by_name(), a_large_table_is_checked_in_linear_time(), a_script_splits_into_its_statements_in_order(), a_syntax_error_names_the_position_not_the_text(), aliases_qualifiers_and_quoted_names(), column() (+20 more)

### Community 180 - "factory_interfaces.rs"
Cohesion: 0.09
Nodes (12): context(), context_defaults_derive_from_the_catalog_table(), FakeContext, format_factories_pass_the_format_options_and_formats_get_the_row_type(), option_handles_validate_values_like_get(), schema(), Seen, table() (+4 more)

### Community 181 - "option.rs"
Cohesion: 0.07
Nodes (29): CheckedFormat, ConfigOptions, ElementParse, FormatValue, ListConfigOptionBuilder, OptionBuilder, prefixed_fallback_keys_are_deprecated(), ScalarParse (+21 more)

### Community 182 - "Uri"
Cohesion: 0.08
Nodes (9): directly_supported_plugins(), dyn FileSystem, FileSystemFactory, compare_ignoring_case(), compare_optional(), compare_utf16(), Uri, CountingFactory (+1 more)

### Community 183 - "fs_write.rs"
Cohesion: 0.15
Nodes (32): a_recoverable_of_another_writer_is_refused(), close_with_no_data(), commit_after_normal_close(), commit_after_persist(), commit_after_recovery(), concurrent_mkdirs(), create_without_overwrite_refuses_an_existing_file(), creating_file_in_current_directory_with_relative_path() (+24 more)

### Community 184 - "sink_serializers.rs"
Cohesion: 0.07
Nodes (24): FileCommitter<IN>, FileSinkCommittable, a_failure_of_the_file_committer_is_returned(), assert_bucket_state_equals(), assert_committable_equals(), cleanup_in_progress_files(), commit_multiple(), commit_pending_file() (+16 more)

### Community 185 - "DiffGen"
Cohesion: 0.15
Nodes (3): DiffGen, FakeRetriever, Thrower

### Community 187 - "CsvError"
Cohesion: 0.16
Nodes (7): CsvDecoder, finish(), CsvError, Io, Mapping, Parse, Location

### Community 188 - "CheckpointFailureReason"
Cohesion: 0.06
Nodes (27): CheckpointFailureReason, .ALL, BlockingOutputExist, ChannelStateSharedStreamException, CheckpointAsyncException, CheckpointCoordinatorShutdown, CheckpointCoordinatorSuspend, CheckpointDeclined (+19 more)

### Community 189 - "RecordingFs"
Cohesion: 0.09
Nodes (4): dropping_without_finalizing_leaves_the_target_absent_and_the_staging_file_in_place(), FailingCloseFs, FirstPosFailsFs, RecordingFs

### Community 190 - "Path"
Cohesion: 0.18
Nodes (8): check_path_arg(), has_windows_drive(), io::Error, Path, PathError, resolve(), build_server_uri(), build_uri()

### Community 191 - "transaction_naming_strategy.rs"
Cohesion: 0.07
Nodes (19): TransactionAbortStrategyImpl, Listing, Probing, a_producer_that_cannot_be_created_is_the_error(), incrementing_initializes_the_gap_left_by_aborted_checkpoints(), incrementing_requires_a_later_checkpoint(), incrementing_uses_the_next_checkpoint_id(), pooling_takes_the_first_offset_that_is_not_ongoing() (+11 more)

### Community 192 - "flink_table_differential.rs"
Cohesion: 0.07
Nodes (31): CASES, Expected, expected(), Err, Exc, Ok, hex(), kind_named() (+23 more)

### Community 193 - "enumerators.rs"
Cohesion: 0.19
Nodes (22): a_failed_discovery_is_skipped_and_the_next_one_goes_on(), a_path_seen_before_is_not_assigned_again(), a_reader_that_left_the_queue_head_is_skipped(), a_static_enumerator_takes_splits_back_and_reassigns_them(), asking_again_replaces_the_hostname_of_the_waiting_reader(), Context, create_continuous_enumerator(), create_random_split() (+14 more)

### Community 194 - "arc"
Cohesion: 0.03
Nodes (68): MAX_RETRIES, schema(), BridgeError, change_batch_of_row(), check_topic_hashes(), OffsetIdentity, RecordIdentity, RecordIdentityMapper (+60 more)

### Community 195 - "checkpoints_load_and_validate.rs"
Cohesion: 0.16
Nodes (27): load_and_validate_checkpoint(), a_byte_flip_and_truncation_sweep_never_panics_with_an_unexpected_message(), a_changed_max_parallelism_is_accepted_when_the_vertex_can_rescale(), a_corrupt_metadata_file_is_a_clean_error_not_a_panic(), a_later_vertex_claiming_the_same_operator_id_overwrites_the_earlier_one(), a_mapped_coordinator_only_state_is_kept(), a_mapped_fully_finished_operator_is_kept_intact(), a_max_parallelism_mismatch_panics() (+19 more)

### Community 196 - "Parser"
Cohesion: 0.12
Nodes (21): append_escape(), decode(), define_string(), is_iso_control(), is_space_char(), is_windows_root_dir(), join(), maybe_add_leading_dot() (+13 more)

### Community 198 - "broker_source_itcase.rs"
Cohesion: 0.15
Nodes (23): builder(), env(), execute_and_verify(), PartitionAndValue, run(), test_aborted_transaction_follows_the_consumers_isolation_level(), test_basic_read(), test_basic_read_without_group_id() (+15 more)

### Community 199 - "ListSplit"
Cohesion: 0.09
Nodes (7): AssignedSerializer, EnumState, ListEnumerator, ListReader, ListSource, ListSplit, SplitSerializer

### Community 200 - "checkpoint_request_decider.rs"
Cohesion: 0.19
Nodes (25): a_forced_request_runs_immediately_even_when_pending_is_full(), a_new_request_is_dropped_when_the_queue_holds_only_user_requests(), a_non_periodic_request_bypasses_the_minimum_pause(), a_periodic_checkpoint_is_dropped_inside_the_minimum_pause(), a_regular_request_is_queued_while_pending_is_full(), a_request_is_queued_while_too_many_checkpoints_are_cleaning(), abort_all_fails_every_queued_request(), an_empty_queue_chooses_nothing() (+17 more)

### Community 201 - "tests/metadata_output_stream.rs"
Cohesion: 0.10
Nodes (10): an_empty_stream_still_creates_a_file_and_handle(), constructing_over_an_existing_target_is_rejected(), exclusive_checkpoint_dir_returns_the_constructor_argument(), FailingCloseOutputStream, FirstPosFailsOutputStream, NoExclusiveDirStream, std_fs(), the_target_does_not_exist_until_finalized() (+2 more)

### Community 202 - "BigDecimal"
Cohesion: 0.08
Nodes (10): ArithmeticError, BIG_INTEGER_MAX_POWER_TEN, BigDecimal, character_digit(), DIGIT_BLOCKS, increment(), NumberFormatError, parse_exponent() (+2 more)

### Community 203 - "SinkDiffGen"
Cohesion: 0.09
Nodes (6): Ctx, NamingCtx, Range, Sc, SinkDiffGen, KafkaPartitioner<String>

### Community 205 - "ZoneId"
Cohesion: 0.19
Nodes (9): date_time_exception(), NOT_IN_JAVA, offset_id(), Rules, Fixed, Region, ZoneId, ZoneIdError (+1 more)

### Community 206 - "random"
Cohesion: 0.13
Nodes (10): main(), hx(), main(), main(), case(), config(), hexunits(), main() (+2 more)

### Community 207 - "write_operator_backend_serialization_proxy"
Cohesion: 0.14
Nodes (31): OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION, push_string(), push_u16_len(), read_operator_backend_serialization_proxy(), read_operator_backend_serialization_proxy_header(), read_string(), read_u16_len(), read_u32() (+23 more)

### Community 208 - "Item"
Cohesion: 0.10
Nodes (30): DateTimeBucketAssigner, DEFAULT_FORMAT_STRING, civil_from_days(), DateTimeFormatter, days_from_civil(), format_items(), format_offset(), format_value() (+22 more)

### Community 210 - "connector-files/tests/support/mod.rs"
Cohesion: 0.10
Nodes (7): CloseTestingInputStream, lock(), PeriodicAction, Random, SplitAssignmentState, TestingSplitEnumeratorContext, TestingSplitEnumeratorContext<S>

### Community 211 - "BlockLocation"
Cohesion: 0.07
Nodes (5): LocalBlockLocation, LocalFileStatus, BlockLocation, LocatedFileStatus, TestBlockLocation

### Community 212 - "EndTransactionError"
Cohesion: 0.19
Nodes (13): BrokerAddress, Connection, EndTransactionError, InvalidTxnState, Other, ProducerFenced, Retriable, UnknownProducerId (+5 more)

### Community 213 - "Broker"
Cohesion: 0.07
Nodes (12): Broker, CONTAINER_LABEL, CONTAINER_PREFIX, DrainedRecord, free_port(), IMAGE, podman(), podman_ok() (+4 more)

### Community 214 - "flink_differential.rs"
Cohesion: 0.11
Nodes (21): RecordsWithSplitIds, CASES, describe(), enumerator_state_errors_match_flink(), flinks_multi_entry_states_deserialize_to_the_same_content(), java_message(), label(), offsets_initializer_validation_matches_flink() (+13 more)

### Community 215 - "CsvRowDataDeserializationSchemaBuilder"
Cohesion: 0.13
Nodes (7): CsvRowDataDeserializationSchemaBuilder, Feature, AllowTrailingComma, EmptyStringAsNull, FailOnMissingColumns, IgnoreTrailingUnmappable, TrimSpaces

### Community 216 - "time.rs"
Cohesion: 0.13
Nodes (18): duration_overflow(), NANOS_PER_SECOND, nanos_per_unit(), parse_iso_component(), parse_iso_duration(), parse_iso_number(), parse_iso_total_nanos(), parse_unit() (+10 more)

### Community 217 - "StateInputStream"
Cohesion: 0.07
Nodes (5): StateInputStream, StdInputStream, ByteStateHandleInputStream, read_all(), DeleteAlwaysFailsFs

### Community 218 - "OwnershipError"
Cohesion: 0.10
Nodes (15): OwnershipError, CorruptIdentity, ForeignCheckpoint, GenerationExhausted, Io, MissingPlanRecord, NoCheckpoint, Owned (+7 more)

### Community 220 - "tests/processing_time.rs"
Cohesion: 0.16
Nodes (16): a_callback_can_cancel_its_own_timer(), a_cancelled_timer_never_fires(), a_fixed_delay_timer_reschedules_itself(), a_periodic_timer_at_max_stops_instead_of_spinning(), a_periodic_timer_reschedules_itself(), a_timer_fires_once_at_its_deadline(), callback(), DefaultMethodService (+8 more)

### Community 221 - "E"
Cohesion: 0.13
Nodes (3): MutableRecordAndPosition<E>, RecordAndPosition<E>, .NO_OFFSET

### Community 222 - "Job"
Cohesion: 0.22
Nodes (11): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), assert_every_record_exactly_once(), Job, phase_one() (+3 more)

### Community 223 - "impl_/stream_format_adapter.rs"
Cohesion: 0.14
Nodes (9): get_common_suffixes(), get_decompressor_suffix_for_file_name(), AdapterReader, AdapterReader<T>, BatchTracker, checked_down_cast(), open_stream(), StreamFormatAdapter<T> (+1 more)

### Community 224 - "enumerate_all_dir.rs"
Cohesion: 0.20
Nodes (22): FileFilter, create_enumerator(), enumerate(), Kind, BlockSplitting, NonSplitting, KINDS, multi_block_fs() (+14 more)

### Community 225 - "LoopExecutor"
Cohesion: 0.10
Nodes (7): SerializerAdapter, SerializerAdapter<S>, StageContext, LoopExecutor, LoopTimer, Periodic, Task

### Community 226 - "ReadableConfig"
Cohesion: 0.07
Nodes (52): ReadableConfig, catch(), check_key_format(), Decoding, Encoding, key_decoding_format(), key_encoding_format(), NoSinkContext (+44 more)

### Community 227 - "generator.rs"
Cohesion: 0.07
Nodes (25): Buffered, Bool, Double, Float, Int, Long, Null, Number (+17 more)

### Community 228 - "btreeset"
Cohesion: 0.21
Nodes (7): is_local(), is_null_or_whitespace_only(), LocalityAwareSplitAssigner, LocatableSplitChooser, normalize_host_name(), SplitWithInfo, partitions_compare_by_key_regardless_of_registration_order()

### Community 229 - "ConfigEnum"
Cohesion: 0.08
Nodes (13): ConfigEnum, .VARIANTS, ExternalizedCheckpointRetention, DeleteOnCancellation, NoExternalizedCheckpoints, RetainOnCancellation, .VARIANTS, RecoveryClaimMode (+5 more)

### Community 230 - "DataInputDeserializer<'a>"
Cohesion: 0.19
Nodes (4): DataInputDeserializer<'a>, eof(), HIGH_BIT, invalid()

### Community 231 - "SplitT"
Cohesion: 0.13
Nodes (10): Cursor, Cursor<'a>, length_field(), PendingSplitsCheckpoint, PendingSplitsCheckpoint<SplitT>, PendingSplitsCheckpointSerializer<SplitT>, VERSION, VERSION_1_MAGIC_NUMBER (+2 more)

### Community 234 - "splitter.rs"
Cohesion: 0.17
Nodes (15): is_java_whitespace(), consume_in_quotes(), consume_unquoted(), hostile_splitter_inputs_do_not_panic(), process_tokens(), structured_options_splitter_table(), StructuredOptionsSplitter, Token (+7 more)

### Community 235 - "World"
Cohesion: 0.08
Nodes (7): Fault, NoCommitter, None, NoSinkProvider, NoSourceProvider, ModelConnector, World

### Community 236 - "tests/assigners.rs"
Cohesion: 0.26
Nodes (11): create_split(), ids(), test_assignment_all_for_remote_host(), test_assignment_all_for_same_host(), test_assignment_mixed_local_host(), test_assignment_multi_local_host(), test_assignment_of_many_splits_randomly(), test_assignment_some_for_remote_host() (+3 more)

### Community 237 - "fs_path.rs"
Cohesion: 0.14
Nodes (6): child_paths_resolve_like_flinks_path_constructor(), make_qualified(), parsing(), path(), path_from_string(), suffix_checks_the_child_before_the_parent_like_flink()

### Community 238 - "Field"
Cohesion: 0.11
Nodes (18): Field, AlignedWeekOfMonth, ClockHourOfAmPm, ClockHourOfDay, DayOfMonth, DayOfYear, HourOfAmPm, HourOfDay (+10 more)

### Community 239 - "tests/enumerate.rs"
Cohesion: 0.25
Nodes (20): a_custom_file_filter_decides_what_is_enumerated(), a_directory_that_cannot_be_listed_fails_the_enumeration(), a_local_directory_is_enumerated_with_real_metadata(), a_path_that_does_not_exist_is_an_error(), both(), custom_non_splittable_suffixes_replace_the_default_ones(), files_with_a_compression_suffix_are_not_split_by_blocks(), multi_block_fs() (+12 more)

### Community 240 - "tests/data.rs"
Cohesion: 0.08
Nodes (5): STRING_CASE_COUNT, STRING_CASES, STRINGS, UTF_CASE_COUNT, UTF_CASES

### Community 242 - "org.apache.flink.table.data.RowData"
Cohesion: 0.19
Nodes (3): RowDeStub, RowSerStub, Collector<RowData>

### Community 243 - "CountingFileSystem"
Cohesion: 0.09
Nodes (4): FileSystemKind, FileSystem, ObjectStore, CountingFileSystem

### Community 244 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 245 - "T"
Cohesion: 0.05
Nodes (22): Records, FileRecords, FileRecords<T>, FileSourceRecordEmitter, FileSourceRecordEmitter<T, SplitT>, a_failed_close_keeps_the_reader_for_the_next_fetch(), EmptyFormat, EmptyReader (+14 more)

### Community 246 - "tests/date_time_bucket_assigner.rs"
Cohesion: 0.14
Nodes (8): CASE_COUNT, CASES, DIFFERENCES, MockedContext, panic_text(), TEST_TIME_IN_MILLIS, unhex(), zone_ids_and_bucket_ids_agree_with_java_on_generated_inputs()

### Community 247 - "Utf8Reader"
Cohesion: 0.29
Nodes (3): conversion_error(), read_java(), Utf8Reader

### Community 249 - "gen_ser_cases.py"
Cohesion: 0.29
Nodes (10): Table connector tests, D(), F(), long_text(), main(), opt(), R(), S() (+2 more)

### Community 251 - "sql/src/types.rs"
Cohesion: 0.23
Nodes (4): arrow_type(), decimal(), refuse(), UNBOUNDED

### Community 252 - "ConfigurationUtils"
Cohesion: 0.11
Nodes (5): ConfigurationUtils, GlobalConfiguration, .HIDDEN_CONTENT, .SENSITIVE_KEYS, parse_string_map()

### Community 253 - "TestInProgressFileRecoverable"
Cohesion: 0.14
Nodes (4): InProgressWrapperSerializer, PendingWrapperSerializer, TestInProgressFileRecoverable, TestPendingFileRecoverable

### Community 254 - "parser.rs"
Cohesion: 0.10
Nodes (16): CharSource, DecoderFeatures, Utf8Reader, CsvParserFeatures, IterState, Closed, HasValue, MayHaveValue (+8 more)

### Community 255 - "Node"
Cohesion: 0.25
Nodes (7): is_null(), Node, Array, Null, Object, Text, dump()

### Community 256 - "tests.rs"
Cohesion: 0.23
Nodes (12): open_bytes(), open_stream(), Chunked, err(), feature(), hex_units(), lossy_hex(), normalize_lone_surrogates() (+4 more)

### Community 258 - "checkpoint_options.rs"
Cohesion: 0.17
Nodes (3): describe(), keys_defaults_and_deprecated_keys(), row()

### Community 259 - "Charset"
Cohesion: 0.21
Nodes (8): Charset, Iso8859_1, UsAscii, Utf8, decode_utf8(), decode_utf8_like_java(), is_not_continuation(), malformed_utf8_is_replaced_as_the_jdk_does()

### Community 260 - "Kafka connector"
Cohesion: 0.15
Nodes (13): Building, Committing a transaction another producer opened, Deviations and deferrals, Flink classes, Kafka connector, Pin, Sink, Sink classes (+5 more)

### Community 261 - "FileSourceReader<T, SplitT>"
Cohesion: 0.14
Nodes (3): FileSourceReader<T, SplitT>, FileSourceReaderHooks, FileSourceSplitState

### Community 262 - "CheckpointTransaction"
Cohesion: 0.15
Nodes (11): CheckpointTransaction, orders_by_checkpoint_then_transactional_id(), a_finished_transaction_does_not_subsume_later_ones(), a_finished_transaction_leaves_the_ongoing_ones(), a_transaction_that_is_tracked_twice_is_an_illegal_state(), an_unmatched_transaction_changes_nothing(), ids(), ProducerPool (+3 more)

### Community 263 - "TernaryBoolean"
Cohesion: 0.19
Nodes (4): TernaryBoolean, False, True, Undefined

### Community 265 - "file_source.rs"
Cohesion: 0.18
Nodes (20): a_bounded_source_assigns_the_files_it_found_and_then_signals_no_more_splits(), a_continuous_source_starts_with_the_files_found_and_discovers_new_ones(), a_file_enumerator_provider_creates_independent_enumerators(), a_reader_needs_a_tokio_runtime(), a_reader_runs_on_the_supplied_runtime(), a_restored_bounded_enumerator_assigns_the_checkpointed_splits(), a_restored_enumerator_continues_from_the_checkpoint(), a_source_is_bounded_unless_it_monitors_continuously() (+12 more)

### Community 267 - "unescape_java"
Cohesion: 0.29
Nodes (7): digit16(), illegal_argument(), is_octal(), parse_hex4(), unescape_java(), unescape_java_matches_commons_text(), unhex()

### Community 268 - "State"
Cohesion: 0.18
Nodes (11): State, DocEnd, DocStart, InArray, MissingName, MissingValue, NamedValue, NextEntry (+3 more)

### Community 269 - "tests/job_dir.rs"
Cohesion: 0.18
Nodes (17): a_checkpoint_outside_the_job_directory_cannot_be_judged_and_is_refused(), a_checkpoint_without_published_metadata_or_a_plan_record_is_told_apart_from_a_foreign_one(), a_crashed_writers_temporary_file_is_never_read_as_the_identity(), a_directory_has_one_owner_at_a_time_and_dropping_releases_it(), a_restore_is_judged_against_the_plan_of_the_checkpoint_it_names(), an_exhausted_generation_counter_is_refused(), an_identity_that_does_not_parse_is_refused_and_left_alone(), another_process_cannot_take_a_directory_while_a_process_owns_it() (+9 more)

### Community 270 - "ConfigError"
Cohesion: 0.07
Nodes (6): R, raw_value_from_option(), ReadableConfigOptions, ConfigError, FallbackKey, ConfigOption<T>

### Community 271 - "Class"
Cohesion: 0.10
Nodes (20): append_escape(), Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex (+12 more)

### Community 272 - "decoder.rs"
Cohesion: 0.33
Nodes (6): char_desc(), INT_CR, INT_LF, INT_SPACE, is_iso_control(), TOKEN_BUFFER_LEN

### Community 274 - "fs_path_corpus.rs"
Cohesion: 0.28
Nodes (8): collection_round_trip_property(), list_of_maps_round_trips_or_is_rejected(), CORPUS, CORPUS_INPUTS, describe(), every_corpus_input_matches_the_reference(), outcome(), text()

### Community 275 - "support/context.rs"
Cohesion: 0.18
Nodes (5): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, MockSplitEnumeratorContext, PeriodicCall

### Community 277 - "Expected"
Cohesion: 0.11
Nodes (20): Accessor, Boolean, Bytes, Double, Float, Int, accessor_key(), Long (+12 more)

### Community 278 - "Connector contracts"
Cohesion: 0.25
Nodes (7): Config utilities, Configuration model, Connector contracts, Data serializers, File systems, Sink writer context and processing time, Source reader context

### Community 280 - "File connector"
Cohesion: 0.29
Nodes (6): Deviations and deferrals, File connector, Flink classes, Sink, Sink classes, Tests

### Community 282 - "tests/serialization_schema.rs"
Cohesion: 0.20
Nodes (14): arrow_type(), bulk(), chain(), hex_units(), io_chain(), logical(), options(), parse_row() (+6 more)

### Community 284 - "SqlError"
Cohesion: 0.11
Nodes (15): SqlError, DuplicateColumn, DuplicateOption, DuplicateTable, InvalidOption, MultipleInserts, NoInsert, Plan (+7 more)

### Community 285 - "Clock"
Cohesion: 0.12
Nodes (4): Clock, clock_processing_time(), ProcessingTimeService, FixedClock

### Community 286 - "block.rs"
Cohesion: 0.16
Nodes (4): a_wake_from_another_thread_completes_the_future_before_the_timeout(), block_on_with_timeout(), Flag, Unpark

### Community 287 - "KafkaCommittable"
Cohesion: 0.22
Nodes (5): KafkaCommittable, KafkaCommittableSerializer, test_committable_ser_de(), the_layout_is_the_epoch_then_the_producer_id_then_the_id(), serialize_committable()

### Community 288 - "signal.rs"
Cohesion: 0.20
Nodes (8): a_second_signal_during_the_final_checkpoint_changes_nothing(), a_sigterm_takes_and_commits_a_final_checkpoint_releases_the_lock_and_exits_cleanly(), CHILD_ENV, Guard, run_child_and_signal(), sigint_stops_the_job_the_same_way(), signal(), wait_for()

### Community 290 - "OperatorAccess"
Cohesion: 0.14
Nodes (4): EventQueue, OperatorAccess, OperatorGateway, ReaderContext

### Community 291 - "CSV format"
Cohesion: 0.33
Nodes (5): CSV format, Differences from Flink, Flink classes, How the port is checked, Tests

### Community 293 - "tests/checkpoint_config.rs"
Cohesion: 0.23
Nodes (10): configuration(), configure_applies_the_checkpoint_directory(), configure_reports_invalid_values_without_panicking(), externalized_retention_row(), hostile_values_never_panic(), panic_text(), Spec, spec_rows_are_not_overridden_when_unset() (+2 more)

### Community 297 - "reader_format.rs"
Cohesion: 0.26
Nodes (6): CsvReaderFormat, CsvReaderFormat<T>, Reader, Reader<T>, RecordConverter, to_io()

### Community 308 - "tests/deserialization_schema.rs"
Cohesion: 0.31
Nodes (9): arrow_type(), chain(), deserialization_matches_flink(), dump(), hex_units(), logical(), normalize(), run() (+1 more)

### Community 309 - "sql/src/lib.rs"
Cohesion: 0.25
Nodes (9): DEFAULT_CATALOG, DEFAULT_DATABASE, ColumnDefinition, CreateTemporaryTable, InsertSelect, SelectColumn, Statement, CreateTemporaryTable (+1 more)

### Community 313 - "client_config.rs"
Cohesion: 0.42
Nodes (7): java_only_properties_do_not_reach_librdkafka_and_none_becomes_error(), NOT_FOR_LIBRDKAFKA, test_consumer_client_rack_supplier(), test_set_consumer_client_rack_ignores_null_and_empty(), the_client_default_isolation_level_is_read_uncommitted(), to_client_config(), to_consumer_config()

### Community 316 - "koral"
Cohesion: 0.29
Nodes (6): Job identity and ownership, koral, Not covered, Notes, Registering a connector, The job

## Knowledge Gaps
- **543 isolated node(s):** `Bytes`, `KiloBytes`, `MegaBytes`, `GigaBytes`, `TeraBytes` (+538 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 3631 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **53 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Configuration` connect `Configuration` to `checkpoint_options.rs`, `FileSourceReader<T, SplitT>`, `ternary_boolean.rs`, `file_source.rs`, `DynamicTableSource`, `duration`, `CheckpointConfig`, `ConfigError`, `externalized_snapshot_location.rs`, `flink_ported.rs`, `support/context.rs`, `src/factory_util.rs`, `table_factory.rs`, `io`, `OperatorAccess`, `Configuration`, `SourceError`, `tests/checkpoint_config.rs`, `broker_source_reader.rs`, `StorageConfigError`, `reader_format.rs`, `text_line.rs`, `T`, `savepoint_restore_settings.rs`, `factory_interfaces.rs`, `option.rs`, `flink_table_differential.rs`, `tests/checkpoint_storage_loader.rs`, `tests/configuration.rs`, `kafka_source_end_to_end.rs`, `broker_source_itcase.rs`, `rc`, `tests/factory_util.rs`, `ConfigOption`, `connector-files/tests/support/mod.rs`, `SplitEnumeratorContext`, `OptionRef`, `impl_/stream_format_adapter.rs`, `ReadableConfig`, `SourceReaderContext`, `connector-files/tests/reader.rs`, `tests/builder.rs`, `PlanError`, `connector-files/src/source.rs`, `T`, `ConfigurationUtils`, `file_source_end_to_end.rs`?**
  _High betweenness centrality (0.042) - this node is a cross-community bridge._
- **Are the 3 inferred relationships involving `OperatorId` (e.g. with `.operator_id()` and `OPERATOR_ID`) actually correct?**
  _`OperatorId` has 3 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Bytes`, `KiloBytes`, `MegaBytes` to the rest of the system?**
  _543 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `sink_operators.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.081377151799687 - nodes in this community are weakly interconnected._
- **Why does `Path` connect `Path` to `fs_local.rs`, `local_recoverable_writer.rs`, `file_source.rs`, `tests/sink_writer.rs`, `broker_sink_fault.rs`, `StdFileSystem`, `filesystem/mod.rs`, `FileSourceSplit`, `flink_ported.rs`, `externalized_snapshot_location.rs`, `sink_support/mod.rs`, `fs_path_corpus.rs`, `PendingCheckpoint`, `tests/filesystem.rs`, `checkpoint_storage.rs`, `signal.rs`, `LocalFileSystem`, `file_sink_end_to_end.rs`, `Configuration`, `tests/filesystem_checkpoint_storage.rs`, `FileSystem`, `PendingFileRecoverable`, `local.rs`, `tests/split.rs`, `text_line.rs`, `checkpoint_metadata.rs`, `ExecutionAttemptId`, `Uri`, `fs_write.rs`, `sink_serializers.rs`, `StreamStateHandle`, `sink/file_sink.rs`, `tests/checkpoint_storage_loader.rs`, `enumerators.rs`, `tests/metadata_output_stream.rs`, `SimpleVersionedSerializer`, `connector-files/tests/support/mod.rs`, `OwnershipError`, `impl_/stream_format_adapter.rs`, `enumerate_all_dir.rs`, `SplitT`, `tests/assigners.rs`, `fs_path.rs`, `connector-files/tests/reader.rs`, `tests/enumerate.rs`, `DataOutputSerializer`, `connector-files/src/source.rs`, `T`, `tests/job.rs`, `file_source_end_to_end.rs`, `tests/file_sink.rs`?**
  _High betweenness centrality (0.041) - this node is a cross-community bridge._
- **Are the 4 inferred relationships involving `CompletableFuture` (e.g. with `T` and `.checkpoint_coordinator()`) actually correct?**
  _`CompletableFuture` has 4 INFERRED edges - model-reasoned connections that need verification._
- **Should `LogicalType` be split into smaller, more focused modules?**
  _Cohesion score 0.04807692307692308 - nodes in this community are weakly interconnected._