# Graph Report - koral-kor-20  (2026-11-08)

## Corpus Check
- 460 files · ~939,661 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 49 file(s) not represented in the graph (top: (none) 20, .a88d5993-77bc-44ce-880b-9f2a43b59ab4 1, .7c0f2bd7-3078-48e8-9af2-d8773fb949c5 1)

## Summary
- 14221 nodes · 37988 edges · 308 communities (254 shown, 54 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 1341 edges (avg confidence: 0.69)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `b120fa89`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- sink_operators.rs
- SourceSplit
- ReadableConfig
- coordination_recreate_tests.rs
- S
- .fixture
- coordinator_tests.rs
- WatermarkOutput
- source/coordinator.rs
- tests/executor_notifier.rs
- fetcher_tests.rs
- arc
- OperatorId
- TestSplit
- ordering
- FileSourceSplit
- flink_ported.rs
- checkpoint_coordinator.rs
- sink_support/mod.rs
- connector-base/src/test_utils/mod.rs
- Executor
- src/factory_util.rs
- steps
- ConfigError
- SinkError
- source_operator.rs
- S
- source/fetcher.rs
- Interface contracts
- connector-api/src/lib.rs
- io
- Value
- CompletedCheckpoint
- LocalFileSystem
- file_sink_end_to_end.rs
- Configuration
- provider.rs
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
- Watermark
- process_restart.rs
- types/src/lib.rs
- ExecutionAttemptId
- README.md
- change_batch.rs
- StreamStateHandle
- CheckpointException
- CheckpointCoordinator
- sink/file_sink.rs
- Contributing
- tests/handover.rs
- reader/split_reader.rs
- checkpoint/coordinator.rs
- tests/checkpoint_storage_loader.rs
- Flink port strategy
- tests/configuration.rs
- config/value.rs
- source_operator_event_time.rs
- kafka_source_end_to_end.rs
- koral-connector-api
- tests/enumerate.rs
- koral-connector-conformance
- rc
- tests/factory_util.rs
- test_utils.rs
- ConfigOption
- kafka_sink.rs
- SimpleVersionedSerializer
- PartFileInfo
- StreamRecord<T>
- InputChannelInfo
- flink_kafka_internal_producer.rs
- CsvSchema
- Handover<T>
- SqlError
- checkpoint_plan_calculator.rs
- SplitFetcherManager<E, S>
- T
- connector-kafka/src/sink/mod.rs
- OptionRef
- externalized_snapshot_location.rs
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
- TopicPartition
- file_source.rs
- kafka_source.rs
- Runtime connector coordination
- Fence
- broker_split_reader.rs
- OperatorState
- connector-base/tests/reader.rs
- CollisionFs
- admin.rs
- rate_limit.rs
- checkpoint_completed.rs
- InProgressFileWriter
- OperatorCoordinatorHolder
- tests/binding.rs
- restore_vertex
- file_source_end_to_end.rs
- tests/file_sink.rs
- FileWriterBucketState
- FutureError
- checkpointed_input_gate.rs
- fs_local.rs
- local_recoverable_writer.rs
- PlanError
- backchannel.rs
- transaction_abort_strategy.rs
- exactly_once_kafka_writer.rs
- broker_sink_fault.rs
- tests/sink_writer.rs
- Fence
- CheckpointConfig
- StdFileSystem
- filesystem/mod.rs
- storage.rs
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
- SinkNode
- table_factory.rs
- tests/builder.rs
- java_text.rs
- operator_coordinator_holder.rs
- tests/filesystem_checkpoint_storage.rs
- MemorySize
- RowKind
- row_arrow.rs
- FsOutputStream
- tests/split.rs
- broker_source_reader.rs
- JavaError
- aligned_barrier_handler.rs
- standardcharsets
- text_line.rs
- table/source.rs
- broker_fault.rs
- CharSource
- CsvGenerator<W>
- SavepointRestoreSettings
- BucketAssignerContext
- committable_serializer.rs
- tests/script.rs
- CoordinatorInner
- config/mod.rs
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
- table_bridge.rs
- CheckpointCoordinatorConfiguration
- Parser
- broker_source_itcase.rs
- BoundSchema
- checkpoint_request_decider.rs
- tests/metadata_output_stream.rs
- BigDecimal
- Override
- FakeFileSystem
- ZoneId
- random
- RecordingCoordinator
- Item
- NullListing
- bridge.rs
- ErasedSource
- uri.rs
- Broker
- flink_differential.rs
- CsvRowDataDeserializationSchemaBuilder
- time.rs
- StateInputStream
- SinkDiffGen
- FailingMkdirsForPathFs
- SplitFetcher
- E
- RowCodec
- format-csv/tests/row_schemas.rs
- broker_table_end_to_end.rs
- SubtaskAccess
- ValidationException
- generator.rs
- btreeset
- ConfigEnum
- DataInputDeserializer<'a>
- SplitT
- SerRun
- Run.java
- splitter.rs
- FileWriter<IN>
- tests/assigners.rs
- fs_path.rs
- Field
- DecimalData
- connector-kafka/src/test_utils/mod.rs
- DataOutputSerializer
- org.apache.flink.table.data.RowData
- checkpoint_failure_manager.rs
- Class
- WriterProperties
- tests/date_time_bucket_assigner.rs
- Utf8Reader
- test_check.py
- gen_ser_cases.py
- Run
- sql/src/types.rs
- ConfigurationUtils
- src/handover.rs
- NodeIterator
- Node
- tests.rs
- CountingFileSystem
- checkpoint_options.rs
- Charset
- Kafka connector
- FileSourceReader<T, SplitT>
- WriteNode
- TernaryBoolean
- factory_util_corpus.rs
- object_identifier.rs
- unescape_java
- State
- handover_tests.rs
- FallbackKey
- SourceTask
- decoder.rs
- CheckLauncherTests
- fs_path_corpus.rs
- format_items
- ReadableAdapter<'_, C>
- get_table_statistics
- Connector contracts
- Utf8Writer<W>
- File connector
- GeneratorError
- Recording
- DeserRun
- broker.rs
- ProducerControl
- JobContext
- ReaderContext
- filesystem/date_time_bucket_assigner.rs
- BoundedMode
- StartupMode
- CSV format
- SharedBroker
- Checkpoint
- Range
- Ctx
- Timer
- AcknowledgeCheckpointEvent
- RequestSplitEvent
- BackchannelFactory<TransactionFinished>
- OpenPart<W>

## God Nodes (most connected - your core abstractions)
1. `SinkError` - 192 edges
2. `FileSourceSplit` - 159 edges
3. `ConfigOption` - 155 edges
4. `CompletableFuture` - 152 edges
5. `Configuration` - 150 edges
6. `OperatorId` - 148 edges
7. `TopicPartition` - 130 edges
8. `SourceError` - 128 edges
9. `SimpleVersionedSerializer` - 126 edges
10. `CheckpointException` - 119 edges

## Surprising Connections (you probably didn't know these)
- `How the port is checked` --references--> `S()`  [INFERRED]
  crates/format-csv/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `Tests` --references--> `F()`  [INFERRED]
  crates/connector-files/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `flink_gated_rate_limiter_wakes_a_real_awaiting_task_on_checkpoint()` --calls--> `bounded()`  [INFERRED]
  crates/connector-base/tests/reader.rs → crates/connector-base/tests/fetcher_support/mod.rs
- `Table connector tests` --references--> `S()`  [INFERRED]
  crates/connector-kafka/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `Table connector tests` --references--> `D()`  [INFERRED]
  crates/connector-kafka/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py

## Import Cycles
- 1-file cycle: `crates/runtime/src/streamrecord.rs -> crates/runtime/src/streamrecord.rs`
- 1-file cycle: `crates/runtime/src/watermarkstatus.rs -> crates/runtime/src/watermarkstatus.rs`
- 2-file cycle: `crates/runtime/src/checkpointing/async_checkpoint.rs -> crates/runtime/src/checkpointing/subtask.rs -> crates/runtime/src/checkpointing/async_checkpoint.rs`
- 2-file cycle: `crates/runtime/src/source/output.rs -> crates/runtime/src/source/timestamps.rs -> crates/runtime/src/source/output.rs`
- 2-file cycle: `crates/runtime/src/checkpoint/plan.rs -> crates/runtime/src/checkpoint/restore.rs -> crates/runtime/src/checkpoint/plan.rs`
- 2-file cycle: `crates/runtime/src/core/metadata_output_stream.rs -> crates/runtime/src/state/storage.rs -> crates/runtime/src/core/metadata_output_stream.rs`
- 2-file cycle: `crates/runtime/src/state/filesystem.rs -> crates/runtime/src/state/storage.rs -> crates/runtime/src/state/filesystem.rs`
- 2-file cycle: `crates/runtime/src/state/filesystem_checkpoint_storage.rs -> crates/runtime/src/state/storage.rs -> crates/runtime/src/state/filesystem_checkpoint_storage.rs`
- 2-file cycle: `crates/runtime/src/coordination.rs -> crates/runtime/src/coordination/holder.rs -> crates/runtime/src/coordination.rs`
- 2-file cycle: `crates/plan/src/binding.rs -> crates/plan/src/error.rs -> crates/plan/src/binding.rs`
- 2-file cycle: `crates/plan/src/binding.rs -> crates/plan/tests/support/mod.rs -> crates/plan/src/binding.rs`
- 2-file cycle: `crates/connector-files/src/util/mod.rs -> crates/connector-files/src/util/result_iterators.rs -> crates/connector-files/src/util/mod.rs`
- 2-file cycle: `crates/connector-files/src/reader/bulk_format.rs -> crates/connector-files/src/util/mod.rs -> crates/connector-files/src/reader/bulk_format.rs`
- 2-file cycle: `crates/connector-api/src/fs/mod.rs -> crates/connector-api/src/fs/path.rs -> crates/connector-api/src/fs/mod.rs`
- 2-file cycle: `crates/connector-api/src/fs/path.rs -> crates/connector-api/src/fs/uri.rs -> crates/connector-api/src/fs/path.rs`
- 2-file cycle: `crates/connector-api/src/fs/local.rs -> crates/connector-api/src/fs/mod.rs -> crates/connector-api/src/fs/local.rs`
- 2-file cycle: `crates/connector-kafka/src/reader/source_reader.rs -> crates/connector-kafka/src/source/kafka_source.rs -> crates/connector-kafka/src/reader/source_reader.rs`
- 2-file cycle: `crates/connector-kafka/src/source/builder.rs -> crates/connector-kafka/src/source/kafka_source.rs -> crates/connector-kafka/src/source/builder.rs`
- 2-file cycle: `crates/table-factory/src/factories/factory.rs -> crates/table-factory/src/factories/table.rs -> crates/table-factory/src/factories/factory.rs`
- 2-file cycle: `crates/table-factory/src/factories/table.rs -> crates/table-factory/src/registry.rs -> crates/table-factory/src/factories/table.rs`

## Communities (308 total, 54 thin omitted)

### Community 0 - "sink_operators.rs"
Cohesion: 0.08
Nodes (47): already_committed_counts_as_committed(), barrier_after_end_of_input_emits_nothing(), barrier_flushes_then_emits_summary_and_committables(), batch(), checkpoint_with_missing_subtask_is_not_committed(), committable(), committable_before_its_summary_is_rejected(), committer_context_closes_the_committer_when_recommit_fails() (+39 more)

### Community 1 - "SourceSplit"
Cohesion: 0.05
Nodes (13): SourceSplit, NonCloneSplit, Cursor, length_field(), VERSION, VERSION_1_MAGIC_NUMBER, AsFileSourceSplit, FileSourceSplitState<SplitT> (+5 more)

### Community 2 - "ReadableConfig"
Cohesion: 0.03
Nodes (91): ReadableConfig, Fixed, Constant, Context, DynamicKafkaRecordSerializationSchema, FlinkFixedPartitioner, the_fixed_partitioner_gives_each_instance_one_partition(), the_fixed_partitioner_refuses_a_negative_instance_id() (+83 more)

### Community 3 - "coordination_recreate_tests.rs"
Cohesion: 0.10
Nodes (28): a_blocking_replay_does_not_block_close(), a_failing_inner_provider_fails_the_job(), a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed(), a_panicking_inner_provider_fails_the_job(), a_panicking_replayed_call_fails_the_job(), a_panicking_reset_fails_the_job(), a_quiesce_that_wins_suppresses_a_later_failure(), a_replayed_checkpoint_callback_can_reenter_the_wrapper() (+20 more)

### Community 4 - "S"
Cohesion: 0.12
Nodes (9): corrupt(), i32_field(), read_i32(), remove_from_assignment(), SourceCoordinatorSerdeUtils, .CURRENT_VERSION, .VERSION_0, .VERSION_1 (+1 more)

### Community 5 - ".fixture"
Cohesion: 0.07
Nodes (3): ArchitectureTests, FixtureCase, NativeAllowanceTests

### Community 6 - "coordinator_tests.rs"
Cohesion: 0.06
Nodes (48): context_assigns_splits_from_an_external_thread(), context_assigns_splits_from_the_coordinator_thread(), context_async_error_after_close_does_not_fail_the_job(), context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator(), context_recovers_after_a_panic_while_holding_the_state_lock(), context_registers_readers_and_sends_them_to_the_enumerator(), context_rejects_attemptless_events_when_attempts_are_supported(), context_rejects_splits_for_an_unregistered_reader() (+40 more)

### Community 7 - "WatermarkOutput"
Cohesion: 0.04
Nodes (20): AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, CombinedWatermarkStatus, DeferredOutput, IdlenessState, Active, Idle, Unknown (+12 more)

### Community 8 - "source/coordinator.rs"
Cohesion: 0.06
Nodes (12): SubtaskGateway, ContextState, ContextState<S>, CoordinatorState, ErrorHandlingExecutor, FailureSink, SourceCoordinator, SourceCoordinator<S, C, R> (+4 more)

### Community 9 - "tests/executor_notifier.rs"
Cohesion: 0.12
Nodes (15): Delivered, ErrorDelivery, flink_basic_result_runs_callable_on_worker_and_handler_on_notify(), flink_exception_in_callable_is_delivered_to_the_handler(), flink_handler_panic_while_handling_a_result_reaches_the_notify_executor(), flink_handler_panic_while_handling_an_error_reaches_the_notify_executor(), flink_periodic_callable_errors_are_delivered_and_later_ticks_continue(), flink_periodic_registration_preserves_initial_delay_and_period() (+7 more)

### Community 10 - "fetcher_tests.rs"
Cohesion: 0.16
Nodes (5): Batch, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split

### Community 11 - "arc"
Cohesion: 0.02
Nodes (60): ConfigOptions, GlobalConfiguration, .HIDDEN_CONTENT, .SENSITIVE_KEYS, NoSinkContext, BindingRegistryBuilder, ConnectorDefinition, ConnectorVersions (+52 more)

### Community 12 - "OperatorId"
Cohesion: 0.02
Nodes (61): SourceVertex, SourceVertex, a_vertex_with_no_operators_panics_with_an_empty_state_list(), an_all_running_vertex_is_never_checked_against_predecessors(), an_all_to_all_edge_wins_even_when_it_comes_before_a_pointwise_edge_panics(), an_all_to_all_edge_wins_over_a_pointwise_edge_even_with_an_all_running_predecessor_panics(), an_all_to_all_edge_wins_over_a_pointwise_edge_from_the_same_predecessor_panics(), check_predecessors_of_fully_finished_vertex() (+53 more)

### Community 13 - "TestSplit"
Cohesion: 0.04
Nodes (22): EnumeratorState, MockSplitEnumerator, TestingSplitEnumerator, TestSource, ThreadCoordinatorExecutor, ThreadHarness, splits_assignment(), TestSplit (+14 more)

### Community 14 - "ordering"
Cohesion: 0.02
Nodes (37): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, ReaderInfo, SourceEvent, SplitsAssignment, DefaultsEnumeratorContext, enumerator_assign_split_delegates_to_assign_splits() (+29 more)

### Community 15 - "FileSourceSplit"
Cohesion: 0.03
Nodes (40): C, Source, SourceError, SplitEnumerator, SplitEnumeratorContext, SplitEnumeratorContextExt, SplitSerializer, FileSplitAssigner (+32 more)

### Community 16 - "flink_ported.rs"
Cohesion: 0.03
Nodes (132): CsvReaderFormat, CsvRowDataSerializationSchema, open_dyn_part(), a_failing_has_next_is_not_ignored_when_parse_errors_are_ignored(), a_null_literal_longer_than_the_encoder_buffer_is_an_io_error(), a_row_for_columns_the_schema_lacks_is_an_io_error(), a_value_of_the_wrong_class_is_a_panic_not_an_io_error(), all_options() (+124 more)

### Community 17 - "checkpoint_coordinator.rs"
Cohesion: 0.04
Nodes (127): TestExecutor, TestTimer, a_checkpoint_expires_when_the_canceller_fires(), a_completed_checkpoint_is_stored_before_the_committing_tasks_are_notified(), a_completed_checkpoint_reports_the_store_subsumed_id_to_the_committing_tasks(), a_completed_checkpoint_subsumes_older_pending_checkpoints(), a_completion_callback_may_reenter_the_coordinator(), a_completion_panic_fails_the_request_before_removing_the_entry() (+119 more)

### Community 18 - "sink_support/mod.rs"
Cohesion: 0.02
Nodes (38): cast_to_local_recoverable(), LOCAL_RECOVERABLE_MAGIC_NUMBER, LOCAL_RECOVERABLE_SERIALIZER_VERSION, LocalCommitter, LocalRecoverable, .SERIALIZER_VERSION, LocalRecoverableFsDataOutputStream, LocalRecoverableSerializer (+30 more)

### Community 19 - "connector-base/src/test_utils/mod.rs"
Cohesion: 0.03
Nodes (41): Batch, bounded(), ControlledPermit, ControlledRateLimiter, ControlledRateLimiterStrategy, CustomEvent, DEADLINE, Event (+33 more)

### Community 20 - "Executor"
Cohesion: 0.06
Nodes (24): DirectExecutor, CoordinatorExecutor, CoordinatorExecutorFactory, ScheduledExecutorFactory, Executor, ExecutorNotifier, ScheduledExecutor, ManualWorkerExecutor (+16 more)

### Community 21 - "src/factory_util.rs"
Cohesion: 0.02
Nodes (64): ResolvedCatalogTable, all_keys(), all_keys_expanded(), Arc<dyn DecodingFormatFactory<I>>, Arc<dyn EncodingFormatFactory<I>>, AsFactory, check_watermark_options(), create_dynamic_table_sink() (+56 more)

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "ConfigError"
Cohesion: 0.03
Nodes (10): DelegatingConfiguration, R, raw_value_from_option(), ReadableConfigOptions, ConfigError, ConfigOption<T>, AscendingTimestampsWatermarks<T>, BoundedOutOfOrdernessWatermarks<T> (+2 more)

### Community 24 - "SinkError"
Cohesion: 0.03
Nodes (26): NO_TIMESTAMP, ProcessingTimeService, SinkError, SinkWriter, SinkWriterContext, WriterInit, encode_committable(), Writer (+18 more)

### Community 25 - "source_operator.rs"
Cohesion: 0.06
Nodes (34): AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, TestSplitSerializer, a_finished_operator_does_not_transition_to_drained(), a_reader_that_rejects_an_abort_notification_fails_the_operator(), a_split_state_update_failure_is_returned(), add_splits_after_stop_before_first_emit_queues_without_panic() (+26 more)

### Community 26 - "S"
Cohesion: 0.11
Nodes (3): ReaderInfo<S>, SplitsAssignment<S>, unsupported_operation()

### Community 27 - "source/fetcher.rs"
Cohesion: 0.05
Nodes (28): Handover, ErrorHandler, FetcherResult, FetchTask, FetchTask<E>, FinishedHook, Inner, native_call() (+20 more)

### Community 28 - "Interface contracts"
Cohesion: 0.11
Nodes (18): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 4. Connectors and the engine, 5. Record formats and connector transport (+10 more)

### Community 29 - "connector-api/src/lib.rs"
Cohesion: 0.03
Nodes (44): CommitRequest, CommitState, Committed, Failed, Received, Retry, Committer, CommitterInit (+36 more)

### Community 30 - "io"
Cohesion: 0.03
Nodes (46): FileRecords<T>, a_failed_close_keeps_the_reader_for_the_next_fetch(), EmptyFormat, EmptyReader, FileSourceSplitReader, FileSourceSplitReader<T, SplitT>, State, BulkFormatReader (+38 more)

### Community 31 - "Value"
Cohesion: 0.02
Nodes (86): as_text(), convert_row_type(), convert_timestamp(), convert_type(), CsvToRowDataConverters, illegal_argument(), is_boolean(), is_null() (+78 more)

### Community 32 - "CompletedCheckpoint"
Cohesion: 0.02
Nodes (33): CheckpointsCleaner, CleanerState, DEFAULT_PARALLEL_MODE, Checkpoint, CompletedCheckpoint, CompletedCheckpointDiscardObject, DiscardObject, DiscardPhase (+25 more)

### Community 33 - "LocalFileSystem"
Cohesion: 0.02
Nodes (29): delete_file_or_directory(), LocalFileSystem, LocalFileSystemFactory, mkdirs_internal(), regular_move_failure(), same_file(), FinalizedCheckpointMetadataFile, FinalizeError (+21 more)

### Community 34 - "file_sink_end_to_end.rs"
Cohesion: 0.07
Nodes (57): a_failed_commit_is_finished_by_the_restore_in_one_process(), a_kill_between_the_commit_and_the_notification_publishes_every_row_once(), a_kill_between_the_write_and_the_commit_publishes_every_row_once(), a_kill_in_the_middle_of_a_commit_is_finished_by_the_restore(), assert_killed_by_abort(), assert_published_once_after_a_kill_before_notification(), assert_restored_exactly_once_after_a_kill_before_commit(), child_commit_one_file_then_die() (+49 more)

### Community 35 - "Configuration"
Cohesion: 0.03
Nodes (56): Configuration, FsDataInputStream, get_common_suffixes(), get_decompressor_suffix_for_file_name(), AdapterReader, AdapterReader<T>, BatchTracker, checked_down_cast() (+48 more)

### Community 36 - "provider.rs"
Cohesion: 0.18
Nodes (9): CoordinatorServices, job_thread_name_suffix(), MAX_JOB_NAME_IN_THREAD_NAME, ProviderInner, SourceCoordinatorProvider, TRUNCATED_JOB_NAME_HEAD_LENGTH, TRUNCATED_JOB_NAME_TAIL_LENGTH, TRUNCATION_MARKER (+1 more)

### Community 37 - "FileSystem"
Cohesion: 0.03
Nodes (24): LocalBlockLocation, LocalDataInputStream, LocalFileStatus, BlockLocation, FileStatus, FileSystem, FileSystemKind, FileSystem (+16 more)

### Community 38 - "PendingFileRecoverable"
Cohesion: 0.03
Nodes (36): DataInputDeserializer, FileSinkCommittable, FileSinkCommittableSerializer, .MAGIC_NUMBER, validate_magic_number(), PendingFile, InProgressFileRecoverable, PendingFileRecoverable (+28 more)

### Community 39 - "tests/operator_state_backend.rs"
Cohesion: 0.04
Nodes (72): CheckpointedFunction, CheckpointFunctionError, CheckpointListener, FunctionSnapshotContext, OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION, push_string(), push_u16_len(), read_operator_backend_serialization_proxy() (+64 more)

### Community 40 - "transactional_sink.rs"
Cohesion: 0.07
Nodes (36): Sink, checkpoint(), commit_all(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_counted_and_not_retried(), new_external(), NoContext (+28 more)

### Community 41 - "src/coordination.rs"
Cohesion: 0.05
Nodes (23): ComponentClosingUtils, Context, CoordinatorHandle, DeferrableCoordinator, DeferrableState, DrainGuard, InnerCoordinatorProvider, NamedCall (+15 more)

### Community 42 - "broker_enumerator.rs"
Cohesion: 0.06
Nodes (72): AdminFactory, as_enum_state(), assert_in_any_order(), Context, counting_admin_factory(), create_enumerator(), create_enumerator_bounded(), create_enumerator_full() (+64 more)

### Community 43 - "checkpoint_metadata.rs"
Cohesion: 0.06
Nodes (96): BYTE_STREAM_STATE_HANDLE, CheckpointMetadata, decode_modified_utf8(), DeserializationContext, deserialize_coordinator_state(), deserialize_metadata(), deserialize_operator_state(), deserialize_operator_state_handle() (+88 more)

### Community 44 - "Koral SQL contract"
Cohesion: 0.17
Nodes (12): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+4 more)

### Community 45 - "T"
Cohesion: 0.04
Nodes (38): WatermarkGenerator, T, SharedDataOutput, SharedTimestampAssigner, SharedWatermarkOutput, SourceOutputWithWatermarks, SourceOutputWithWatermarks<T>, WatermarkToDataOutput (+30 more)

### Community 46 - "Koral architecture"
Cohesion: 0.20
Nodes (10): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Koral architecture, Module model, Product boundary (+2 more)

### Community 47 - "bounded"
Cohesion: 0.15
Nodes (21): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_fetch_and_close_errors_preserve_first_and_suppressed_failures(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() (+13 more)

### Community 48 - "CompletedCheckpointStorageLocation"
Cohesion: 0.03
Nodes (25): CheckpointedStateScope, Exclusive, Shared, CheckpointMetadataOutputStream, CheckpointStateOutputStream, CheckpointStorageLocation, CheckpointStreamFactory, CompletedCheckpointStorageLocation (+17 more)

### Community 49 - "operator.rs"
Cohesion: 0.06
Nodes (18): AvailabilityFuture, AvailabilityState, DataInputStatus, EndOfData, EndOfInput, MoreAvailable, NothingAvailable, Stopped (+10 more)

### Community 50 - "Watermark"
Cohesion: 0.03
Nodes (42): Watermark, .MAX_WATERMARK, TestingWatermarkOutput, RecordCollector, RecordCollector, CollectingOutput, DataOutput, WatermarkToDataOutput<T> (+34 more)

### Community 51 - "process_restart.rs"
Cohesion: 0.03
Nodes (35): CheckpointFailureManager, EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE, FailJobCallback, UNKNOWN_CHECKPOINT_ID, UNLIMITED_TOLERABLE_FAILURE_NUMBER, CheckpointIdCounter, INITIAL_CHECKPOINT_ID, StandaloneCheckpointIdCounter (+27 more)

### Community 52 - "types/src/lib.rs"
Cohesion: 0.07
Nodes (19): AcceptedChange, check_nulls(), EventClock, Invalid, Change, Nullability, Reference, Schema (+11 more)

### Community 53 - "ExecutionAttemptId"
Cohesion: 0.02
Nodes (27): SourceTask, JobManagerTaskRestore, ExecutionAttemptId, ExecutionState, Canceled, Canceling, Created, Deploying (+19 more)

### Community 54 - "README.md"
Cohesion: 0.09
Nodes (20): Koral agent instructions, Decisions, Flow, Not here, Phases and trust, Plan, Accepted, Decisions (+12 more)

### Community 55 - "change_batch.rs"
Cohesion: 0.24
Nodes (6): accepts_complete_changes(), change_order_must_increase_and_ids_must_be_unique(), decimal_value_beyond_its_precision_is_refused(), ints(), reference_outside_the_values_is_refused(), schema()

### Community 56 - "StreamStateHandle"
Cohesion: 0.03
Nodes (17): ByteStreamStateHandle, MemoryCompletedCheckpointStorageLocation, OperatorStateMetaInfo, OperatorStatePartitions, OperatorStreamStateHandle, PhysicalStateHandleId, random_handle_name(), StateObject (+9 more)

### Community 57 - "CheckpointException"
Cohesion: 0.05
Nodes (18): CheckpointException, CheckpointMetaData, AsyncCheckpointRunnable, AsyncCheckpointState, Completed, Discarded, Running, COMPLETED (+10 more)

### Community 58 - "CheckpointCoordinator"
Cohesion: 0.04
Nodes (15): JOB_ID, JOB_ID, JOB_ID, CheckpointCoordinator, AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint, DefaultCheckpointPlanCalculator (+7 more)

### Community 59 - "sink/file_sink.rs"
Cohesion: 0.05
Nodes (28): FileCommitter, BucketsBuilder, BulkFormatBuilder, create_recoverable_writer(), DEFAULT_BUCKET_CHECK_INTERVAL, DefaultBulkFormatBuilder, DefaultBulkFormatBuilder<IN>, DefaultRowFormatBuilder (+20 more)

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.17
Nodes (20): after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription(), basics_fifo_capacity_and_empty_poll(), cancellation_returns_registration_and_drops_only_unqueued_owned_item(), cancelled_parked_or_signalled_putter_does_not_strand_another(), concurrent_empty_poll_subscription_race_never_loses_a_wake(), concurrent_producers_and_consumers_deliver_every_value_once() (+12 more)

### Community 62 - "reader/split_reader.rs"
Cohesion: 0.05
Nodes (32): CommitOffsetsTask, KafkaSourceFetcherManager, Manager, OffsetCommitter, Readers, client_error(), closed_consumers(), CLOSED_CONSUMERS (+24 more)

### Community 63 - "checkpoint/coordinator.rs"
Cohesion: 0.07
Nodes (13): Clock, random_uuid_string(), relative_nanos(), RELATIVE_ORIGIN, SystemClock, CoordinatorRestoreBehavior, RestoreIfCheckpointPresent, RestoreOrReset (+5 more)

### Community 64 - "tests/checkpoint_storage_loader.rs"
Cohesion: 0.05
Nodes (48): CheckpointStorageFactory, CheckpointStorageKind, ConfigurableCustom, Custom, FileSystem, JobManager, CheckpointStorageLoader, ConfigurableCheckpointStorage (+40 more)

### Community 65 - "Flink port strategy"
Cohesion: 0.25
Nodes (8): Flink port strategy, How to port a unit, Next steps, Not ported, on purpose, Rules, The strategy in one paragraph, What deviates from Flink, and why, What exists

### Community 67 - "tests/configuration.rs"
Cohesion: 0.03
Nodes (32): Accessor, Boolean, Bytes, Double, Float, Int, accessor_key(), Long (+24 more)

### Community 68 - "config/value.rs"
Cohesion: 0.04
Nodes (57): java_trim(), ListConfigOptionBuilder<E>, bool, ConfigValue, Map, Scalar, convert_to_string(), display_list() (+49 more)

### Community 69 - "source_operator_event_time.rs"
Cohesion: 0.06
Nodes (32): TimestampAssigner, RecordTimestampAssigner, NoopGateway, OperatorEvent, OperatorEventGateway, SourceOperator, TestProcessingTimeService, Assigner (+24 more)

### Community 70 - "kafka_source_end_to_end.rs"
Cohesion: 0.05
Nodes (43): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_record_exactly_once() (+35 more)

### Community 71 - "koral-connector-api"
Cohesion: 0.49
Nodes (10): koral-connector-api, koral-connector-base, koral-connector-files, koral-connector-kafka, koral-format-csv, koral-plan, koral-runtime, koral-sql (+2 more)

### Community 72 - "tests/enumerate.rs"
Cohesion: 0.05
Nodes (43): a_custom_file_filter_decides_what_is_enumerated(), a_directory_that_cannot_be_listed_fails_the_enumeration(), a_local_directory_is_enumerated_with_real_metadata(), a_path_that_does_not_exist_is_an_error(), create_enumerator(), enumerate(), Kind, BlockSplitting (+35 more)

### Community 75 - "rc"
Cohesion: 0.06
Nodes (17): ALLOW_UNALIGNED_SOURCE_SPLITS, ELEMENT_QUEUE_CAPACITY, SOURCE_READER_CLOSE_TIMEOUT, TestReader, a_negative_close_timeout_is_accepted_and_acts_as_zero(), a_reader_is_built_from_the_configuration(), a_reader_needs_a_positive_queue_capacity(), CannotPause (+9 more)

### Community 76 - "tests/factory_util.rs"
Cohesion: 0.05
Nodes (58): create_table_factory_helper(), FORMAT, watermark_options(), create_table_context(), create_table_sink(), create_table_sink_with_partition_keys(), create_table_source(), create_table_source_with_config() (+50 more)

### Community 77 - "test_utils.rs"
Cohesion: 0.04
Nodes (35): ProcessingTimeCallback, TimerHandle, NoHandle, NoClock, NoTimer, clock_processing_time(), ProcessingTimeService, EmitPeriodicWatermark<T> (+27 more)

### Community 78 - "ConfigOption"
Cohesion: 0.05
Nodes (67): ConfigOption, DELIVERY_GUARANTEE, DeliveryGuaranteeOption, IDENTIFIER, KEY_FIELDS, KEY_FIELDS_PREFIX, KEY_FORMAT, config_enum! (+59 more)

### Community 79 - "kafka_sink.rs"
Cohesion: 0.05
Nodes (38): DeliveryGuarantee, AtLeastOnce, ExactlyOnce, None, KafkaCommittable, KafkaCommittableSerializer, test_committable_ser_de(), the_layout_is_the_epoch_then_the_producer_id_then_the_id() (+30 more)

### Community 80 - "SimpleVersionedSerializer"
Cohesion: 0.04
Nodes (23): read_i32(), SimpleVersionedSerialization, SimpleVersionedSerializer, STRING_CASE_COUNT, STRING_CASES, STRINGS, UTF_CASE_COUNT, UTF_CASES (+15 more)

### Community 81 - "PartFileInfo"
Cohesion: 0.04
Nodes (22): EachBatchRollingPolicy, PartFileInfo, CheckpointRollingPolicy, DEFAULT_INACTIVITY_INTERVAL, DEFAULT_MAX_PART_SIZE, DEFAULT_ROLLOVER_INTERVAL, DefaultRollingPolicy, DefaultRollingPolicy<IN, BucketId> (+14 more)

### Community 82 - "StreamRecord<T>"
Cohesion: 0.20
Nodes (5): a_set_timestamp_survives_a_value_copy(), an_unset_timestamp_reads_as_no_timestamp(), copying_an_unset_timestamp_keeps_it_unset(), setting_and_erasing_a_timestamp_round_trips(), StreamRecord<T>

### Community 83 - "InputChannelInfo"
Cohesion: 0.06
Nodes (13): AbstractAlignedBarrierHandlerState, BarrierHandlerState, CancelCheckpointMarker, ChannelState, CheckpointableInput, CheckpointableTask, CheckpointBarrier, CollectingBarriers (+5 more)

### Community 84 - "flink_kafka_internal_producer.rs"
Cohesion: 0.05
Nodes (30): a_record_times_out_after_two_minutes_unless_the_user_says_otherwise(), ClientError, DEFAULT_MAX_BLOCK_MS, DeliveryFailure, max_block(), NEXT_IDENTITY, NOT_FOR_LIBRDKAFKA, ProducerEvents (+22 more)

### Community 85 - "CsvSchema"
Cohesion: 0.04
Nodes (18): Column, ColumnType, Array, Boolean, Number, NumberOrString, String, StringOrLiteral (+10 more)

### Community 86 - "Handover<T>"
Cohesion: 0.21
Nodes (5): Handover<T>, Producer, PutError, Interrupted, Released

### Community 87 - "SqlError"
Cohesion: 0.05
Nodes (43): Catalog, CatalogTable, DEFAULT_CATALOG, DEFAULT_DATABASE, SqlError, DuplicateColumn, DuplicateOption, DuplicateTable (+35 more)

### Community 88 - "checkpoint_plan_calculator.rs"
Cohesion: 0.06
Nodes (51): a_failed_fulfill_precondition_does_not_poison_the_plan(), a_finished_task_fails_the_plan_when_after_finish_checkpointing_is_disabled(), a_non_running_task_fails_the_plan_for_every_vertex_kind(), a_non_running_task_fails_the_plan_for_every_vertex_kind_with_the_after_finish_flag_on(), a_panicking_plan_calculation_fails_the_future(), a_pointwise_edge_with_divisible_deficient_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_divisible_excess_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_excess_producer_parallelism_distinguishes_floor_from_ceiling_ranges() (+43 more)

### Community 89 - "SplitFetcherManager<E, S>"
Cohesion: 0.13
Nodes (3): Shared<E, S>, SingleThreadFetcherManager<E, S>, SplitFetcherManager<E, S>

### Community 90 - "T"
Cohesion: 0.04
Nodes (15): Collector, KafkaValueOnlyDeserializationSchemaWrapper<T>, KafkaRecordEmitter, KafkaRecordEmitter<T>, SourceOutputWrapper<'_, T>, CommitState, KafkaSourceReader<T>, KafkaSourceReaderHooks (+7 more)

### Community 91 - "connector-kafka/src/sink/mod.rs"
Cohesion: 0.07
Nodes (36): Fixed, KafkaWriter, builder(), ConstantPartitioner, DEFAULT_TOPIC, KafkaRecordSerializationSchemaBuilder, KafkaRecordSerializationSchemaBuilder<IN>, KafkaRecordSerializationSchemaWrapper (+28 more)

### Community 92 - "OptionRef"
Cohesion: 0.04
Nodes (23): catch(), check_key_format(), Decoding, Encoding, KafkaDynamicTableFactory, key_decoding_format(), key_encoding_format(), NoSinkContext (+15 more)

### Community 93 - "externalized_snapshot_location.rs"
Cohesion: 0.07
Nodes (43): a_one_letter_scheme_is_a_windows_drive(), append_escape(), build_uri(), build_validates_with_flink_messages(), Class, Alpha, AlphaNum, AlphaNumDash (+35 more)

### Community 94 - "CompletableFuture"
Cohesion: 0.04
Nodes (32): SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, calculate(), calculate_after_tasks_finished() (+24 more)

### Community 95 - "KafkaSourceEnumerator"
Cohesion: 0.05
Nodes (23): Boundedness, Bounded, ContinuousUnbounded, Admin, KafkaSourceEnumerator, lock(), PartitionChange, rdkafka_admin_factory() (+15 more)

### Community 96 - "flink_sink_differential.rs"
Cohesion: 0.05
Nodes (45): a_name_without_dashes_is_a_string_index_error(), a_subtask_that_is_not_a_number_is_a_number_format_error(), build_transactional_id(), extract_prefix(), extract_subtask_id(), parse_int(), separators(), substring() (+37 more)

### Community 98 - "transaction_coordinator_client.rs"
Cohesion: 0.07
Nodes (50): a_broker_without_end_txn_is_a_failure_that_is_not_retried(), a_busy_coordinator_is_asked_again_until_it_is_done(), a_commit_sends_the_producer_id_and_epoch_of_the_committable(), a_coordinator_lookup_that_is_not_ready_is_asked_again(), a_coordinator_that_stays_busy_is_a_retriable_timeout_after_max_block(), a_negative_producer_id_or_epoch_is_refused_before_anything_is_sent(), an_unreachable_cluster_is_retriable(), API_KEY_API_VERSIONS (+42 more)

### Community 99 - "Connector-base source infrastructure"
Cohesion: 0.25
Nodes (8): API and ownership, Connector-base source infrastructure, Integration gaps, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Test support, Upstream test mapping

### Community 100 - "super"
Cohesion: 0.05
Nodes (34): CheckpointTransaction, orders_by_checkpoint_then_transactional_id(), a_version_one_state_has_only_its_prefix(), collection_to_string(), KafkaWriterState, KafkaWriterStateSerializer, test_state_ser_de(), the_text_of_a_state_is_flinks() (+26 more)

### Community 102 - "checkpoint_pending.rs"
Cohesion: 0.08
Nodes (61): a_failing_metadata_write_stops_the_stream_there(), a_fully_finished_operator_state_rejects_put_state_and_coordinator_state(), a_non_null_subtask_state_is_stored_for_the_subtask(), a_null_subtask_state_leaves_the_operator_stateless(), a_panic_during_the_metadata_write_fails_the_promise(), a_panicking_canceller_does_not_skip_cleanup(), a_plan_without_tasks_is_rejected(), a_relative_handle_pointing_outside_the_checkpoint_dir_is_persisted_absolute() (+53 more)

### Community 103 - "kafka_sink_end_to_end.rs"
Cohesion: 0.05
Nodes (41): a_bounded_job_commits_at_the_end_of_the_input(), a_job_without_a_restore_publishes_every_checkpoint_exactly_once(), a_restore_in_one_process_commits_the_checkpoint_and_aborts_the_rest(), a_second_os_process_after_a_broker_restart_between_the_checkpoint_and_the_restore(), a_second_os_process_after_the_committer_died_after_the_broker_applied_the_commit(), a_second_os_process_after_the_committer_died_before_the_commit_request(), a_second_os_process_commits_the_prepared_checkpoint_and_aborts_the_rest(), a_second_os_process_commits_the_transactions_of_two_outstanding_checkpoints() (+33 more)

### Community 104 - "KafkaPartitionSplit"
Cohesion: 0.06
Nodes (33): SplitSerializer, AssignmentStatus, Assigned, Unassigned, KafkaSourceEnumState, check_no_trailing_bytes(), CURRENT_VERSION, deserialize_version0() (+25 more)

### Community 105 - "SourceReaderContext"
Cohesion: 0.03
Nodes (43): InputStatus, EndOfInput, MoreAvailable, NothingAvailable, DatastreamWatermark, ReaderOutput, SourceOutput, SourceReader (+35 more)

### Community 106 - "Properties"
Cohesion: 0.06
Nodes (52): java_only_properties_do_not_reach_librdkafka_and_none_becomes_error(), NOT_FOR_LIBRDKAFKA, test_consumer_client_rack_supplier(), test_set_consumer_client_rack_ignores_null_and_empty(), the_client_default_isolation_level_is_read_uncommitted(), to_client_config(), to_consumer_config(), ExactlyOnceKafkaWriter (+44 more)

### Community 107 - "review_regressions.rs"
Cohesion: 0.08
Nodes (16): SplitsChange, Addition, Removal, SplitsChange<'_, S>, GatedBatch, GatedReader, isolated(), ReentrantReader (+8 more)

### Community 108 - "fetcher_support/mod.rs"
Cohesion: 0.07
Nodes (8): Batch, DEADLINE, Gate, Native, park(), Probe, Reader, Signal

### Community 109 - "TopicPartition"
Cohesion: 0.06
Nodes (25): committed_offsets(), committed_offsets_with(), earliest(), format_partitions(), latest(), LatestOffsetsInitializer, NoStoppingOffsetsInitializer, offsets() (+17 more)

### Community 110 - "file_source.rs"
Cohesion: 0.05
Nodes (41): FileSourceReader, a_bounded_source_assigns_the_files_it_found_and_then_signals_no_more_splits(), a_continuous_source_starts_with_the_files_found_and_discovers_new_ones(), a_file_enumerator_provider_creates_independent_enumerators(), a_reader_needs_a_tokio_runtime(), a_reader_runs_on_the_supplied_runtime(), a_restored_bounded_enumerator_assigns_the_checkpointed_splits(), a_restored_enumerator_continues_from_the_checkpoint() (+33 more)

### Community 111 - "kafka_source.rs"
Cohesion: 0.05
Nodes (21): KafkaRecordDeserializationSchema, BYTE_ARRAY_DESERIALIZER, check_deserializer(), DESERIALIZER, KafkaSourceBuilder, KafkaSourceBuilder<OUT>, OTHER_KAFKA_DESERIALIZERS, REQUIRED_CONFIGS (+13 more)

### Community 112 - "Runtime connector coordination"
Cohesion: 0.12
Nodes (16): Aligned checkpoint barriers, Checkpoint coordination, Commit semantics (Flink `CommittableManager`), Committer state, Coordinator contracts, Deliberately not ported, Dependencies, File-system checkpoint storage (+8 more)

### Community 115 - "broker_split_reader.rs"
Cohesion: 0.06
Nodes (59): COMMITTED_OFFSET, EARLIEST_OFFSET, is_valid_starting_marker(), is_valid_stopping_marker(), LATEST_OFFSET, MIGRATED, NO_STOPPING_OFFSET, verify_initial_offset() (+51 more)

### Community 116 - "OperatorState"
Cohesion: 0.07
Nodes (34): load_and_validate_checkpoint(), OperatorState, OperatorSubtaskState, TaskStateSnapshot, subtask_state_bytes(), subtask_state_bytes(), a_byte_flip_and_truncation_sweep_never_panics_with_an_unexpected_message(), a_changed_max_parallelism_is_accepted_when_the_vertex_can_rescale() (+26 more)

### Community 117 - "connector-base/tests/reader.rs"
Cohesion: 0.07
Nodes (43): values(), EndOfStreamAt, FirstPoll<F>, flink_add_split_to_existing_fetcher(), flink_add_splits_initializes_state_and_hands_to_manager(), flink_all_fetchers_shutdown_with_leftover_queue_element_reports_more_available(), flink_availability_tracks_current_fetch_and_queue(), flink_deferred_watermark_multiplexer_combines_on_periodic_emit() (+35 more)

### Community 118 - "CollisionFs"
Cohesion: 0.05
Nodes (6): CollisionFs, ExistsGuardFs, FailingDeleteFs, FailingMoveFs, NeverExistsFs, RecordingArgsFs

### Community 119 - "admin.rs"
Cohesion: 0.06
Nodes (30): admin_client_config(), ADMIN_TIMEOUT, any_cause_is(), client_error(), ClientError, ClientErrorKind, Other, UnknownTopicOrPartition (+22 more)

### Community 120 - "rate_limit.rs"
Cohesion: 0.13
Nodes (9): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+1 more)

### Community 121 - "checkpoint_completed.rs"
Cohesion: 0.06
Nodes (35): subsume(), a_failed_retry_does_not_discard_operator_state_handles_again(), a_failed_retry_does_not_discard_the_state_handles_again(), BlockingLocation, checkpoint_with(), checkpoint_with_job(), checkpoints_match_compares_ids_and_jobs_in_order(), completed_checkpoint_discard_is_idempotent_and_releases_all_handles() (+27 more)

### Community 122 - "InProgressFileWriter"
Cohesion: 0.05
Nodes (10): BulkBucketWriter<IN, BucketId>, BulkPartWriter<IN, BucketId>, BulkPartWriterFactory<IN>, InProgressFileWriter, OutputStreamBasedBucketWriter, OutputStreamBasedBucketWriter<IN, BucketId, F>, OutputStreamBasedPartFileWriter<BucketId>, PartWriterFactory (+2 more)

### Community 123 - "OperatorCoordinatorHolder"
Cohesion: 0.08
Nodes (9): BlockedEvent, CoordinatorState, GatewayState, HolderInner, IncompleteFuturesTracker, IncompleteTrackerState, NO_CHECKPOINT_ID, OperatorCoordinatorHolder (+1 more)

### Community 124 - "tests/binding.rs"
Cohesion: 0.09
Nodes (53): a_connector_cannot_serve_a_role_it_is_not_defined_for(), a_created_connector_must_have_the_capability_its_definition_declares(), a_declaration_does_not_print_secrets(), a_definition_needs_an_identifier(), a_malformed_additional_sensitive_keys_value_fails_at_freeze(), a_restored_plan_finds_a_changed_mapping_or_schema(), a_restored_plan_must_find_the_identity_it_was_made_with(), a_second_definition_of_one_connector_fails_at_construction() (+45 more)

### Community 125 - "restore_vertex"
Cohesion: 0.10
Nodes (50): a_restore_with_a_real_holder_resets_the_coordinator_on_its_thread(), coordinator_state_handle(), FailingMetadataAccess, restore_checkpoint(), restore_coordinator(), restore_coordinator_with(), restore_coordinator_with_storage(), restore_operator_state() (+42 more)

### Community 126 - "file_source_end_to_end.rs"
Cohesion: 0.07
Nodes (30): a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_continuous_source_does_not_read_files_it_already_processed_again(), a_job_without_a_restore_reads_every_line_exactly_once(), a_restored_job_reads_every_line_exactly_once(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_line_exactly_once(), CHILD_DIR_ENV_VAR, child_phase_one() (+22 more)

### Community 127 - "tests/file_sink.rs"
Cohesion: 0.06
Nodes (19): RowWiseBucketWriter<IN, BucketId>, RowWisePartWriter<IN, BucketId>, RowWisePartWriterFactory, RowWisePartWriterFactory<IN>, Encoder, SimpleStringEncoder, SimpleStringEncoder<T>, a_bulk_format_sink_flushes_and_finishes_a_file_when_it_closes_it() (+11 more)

### Community 128 - "FileWriterBucketState"
Cohesion: 0.07
Nodes (17): RowWiseBucketWriter, FileWriterBucket<IN>, FileWriterBucketState, FileWriterBucketStateSerializer, .MAGIC_NUMBER, PendingFileParser, base(), BUCKET_ID (+9 more)

### Community 129 - "FutureError"
Cohesion: 0.07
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

### Community 133 - "PlanError"
Cohesion: 0.06
Nodes (30): BindingRegistry, capability_mismatch(), ConnectorRole, Sink, Source, factory_error(), role_missing(), TableDeclaration (+22 more)

### Community 134 - "backchannel.rs"
Cohesion: 0.08
Nodes (27): a_channel_exists_until_both_ends_are_closed_and_a_duplicate_does_not_keep_it(), BackchannelFactory, BackchannelFactory<T>, BackchannelImpl, ChannelKey, channels_of_other_subtasks_and_prefixes_are_independent(), ChannelState, End (+19 more)

### Community 135 - "transaction_abort_strategy.rs"
Cohesion: 0.09
Nodes (20): abort_transaction_of_subtask(), abort_transactions_with_prefix(), an_abort_that_fails_fails_the_strategy(), has_known_prefix(), INITIAL_CHECKPOINT_ID, listing_ignores_transactions_of_other_applications(), listing_test_downscale(), listing_test_downscale_with_intermediate_upscale() (+12 more)

### Community 136 - "exactly_once_kafka_writer.rs"
Cohesion: 0.07
Nodes (16): a_failure_to_open_the_serializer_is_cannot_initialize_schema(), AbortContext, ExactlyOnceKafkaWriter<IN>, failure(), INITIAL_CHECKPOINT_ID, is_fenced(), NamingContext, properties() (+8 more)

### Community 137 - "broker_sink_fault.rs"
Cohesion: 0.09
Nodes (37): a_broker_restart_between_precommit_and_commit_loses_nothing(), a_commit_while_the_broker_is_down_is_retried(), a_committable_of_a_transaction_that_was_taken_over_fails_with_a_known_reason(), a_restore_aborts_only_the_transactions_after_the_restored_checkpoint(), barrier(), BOOTSTRAP, BROKER, child_commits_and_dies() (+29 more)

### Community 138 - "tests/sink_writer.rs"
Cohesion: 0.13
Nodes (45): ManuallyTriggeredProcessingTimeService, Timer, a_bucket_check_interval_that_is_not_positive_is_refused(), a_pending_file_has_the_size_of_what_was_written(), a_restored_bucket_with_only_pending_files_is_kept_until_they_are_committables(), BUCKET_ID, bucket_is_removed_when_not_active(), bucket_path() (+37 more)

### Community 139 - "Fence"
Cohesion: 0.22
Nodes (4): Fence, FirstPoll, flink_gated_rate_limiter_rejects_zero_events(), flink_reader_output_reuses_split_identity()

### Community 140 - "CheckpointConfig"
Cohesion: 0.07
Nodes (22): check_at_least_minimal(), check_max_concurrent(), check_min_pause(), check_tolerable(), CheckpointConfig, duration_to_millis(), millis_to_duration(), ExternalizedCheckpointRetention (+14 more)

### Community 141 - "StdFileSystem"
Cohesion: 0.05
Nodes (6): LocalFileOperations, same_entry(), same_file(), StdFileSystem, StdOutputStream, RecordingFs

### Community 142 - "filesystem/mod.rs"
Cohesion: 0.09
Nodes (25): BulkBucketWriter, BulkPartWriter, BulkPartWriterFactory, BulkWriter, BulkWriterFactory, OutputStreamBasedPartFileWriter, PartOutputStream, RowWisePartWriter (+17 more)

### Community 143 - "storage.rs"
Cohesion: 0.08
Nodes (15): ExternalizedSnapshotLocation, has_windows_drive(), parameter_or_configured(), SnapshotPath, StorageConfigError, DynamicCodeLoading, IllegalArgument, IllegalConfiguration (+7 more)

### Community 144 - "subtask_checkpoint_coordinator.rs"
Cohesion: 0.12
Nodes (42): a_chain_abort_error_still_notifies_the_state_manager(), a_chain_completion_error_still_notifies_the_state_manager(), a_deployed_as_finished_runnable_reports_finished_on_restore(), a_deployed_as_finished_runnable_skips_the_operator_loop(), a_stateless_snapshot_is_reported_as_none(), abort_barrier_does_not_lower_the_last_checkpoint_id(), abort_checkpoint_on_barrier_declines_and_broadcasts_marker(), abort_declines_before_aborting_the_chain() (+34 more)

### Community 145 - "config_values.rs"
Cohesion: 0.05
Nodes (5): remove_option_key(), remove_prefix_map(), StoredValue, enum_variants_string(), panic_message()

### Community 146 - "checkpoint_store.rs"
Cohesion: 0.08
Nodes (28): a_closed_cleaner_rejects_new_cleanups(), a_panicking_discard_completes_and_does_not_hang_close(), a_panicking_serial_discard_completes_and_does_not_hang_close(), a_panicking_subsumed_checkpoint_does_not_drop_the_others(), add_returns_the_subsumed_checkpoint_and_runs_post_cleanup(), adding_checkpoints_returns_the_latest(), an_executor_panic_after_the_increment_decrements_and_posts(), checkpoint() (+20 more)

### Community 147 - "CheckpointProperties"
Cohesion: 0.05
Nodes (12): CheckpointProperties, CheckpointType, .CHECKPOINT, .FULL_CHECKPOINT, .SAVEPOINT, DISABLED_CHECKPOINT_INTERVAL, MAX_MIN_PAUSE, MINIMAL_CHECKPOINT_TIME (+4 more)

### Community 148 - "PendingCheckpoint"
Cohesion: 0.08
Nodes (10): MetadataStreamWriter, now_millis(), PendingCheckpoint, PendingCheckpointDiscardObject, PendingCheckpointState, TaskAcknowledgeResult, Discarded, Duplicate (+2 more)

### Community 149 - "tests/filesystem.rs"
Cohesion: 0.08
Nodes (26): a_create_failure_never_calls_delete_and_leaves_the_directory_alone(), a_failing_close_deletes_exactly_the_created_path_and_fails(), a_failing_sync_fails_close_and_get_handle(), a_write_at_or_above_threshold_flushes_immediately(), a_zero_threshold_always_produces_a_file(), allow_relative_paths_false_produces_an_absolute_file_handle(), an_inline_handles_name_is_the_full_would_be_path(), create_stream_gives_up_after_ten_attempts() (+18 more)

### Community 150 - "CheckpointTriggerRequest"
Cohesion: 0.10
Nodes (13): a_full_non_periodic_queue_rejects_the_new_request_without_completing_it(), a_minimum_pause_drop_is_returned_for_completion(), CheckpointRequestDecider, CheckpointTriggerRequest, decider(), DEFAULT_MAX_QUEUED_REQUESTS, FixedClock, NEXT_REQUEST_SEQUENCE (+5 more)

### Community 151 - "tests/session.rs"
Cohesion: 0.09
Nodes (40): a_column_selected_twice_is_refused_by_the_projection(), a_column_type_the_sink_does_not_have_is_a_schema_mismatch(), a_connector_that_is_only_a_sink_cannot_be_read(), a_different_column_count_is_a_schema_mismatch(), a_duplicate_table_name_is_refused(), a_nullable_column_cannot_feed_a_not_null_column(), a_script_becomes_a_source_projection_sink_plan(), a_script_that_fails_leaves_the_catalog_as_it_was() (+32 more)

### Community 152 - "kafka_committer.rs"
Cohesion: 0.10
Nodes (25): TransactionFinished, a_committable_that_cannot_be_read_fails_the_attempt(), a_fenced_request_is_described_for_both_naming_strategies(), Calls, committer(), drain(), EPOCH, KafkaCommitter (+17 more)

### Community 153 - "CsvParser"
Cohesion: 0.12
Nodes (14): CsvParser, java_index_of(), java_substring(), java_substring_from(), java_trim(), MAX_COLUMNS, Token, EndArray (+6 more)

### Community 154 - "SinkNode"
Cohesion: 0.08
Nodes (20): BindingIdentity, check_identity(), ConfigurationFingerprint, SchemaFingerprint, SinkNode, SourceNode, VersionKind, Capability (+12 more)

### Community 156 - "table_factory.rs"
Cohesion: 0.11
Nodes (33): a_column_the_bridge_cannot_convert_is_refused_when_the_table_is_created(), a_copy_of_a_source_and_a_sink_is_the_same_table(), a_delete_is_refused_by_an_insert_only_sink_before_anything_is_sent(), a_failed_write_poisons_the_writer_for_every_later_call(), a_group_offsets_start_without_a_group_id_is_a_validation_error_not_a_panic(), a_key_prefix_requires_except_key_and_prefixed_fields(), a_minimal_table_becomes_a_source_with_flinks_defaults(), a_primary_key_needs_a_format_that_can_guarantee_it() (+25 more)

### Community 157 - "tests/builder.rs"
Cohesion: 0.09
Nodes (32): DeserializationSchema, KafkaValueOnlyDeserializationSchemaWrapper, value_only(), TimestampType, CreateTime, LogAppendTime, NoTimestampType, IntegerSchema (+24 more)

### Community 158 - "java_text.rs"
Cohesion: 0.11
Nodes (36): ascii_digit(), at_index(), BASE64_ALPHABET, base64_value(), days_in_month(), decode_base64_text(), fixed_digits(), FloatKind (+28 more)

### Community 159 - "operator_coordinator_holder.rs"
Cohesion: 0.21
Nodes (26): a_checkpoint_waits_for_pending_events_before_completing(), a_checkpoint_whose_gateways_were_reopened_fails(), a_coordinator_checkpoint_error_fails_the_result(), a_failed_attempt_fails_tracked_events_and_forwards_the_failure(), a_failing_pending_event_fails_the_checkpoint(), a_partial_gateway_close_panics(), a_regressing_checkpoint_id_fails_the_checkpoint(), a_send_after_a_failed_attempt_is_not_poisoned() (+18 more)

### Community 161 - "tests/filesystem_checkpoint_storage.rs"
Cohesion: 0.07
Nodes (18): a_directory_pointer_missing_metadata_names_the_file_and_tells_the_caller_to_use_it_directly(), a_relative_pointer_resolves_to_the_qualified_absolute_pointer(), checkpoint_id_zero_and_the_maximum_threshold_are_both_legal(), directory_layout_uses_the_exact_flink_names(), dispose_on_failure_is_idempotent_on_a_missing_directory(), dispose_on_failure_removes_the_whole_checkpoint_directory(), dispose_storage_location_refuses_non_empty_succeeds_once_empty_and_is_idempotent(), empty_pointer_error_text_is_pinned() (+10 more)

### Community 162 - "MemorySize"
Cohesion: 0.08
Nodes (14): decimal_digits(), leading_ascii_digits(), MemorySize, .MAX_VALUE, .ZERO, MemoryUnit, Bytes, GigaBytes (+6 more)

### Community 163 - "RowKind"
Cohesion: 0.07
Nodes (14): RowKind, Delete, Insert, UpdateAfter, UpdateBefore, UnsupportedRowKindByte, ALL, mode() (+6 more)

### Community 164 - "row_arrow.rs"
Cohesion: 0.08
Nodes (20): build(), Column, BigInt, Binary, Boolean, Date, Decimal, Double (+12 more)

### Community 165 - "FsOutputStream"
Cohesion: 0.08
Nodes (5): FsOutputStream, WriteMode, NoOverwrite, Overwrite, DeleteAlwaysFailsFs

### Community 166 - "tests/split.rs"
Cohesion: 0.12
Nodes (34): PendingSplitsCheckpointSerializer, a_checkpoint_prints_its_splits_and_paths(), a_checkpoint_with_a_wrong_magic_number_is_refused(), a_position_of_no_offset_and_zero_records_is_no_position(), a_split_describes_a_region_of_a_file(), a_truncated_checkpoint_is_an_end_of_file(), assert_checkpoints_equal(), assert_splits_equal() (+26 more)

### Community 167 - "broker_source_reader.rs"
Cohesion: 0.17
Nodes (32): Base, KafkaSourceReader, consume_records(), env(), get_split(), get_splits(), Harness, NUM_RECORDS_PER_SPLIT (+24 more)

### Community 168 - "JavaError"
Cohesion: 0.15
Nodes (30): base64_encode(), check_nano_of_day(), civil_from_days(), date_time_exception(), double_to_string(), float_to_string(), formatting_matches_java(), iso_local_date() (+22 more)

### Community 169 - "aligned_barrier_handler.rs"
Cohesion: 0.10
Nodes (28): a_cancellation_barrier_aborts_the_pending_checkpoint(), a_cancellation_for_a_completed_checkpoint_is_ignored(), a_cancellation_future_carries_the_typed_failure(), a_duplicate_barrier_on_one_channel_does_not_advance_the_alignment(), a_future_for_an_unstarted_checkpoint_panics(), a_late_barrier_for_a_completed_checkpoint_resumes_the_channel(), a_multi_channel_checkpoint_blocks_until_every_barrier_is_aligned(), a_multi_checkpoint_barrier_sequence_triggers_in_order() (+20 more)

### Community 170 - "standardcharsets"
Cohesion: 0.08
Nodes (6): Utf8StringRun, FormatRun, UnescapeRun, BigDecimalStringRun, DecimalRun, TimestampRun

### Community 171 - "text_line.rs"
Cohesion: 0.08
Nodes (15): TextLineInputFormat, .DEFAULT_CHARSET_NAME, a_carriage_return_line_feed_pair_across_the_read_size_is_one_terminator(), a_charset_name_that_is_not_supported_fails_with_the_name_as_java_does(), a_closed_reader_releases_its_stream_and_cannot_read(), a_multi_byte_character_across_the_read_size_is_decoded_whole(), a_simple_format_refuses_a_stream_that_does_not_start_at_zero(), an_unknown_character_set_fails_when_the_reader_is_created() (+7 more)

### Community 172 - "table/source.rs"
Cohesion: 0.08
Nodes (9): BoundedOptions, project_schema(), StartupOptions, Encoding, KafkaDynamicSink, Decoding, KafkaDynamicSource, offsets_map() (+1 more)

### Community 173 - "broker_fault.rs"
Cohesion: 0.12
Nodes (32): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_completed_checkpoint_commits_its_offsets_to_the_broker(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates() (+24 more)

### Community 174 - "CharSource"
Cohesion: 0.10
Nodes (14): Bootstrapper, conversion_error(), Encoding, Utf16, Utf32, Utf8, open_bytes(), open_stream() (+6 more)

### Community 175 - "CsvGenerator<W>"
Cohesion: 0.26
Nodes (3): CsvGenerator<W>, Result, units()

### Community 176 - "SavepointRestoreSettings"
Cohesion: 0.07
Nodes (7): RecoveryClaimMode, Claim, NoClaim, SavepointRestoreSettings, explicit(), to_configuration_with_partial_settings(), to_configuration_writes_explicit_values()

### Community 177 - "BucketAssignerContext"
Cohesion: 0.08
Nodes (7): BasePathBucketAssigner, BasePathBucketAssigner<T>, BucketAssignerContext, BucketIdSerializer, DateTimeBucketAssigner<T>, StringIdentityBucketAssigner, VerifyingBucketAssigner

### Community 178 - "committable_serializer.rs"
Cohesion: 0.13
Nodes (32): a_huge_list_count_is_rejected_without_allocating_it(), checkpoint_ids_survive_the_round_trip(), collector_with(), committable(), corrupt_inner_versions_and_fields_are_rejected(), frame(), frame_error(), frame_with_extra() (+24 more)

### Community 179 - "tests/script.rs"
Cohesion: 0.11
Nodes (28): parse_script(), a_clause_that_is_not_looked_at_is_not_dropped(), a_duplicate_option_key_is_refused_by_name(), a_large_table_is_checked_in_linear_time(), a_script_splits_into_its_statements_in_order(), a_syntax_error_names_the_position_not_the_text(), aliases_qualifiers_and_quoted_names(), column() (+20 more)

### Community 181 - "config/mod.rs"
Cohesion: 0.13
Nodes (10): CheckedFormat, ElementParse, FormatValue, ListConfigOptionBuilder, OptionBuilder, ParseValue, prefixed_fallback_keys_are_deprecated(), ScalarParse (+2 more)

### Community 182 - "Uri"
Cohesion: 0.09
Nodes (8): directly_supported_plugins(), dyn FileSystem, FileSystemFactory, compare_ignoring_case(), compare_optional(), compare_utf16(), Uri, CountingFactory

### Community 183 - "fs_write.rs"
Cohesion: 0.15
Nodes (32): a_recoverable_of_another_writer_is_refused(), close_with_no_data(), commit_after_normal_close(), commit_after_persist(), commit_after_recovery(), concurrent_mkdirs(), create_without_overwrite_refuses_an_existing_file(), creating_file_in_current_directory_with_relative_path() (+24 more)

### Community 184 - "sink_serializers.rs"
Cohesion: 0.12
Nodes (22): a_failure_of_the_file_committer_is_returned(), assert_bucket_state_equals(), assert_committable_equals(), cleanup_in_progress_files(), commit_multiple(), commit_pending_file(), committable_round_trip(), committable_serializer() (+14 more)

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
Cohesion: 0.10
Nodes (12): a_producer_that_cannot_be_created_is_the_error(), incrementing_initializes_the_gap_left_by_aborted_checkpoints(), incrementing_requires_a_later_checkpoint(), incrementing_uses_the_next_checkpoint_id(), pooling_takes_the_first_offset_that_is_not_ongoing(), Recorder, recorder(), TransactionNamingStrategyContext (+4 more)

### Community 192 - "flink_table_differential.rs"
Cohesion: 0.11
Nodes (20): CASES, config(), Context, Expected, expected(), Err, Exc, Ok (+12 more)

### Community 193 - "enumerators.rs"
Cohesion: 0.14
Nodes (24): a_failed_discovery_is_skipped_and_the_next_one_goes_on(), a_path_seen_before_is_not_assigned_again(), a_reader_that_left_the_queue_head_is_skipped(), a_static_enumerator_takes_splits_back_and_reassigns_them(), asking_again_replaces_the_hostname_of_the_waiting_reader(), Context, create_continuous_enumerator(), create_random_split() (+16 more)

### Community 194 - "table_bridge.rs"
Cohesion: 0.14
Nodes (25): change_batch_of_row(), base(), schema(), a_null_in_a_not_null_column_is_refused_by_the_change_batch(), a_sink_writes_each_transition_in_change_order_with_the_kind_it_implies(), a_source_row_becomes_one_change_by_its_kind(), a_transition_without_images_is_refused_by_the_change_batch_so_the_sink_never_sees_one(), every_type() (+17 more)

### Community 195 - "CheckpointCoordinatorConfiguration"
Cohesion: 0.08
Nodes (6): CheckpointCoordinatorConfiguration, CheckpointCoordinatorConfigurationBuilder, CheckpointRetentionPolicy, NeverRetainAfterTermination, RetainOnCancellation, RetainOnFailure

### Community 196 - "Parser"
Cohesion: 0.28
Nodes (3): Parser, UriError, UriResult

### Community 198 - "broker_source_itcase.rs"
Cohesion: 0.17
Nodes (20): builder(), env(), execute_and_verify(), IntegerDeserializer, PartitionAndValue, run(), test_aborted_transaction_follows_the_consumers_isolation_level(), test_basic_read() (+12 more)

### Community 199 - "BoundSchema"
Cohesion: 0.15
Nodes (7): fnv(), ColumnProjection, find_column(), MappedColumn, name_of(), SchemaMapping, BoundSchema

### Community 200 - "checkpoint_request_decider.rs"
Cohesion: 0.19
Nodes (25): a_forced_request_runs_immediately_even_when_pending_is_full(), a_new_request_is_dropped_when_the_queue_holds_only_user_requests(), a_non_periodic_request_bypasses_the_minimum_pause(), a_periodic_checkpoint_is_dropped_inside_the_minimum_pause(), a_regular_request_is_queued_while_pending_is_full(), a_request_is_queued_while_too_many_checkpoints_are_cleaning(), abort_all_fails_every_queued_request(), an_empty_queue_chooses_nothing() (+17 more)

### Community 201 - "tests/metadata_output_stream.rs"
Cohesion: 0.11
Nodes (10): an_empty_stream_still_creates_a_file_and_handle(), constructing_over_an_existing_target_is_rejected(), exclusive_checkpoint_dir_returns_the_constructor_argument(), FailingCloseOutputStream, FirstPosFailsOutputStream, NoExclusiveDirStream, std_fs(), the_target_does_not_exist_until_finalized() (+2 more)

### Community 202 - "BigDecimal"
Cohesion: 0.12
Nodes (8): ArithmeticError, BIG_INTEGER_MAX_POWER_TEN, BigDecimal, character_digit(), DIGIT_BLOCKS, increment(), NumberFormatError, parse_exponent()

### Community 203 - "Override"
Cohesion: 0.12
Nodes (5): Native split fetchers, Ctx, NamingCtx, Sc, KafkaPartitioner<String>

### Community 205 - "ZoneId"
Cohesion: 0.18
Nodes (9): date_time_exception(), NOT_IN_JAVA, offset_id(), Rules, Fixed, Region, ZoneId, ZoneIdError (+1 more)

### Community 206 - "random"
Cohesion: 0.13
Nodes (10): main(), hx(), main(), main(), case(), config(), hexunits(), main() (+2 more)

### Community 207 - "RecordingCoordinator"
Cohesion: 0.10
Nodes (6): a_later_running_attempt_is_announced_to_the_coordinator(), Fixture, ManualCoordinatorExecutor, RecordedResets, RecordingCoordinator, TestSubtaskAccess

### Community 208 - "Item"
Cohesion: 0.16
Nodes (21): illegal(), Item, Fraction, Literal, Offset, Optional, Pad, ReducedYear (+13 more)

### Community 210 - "bridge.rs"
Cohesion: 0.16
Nodes (8): BridgeError, check_topic_hashes(), OffsetIdentity, RecordIdentity, RecordIdentityMapper, rows_of_change_batch(), topic_hash(), topics_with_the_same_hash_are_refused()

### Community 211 - "ErasedSource"
Cohesion: 0.12
Nodes (8): Arc<T>, dyn ErasedSource, dyn SourceProvider, dyn SourceProvider + 'a, ErasedSource, S, SourceProvider, WrappedSourceProvider

### Community 212 - "uri.rs"
Cohesion: 0.14
Nodes (18): append_escape(), decode(), define_string(), is_iso_control(), is_space_char(), is_windows_root_dir(), join(), maybe_add_leading_dot() (+10 more)

### Community 213 - "Broker"
Cohesion: 0.18
Nodes (4): Broker, free_port(), podman(), podman_ok()

### Community 214 - "flink_differential.rs"
Cohesion: 0.17
Nodes (20): CASES, describe(), enumerator_state_errors_match_flink(), flinks_multi_entry_states_deserialize_to_the_same_content(), java_message(), label(), offsets_initializer_validation_matches_flink(), offsets_initializers_match_flink() (+12 more)

### Community 215 - "CsvRowDataDeserializationSchemaBuilder"
Cohesion: 0.13
Nodes (7): CsvRowDataDeserializationSchemaBuilder, Feature, AllowTrailingComma, EmptyStringAsNull, FailOnMissingColumns, IgnoreTrailingUnmappable, TrimSpaces

### Community 216 - "time.rs"
Cohesion: 0.13
Nodes (18): duration_overflow(), NANOS_PER_SECOND, nanos_per_unit(), parse_iso_component(), parse_iso_duration(), parse_iso_number(), parse_iso_total_nanos(), parse_unit() (+10 more)

### Community 217 - "StateInputStream"
Cohesion: 0.09
Nodes (5): StateInputStream, StdInputStream, ByteStateHandleInputStream, NoopStateInputStream, read_all()

### Community 220 - "SplitFetcher"
Cohesion: 0.14
Nodes (11): SplitFetcher, Event, Added, Close, Fetch, Paused, Removed, Returned (+3 more)

### Community 221 - "E"
Cohesion: 0.13
Nodes (3): MutableRecordAndPosition<E>, RecordAndPosition<E>, .NO_OFFSET

### Community 222 - "RowCodec"
Cohesion: 0.17
Nodes (7): a_null_value_row_is_an_error_without_upsert_and_a_delete_with_it(), ChangeBatchDeserializationSchema, DynamicKafkaDeserializationSchema, schema(), upsert_mode_needs_a_key(), RowCodec, RowCodecError

### Community 223 - "format-csv/tests/row_schemas.rs"
Cohesion: 0.17
Nodes (14): both_decoders_read_every_message_alike(), both_encoders_write_every_row_alike(), config(), context(), MESSAGES, neutral_decoder(), OPTION_SETS, physical() (+6 more)

### Community 224 - "broker_table_end_to_end.rs"
Cohesion: 0.14
Nodes (9): a_keyed_changelog_is_written_with_its_kinds_and_read_back_with_its_images(), Context, csv_rows_travel_from_one_topic_to_another_projected_and_exactly_once(), kv_batch(), project(), read_source(), sink_writer_init(), unique() (+1 more)

### Community 225 - "SubtaskAccess"
Cohesion: 0.11
Nodes (6): OperatorAccess, OperatorAccessFactory, SubtaskAccess, SubtaskAccessFactory, HolderAccessFactory, TestAccessFactory

### Community 226 - "ValidationException"
Cohesion: 0.23
Nodes (19): config_error(), create_key_format_projection(), create_value_format_projection(), first_topic(), get(), get_bounded_options(), get_optional(), get_startup_options() (+11 more)

### Community 227 - "generator.rs"
Cohesion: 0.11
Nodes (14): Buffered, Bool, Double, Float, Int, Long, Null, Number (+6 more)

### Community 228 - "btreeset"
Cohesion: 0.21
Nodes (6): is_local(), is_null_or_whitespace_only(), LocalityAwareSplitAssigner, LocatableSplitChooser, normalize_host_name(), SplitWithInfo

### Community 229 - "ConfigEnum"
Cohesion: 0.12
Nodes (9): ConfigEnum, .VARIANTS, RecoveryClaimMode, .VARIANTS, WATERMARK_EMIT_STRATEGY, WatermarkEmitStrategy, OnEvent, OnPeriodic (+1 more)

### Community 230 - "DataInputDeserializer<'a>"
Cohesion: 0.20
Nodes (4): DataInputDeserializer<'a>, eof(), HIGH_BIT, invalid()

### Community 231 - "SplitT"
Cohesion: 0.19
Nodes (3): Cursor<'a>, PendingSplitsCheckpoint<SplitT>, PendingSplitsCheckpointSerializer<SplitT>

### Community 234 - "splitter.rs"
Cohesion: 0.17
Nodes (15): is_java_whitespace(), consume_in_quotes(), consume_unquoted(), hostile_splitter_inputs_do_not_panic(), process_tokens(), structured_options_splitter_table(), StructuredOptionsSplitter, Token (+7 more)

### Community 235 - "FileWriter<IN>"
Cohesion: 0.13
Nodes (4): BucketerContext, BucketInspection<IN>, FileWriter<IN>, Inner<IN>

### Community 236 - "tests/assigners.rs"
Cohesion: 0.20
Nodes (12): create_split(), ids(), test_assignment_all_for_remote_host(), test_assignment_all_for_same_host(), test_assignment_mixed_local_host(), test_assignment_multi_local_host(), test_assignment_of_many_splits_randomly(), test_assignment_some_for_remote_host() (+4 more)

### Community 237 - "fs_path.rs"
Cohesion: 0.14
Nodes (6): child_paths_resolve_like_flinks_path_constructor(), make_qualified(), parsing(), path(), path_from_string(), suffix_checks_the_child_before_the_parent_like_flink()

### Community 238 - "Field"
Cohesion: 0.11
Nodes (18): Field, AlignedWeekOfMonth, ClockHourOfAmPm, ClockHourOfDay, DayOfMonth, DayOfYear, HourOfAmPm, HourOfDay (+10 more)

### Community 239 - "DecimalData"
Cohesion: 0.16
Nodes (3): DecimalData, .MAX_PRECISION, StringData

### Community 240 - "connector-kafka/src/test_utils/mod.rs"
Cohesion: 0.15
Nodes (4): CONTAINER_LABEL, CONTAINER_PREFIX, IMAGE, RUN_ENV_VAR

### Community 242 - "org.apache.flink.table.data.RowData"
Cohesion: 0.19
Nodes (3): RowDeStub, RowSerStub, Collector<RowData>

### Community 243 - "checkpoint_failure_manager.rs"
Cohesion: 0.26
Nodes (13): callback(), counts_continuous_failures_and_ignores_uncounted_reasons(), failure_message_matches_upstream_text(), ignores_past_checkpoints(), negative_tolerable_failures_panics_with_upstream_text(), one_checkpoint_failure_counts_once(), properties(), savepoint_failures_do_not_count() (+5 more)

### Community 244 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 245 - "WriterProperties"
Cohesion: 0.20
Nodes (4): InProgressFileRecoverableSerializer, PendingFileRecoverableSerializer, RecoverableSerializer, WriterProperties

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

### Community 253 - "src/handover.rs"
Cohesion: 0.27
Nodes (7): ActivePut, Availability, Available, Inner, Lifecycle, ProducerState, QueueState

### Community 254 - "NodeIterator"
Cohesion: 0.22
Nodes (6): IterState, Closed, HasValue, MayHaveValue, NeedResync, NodeIterator

### Community 255 - "Node"
Cohesion: 0.29
Nodes (6): Node, Array, Null, Object, Text, read_first_value()

### Community 256 - "tests.rs"
Cohesion: 0.23
Nodes (11): Chunked, dump(), err(), feature(), hex_units(), lossy_hex(), normalize_lone_surrogates(), run() (+3 more)

### Community 258 - "checkpoint_options.rs"
Cohesion: 0.17
Nodes (3): describe(), keys_defaults_and_deprecated_keys(), row()

### Community 259 - "Charset"
Cohesion: 0.21
Nodes (8): Charset, Iso8859_1, UsAscii, Utf8, decode_utf8(), decode_utf8_like_java(), is_not_continuation(), malformed_utf8_is_replaced_as_the_jdk_does()

### Community 260 - "Kafka connector"
Cohesion: 0.15
Nodes (13): Building, Committing a transaction another producer opened, Deviations and deferrals, Flink classes, Kafka connector, Pin, Sink, Sink classes (+5 more)

### Community 262 - "WriteNode"
Cohesion: 0.17
Nodes (11): WriteNode, Array, Binary, Bool, Decimal, Double, Float, Int (+3 more)

### Community 263 - "TernaryBoolean"
Cohesion: 0.21
Nodes (4): TernaryBoolean, False, True, Undefined

### Community 265 - "factory_util_corpus.rs"
Cohesion: 0.20
Nodes (5): args_of(), CASES, megabyte_inputs_are_handled(), REGRESSION_CASES, regression_rows_agree_with_the_pinned_java()

### Community 267 - "unescape_java"
Cohesion: 0.29
Nodes (7): digit16(), illegal_argument(), is_octal(), parse_hex4(), unescape_java(), unescape_java_matches_commons_text(), unhex()

### Community 268 - "State"
Cohesion: 0.18
Nodes (11): State, DocEnd, DocStart, InArray, MissingName, MissingValue, NamedValue, NextEntry (+3 more)

### Community 272 - "decoder.rs"
Cohesion: 0.22
Nodes (7): char_desc(), DecoderFeatures, INT_CR, INT_LF, INT_SPACE, is_iso_control(), TOKEN_BUFFER_LEN

### Community 274 - "fs_path_corpus.rs"
Cohesion: 0.28
Nodes (8): collection_round_trip_property(), list_of_maps_round_trips_or_is_rejected(), CORPUS, CORPUS_INPUTS, describe(), every_corpus_input_matches_the_reference(), outcome(), text()

### Community 275 - "format_items"
Cohesion: 0.31
Nodes (6): civil_from_days(), days_from_civil(), format_items(), format_offset(), format_value(), Moment

### Community 277 - "get_table_statistics"
Cohesion: 0.29
Nodes (3): get_table_statistics(), ReadLines, ReadLines<R>

### Community 278 - "Connector contracts"
Cohesion: 0.25
Nodes (7): Config utilities, Configuration model, Connector contracts, Data serializers, File systems, Sink writer context and processing time, Source reader context

### Community 280 - "File connector"
Cohesion: 0.29
Nodes (6): Deviations and deferrals, File connector, Flink classes, Sink, Sink classes, Tests

### Community 281 - "GeneratorError"
Cohesion: 0.38
Nodes (5): io_of(), GeneratorError, Io, Java, generator_error()

### Community 288 - "filesystem/date_time_bucket_assigner.rs"
Cohesion: 0.47
Nodes (3): DateTimeBucketAssigner, DEFAULT_FORMAT_STRING, DateTimeFormatter

### Community 289 - "BoundedMode"
Cohesion: 0.33
Nodes (6): BoundedMode, GroupOffsets, Latest, SpecificOffsets, Timestamp, Unbounded

### Community 290 - "StartupMode"
Cohesion: 0.33
Nodes (6): StartupMode, Earliest, GroupOffsets, Latest, SpecificOffsets, Timestamp

### Community 291 - "CSV format"
Cohesion: 0.33
Nodes (5): CSV format, Differences from Flink, Flink classes, How the port is checked, Tests

## Knowledge Gaps
- **515 isolated node(s):** `Bytes`, `KiloBytes`, `MegaBytes`, `GigaBytes`, `TeraBytes` (+510 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 3502 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **54 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Path` connect `Path` to `FileWriterBucketState`, `SourceSplit`, `fs_local.rs`, `local_recoverable_writer.rs`, `broker_sink_fault.rs`, `tests/sink_writer.rs`, `StdFileSystem`, `filesystem/mod.rs`, `FileSourceSplit`, `ordering`, `flink_ported.rs`, `sink_support/mod.rs`, `fs_path_corpus.rs`, `PendingCheckpoint`, `storage.rs`, `tests/filesystem.rs`, `checkpoint_storage.rs`, `io`, `LocalFileSystem`, `file_sink_end_to_end.rs`, `Configuration`, `tests/filesystem_checkpoint_storage.rs`, `FileSystem`, `PendingFileRecoverable`, `tests/split.rs`, `text_line.rs`, `checkpoint_metadata.rs`, `process_restart.rs`, `Uri`, `fs_write.rs`, `sink_serializers.rs`, `sink/file_sink.rs`, `tests/checkpoint_storage_loader.rs`, `enumerators.rs`, `tests/enumerate.rs`, `tests/metadata_output_stream.rs`, `SimpleVersionedSerializer`, `externalized_snapshot_location.rs`, `tests/assigners.rs`, `fs_path.rs`, `file_source.rs`, `DataOutputSerializer`, `file_source_end_to_end.rs`, `tests/file_sink.rs`?**
  _High betweenness centrality (0.039) - this node is a cross-community bridge._
- **Are the 3 inferred relationships involving `ConfigOption` (e.g. with `T` and `check_spec()`) actually correct?**
  _`ConfigOption` has 3 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Bytes`, `KiloBytes`, `MegaBytes` to the rest of the system?**
  _515 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `sink_operators.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.081377151799687 - nodes in this community are weakly interconnected._
- **Why does `SimpleVersionedSerializer` connect `SimpleVersionedSerializer` to `FileWriterBucketState`, `SourceSplit`, `S`, `coordinator_tests.rs`, `source/coordinator.rs`, `arc`, `TestSplit`, `ordering`, `FileSourceSplit`, `sink_support/mod.rs`, `SinkError`, `source_operator.rs`, `connector-api/src/lib.rs`, `tests/builder.rs`, `tests/split.rs`, `PendingFileRecoverable`, `tests/operator_state_backend.rs`, `T`, `BucketAssignerContext`, `operator.rs`, `committable_serializer.rs`, `sink_serializers.rs`, `sink/file_sink.rs`, `source_operator_event_time.rs`, `kafka_source_end_to_end.rs`, `rc`, `kafka_sink.rs`, `PartFileInfo`, `flink_differential.rs`, `KafkaSourceEnumerator`, `flink_sink_differential.rs`, `super`, `SplitT`, `KafkaPartitionSplit`, `kafka_source.rs`, `WriterProperties`, `file_source_end_to_end.rs`?**
  _High betweenness centrality (0.033) - this node is a cross-community bridge._
- **Are the 4 inferred relationships involving `CompletableFuture` (e.g. with `T` and `.checkpoint_coordinator()`) actually correct?**
  _`CompletableFuture` has 4 INFERRED edges - model-reasoned connections that need verification._
- **Should `SourceSplit` be split into smaller, more focused modules?**
  _Cohesion score 0.04816326530612245 - nodes in this community are weakly interconnected._