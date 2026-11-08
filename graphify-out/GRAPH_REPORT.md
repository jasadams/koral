# Graph Report - kafka-passthrough-e2e  (2026-11-09)

## Corpus Check
- 485 files · ~964,206 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 49 file(s) not represented in the graph (top: (none) 20, .a88d5993-77bc-44ce-880b-9f2a43b59ab4 1, .7c0f2bd7-3078-48e8-9af2-d8773fb949c5 1)

## Summary
- 14805 nodes · 39653 edges · 332 communities (276 shown, 56 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 1448 edges (avg confidence: 0.71)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `a37b2e4c`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- sink_operators.rs
- LogicalType
- DynamicTableFactoryContext
- coordination_recreate_tests.rs
- SplitsAssignment
- .fixture
- coordinator_tests.rs
- refcell
- SourceCoordinatorContext<S>
- tests/executor_notifier.rs
- ordering
- DynamicTableSource
- OperatorId
- TestSplit
- duration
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
- source/fetcher.rs
- Interface contracts
- CommitRequest
- connector-files/src/lib.rs
- converters.rs
- CompletedCheckpoint
- LocalFileSystem
- file_sink_end_to_end.rs
- tests/stream_format_adapter.rs
- SourceError
- FileSystem
- filesystem/mod.rs
- tests/operator_state_backend.rs
- transactional_sink.rs
- src/coordination.rs
- broker_enumerator.rs
- checkpoint_metadata.rs
- Koral SQL contract
- T
- Koral architecture
- ChangelogMode
- CompletedCheckpointStorageLocation
- operator.rs
- Watermark
- SourceError
- types/src/lib.rs
- ExecutionAttemptId
- README.md
- broker_initializers_subscribers.rs
- StreamStateHandle
- CheckpointException
- TestTimer
- arc
- Contributing
- tests/handover.rs
- TopicPartition
- signal.rs
- tests/checkpoint_storage_loader.rs
- Flink port strategy
- tests/configuration.rs
- ConfigError
- WatermarkOutput
- kafka_source_end_to_end.rs
- koral-connector-api
- connector-files/tests/support/mod.rs
- koral-connector-conformance
- tests/reader_options.rs
- tests/factory_util.rs
- metadata.rs
- ConfigOption
- KafkaRecordSerializationSchema
- io
- PartFileInfo
- StreamRecord<T>
- InputChannelInfo
- flink_kafka_internal_producer.rs
- CsvSchema
- Handover
- SqlError
- checkpoint_plan_calculator.rs
- restore_vertex
- SourceReaderContext
- record_serialization_schema_builder.rs
- OptionRef
- Parser
- CompletableFuture
- kafka_source_enumerator.rs
- flink_sink_differential.rs
- ProgressiveState<T>
- transaction_coordinator_client.rs
- Connector-base source infrastructure
- connector-kafka/src/sink/mod.rs
- checkpoint_pending.rs
- kafka_sink_end_to_end.rs
- KafkaPartitionSplit
- source/reader.rs
- broker_sink_writer.rs
- review_regressions.rs
- fetcher_support/mod.rs
- initializer.rs
- connector-files/tests/reader.rs
- tests/builder.rs
- Runtime connector coordination
- file_source.rs
- broker_split_reader.rs
- TaskStateSnapshot
- connector-base/tests/reader.rs
- CollisionFs
- admin.rs
- connector-base/src/source/mod.rs
- CheckpointProperties
- tests/job.rs
- OperatorCoordinatorHolder
- tests/binding.rs
- RunError
- file_source_end_to_end.rs
- tests/file_sink.rs
- FactoryRegistry
- CompletableFuture<T>
- checkpointed_input_gate.rs
- fs_local.rs
- local_recoverable_writer.rs
- IN
- T
- transaction_abort_strategy.rs
- Properties
- broker_sink_fault.rs
- tests/sink_writer.rs
- source_stage.rs
- CheckpointConfig
- StdFileSystem
- GenericRowData
- externalized_snapshot_location.rs
- subtask_checkpoint_coordinator.rs
- config_values.rs
- checkpoint_store.rs
- CheckpointCoordinatorConfiguration
- CheckpointCoordinator
- tests/filesystem.rs
- CheckpointTriggerRequest
- tests/session.rs
- kafka_committer.rs
- CsvParser
- Context
- table_factory.rs
- ProcessingTimeCallback
- java_text.rs
- operator_coordinator_holder.rs
- tests/filesystem_checkpoint_storage.rs
- MemorySize
- DynamicTableSink
- row_arrow.rs
- FsOutputStream
- tests/split.rs
- broker_source_reader.rs
- StorageConfigError
- aligned_barrier_handler.rs
- standardcharsets
- text_line.rs
- ExecutionState
- broker_fault.rs
- CharSource
- CsvGenerator<W>
- Executor
- PlanError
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
- btreeset
- Configuration
- process_restart.rs
- table_bridge.rs
- checkpoints_load_and_validate.rs
- Parser
- ConnectorDefinition
- SimpleVersionedSerializer
- linear_plan.rs
- tests/metadata_output_stream.rs
- BigDecimal
- SinkDiffGen
- RecordingDeleteFs
- ZoneId
- random
- write_operator_backend_serialization_proxy
- Item
- NullListing
- concurrent.rs
- checkpoint/mod.rs
- CommitterOperator
- Broker
- flink_differential.rs
- CsvRowDataDeserializationSchemaBuilder
- config/time.rs
- StateInputStream
- pathbuf
- FailingMkdirsForPathFs
- JavaError
- E
- finished_state_checker.rs
- source/coordinator.rs
- tests/enumerate.rs
- src/time.rs
- table/options.rs
- generator.rs
- kafka_passthrough.rs
- WatermarkEmitStrategy
- DataInputDeserializer<'a>
- PendingSplitsCheckpoint
- SerRun
- Run.java
- OperatorCoordinatorCheckpointContext
- koral/tests/support/mod.rs
- tests/assigners.rs
- fs_path.rs
- Field
- ReaderRegistrationEvent
- tests/data.rs
- DataOutputSerializer
- org.apache.flink.table.data.RowData
- table-factory/src/data.rs
- Class
- T
- BucketAssignerContext
- Utf8Reader
- test_check.py
- gen_ser_cases.py
- Run
- sql/src/types.rs
- fmt
- TestInProgressFileRecoverable
- IterState
- Node
- tests.rs
- CountingFileSystem
- CheckpointRetentionPolicy
- Charset
- Kafka connector
- BoundSchema
- uri.rs
- TernaryBoolean
- KafkaSourceBuilder<OUT>
- source_operator_watermarks.rs
- object_identifier.rs
- unescape_java
- State
- tests/job_dir.rs
- ConfigOption<T>
- Class
- CheckpointedPosition
- CheckLauncherTests
- fs_path_corpus.rs
- task
- ReadableAdapter<'_, C>
- AbstractId
- Connector contracts
- exactly_once_kafka_writer.rs
- File connector
- SnapshotPath
- S
- DeserRun
- ToConfigString
- table/factory.rs
- RestoreTask
- FileWriter<IN>
- connector-kafka/src/source/mod.rs
- CountingFileSystem
- kafka_benchmark.rs
- FileSystemFactory
- JobManagerCheckpointStorage
- TestTask
- sink_serializers_differential.rs
- concurrent_helpers.rs
- TestRecoverableWriter
- KafkaSource<OUT>
- BackchannelFactory<TransactionFinished>
- OpenPart<W>
- WriteNode
- BindingRegistry
- TestTask
- FetcherErrors
- format_items
- EngineBuilder
- .create_writer
- FutureError
- koral
- get_table_statistics
- UnescapeRun
- OutputFileConfigBuilder
- Utf8Writer<W>
- GeneratorError
- Recording
- RecoveryClaimMode
- Fault
- FlinkRuntimeException
- SignStyle
- ContextImpl
- RecordingGateway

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

## Communities (332 total, 56 thin omitted)

### Community 0 - "sink_operators.rs"
Cohesion: 0.08
Nodes (47): already_committed_counts_as_committed(), barrier_after_end_of_input_emits_nothing(), barrier_flushes_then_emits_summary_and_committables(), batch(), checkpoint_with_missing_subtask_is_not_committed(), committable(), committable_before_its_summary_is_rejected(), committer_context_closes_the_committer_when_recommit_fails() (+39 more)

### Community 1 - "LogicalType"
Cohesion: 0.04
Nodes (44): convert_row_type(), CsvRowDataSerializationSchema, CsvRowDataSerializationSchemaBuilder, field(), arrow_type(), bulk(), chain(), hex_units() (+36 more)

### Community 2 - "DynamicTableFactoryContext"
Cohesion: 0.04
Nodes (65): BulkWriterFactory, Fixed, config(), create_sink(), create_sink_in(), create_source_in(), kind_of(), kind_short() (+57 more)

### Community 3 - "coordination_recreate_tests.rs"
Cohesion: 0.10
Nodes (27): a_blocking_replay_does_not_block_close(), a_failing_inner_provider_fails_the_job(), a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed(), a_panicking_inner_provider_fails_the_job(), a_panicking_replayed_call_fails_the_job(), a_panicking_reset_fails_the_job(), a_quiesce_that_wins_suppresses_a_later_failure(), a_replayed_checkpoint_callback_can_reenter_the_wrapper() (+19 more)

### Community 4 - "SplitsAssignment"
Cohesion: 0.12
Nodes (11): SplitsAssignment, add_split_assignment(), corrupt(), i32_field(), read_i32(), remove_from_assignment(), SourceCoordinatorSerdeUtils, .CURRENT_VERSION (+3 more)

### Community 5 - ".fixture"
Cohesion: 0.07
Nodes (3): ArchitectureTests, FixtureCase, NativeAllowanceTests

### Community 6 - "coordinator_tests.rs"
Cohesion: 0.05
Nodes (50): context_assigns_splits_from_an_external_thread(), context_assigns_splits_from_the_coordinator_thread(), context_async_error_after_close_does_not_fail_the_job(), context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator(), context_recovers_after_a_panic_while_holding_the_state_lock(), context_registers_readers_and_sends_them_to_the_enumerator(), context_rejects_attemptless_events_when_attempts_are_supported(), context_rejects_splits_for_an_unregistered_reader() (+42 more)

### Community 7 - "refcell"
Cohesion: 0.08
Nodes (14): AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, CombinedWatermarkStatus, DeferredOutput, IdlenessState, Active, Idle, Unknown (+6 more)

### Community 8 - "SourceCoordinatorContext<S>"
Cohesion: 0.07
Nodes (7): SubtaskGateway, ContextState, ContextState<S>, SourceCoordinator<S, C, R>, SourceCoordinatorContext<S>, write_checkpoint_bytes(), SplitAssignmentTracker

### Community 9 - "tests/executor_notifier.rs"
Cohesion: 0.13
Nodes (15): Delivered, ErrorDelivery, flink_basic_result_runs_callable_on_worker_and_handler_on_notify(), flink_exception_in_callable_is_delivered_to_the_handler(), flink_handler_panic_while_handling_a_result_reaches_the_notify_executor(), flink_handler_panic_while_handling_an_error_reaches_the_notify_executor(), flink_periodic_callable_errors_are_delivered_and_later_ticks_continue(), flink_periodic_registration_preserves_initial_delay_and_period() (+7 more)

### Community 10 - "ordering"
Cohesion: 0.07
Nodes (9): Reenter, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split, a_wake_from_another_thread_completes_the_future_before_the_timeout(), block_on_with_timeout(), Flag (+1 more)

### Community 11 - "DynamicTableSource"
Cohesion: 0.03
Nodes (33): BoundedOptions, project_schema(), StartupOptions, Decoding, KafkaDynamicSource, offsets_map(), reset_strategy(), ModelTableSource (+25 more)

### Community 12 - "OperatorId"
Cohesion: 0.02
Nodes (37): SourceVertex, SinkVertex, SOURCE_OP, SourceVertex, JobContext, ChainVertex, FullyFinishedOperatorStateError, calculate() (+29 more)

### Community 13 - "TestSplit"
Cohesion: 0.05
Nodes (19): read_i32(), TestCheckpointSerializer, splits_assignment(), TestSplit, TestSplitSerializer, TestReader, ReaderAction, ScriptedReader (+11 more)

### Community 14 - "duration"
Cohesion: 0.03
Nodes (29): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, DatastreamWatermark, ReaderInfo, SourceEvent, SplitEnumeratorContextExt, DefaultsEnumeratorContext (+21 more)

### Community 15 - "FileSourceSplit"
Cohesion: 0.04
Nodes (43): SplitSerializer, FileSplitAssigner, is_local(), is_null_or_whitespace_only(), LocalityAwareSplitAssigner, LocatableSplitChooser, normalize_host_name(), SimpleSplitAssigner (+35 more)

### Community 16 - "flink_ported.rs"
Cohesion: 0.04
Nodes (102): open_dyn_part(), a_failing_has_next_is_not_ignored_when_parse_errors_are_ignored(), a_null_literal_longer_than_the_encoder_buffer_is_an_io_error(), a_value_of_the_wrong_class_is_a_panic_not_an_io_error(), all_options(), all_options_with(), an_array_without_an_element_separator_is_an_io_error(), array_row() (+94 more)

### Community 17 - "checkpoint_coordinator.rs"
Cohesion: 0.05
Nodes (121): CheckpointPlanCalculator, TestExecutor, a_checkpoint_expires_when_the_canceller_fires(), a_completed_checkpoint_is_stored_before_the_committing_tasks_are_notified(), a_completed_checkpoint_reports_the_store_subsumed_id_to_the_committing_tasks(), a_completed_checkpoint_subsumes_older_pending_checkpoints(), a_completion_callback_may_reenter_the_coordinator(), a_completion_panic_fails_the_request_before_removing_the_entry() (+113 more)

### Community 18 - "sink_support/mod.rs"
Cohesion: 0.03
Nodes (34): cast_to_local_recoverable(), LOCAL_RECOVERABLE_MAGIC_NUMBER, LOCAL_RECOVERABLE_SERIALIZER_VERSION, LocalCommitter, LocalRecoverable, .SERIALIZER_VERSION, LocalRecoverableFsDataOutputStream, LocalRecoverableSerializer (+26 more)

### Community 19 - "connector-base/src/test_utils/mod.rs"
Cohesion: 0.03
Nodes (41): Batch, bounded(), ControlledPermit, ControlledRateLimiter, ControlledRateLimiterStrategy, CustomEvent, DEADLINE, Event (+33 more)

### Community 20 - "provider_tests.rs"
Cohesion: 0.07
Nodes (19): CoordinatorExecutor, CoordinatorExecutorFactory, ScheduledExecutorFactory, ExecutorNotifier, ScheduledExecutor, TestOperatorContext, Harness, harness() (+11 more)

### Community 21 - "ReadableConfig"
Cohesion: 0.04
Nodes (43): ReadableConfig, BindingRegistryBuilder, FNV_OFFSET, ResolvedCatalogTable, all_keys(), all_keys_expanded(), Arc<dyn DecodingFormatFactory<I>>, Arc<dyn EncodingFormatFactory<I>> (+35 more)

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "T"
Cohesion: 0.06
Nodes (7): DelegatingConfiguration, R, raw_value_from_option(), ReadableConfigOptions, ParseValue, TypedConfigOptionBuilder<T>, T

### Community 24 - "SinkError"
Cohesion: 0.04
Nodes (33): NO_TIMESTAMP, ProcessingTimeService, Committer, CommitterInit, Sink, SinkError, SinkWriter, SinkWriterContext (+25 more)

### Community 25 - "source_operator.rs"
Cohesion: 0.11
Nodes (30): a_finished_operator_does_not_transition_to_drained(), a_reader_that_rejects_an_abort_notification_fails_the_operator(), a_split_state_update_failure_is_returned(), add_splits_after_stop_before_first_emit_queues_without_panic(), add_splits_event_reaches_the_reader_and_the_snapshot(), an_unrestored_empty_context_starts_with_no_splits(), availability_ready(), close_delegates_to_the_reader() (+22 more)

### Community 26 - "runner.rs"
Cohesion: 0.05
Nodes (37): EdgeAdapter, parse(), run(), run_until_signalled(), run_with_stop(), RunCommand, stop_on_signals(), USAGE (+29 more)

### Community 27 - "source/fetcher.rs"
Cohesion: 0.03
Nodes (37): SourceSplit, Producer<T>, ProducerControl, ErrorHandler, FetcherResult, FetchTask, FetchTask<E>, FinishedHook (+29 more)

### Community 28 - "Interface contracts"
Cohesion: 0.11
Nodes (18): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 4. Connectors and the engine, 5. Record formats and connector transport (+10 more)

### Community 29 - "CommitRequest"
Cohesion: 0.05
Nodes (31): CommitRequest, CommitState, Committed, Failed, Received, Retry, FileCommitter<IN>, attempt_pending_owned() (+23 more)

### Community 30 - "connector-files/src/lib.rs"
Cohesion: 0.04
Nodes (32): get_common_suffixes(), get_decompressor_suffix_for_file_name(), FileRecords, FileRecords<T>, BulkFormatReader, RecordIterator, NO_OFFSET, do_with_cleanup_on_exception() (+24 more)

### Community 31 - "converters.rs"
Cohesion: 0.08
Nodes (35): as_text(), convert_timestamp(), convert_type(), CsvToRowDataConverters, illegal_argument(), is_boolean(), is_number(), is_string() (+27 more)

### Community 32 - "CompletedCheckpoint"
Cohesion: 0.03
Nodes (27): CheckpointsCleaner, CleanerState, DEFAULT_PARALLEL_MODE, Checkpoint, CompletedCheckpoint, CompletedCheckpointDiscardObject, DiscardObject, DiscardPhase (+19 more)

### Community 33 - "LocalFileSystem"
Cohesion: 0.03
Nodes (30): delete_file_or_directory(), LocalFileSystem, mkdirs_internal(), JOB_ID, JOB_ID, JOB_ID, JobId, FinalizedCheckpointMetadataFile (+22 more)

### Community 34 - "file_sink_end_to_end.rs"
Cohesion: 0.07
Nodes (58): a_failed_commit_is_finished_by_the_restore_in_one_process(), a_kill_between_the_commit_and_the_notification_publishes_every_row_once(), a_kill_between_the_write_and_the_commit_publishes_every_row_once(), a_kill_in_the_middle_of_a_commit_is_finished_by_the_restore(), assert_killed_by_abort(), assert_published_once_after_a_kill_before_notification(), assert_restored_exactly_once_after_a_kill_before_commit(), child_commit_one_file_then_die() (+50 more)

### Community 35 - "tests/stream_format_adapter.rs"
Cohesion: 0.05
Nodes (48): FsDataInputStream, AdapterReader, BatchTracker, checked_down_cast(), open_stream(), StreamFormatAdapter, TrackingFsDataInputStream, check_not_split() (+40 more)

### Community 36 - "SourceError"
Cohesion: 0.04
Nodes (18): Source, SourceError, SplitEnumerator, SplitEnumeratorContext, splits_to_paths(), AssignedSerializer, EnumState, ListEnumerator (+10 more)

### Community 37 - "FileSystem"
Cohesion: 0.03
Nodes (19): LocalBlockLocation, LocalFileStatus, BlockLocation, FileStatus, FileSystem, FileSystemKind, FileSystem, ObjectStore (+11 more)

### Community 38 - "filesystem/mod.rs"
Cohesion: 0.04
Nodes (22): RecoverableFsDataOutputStream, F, BulkBucketWriter, BulkBucketWriter<IN, BucketId>, BulkPartWriter, BulkPartWriter<IN, BucketId>, BulkPartWriterFactory, BulkPartWriterFactory<IN> (+14 more)

### Community 39 - "tests/operator_state_backend.rs"
Cohesion: 0.05
Nodes (38): CheckpointedFunction, CheckpointFunctionError, CheckpointListener, FunctionSnapshotContext, RawList, RegisteredStates, SimpleVersionedListState, SimpleVersionedListStateIterator<T> (+30 more)

### Community 40 - "transactional_sink.rs"
Cohesion: 0.10
Nodes (33): checkpoint(), commit_all(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_counted_and_not_retried(), new_external(), NoContext, restored_writer_state_round_trips_buffered_rows_and_batch_identity() (+25 more)

### Community 41 - "src/coordination.rs"
Cohesion: 0.05
Nodes (20): Context, CoordinatorHandle, DeferrableCoordinator, DeferrableState, DrainGuard, InnerCoordinatorProvider, NamedCall, NO_CHECKPOINT (+12 more)

### Community 42 - "broker_enumerator.rs"
Cohesion: 0.06
Nodes (73): OffsetsInitializer, AdminFactory, as_enum_state(), assert_in_any_order(), Context, counting_admin_factory(), create_enumerator(), create_enumerator_bounded() (+65 more)

### Community 43 - "checkpoint_metadata.rs"
Cohesion: 0.11
Nodes (58): load_checkpoint_metadata(), resolve_checkpoint_exclusive_dir(), store_checkpoint_metadata(), a_declared_byte_stream_length_far_larger_than_the_real_buffer_is_rejected_not_aborted(), a_file_state_handle_size_below_negative_one_is_rejected(), a_fully_finished_operator_state_with_coordinator_state_is_rejected(), a_negative_checkpoint_id_is_rejected(), a_negative_master_state_count_is_rejected() (+50 more)

### Community 44 - "Koral SQL contract"
Cohesion: 0.17
Nodes (12): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+4 more)

### Community 45 - "T"
Cohesion: 0.04
Nodes (35): WatermarkGenerator, T, SharedDataOutput, SharedTimestampAssigner, SharedWatermarkOutput, SourceOutputWithWatermarks, WatermarkToDataOutput, BoxedWatermarkOutput (+27 more)

### Community 46 - "Koral architecture"
Cohesion: 0.20
Nodes (10): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Koral architecture, Module model, Product boundary (+2 more)

### Community 47 - "ChangelogMode"
Cohesion: 0.04
Nodes (24): RowKind, Delete, Insert, UpdateAfter, UpdateBefore, UnsupportedRowKindByte, ALL, mode() (+16 more)

### Community 48 - "CompletedCheckpointStorageLocation"
Cohesion: 0.03
Nodes (25): FsCheckpointStorageLocation, FsCheckpointStreamFactory, CheckpointedStateScope, Exclusive, Shared, CheckpointMetadataOutputStream, CheckpointStateOutputStream, CheckpointStreamFactory (+17 more)

### Community 49 - "operator.rs"
Cohesion: 0.08
Nodes (12): AvailabilityFuture, AvailabilityState, OperatingMode, DataFinished, OutputNotInitialized, Reading, SourceDrained, SourceStopped (+4 more)

### Community 50 - "Watermark"
Cohesion: 0.03
Nodes (33): Watermark, .MAX_WATERMARK, Object, TestingWatermarkOutput, RecordCollector, RecordCollector, Collector, DataOutput (+25 more)

### Community 51 - "SourceError"
Cohesion: 0.05
Nodes (8): EndToEndCoordinator, EndToEndResets, FailingCounter, HolderCoordinator, OrderCounter, ProbeTask, RecordingStore, VanishingStore

### Community 52 - "types/src/lib.rs"
Cohesion: 0.09
Nodes (13): AcceptedChange, check_nulls(), EventClock, ids!, RowImage, RowRef, RowTransition, TriggerContext (+5 more)

### Community 53 - "ExecutionAttemptId"
Cohesion: 0.04
Nodes (9): SinkTask, AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint, ExecutionAttemptId, AckTask, FinishedPlanTask, HolderAccess (+1 more)

### Community 54 - "README.md"
Cohesion: 0.09
Nodes (20): Koral agent instructions, Decisions, Flow, Not here, Phases and trust, Plan, Accepted, Decisions (+12 more)

### Community 55 - "broker_initializers_subscribers.rs"
Cohesion: 0.12
Nodes (26): ENV, EMPTY_TOPIC3, ENV, env(), partition_set(), PATTERN_TOPIC, retriever(), test_committed_group_offsets_initializer() (+18 more)

### Community 56 - "StreamStateHandle"
Cohesion: 0.02
Nodes (26): external_pointer(), FileStateHandle, MAX_FILE_STATE_THRESHOLD, METADATA_FILE_NAME, RelativeFileStateHandle, ByteStreamStateHandle, DEFAULT_MAX_STATE_SIZE, MemoryCheckpointOutputStream (+18 more)

### Community 57 - "CheckpointException"
Cohesion: 0.06
Nodes (15): CheckpointException, AsyncCheckpointRunnable, AsyncCheckpointState, Completed, Discarded, Running, COMPLETED, DISCARDED (+7 more)

### Community 58 - "TestTimer"
Cohesion: 0.07
Nodes (8): CheckpointIdCounter, INITIAL_CHECKPOINT_ID, StandaloneCheckpointIdCounter, TestTimer, Fixture, fixture_with_callback(), RecordingCallback, build_coordinator()

### Community 59 - "arc"
Cohesion: 0.06
Nodes (30): FileCommitter, BulkFormatBuilder, DEFAULT_BUCKET_CHECK_INTERVAL, DefaultBulkFormatBuilder, DefaultRowFormatBuilder, RowFormatBuilder, BucketAssigner, BucketWriter (+22 more)

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.17
Nodes (20): after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription(), basics_fifo_capacity_and_empty_poll(), cancellation_returns_registration_and_drops_only_unqueued_owned_item(), cancelled_parked_or_signalled_putter_does_not_strand_another(), concurrent_empty_poll_subscription_race_never_loses_a_wake(), concurrent_producers_and_consumers_deliver_every_value_once() (+12 more)

### Community 62 - "TopicPartition"
Cohesion: 0.03
Nodes (43): PartitionOffsetsRetriever, PartitionOffsetsRetrieverImpl, CommitOffsetsTask, KafkaSourceFetcherManager, Manager, OffsetCommitter, Readers, client_error() (+35 more)

### Community 63 - "signal.rs"
Cohesion: 0.10
Nodes (12): random_uuid_string(), relative_nanos(), RELATIVE_ORIGIN, SystemClock, a_second_signal_during_the_final_checkpoint_changes_nothing(), a_sigterm_takes_and_commits_a_final_checkpoint_releases_the_lock_and_exits_cleanly(), CHILD_ENV, Guard (+4 more)

### Community 64 - "tests/checkpoint_storage_loader.rs"
Cohesion: 0.15
Nodes (29): config(), configure_file_system_uses_cluster_config(), configure_job_manager_storage(), configure_job_manager_uses_cluster_config(), configured_checkpoint_directories_reject_what_flink_rejects(), custom_application_storage_is_used_or_configured(), default_checkpoint_storage(), factories_observe_the_callers_configuration() (+21 more)

### Community 65 - "Flink port strategy"
Cohesion: 0.25
Nodes (8): Flink port strategy, How to port a unit, Next steps, Not ported, on purpose, Rules, The strategy in one paragraph, What deviates from Flink, and why, What exists

### Community 67 - "tests/configuration.rs"
Cohesion: 0.03
Nodes (32): Accessor, Boolean, Bytes, Double, Float, Int, accessor_key(), Long (+24 more)

### Community 68 - "ConfigError"
Cohesion: 0.04
Nodes (56): ConfigError, is_java_whitespace(), java_trim(), consume_in_quotes(), consume_unquoted(), hostile_splitter_inputs_do_not_panic(), process_tokens(), structured_options_splitter_table() (+48 more)

### Community 69 - "WatermarkOutput"
Cohesion: 0.06
Nodes (16): AscendingTimestampsWatermarks<T>, BoundedOutOfOrdernessWatermarks<T>, WatermarkOutput, SourceOutputWithWatermarks<T>, WatermarkToDataOutput<T>, OnEventWatermarks, OnPeriodicWatermarks, delegates_watermarks_idleness_and_periodic_emission() (+8 more)

### Community 70 - "kafka_source_end_to_end.rs"
Cohesion: 0.04
Nodes (42): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_record_exactly_once() (+34 more)

### Community 71 - "koral-connector-api"
Cohesion: 0.55
Nodes (11): koral, koral-connector-api, koral-connector-base, koral-connector-files, koral-connector-kafka, koral-format-csv, koral-plan, koral-runtime (+3 more)

### Community 72 - "connector-files/tests/support/mod.rs"
Cohesion: 0.04
Nodes (10): CloseTestingInputStream, lock(), PeriodicAction, SplitAssignmentState, TestFileStatus, TestingFactory, TestingFileEnumerator, TestingFileSystem (+2 more)

### Community 75 - "tests/reader_options.rs"
Cohesion: 0.05
Nodes (14): Batch, RecordsWithSplitIds, SplitsChange, Addition, Removal, SplitsChange<'_, S>, TestReader, a_negative_close_timeout_is_accepted_and_acts_as_zero() (+6 more)

### Community 76 - "tests/factory_util.rs"
Cohesion: 0.06
Nodes (53): create_table_factory_helper(), create_table_context(), create_table_sink(), create_table_sink_with_partition_keys(), create_table_source(), create_table_source_with_config(), identifier(), registry() (+45 more)

### Community 77 - "metadata.rs"
Cohesion: 0.06
Nodes (47): BYTE_STREAM_STATE_HANDLE, CheckpointMetadata, decode_modified_utf8(), DeserializationContext, deserialize_coordinator_state(), deserialize_metadata(), deserialize_operator_state(), deserialize_operator_state_handle() (+39 more)

### Community 78 - "ConfigOption"
Cohesion: 0.07
Nodes (42): ConfigOption, ConfigurationUtils, PASSWORD, PATH, SPECIAL, CHECKPOINT_STORAGE, CHECKPOINTING_INTERVAL, CHECKPOINTING_TIMEOUT (+34 more)

### Community 79 - "KafkaRecordSerializationSchema"
Cohesion: 0.07
Nodes (31): DeliveryGuarantee, AtLeastOnce, ExactlyOnce, None, a_prefix_of_64000_bytes_is_accepted(), a_prefix_of_more_than_64000_bytes_is_too_long(), assert_default_keys(), basic_builder() (+23 more)

### Community 80 - "io"
Cohesion: 0.04
Nodes (27): DataInputDeserializer, FileSinkCommittable, FileSinkCommittableSerializer, .MAGIC_NUMBER, validate_magic_number(), PendingFile, InProgressFileRecoverable, PendingFileRecoverable (+19 more)

### Community 81 - "PartFileInfo"
Cohesion: 0.04
Nodes (22): EachBatchRollingPolicy, PartFileInfo, CheckpointRollingPolicy, DEFAULT_INACTIVITY_INTERVAL, DEFAULT_MAX_PART_SIZE, DEFAULT_ROLLOVER_INTERVAL, DefaultRollingPolicy, DefaultRollingPolicy<IN, BucketId> (+14 more)

### Community 82 - "StreamRecord<T>"
Cohesion: 0.20
Nodes (5): a_set_timestamp_survives_a_value_copy(), an_unset_timestamp_reads_as_no_timestamp(), copying_an_unset_timestamp_keeps_it_unset(), setting_and_erasing_a_timestamp_round_trips(), StreamRecord<T>

### Community 83 - "InputChannelInfo"
Cohesion: 0.05
Nodes (18): AbstractAlignedBarrierHandlerState, BarrierHandlerState, CancelCheckpointMarker, ChannelState, CheckpointableInput, CheckpointableTask, CheckpointBarrier, CollectingBarriers (+10 more)

### Community 84 - "flink_kafka_internal_producer.rs"
Cohesion: 0.05
Nodes (21): a_record_times_out_after_two_minutes_unless_the_user_says_otherwise(), ClientError, DEFAULT_MAX_BLOCK_MS, DeliveryFailure, FlinkKafkaInternalProducer, NEXT_IDENTITY, NOT_FOR_LIBRDKAFKA, ProducerEvents (+13 more)

### Community 85 - "CsvSchema"
Cohesion: 0.04
Nodes (18): Column, ColumnType, Array, Boolean, Number, NumberOrString, String, StringOrLiteral (+10 more)

### Community 86 - "Handover"
Cohesion: 0.13
Nodes (13): ActivePut, Availability, Available, Handover, Handover<T>, Inner, Lifecycle, Producer (+5 more)

### Community 87 - "SqlError"
Cohesion: 0.07
Nodes (30): SqlError, DuplicateColumn, DuplicateOption, DuplicateTable, InvalidOption, MultipleInserts, NoInsert, Plan (+22 more)

### Community 88 - "checkpoint_plan_calculator.rs"
Cohesion: 0.07
Nodes (48): a_failed_fulfill_precondition_does_not_poison_the_plan(), a_finished_task_fails_the_plan_when_after_finish_checkpointing_is_disabled(), a_non_running_task_fails_the_plan_for_every_vertex_kind(), a_non_running_task_fails_the_plan_for_every_vertex_kind_with_the_after_finish_flag_on(), a_panicking_plan_calculation_fails_the_future(), a_pointwise_edge_with_divisible_deficient_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_divisible_excess_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_excess_producer_parallelism_distinguishes_floor_from_ceiling_ranges() (+40 more)

### Community 89 - "restore_vertex"
Cohesion: 0.08
Nodes (59): CheckpointStorage, a_restore_with_a_real_holder_resets_the_coordinator_on_its_thread(), CompletedLocation, coordinator_state_handle(), FailingMetadataAccess, FailingMetadataStorage, MetadataFailure, Error (+51 more)

### Community 90 - "SourceReaderContext"
Cohesion: 0.04
Nodes (12): SourceReader, SourceReaderContext, unsupported_operation(), Base, FileSourceReader<T, SplitT>, FileSourceReaderHooks, FileSourceSplitState, KafkaRecordEmitter (+4 more)

### Community 91 - "record_serialization_schema_builder.rs"
Cohesion: 0.07
Nodes (34): Fixed, builder(), ConstantPartitioner, DEFAULT_TOPIC, KafkaRecordSerializationSchemaBuilder, KafkaRecordSerializationSchemaBuilder<IN>, KafkaRecordSerializationSchemaWrapper, KafkaRecordSerializationSchemaWrapper<IN> (+26 more)

### Community 92 - "OptionRef"
Cohesion: 0.03
Nodes (31): KafkaDynamicTableFactory, forward_options(), get(), get_optional(), IDENTIFIER, bool_option!, string_option!, optional_options() (+23 more)

### Community 93 - "Parser"
Cohesion: 0.29
Nodes (3): Parser, UriError, UriResult

### Community 94 - "CompletableFuture"
Cohesion: 0.04
Nodes (19): SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, ChainPlan, CheckpointPlan (+11 more)

### Community 95 - "kafka_source_enumerator.rs"
Cohesion: 0.06
Nodes (21): Admin, RuntimeError, get_split_owner(), index_by_partition(), KafkaSourceEnumerator, lock(), PartitionChange, rdkafka_admin_factory() (+13 more)

### Community 96 - "flink_sink_differential.rs"
Cohesion: 0.05
Nodes (46): a_name_without_dashes_is_a_string_index_error(), a_subtask_that_is_not_a_number_is_a_number_format_error(), build_transactional_id(), extract_prefix(), extract_subtask_id(), parse_int(), separators(), substring() (+38 more)

### Community 98 - "transaction_coordinator_client.rs"
Cohesion: 0.07
Nodes (50): a_broker_without_end_txn_is_a_failure_that_is_not_retried(), a_busy_coordinator_is_asked_again_until_it_is_done(), a_commit_sends_the_producer_id_and_epoch_of_the_committable(), a_coordinator_lookup_that_is_not_ready_is_asked_again(), a_coordinator_that_stays_busy_is_a_retriable_timeout_after_max_block(), a_negative_producer_id_or_epoch_is_refused_before_anything_is_sent(), an_unreachable_cluster_is_retriable(), API_KEY_API_VERSIONS (+42 more)

### Community 99 - "Connector-base source infrastructure"
Cohesion: 0.25
Nodes (8): API and ownership, Connector-base source infrastructure, Integration gaps, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Test support, Upstream test mapping

### Community 100 - "connector-kafka/src/sink/mod.rs"
Cohesion: 0.06
Nodes (35): CheckpointTransaction, ExactlyOnceKafkaWriter, KafkaWriter, a_version_one_state_has_only_its_prefix(), collection_to_string(), KafkaWriterState, KafkaWriterStateSerializer, test_state_ser_de() (+27 more)

### Community 102 - "checkpoint_pending.rs"
Cohesion: 0.08
Nodes (59): a_failing_metadata_write_stops_the_stream_there(), a_fully_finished_operator_state_rejects_put_state_and_coordinator_state(), a_non_null_subtask_state_is_stored_for_the_subtask(), a_null_subtask_state_leaves_the_operator_stateless(), a_panic_during_the_metadata_write_fails_the_promise(), a_panicking_canceller_does_not_skip_cleanup(), a_plan_without_tasks_is_rejected(), a_relative_handle_pointing_outside_the_checkpoint_dir_is_persisted_absolute() (+51 more)

### Community 103 - "kafka_sink_end_to_end.rs"
Cohesion: 0.07
Nodes (39): a_bounded_job_commits_at_the_end_of_the_input(), a_job_without_a_restore_publishes_every_checkpoint_exactly_once(), a_restore_in_one_process_commits_the_checkpoint_and_aborts_the_rest(), a_second_os_process_after_a_broker_restart_between_the_checkpoint_and_the_restore(), a_second_os_process_after_the_committer_died_after_the_broker_applied_the_commit(), a_second_os_process_after_the_committer_died_before_the_commit_request(), a_second_os_process_commits_the_prepared_checkpoint_and_aborts_the_rest(), a_second_os_process_commits_the_transactions_of_two_outstanding_checkpoints() (+31 more)

### Community 104 - "KafkaPartitionSplit"
Cohesion: 0.04
Nodes (39): SplitSerializer, AssignmentStatus, Assigned, Unassigned, KafkaSourceEnumState, check_no_trailing_bytes(), CURRENT_VERSION, deserialize_version0() (+31 more)

### Community 105 - "source/reader.rs"
Cohesion: 0.04
Nodes (29): InputStatus, EndOfInput, MoreAvailable, NothingAvailable, ReaderOutput, SourceOutput, RateLimiterStrategy, EofSourceOutput (+21 more)

### Community 106 - "broker_sink_writer.rs"
Cohesion: 0.08
Nodes (43): KafkaSink, CONTEXT, BROKER, close_ignores_the_failure_of_the_records_it_aborts(), commit(), CONTEXT, eos_writer_with_transaction_id(), exactly_once() (+35 more)

### Community 107 - "review_regressions.rs"
Cohesion: 0.11
Nodes (12): GatedBatch, GatedReader, isolated(), ReentrantReader, ReentrantTask, review_close_drainer_runs_while_retired_fetcher_occupies_supplied_blocking_pool(), review_m1_custom_wake_reenters_controls_and_assignment(), review_m1_reader_wake_reenters_manager_and_fetcher() (+4 more)

### Community 108 - "fetcher_support/mod.rs"
Cohesion: 0.05
Nodes (19): Batch, DEADLINE, Event, Added, Close, Fetch, Paused, Removed (+11 more)

### Community 109 - "initializer.rs"
Cohesion: 0.10
Nodes (17): committed_offsets(), committed_offsets_with(), earliest(), format_partitions(), latest(), LatestOffsetsInitializer, NoStoppingOffsetsInitializer, offsets() (+9 more)

### Community 110 - "connector-files/tests/reader.rs"
Cohesion: 0.09
Nodes (17): FileSourceReader, a_checkpoint_restores_without_loss_or_duplicates(), a_reader_option_that_is_invalid_is_rejected(), a_snapshot_before_any_record_keeps_the_split_without_a_position(), block_on_close(), create_reader(), LINES, poll_records() (+9 more)

### Community 111 - "tests/builder.rs"
Cohesion: 0.04
Nodes (66): Boundedness, Bounded, ContinuousUnbounded, Utf8, DeserializationSchema, KafkaRecordDeserializationSchema, KafkaValueOnlyDeserializationSchemaWrapper, value_only() (+58 more)

### Community 112 - "Runtime connector coordination"
Cohesion: 0.12
Nodes (16): Aligned checkpoint barriers, Checkpoint coordination, Commit semantics (Flink `CommittableManager`), Committer state, Coordinator contracts, Deliberately not ported, Dependencies, File-system checkpoint storage (+8 more)

### Community 114 - "file_source.rs"
Cohesion: 0.05
Nodes (31): FileSplitAssignerProvider, FileEnumerator, FileEnumeratorProvider, AbstractFileSource, AbstractFileSource<T>, ContinuousEnumerationSettings, FileSource, FileSource<T> (+23 more)

### Community 115 - "broker_split_reader.rs"
Cohesion: 0.15
Nodes (31): COMMITTED_OFFSET, EARLIEST_OFFSET, is_valid_starting_marker(), is_valid_stopping_marker(), LATEST_OFFSET, verify_initial_offset(), add_splits(), assign_splits() (+23 more)

### Community 116 - "TaskStateSnapshot"
Cohesion: 0.08
Nodes (6): TaskStateSnapshot, CheckpointMetaData, TaskStateManager, is_finished_on_restore(), QueuedExecutor, TestTaskStateManager

### Community 117 - "connector-base/tests/reader.rs"
Cohesion: 0.04
Nodes (68): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_fetch_and_close_errors_preserve_first_and_suppressed_failures(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() (+60 more)

### Community 118 - "CollisionFs"
Cohesion: 0.05
Nodes (6): CollisionFs, ExistsGuardFs, FailingDeleteFs, FailingMoveFs, NeverExistsFs, RecordingArgsFs

### Community 119 - "admin.rs"
Cohesion: 0.07
Nodes (28): admin_client_config(), ADMIN_TIMEOUT, any_cause_is(), client_error(), ClientError, ClientErrorKind, Other, UnknownTopicOrPartition (+20 more)

### Community 120 - "connector-base/src/source/mod.rs"
Cohesion: 0.11
Nodes (13): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+5 more)

### Community 121 - "CheckpointProperties"
Cohesion: 0.05
Nodes (37): can_subsume(), subsume(), CheckpointProperties, a_failed_retry_does_not_discard_operator_state_handles_again(), a_failed_retry_does_not_discard_the_state_handles_again(), BlockingLocation, checkpoint_with(), checkpoint_with_job() (+29 more)

### Community 122 - "tests/job.rs"
Cohesion: 0.11
Nodes (55): a_failed_run_names_the_last_checkpoint_it_completed(), a_failing_job_exits_nonzero_and_says_why_on_stderr(), a_missing_script_file_exits_nonzero(), a_relative_job_directory_runs_instead_of_panicking(), a_restore_path_that_is_not_a_checkpoint_of_the_job_exits_nonzero(), a_script_file_runs_through_the_engine_and_reports_its_checkpoint(), an_empty_job_directory_exits_nonzero_with_a_configuration_error(), args() (+47 more)

### Community 123 - "OperatorCoordinatorHolder"
Cohesion: 0.06
Nodes (12): AcknowledgeCheckpointEvent, BlockedEvent, CoordinatorState, GatewayState, HolderInner, IncompleteFuturesTracker, IncompleteTrackerState, NO_CHECKPOINT_ID (+4 more)

### Community 124 - "tests/binding.rs"
Cohesion: 0.10
Nodes (45): a_connector_cannot_serve_a_role_it_is_not_defined_for(), a_created_connector_must_have_the_capability_its_definition_declares(), a_declaration_does_not_print_secrets(), a_definition_needs_an_identifier(), a_malformed_additional_sensitive_keys_value_fails_at_freeze(), a_restored_plan_finds_a_changed_mapping_or_schema(), a_restored_plan_must_find_the_identity_it_was_made_with(), a_second_definition_of_one_connector_fails_at_construction() (+37 more)

### Community 125 - "RunError"
Cohesion: 0.05
Nodes (23): RunError, Binding, Checkpoint, Commit, Config, Internal, Ownership, Restore (+15 more)

### Community 126 - "file_source_end_to_end.rs"
Cohesion: 0.04
Nodes (35): a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_continuous_source_does_not_read_files_it_already_processed_again(), a_job_without_a_restore_reads_every_line_exactly_once(), a_restored_job_reads_every_line_exactly_once(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_line_exactly_once(), CHILD_DIR_ENV_VAR, child_phase_one() (+27 more)

### Community 127 - "tests/file_sink.rs"
Cohesion: 0.11
Nodes (14): a_bulk_format_sink_flushes_and_finishes_a_file_when_it_closes_it(), a_bulk_part_writer_cannot_be_paused(), a_new_bucket_assigner_is_refused_only_after_a_customized_bucket_factory(), a_row_format_sink_writes_commits_and_restores_through_serialized_state(), a_write_to_a_part_file_after_it_was_closed_fails(), base(), bulk_builder(), file_contents() (+6 more)

### Community 128 - "FactoryRegistry"
Cohesion: 0.07
Nodes (18): registry(), registry_with(), dyn DecodingFormatFactory<I>, .NAME, dyn EncodingFormatFactory<I>, .NAME, FactoryInterface, .NAME (+10 more)

### Community 129 - "CompletableFuture<T>"
Cohesion: 0.36
Nodes (4): CompletableFuture<T>, Failed, panic_message(), F

### Community 130 - "checkpointed_input_gate.rs"
Cohesion: 0.10
Nodes (23): BufferOrEvent, CheckpointedInputGate, InputGate, a_buffer_is_returned_without_reaching_the_handler(), a_cancellation_marker_reaches_the_handler(), a_channel_finished_before_any_checkpoint_shrinks_the_next_targets(), a_finished_gate_never_delivers_later_events(), a_handler_error_propagates_through_the_gate() (+15 more)

### Community 131 - "fs_local.rs"
Cohesion: 0.07
Nodes (20): a_directory_cannot_be_opened_for_reading(), a_directory_status_is_a_directory_without_a_trailing_slash(), a_file_status_describes_the_file(), a_file_uri_and_a_scheme_less_uri_resolve_to_the_local_file_system(), a_missing_file_is_not_found_with_flinks_message(), a_modification_time_before_1970_is_negative(), an_opened_stream_reads_seeks_and_reports_its_position(), block_locations_of_a_foreign_status_are_refused() (+12 more)

### Community 132 - "local_recoverable_writer.rs"
Cohesion: 0.05
Nodes (35): a_commit_whose_unlink_fails_is_completed_by_the_recovery(), cleanup_recoverable_state_never_deletes_the_staging_file(), close_with_no_data_still_commits_an_empty_file(), commit_after_normal_close_publishes_the_written_bytes(), commit_after_persist_includes_data_written_after_persist(), commit_after_recovery_completes_a_commit_interrupted_after_the_link(), commit_after_recovery_errors_on_a_shorter_staging_file(), commit_after_recovery_finishes_an_interrupted_commit() (+27 more)

### Community 133 - "IN"
Cohesion: 0.10
Nodes (7): BucketsBuilder, create_recoverable_writer(), DefaultBulkFormatBuilder<IN>, DefaultRowFormatBuilder<IN>, FileSink<IN>, runtime_exception(), RollOnEveryCheckpoint

### Community 134 - "T"
Cohesion: 0.05
Nodes (35): Collector, KafkaValueOnlyDeserializationSchemaWrapper<T>, KafkaRecordEmitter<T>, SourceOutputWrapper, SourceOutputWrapper<'_, T>, a_channel_exists_until_both_ends_are_closed_and_a_duplicate_does_not_keep_it(), BackchannelFactory, BackchannelFactory<T> (+27 more)

### Community 135 - "transaction_abort_strategy.rs"
Cohesion: 0.09
Nodes (20): abort_transaction_of_subtask(), abort_transactions_with_prefix(), an_abort_that_fails_fails_the_strategy(), has_known_prefix(), INITIAL_CHECKPOINT_ID, listing_ignores_transactions_of_other_applications(), listing_test_downscale(), listing_test_downscale_with_intermediate_upscale() (+12 more)

### Community 136 - "Properties"
Cohesion: 0.06
Nodes (22): java_only_properties_do_not_reach_librdkafka_and_none_becomes_error(), NOT_FOR_LIBRDKAFKA, test_consumer_client_rack_supplier(), test_set_consumer_client_rack_ignores_null_and_empty(), the_client_default_isolation_level_is_read_uncommitted(), to_client_config(), to_consumer_config(), get_transactional_producer() (+14 more)

### Community 137 - "broker_sink_fault.rs"
Cohesion: 0.10
Nodes (36): a_broker_restart_between_precommit_and_commit_loses_nothing(), a_commit_while_the_broker_is_down_is_retried(), a_committable_of_a_transaction_that_was_taken_over_fails_with_a_known_reason(), a_restore_aborts_only_the_transactions_after_the_restored_checkpoint(), barrier(), BOOTSTRAP, BROKER, child_commits_and_dies() (+28 more)

### Community 138 - "tests/sink_writer.rs"
Cohesion: 0.12
Nodes (46): FileWriter, ManuallyTriggeredProcessingTimeService, Timer, a_bucket_check_interval_that_is_not_positive_is_refused(), a_pending_file_has_the_size_of_what_was_written(), a_restored_bucket_with_only_pending_files_is_kept_until_they_are_committables(), BUCKET_ID, bucket_is_removed_when_not_active() (+38 more)

### Community 139 - "source_stage.rs"
Cohesion: 0.06
Nodes (34): TimestampAssigner, NoopGateway, EventQueue, OperatorAccess, OperatorAccessFactory, OperatorGateway, ReaderContext, TypedSourceStage (+26 more)

### Community 140 - "CheckpointConfig"
Cohesion: 0.07
Nodes (22): check_at_least_minimal(), check_max_concurrent(), check_min_pause(), check_tolerable(), CheckpointConfig, duration_to_millis(), millis_to_duration(), ExternalizedCheckpointRetention (+14 more)

### Community 141 - "StdFileSystem"
Cohesion: 0.05
Nodes (8): LocalFileOperations, same_entry(), same_file(), StdFileSystem, StdOutputStream, LocalDataInputStream, regular_move_failure(), same_file()

### Community 142 - "GenericRowData"
Cohesion: 0.03
Nodes (56): BulkWriter, PartOutputStream, Constant, Context, DynamicKafkaRecordSerializationSchema, FlinkFixedPartitioner, the_fixed_partitioner_gives_each_instance_one_partition(), the_fixed_partitioner_refuses_a_negative_instance_id() (+48 more)

### Community 143 - "externalized_snapshot_location.rs"
Cohesion: 0.10
Nodes (23): a_one_letter_scheme_is_a_windows_drive(), append_escape(), build_uri(), build_validates_with_flink_messages(), configured_paths_are_used_only_without_explicit_ones(), decode(), from_local_keeps_the_exact_path(), is_iso_control() (+15 more)

### Community 144 - "subtask_checkpoint_coordinator.rs"
Cohesion: 0.14
Nodes (41): a_chain_abort_error_still_notifies_the_state_manager(), a_chain_completion_error_still_notifies_the_state_manager(), a_deployed_as_finished_runnable_reports_finished_on_restore(), a_deployed_as_finished_runnable_skips_the_operator_loop(), a_stateless_snapshot_is_reported_as_none(), abort_barrier_does_not_lower_the_last_checkpoint_id(), abort_checkpoint_on_barrier_declines_and_broadcasts_marker(), abort_declines_before_aborting_the_chain() (+33 more)

### Community 146 - "checkpoint_store.rs"
Cohesion: 0.08
Nodes (28): a_closed_cleaner_rejects_new_cleanups(), a_panicking_discard_completes_and_does_not_hang_close(), a_panicking_serial_discard_completes_and_does_not_hang_close(), a_panicking_subsumed_checkpoint_does_not_drop_the_others(), add_returns_the_subsumed_checkpoint_and_runs_post_cleanup(), adding_checkpoints_returns_the_latest(), an_executor_panic_after_the_increment_decrements_and_posts(), checkpoint() (+20 more)

### Community 147 - "CheckpointCoordinatorConfiguration"
Cohesion: 0.03
Nodes (20): CheckpointCoordinatorConfiguration, CheckpointCoordinatorConfigurationBuilder, CheckpointType, .CHECKPOINT, .FULL_CHECKPOINT, .SAVEPOINT, DISABLED_CHECKPOINT_INTERVAL, MAX_MIN_PAUSE (+12 more)

### Community 148 - "CheckpointCoordinator"
Cohesion: 0.05
Nodes (13): Clock, CheckpointCoordinator, CoordinatorInner, CoordinatorRestoreBehavior, RestoreIfCheckpointPresent, RestoreOrReset, Skip, CoordinatorSnapshot (+5 more)

### Community 149 - "tests/filesystem.rs"
Cohesion: 0.05
Nodes (27): a_create_failure_never_calls_delete_and_leaves_the_directory_alone(), a_failing_close_deletes_exactly_the_created_path_and_fails(), a_failing_sync_fails_close_and_get_handle(), a_write_at_or_above_threshold_flushes_immediately(), a_zero_threshold_always_produces_a_file(), allow_relative_paths_false_produces_an_absolute_file_handle(), an_inline_handles_name_is_the_full_would_be_path(), create_stream_gives_up_after_ten_attempts() (+19 more)

### Community 150 - "CheckpointTriggerRequest"
Cohesion: 0.07
Nodes (37): a_full_non_periodic_queue_rejects_the_new_request_without_completing_it(), a_minimum_pause_drop_is_returned_for_completion(), CheckpointRequestDecider, CheckpointTriggerRequest, decider(), FixedClock, NEXT_REQUEST_SEQUENCE, request() (+29 more)

### Community 151 - "tests/session.rs"
Cohesion: 0.09
Nodes (40): a_column_selected_twice_is_refused_by_the_projection(), a_column_type_the_sink_does_not_have_is_a_schema_mismatch(), a_connector_that_is_only_a_sink_cannot_be_read(), a_different_column_count_is_a_schema_mismatch(), a_duplicate_table_name_is_refused(), a_nullable_column_cannot_feed_a_not_null_column(), a_script_becomes_a_source_projection_sink_plan(), a_script_that_fails_leaves_the_catalog_as_it_was() (+32 more)

### Community 152 - "kafka_committer.rs"
Cohesion: 0.10
Nodes (25): TransactionFinished, a_committable_that_cannot_be_read_fails_the_attempt(), a_fenced_request_is_described_for_both_naming_strategies(), Calls, committer(), drain(), EPOCH, KafkaCommitter (+17 more)

### Community 153 - "CsvParser"
Cohesion: 0.10
Nodes (15): CsvParser, java_index_of(), java_substring(), java_substring_from(), MAX_COLUMNS, NodeIterator, read_first_value(), Token (+7 more)

### Community 156 - "table_factory.rs"
Cohesion: 0.07
Nodes (49): BoundedMode, GroupOffsets, Latest, SpecificOffsets, Timestamp, Unbounded, StartupMode, Earliest (+41 more)

### Community 157 - "ProcessingTimeCallback"
Cohesion: 0.04
Nodes (36): ProcessingTimeCallback, TimerHandle, NoHandle, Handle, clock_processing_time(), ProcessingTimeService, EmitPeriodicWatermark<T>, QueuedTimer (+28 more)

### Community 158 - "java_text.rs"
Cohesion: 0.11
Nodes (36): ascii_digit(), at_index(), BASE64_ALPHABET, base64_value(), days_in_month(), decode_base64_text(), fixed_digits(), FloatKind (+28 more)

### Community 159 - "operator_coordinator_holder.rs"
Cohesion: 0.10
Nodes (33): a_checkpoint_waits_for_pending_events_before_completing(), a_checkpoint_whose_gateways_were_reopened_fails(), a_coordinator_checkpoint_error_fails_the_result(), a_failed_attempt_fails_tracked_events_and_forwards_the_failure(), a_failing_pending_event_fails_the_checkpoint(), a_later_running_attempt_is_announced_to_the_coordinator(), a_partial_gateway_close_panics(), a_regressing_checkpoint_id_fails_the_checkpoint() (+25 more)

### Community 161 - "tests/filesystem_checkpoint_storage.rs"
Cohesion: 0.07
Nodes (18): a_directory_pointer_missing_metadata_names_the_file_and_tells_the_caller_to_use_it_directly(), a_relative_pointer_resolves_to_the_qualified_absolute_pointer(), checkpoint_id_zero_and_the_maximum_threshold_are_both_legal(), directory_layout_uses_the_exact_flink_names(), dispose_on_failure_is_idempotent_on_a_missing_directory(), dispose_on_failure_removes_the_whole_checkpoint_directory(), dispose_storage_location_refuses_non_empty_succeeds_once_empty_and_is_idempotent(), empty_pointer_error_text_is_pinned() (+10 more)

### Community 162 - "MemorySize"
Cohesion: 0.08
Nodes (14): decimal_digits(), leading_ascii_digits(), MemorySize, .MAX_VALUE, .ZERO, MemoryUnit, Bytes, GigaBytes (+6 more)

### Community 163 - "DynamicTableSink"
Cohesion: 0.04
Nodes (24): Encoding, KafkaDynamicSink, ModelTableSink, NoProvider, NoSinkProvider, Plain, TestSink, Plain (+16 more)

### Community 164 - "row_arrow.rs"
Cohesion: 0.06
Nodes (27): build(), Column, BigInt, Binary, Boolean, Date, Decimal, Double (+19 more)

### Community 165 - "FsOutputStream"
Cohesion: 0.07
Nodes (6): FsOutputStream, WriteMode, NoOverwrite, Overwrite, RecordingFs, DeleteAlwaysFailsFs

### Community 166 - "tests/split.rs"
Cohesion: 0.12
Nodes (34): PendingSplitsCheckpointSerializer, a_checkpoint_prints_its_splits_and_paths(), a_checkpoint_with_a_wrong_magic_number_is_refused(), a_position_of_no_offset_and_zero_records_is_no_position(), a_split_describes_a_region_of_a_file(), a_truncated_checkpoint_is_an_end_of_file(), assert_checkpoints_equal(), assert_splits_equal() (+26 more)

### Community 167 - "broker_source_reader.rs"
Cohesion: 0.17
Nodes (32): Base, KafkaSourceReader, consume_records(), env(), get_split(), get_splits(), Harness, NUM_RECORDS_PER_SPLIT (+24 more)

### Community 168 - "StorageConfigError"
Cohesion: 0.10
Nodes (17): CheckpointStorageFactory, CheckpointStorageKind, ConfigurableCustom, Custom, FileSystem, JobManager, CheckpointStorageLoader, ConfigurableCheckpointStorage (+9 more)

### Community 169 - "aligned_barrier_handler.rs"
Cohesion: 0.11
Nodes (27): a_cancellation_barrier_aborts_the_pending_checkpoint(), a_cancellation_for_a_completed_checkpoint_is_ignored(), a_cancellation_future_carries_the_typed_failure(), a_duplicate_barrier_on_one_channel_does_not_advance_the_alignment(), a_future_for_an_unstarted_checkpoint_panics(), a_late_barrier_for_a_completed_checkpoint_resumes_the_channel(), a_multi_channel_checkpoint_blocks_until_every_barrier_is_aligned(), a_multi_checkpoint_barrier_sequence_triggers_in_order() (+19 more)

### Community 170 - "standardcharsets"
Cohesion: 0.09
Nodes (5): Utf8StringRun, FormatRun, BigDecimalStringRun, DecimalRun, TimestampRun

### Community 171 - "text_line.rs"
Cohesion: 0.07
Nodes (16): TextLineInputFormat, .DEFAULT_CHARSET_NAME, a_carriage_return_line_feed_pair_across_the_read_size_is_one_terminator(), a_charset_name_that_is_not_supported_fails_with_the_name_as_java_does(), a_closed_reader_releases_its_stream_and_cannot_read(), a_multi_byte_character_across_the_read_size_is_decoded_whole(), a_simple_format_refuses_a_stream_that_does_not_start_at_zero(), an_unknown_character_set_fails_when_the_reader_is_created() (+8 more)

### Community 172 - "ExecutionState"
Cohesion: 0.03
Nodes (17): ExecutionState, Canceled, Canceling, Created, Deploying, Failed, Finished, Initializing (+9 more)

### Community 173 - "broker_fault.rs"
Cohesion: 0.10
Nodes (34): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_completed_checkpoint_commits_its_offsets_to_the_broker(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates() (+26 more)

### Community 174 - "CharSource"
Cohesion: 0.10
Nodes (13): Bootstrapper, conversion_error(), Encoding, Utf16, Utf32, Utf8, open_bytes(), Utf16Reader (+5 more)

### Community 175 - "CsvGenerator<W>"
Cohesion: 0.26
Nodes (3): CsvGenerator<W>, Result, units()

### Community 176 - "Executor"
Cohesion: 0.07
Nodes (14): MetadataStreamWriter, now_millis(), PendingCheckpoint, PendingCheckpointDiscardObject, PendingCheckpointState, TaskAcknowledgeResult, Discarded, Duplicate (+6 more)

### Community 177 - "PlanError"
Cohesion: 0.05
Nodes (34): VersionKind, Capability, Component, Configuration, Layout, Schema, PlanError, AmbiguousColumn (+26 more)

### Community 178 - "committable_serializer.rs"
Cohesion: 0.13
Nodes (32): a_huge_list_count_is_rejected_without_allocating_it(), checkpoint_ids_survive_the_round_trip(), collector_with(), committable(), corrupt_inner_versions_and_fields_are_rejected(), frame(), frame_error(), frame_with_extra() (+24 more)

### Community 179 - "tests/script.rs"
Cohesion: 0.11
Nodes (28): parse_script(), a_clause_that_is_not_looked_at_is_not_dropped(), a_duplicate_option_key_is_refused_by_name(), a_large_table_is_checked_in_linear_time(), a_script_splits_into_its_statements_in_order(), a_syntax_error_names_the_position_not_the_text(), aliases_qualifiers_and_quoted_names(), column() (+20 more)

### Community 180 - "factory_interfaces.rs"
Cohesion: 0.09
Nodes (13): context(), context_defaults_derive_from_the_catalog_table(), FakeContext, format_factories_pass_the_format_options_and_formats_get_the_row_type(), helper_providers_are_returned_through_the_parent_trait(), option_handles_expose_keys_fallbacks_defaults_and_prefix_maps(), option_handles_validate_values_like_get(), ProviderSink (+5 more)

### Community 181 - "option.rs"
Cohesion: 0.11
Nodes (17): CheckedFormat, ElementParse, FormatValue, ListConfigOptionBuilder, ListConfigOptionBuilder<E>, OptionBuilder, prefixed_fallback_keys_are_deprecated(), ScalarParse (+9 more)

### Community 182 - "Uri"
Cohesion: 0.12
Nodes (5): compare_ignoring_case(), compare_optional(), compare_utf16(), Uri, CountingFactory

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
Cohesion: 0.12
Nodes (14): char_desc(), CsvDecoder, DecoderFeatures, finish(), INT_CR, INT_LF, INT_SPACE, is_iso_control() (+6 more)

### Community 188 - "CheckpointFailureReason"
Cohesion: 0.06
Nodes (27): CheckpointFailureReason, .ALL, BlockingOutputExist, ChannelStateSharedStreamException, CheckpointAsyncException, CheckpointCoordinatorShutdown, CheckpointCoordinatorSuspend, CheckpointDeclined (+19 more)

### Community 189 - "RecordingFs"
Cohesion: 0.09
Nodes (3): FailingCloseFs, FirstPosFailsFs, RecordingFs

### Community 190 - "Path"
Cohesion: 0.18
Nodes (7): check_path_arg(), has_windows_drive(), io::Error, Path, PathError, resolve(), build_uri()

### Community 191 - "btreeset"
Cohesion: 0.08
Nodes (12): a_producer_that_cannot_be_created_is_the_error(), incrementing_initializes_the_gap_left_by_aborted_checkpoints(), incrementing_requires_a_later_checkpoint(), incrementing_uses_the_next_checkpoint_id(), pooling_takes_the_first_offset_that_is_not_ongoing(), Recorder, recorder(), TransactionNamingStrategyContext (+4 more)

### Community 192 - "Configuration"
Cohesion: 0.05
Nodes (22): Configuration, ConfigOptions, both_decoders_read_every_message_alike(), both_encoders_write_every_row_alike(), config(), context(), MESSAGES, neutral_decoder() (+14 more)

### Community 193 - "process_restart.rs"
Cohesion: 0.06
Nodes (20): a_fresh_set_of_objects_restores_a_real_checkpoint_from_an_explicit_path(), a_second_os_process_restores_a_real_checkpoint_from_an_explicit_path(), CHILD_DIR_ENV_VAR, child_phase_one(), child_phase_two(), COMMITTER_OP, JOB_ID, NoopFailJobCallback (+12 more)

### Community 194 - "table_bridge.rs"
Cohesion: 0.04
Nodes (51): BridgeError, change_batch_of_row(), check_topic_hashes(), OffsetIdentity, RecordIdentity, RecordIdentityMapper, rows_of_change_batch(), topic_hash() (+43 more)

### Community 195 - "checkpoints_load_and_validate.rs"
Cohesion: 0.28
Nodes (26): load_and_validate_checkpoint(), a_byte_flip_and_truncation_sweep_never_panics_with_an_unexpected_message(), a_changed_max_parallelism_is_accepted_when_the_vertex_can_rescale(), a_corrupt_metadata_file_is_a_clean_error_not_a_panic(), a_later_vertex_claiming_the_same_operator_id_overwrites_the_earlier_one(), a_mapped_coordinator_only_state_is_kept(), a_mapped_fully_finished_operator_is_kept_intact(), a_max_parallelism_mismatch_panics() (+18 more)

### Community 196 - "Parser"
Cohesion: 0.28
Nodes (3): Parser, UriError, UriResult

### Community 198 - "ConnectorDefinition"
Cohesion: 0.09
Nodes (17): V1, BindingIdentity, capability_mismatch(), check_identity(), ConfigurationFingerprint, ConnectorDefinition, ConnectorRole, Sink (+9 more)

### Community 199 - "SimpleVersionedSerializer"
Cohesion: 0.09
Nodes (13): read_i32(), SimpleVersionedSerialization, SimpleVersionedSerializer, TestStringSerializer, VERSION, deserialize_v1(), INSTANCE, invalid() (+5 more)

### Community 200 - "linear_plan.rs"
Cohesion: 0.09
Nodes (16): SinkNode, SourceNode, check_columns(), PlanNode, Projection, Sink, Source, same_schema() (+8 more)

### Community 201 - "tests/metadata_output_stream.rs"
Cohesion: 0.10
Nodes (10): an_empty_stream_still_creates_a_file_and_handle(), constructing_over_an_existing_target_is_rejected(), dropping_without_finalizing_leaves_the_target_absent_and_the_staging_file_in_place(), exclusive_checkpoint_dir_returns_the_constructor_argument(), FailingCloseOutputStream, FirstPosFailsOutputStream, std_fs(), the_target_does_not_exist_until_finalized() (+2 more)

### Community 202 - "BigDecimal"
Cohesion: 0.12
Nodes (8): ArithmeticError, BIG_INTEGER_MAX_POWER_TEN, BigDecimal, character_digit(), DIGIT_BLOCKS, increment(), NumberFormatError, parse_exponent()

### Community 203 - "SinkDiffGen"
Cohesion: 0.09
Nodes (7): Native split fetchers, Ctx, NamingCtx, Range, Sc, SinkDiffGen, KafkaPartitioner<String>

### Community 205 - "ZoneId"
Cohesion: 0.20
Nodes (9): date_time_exception(), NOT_IN_JAVA, offset_id(), Rules, Fixed, Region, ZoneId, ZoneIdError (+1 more)

### Community 206 - "random"
Cohesion: 0.12
Nodes (10): main(), hx(), main(), main(), case(), config(), hexunits(), main() (+2 more)

### Community 207 - "write_operator_backend_serialization_proxy"
Cohesion: 0.11
Nodes (35): OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION, push_string(), push_u16_len(), read_operator_backend_serialization_proxy(), read_operator_backend_serialization_proxy_header(), read_string(), read_u16_len(), read_u32() (+27 more)

### Community 208 - "Item"
Cohesion: 0.20
Nodes (17): illegal(), Item, Fraction, Literal, Offset, Optional, Pad, ReducedYear (+9 more)

### Community 210 - "concurrent.rs"
Cohesion: 0.29
Nodes (5): Callback, Inner, State, Pending, Ready

### Community 211 - "checkpoint/mod.rs"
Cohesion: 0.09
Nodes (22): DEFAULT_MAX_QUEUED_REQUESTS, CheckpointFailureManager, EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE, FailJobCallback, UNKNOWN_CHECKPOINT_ID, UNLIMITED_TOLERABLE_FAILURE_NUMBER, HEADER_MAGIC_NUMBER, METADATA_FORMAT_VERSION (+14 more)

### Community 212 - "CommitterOperator"
Cohesion: 0.08
Nodes (14): CollectorError, DuplicateSummary, IncompleteBatch, RetriesExhausted, TooManyCommittables, UnknownCheckpoint, UnknownSubtask, CommitReport (+6 more)

### Community 213 - "Broker"
Cohesion: 0.08
Nodes (9): Broker, CONTAINER_LABEL, CONTAINER_PREFIX, free_port(), IMAGE, podman(), podman_ok(), RUN_ENV_VAR (+1 more)

### Community 214 - "flink_differential.rs"
Cohesion: 0.19
Nodes (19): CASES, enumerator_state_errors_match_flink(), flinks_multi_entry_states_deserialize_to_the_same_content(), java_message(), label(), offsets_initializer_validation_matches_flink(), offsets_initializers_match_flink(), partition_change_matches_flink() (+11 more)

### Community 215 - "CsvRowDataDeserializationSchemaBuilder"
Cohesion: 0.15
Nodes (7): CsvRowDataDeserializationSchemaBuilder, Feature, AllowTrailingComma, EmptyStringAsNull, FailOnMissingColumns, IgnoreTrailingUnmappable, TrimSpaces

### Community 216 - "config/time.rs"
Cohesion: 0.13
Nodes (18): duration_overflow(), NANOS_PER_SECOND, nanos_per_unit(), parse_iso_component(), parse_iso_duration(), parse_iso_number(), parse_iso_total_nanos(), parse_unit() (+10 more)

### Community 217 - "StateInputStream"
Cohesion: 0.09
Nodes (5): StateInputStream, StdInputStream, ByteStateHandleInputStream, NoopStateInputStream, read_all()

### Community 218 - "pathbuf"
Cohesion: 0.10
Nodes (17): OwnershipError, CorruptIdentity, ForeignCheckpoint, GenerationExhausted, Io, MissingPlanRecord, NoCheckpoint, Owned (+9 more)

### Community 220 - "JavaError"
Cohesion: 0.15
Nodes (30): base64_encode(), check_nano_of_day(), civil_from_days(), date_time_exception(), double_to_string(), float_to_string(), formatting_matches_java(), iso_local_date() (+22 more)

### Community 221 - "E"
Cohesion: 0.13
Nodes (3): MutableRecordAndPosition<E>, RecordAndPosition<E>, .NO_OFFSET

### Community 222 - "finished_state_checker.rs"
Cohesion: 0.13
Nodes (29): a_vertex_with_no_operators_panics_with_an_empty_state_list(), an_all_running_vertex_is_never_checked_against_predecessors(), an_all_to_all_edge_wins_even_when_it_comes_before_a_pointwise_edge_panics(), an_all_to_all_edge_wins_over_a_pointwise_edge_even_with_an_all_running_predecessor_panics(), an_all_to_all_edge_wins_over_a_pointwise_edge_from_the_same_predecessor_panics(), check_predecessors_of_fully_finished_vertex(), check_predecessors_of_partially_finished_vertex(), expect_panic() (+21 more)

### Community 223 - "source/coordinator.rs"
Cohesion: 0.11
Nodes (15): CoordinatorState, ErrorHandlingExecutor, FailureSink, SourceCoordinator, SourceCoordinatorContext, ThreadHarness, CoordinatorServices, job_thread_name_suffix() (+7 more)

### Community 224 - "tests/enumerate.rs"
Cohesion: 0.09
Nodes (45): DefaultFileFilter, FileFilter, NonSplittingRecursiveAllDirEnumerator, NonSplittingRecursiveEnumerator, a_custom_file_filter_decides_what_is_enumerated(), a_directory_that_cannot_be_listed_fails_the_enumeration(), a_local_directory_is_enumerated_with_real_metadata(), a_path_that_does_not_exist_is_an_error() (+37 more)

### Community 225 - "src/time.rs"
Cohesion: 0.06
Nodes (13): LoopExecutor, LoopProcessingTime, LoopTimer, Periodic, Queued, ServiceInner, State, Cancelled (+5 more)

### Community 226 - "table/options.rs"
Cohesion: 0.05
Nodes (69): catch(), validate_parallelism(), config_error(), create_key_format_projection(), create_value_format_projection(), DELIVERY_GUARANTEE, DeliveryGuaranteeOption, first_topic() (+61 more)

### Community 227 - "generator.rs"
Cohesion: 0.11
Nodes (14): Buffered, Bool, Double, Float, Int, Long, Null, Number (+6 more)

### Community 228 - "kafka_passthrough.rs"
Cohesion: 0.15
Nodes (21): DrainedRecord, SharedBroker, BROKER, a_bounded_passthrough_writes_exactly_the_projected_columns_once(), a_job_killed_between_checkpoints_restores_without_loss_or_duplicates(), an_empty_bounded_source_finishes_and_writes_nothing(), assert_exactly(), BROKER (+13 more)

### Community 229 - "WatermarkEmitStrategy"
Cohesion: 0.22
Nodes (5): WATERMARK_EMIT_STRATEGY, WatermarkEmitStrategy, OnEvent, OnPeriodic, .VARIANTS

### Community 230 - "DataInputDeserializer<'a>"
Cohesion: 0.20
Nodes (4): DataInputDeserializer<'a>, eof(), HIGH_BIT, invalid()

### Community 231 - "PendingSplitsCheckpoint"
Cohesion: 0.09
Nodes (13): ContinuousFileSplitEnumerator, lock(), State, Cursor, Cursor<'a>, length_field(), PendingSplitsCheckpoint, PendingSplitsCheckpoint<SplitT> (+5 more)

### Community 234 - "OperatorCoordinatorCheckpointContext"
Cohesion: 0.06
Nodes (5): OperatorCoordinatorCheckpointContext, FinishedPlanContext, HolderExecutor, RecordedResets, RecordingCoordinatorContext

### Community 235 - "koral/tests/support/mod.rs"
Cohesion: 0.05
Nodes (18): Event, Commit, Prepare, Read, SourceNotified, Write, WriterCreated, ListReader (+10 more)

### Community 236 - "tests/assigners.rs"
Cohesion: 0.20
Nodes (12): create_split(), ids(), test_assignment_all_for_remote_host(), test_assignment_all_for_same_host(), test_assignment_mixed_local_host(), test_assignment_multi_local_host(), test_assignment_of_many_splits_randomly(), test_assignment_some_for_remote_host() (+4 more)

### Community 237 - "fs_path.rs"
Cohesion: 0.14
Nodes (6): child_paths_resolve_like_flinks_path_constructor(), make_qualified(), parsing(), path(), path_from_string(), suffix_checks_the_child_before_the_parent_like_flink()

### Community 238 - "Field"
Cohesion: 0.11
Nodes (18): Field, AlignedWeekOfMonth, ClockHourOfAmPm, ClockHourOfDay, DayOfMonth, DayOfYear, HourOfAmPm, HourOfDay (+10 more)

### Community 239 - "ReaderRegistrationEvent"
Cohesion: 0.08
Nodes (5): AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent, SourceEventWrapper

### Community 240 - "tests/data.rs"
Cohesion: 0.06
Nodes (10): STRING_CASE_COUNT, STRING_CASES, STRINGS, UTF_CASE_COUNT, UTF_CASES, KafkaCommittable, KafkaCommittableSerializer, test_committable_ser_de() (+2 more)

### Community 242 - "org.apache.flink.table.data.RowData"
Cohesion: 0.19
Nodes (3): RowDeStub, RowSerStub, Collector<RowData>

### Community 243 - "table-factory/src/data.rs"
Cohesion: 0.10
Nodes (8): days_from_civil(), days_in_month(), DecimalData, .MAX_PRECISION, double_bits(), float_bits(), MILLIS_PER_DAY, StringData

### Community 244 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 245 - "T"
Cohesion: 0.05
Nodes (21): FileSourceRecordEmitter, FileSourceRecordEmitter<T, SplitT>, a_failed_close_keeps_the_reader_for_the_next_fetch(), EmptyFormat, EmptyReader, FileSourceSplitReader, FileSourceSplitReader<T, SplitT>, State (+13 more)

### Community 246 - "BucketAssignerContext"
Cohesion: 0.05
Nodes (18): BasePathBucketAssigner, BasePathBucketAssigner<T>, BucketAssignerContext, BucketIdSerializer, DateTimeBucketAssigner, DateTimeBucketAssigner<T>, DEFAULT_FORMAT_STRING, DateTimeFormatter (+10 more)

### Community 247 - "Utf8Reader"
Cohesion: 0.29
Nodes (3): conversion_error(), read_java(), Utf8Reader

### Community 249 - "gen_ser_cases.py"
Cohesion: 0.13
Nodes (19): Tests, Table connector, Table connector tests, The record bridge, CSV format, Differences from Flink, Flink classes, How the port is checked (+11 more)

### Community 251 - "sql/src/types.rs"
Cohesion: 0.23
Nodes (4): arrow_type(), decimal(), refuse(), UNBOUNDED

### Community 252 - "fmt"
Cohesion: 0.11
Nodes (8): remove_option_key(), remove_prefix_map(), StoredValue, GlobalConfiguration, .HIDDEN_CONTENT, .SENSITIVE_KEYS, enum_variants_string(), orders_by_checkpoint_then_transactional_id()

### Community 253 - "TestInProgressFileRecoverable"
Cohesion: 0.13
Nodes (4): InProgressWrapperSerializer, PendingWrapperSerializer, TestInProgressFileRecoverable, TestPendingFileRecoverable

### Community 254 - "IterState"
Cohesion: 0.40
Nodes (5): IterState, Closed, HasValue, MayHaveValue, NeedResync

### Community 255 - "Node"
Cohesion: 0.25
Nodes (7): is_null(), Node, Array, Null, Object, Text, dump()

### Community 256 - "tests.rs"
Cohesion: 0.12
Nodes (16): open_stream(), Chunked, err(), feature(), hex_units(), lossy_hex(), normalize_lone_surrogates(), run() (+8 more)

### Community 258 - "CheckpointRetentionPolicy"
Cohesion: 0.11
Nodes (7): CheckpointRetentionPolicy, NeverRetainAfterTermination, RetainOnCancellation, RetainOnFailure, describe(), keys_defaults_and_deprecated_keys(), row()

### Community 259 - "Charset"
Cohesion: 0.21
Nodes (8): Charset, Iso8859_1, UsAscii, Utf8, decode_utf8(), decode_utf8_like_java(), is_not_continuation(), malformed_utf8_is_replaced_as_the_jdk_does()

### Community 260 - "Kafka connector"
Cohesion: 0.18
Nodes (11): Building, Committing a transaction another producer opened, Deviations and deferrals, Flink classes, Kafka connector, Pin, Sink, Sink classes (+3 more)

### Community 261 - "BoundSchema"
Cohesion: 0.16
Nodes (6): ColumnProjection, find_column(), MappedColumn, name_of(), SchemaMapping, BoundSchema

### Community 262 - "uri.rs"
Cohesion: 0.13
Nodes (19): append_escape(), build_server_uri(), decode(), define_string(), is_iso_control(), is_space_char(), is_windows_root_dir(), join() (+11 more)

### Community 263 - "TernaryBoolean"
Cohesion: 0.19
Nodes (4): TernaryBoolean, False, True, Undefined

### Community 265 - "source_operator_watermarks.rs"
Cohesion: 0.11
Nodes (10): CollectingOutput, per_split_watermarks_behind_source_operator(), run_scenario(), SplitSerializer, DataInputStatus, EndOfData, EndOfInput, MoreAvailable (+2 more)

### Community 267 - "unescape_java"
Cohesion: 0.29
Nodes (7): digit16(), illegal_argument(), is_octal(), parse_hex4(), unescape_java(), unescape_java_matches_commons_text(), unhex()

### Community 268 - "State"
Cohesion: 0.18
Nodes (11): State, DocEnd, DocStart, InArray, MissingName, MissingValue, NamedValue, NextEntry (+3 more)

### Community 269 - "tests/job_dir.rs"
Cohesion: 0.18
Nodes (17): a_checkpoint_outside_the_job_directory_cannot_be_judged_and_is_refused(), a_checkpoint_without_published_metadata_or_a_plan_record_is_told_apart_from_a_foreign_one(), a_crashed_writers_temporary_file_is_never_read_as_the_identity(), a_directory_has_one_owner_at_a_time_and_dropping_releases_it(), a_restore_is_judged_against_the_plan_of_the_checkpoint_it_names(), an_exhausted_generation_counter_is_refused(), an_identity_that_does_not_parse_is_refused_and_left_alone(), another_process_cannot_take_a_directory_while_a_process_owns_it() (+9 more)

### Community 270 - "ConfigOption<T>"
Cohesion: 0.07
Nodes (3): ConfigOption<T>, FallbackKey, ConfigOption<T>

### Community 271 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 272 - "CheckpointedPosition"
Cohesion: 0.11
Nodes (3): FileSourceSplitState<SplitT>, CheckpointedPosition, .NO_OFFSET

### Community 274 - "fs_path_corpus.rs"
Cohesion: 0.28
Nodes (8): collection_round_trip_property(), list_of_maps_round_trips_or_is_rejected(), CORPUS, CORPUS_INPUTS, describe(), every_corpus_input_matches_the_reference(), outcome(), text()

### Community 275 - "task"
Cohesion: 0.10
Nodes (7): DirectExecutor, a_fire_racing_stop_cannot_rearm_the_scheduler(), GateTimer, ImmediateTimer, InlineExecutor, task(), InlineExecutor

### Community 277 - "AbstractId"
Cohesion: 0.11
Nodes (3): AbstractId, .SIZE, hash_of()

### Community 278 - "Connector contracts"
Cohesion: 0.25
Nodes (7): Config utilities, Configuration model, Connector contracts, Data serializers, File systems, Sink writer context and processing time, Source reader context

### Community 279 - "exactly_once_kafka_writer.rs"
Cohesion: 0.08
Nodes (15): a_failure_to_open_the_serializer_is_cannot_initialize_schema(), AbortContext, ExactlyOnceKafkaWriter<IN>, failure(), INITIAL_CHECKPOINT_ID, is_fenced(), properties(), test_close_ignores_abort_triggered_async_error() (+7 more)

### Community 280 - "File connector"
Cohesion: 0.33
Nodes (5): Deviations and deferrals, File connector, Flink classes, Sink, Sink classes

### Community 281 - "SnapshotPath"
Cohesion: 0.17
Nodes (8): ExternalizedSnapshotLocation, has_windows_drive(), parameter_or_configured(), parse_error(), SnapshotPath, IllegalArgument, validate_path(), path()

### Community 282 - "S"
Cohesion: 0.12
Nodes (3): C, ReaderInfo<S>, SplitsAssignment<S>

### Community 284 - "ToConfigString"
Cohesion: 0.10
Nodes (10): bool, Duration, f32, f64, i32, i64, MemorySize, str (+2 more)

### Community 285 - "table/factory.rs"
Cohesion: 0.19
Nodes (12): check_key_format(), Decoding, Encoding, key_decoding_format(), key_encoding_format(), NoSinkContext, NoSourceContext, validate_pk_constraints() (+4 more)

### Community 287 - "FileWriter<IN>"
Cohesion: 0.13
Nodes (4): BucketerContext, BucketInspection<IN>, FileWriter<IN>, Inner<IN>

### Community 288 - "connector-kafka/src/source/mod.rs"
Cohesion: 0.21
Nodes (10): KafkaSourceOptions, CLIENT_ID_PREFIX, COMMIT_OFFSETS_ON_CHECKPOINT, copy_properties(), get_boolean_option_from_configuration(), get_long_option(), NumberFormatError, PARTITION_DISCOVERY_INTERVAL_MS (+2 more)

### Community 290 - "kafka_benchmark.rs"
Cohesion: 0.20
Nodes (12): builtin_engine(), a_sink_that_needs_a_transactional_prefix_is_refused_at_planning(), an_unknown_connector_still_fails_binding(), SCRIPT, the_built_in_engine_binds_a_kafka_passthrough(), end_to_end_latency(), env_number(), micros_now() (+4 more)

### Community 291 - "FileSystemFactory"
Cohesion: 0.16
Nodes (7): LocalFileSystemFactory, CacheKey, directly_supported_plugins(), dyn FileSystem, FileSystemFactory, Registry, registry()

### Community 296 - "sink_serializers_differential.rs"
Cohesion: 0.13
Nodes (11): SimpleStringEncoder, SimpleStringEncoder<T>, CASE_COUNT, CASES, in_progress(), local_recoverable(), optional_path(), pending() (+3 more)

### Community 297 - "concurrent_helpers.rs"
Cohesion: 0.16
Nodes (3): all_of(), all_of_fails_after_a_success_even_when_another_input_fails(), all_of_preserves_input_order_and_fails_on_the_first_error()

### Community 308 - "WriteNode"
Cohesion: 0.17
Nodes (11): WriteNode, Array, Binary, Bool, Decimal, Double, Float, Int (+3 more)

### Community 309 - "BindingRegistry"
Cohesion: 0.16
Nodes (14): BindingRegistry, Catalog, CatalogTable, DEFAULT_CATALOG, DEFAULT_DATABASE, CreateTemporaryTable, InsertSelect, SelectColumn (+6 more)

### Community 312 - "format_items"
Cohesion: 0.31
Nodes (6): civil_from_days(), days_from_civil(), format_items(), format_offset(), format_value(), Moment

### Community 315 - "FutureError"
Cohesion: 0.22
Nodes (3): FutureError, CheckpointFailure, Timeout

### Community 316 - "koral"
Cohesion: 0.25
Nodes (7): Benchmark, Job identity and ownership, koral, Not covered, Notes, The built-in engine, The job

### Community 317 - "get_table_statistics"
Cohesion: 0.29
Nodes (3): get_table_statistics(), ReadLines, ReadLines<R>

### Community 319 - "OutputFileConfigBuilder"
Cohesion: 0.29
Nodes (3): OutputFileConfigBuilder, .DEFAULT_PART_PREFIX, .DEFAULT_PART_SUFFIX

### Community 322 - "GeneratorError"
Cohesion: 0.38
Nodes (5): io_of(), GeneratorError, Io, Java, generator_error()

### Community 325 - "Fault"
Cohesion: 0.40
Nodes (5): Fault, NoCommitter, None, NoSinkProvider, NoSourceProvider

### Community 327 - "SignStyle"
Cohesion: 0.50
Nodes (4): SignStyle, ExceedsPad, Normal, NotNegative

## Knowledge Gaps
- **543 isolated node(s):** `Bytes`, `KiloBytes`, `MegaBytes`, `GigaBytes`, `TeraBytes` (+538 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 3643 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **56 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Path` connect `Path` to `fs_local.rs`, `local_recoverable_writer.rs`, `uri.rs`, `broker_sink_fault.rs`, `tests/sink_writer.rs`, `StdFileSystem`, `GenericRowData`, `FileSourceSplit`, `flink_ported.rs`, `externalized_snapshot_location.rs`, `sink_support/mod.rs`, `fs_path_corpus.rs`, `tests/filesystem.rs`, `checkpoint_storage.rs`, `LocalFileSystem`, `file_sink_end_to_end.rs`, `tests/stream_format_adapter.rs`, `SourceError`, `FileSystem`, `filesystem/mod.rs`, `tests/split.rs`, `sink_serializers_differential.rs`, `tests/filesystem_checkpoint_storage.rs`, `text_line.rs`, `Executor`, `Uri`, `fs_write.rs`, `sink_serializers.rs`, `StreamStateHandle`, `arc`, `signal.rs`, `tests/checkpoint_storage_loader.rs`, `process_restart.rs`, `connector-files/tests/support/mod.rs`, `tests/metadata_output_stream.rs`, `metadata.rs`, `io`, `pathbuf`, `tests/enumerate.rs`, `kafka_passthrough.rs`, `PendingSplitsCheckpoint`, `tests/assigners.rs`, `fs_path.rs`, `connector-files/tests/reader.rs`, `DataOutputSerializer`, `file_source.rs`, `T`, `tests/job.rs`, `file_source_end_to_end.rs`, `tests/file_sink.rs`?**
  _High betweenness centrality (0.039) - this node is a cross-community bridge._
- **Are the 3 inferred relationships involving `OperatorId` (e.g. with `.operator_id()` and `OPERATOR_ID`) actually correct?**
  _`OperatorId` has 3 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Bytes`, `KiloBytes`, `MegaBytes` to the rest of the system?**
  _543 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `sink_operators.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.081377151799687 - nodes in this community are weakly interconnected._
- **Why does `Configuration` connect `Configuration` to `tests.rs`, `DynamicTableFactoryContext`, `CheckpointRetentionPolicy`, `source_stage.rs`, `CheckpointConfig`, `duration`, `externalized_snapshot_location.rs`, `flink_ported.rs`, `CheckpointCoordinatorConfiguration`, `ReadableConfig`, `T`, `runner.rs`, `connector-files/src/lib.rs`, `tests/stream_format_adapter.rs`, `broker_source_reader.rs`, `StorageConfigError`, `text_line.rs`, `KafkaSource<OUT>`, `factory_interfaces.rs`, `option.rs`, `tests/checkpoint_storage_loader.rs`, `tests/configuration.rs`, `ConfigError`, `kafka_source_end_to_end.rs`, `connector-files/tests/support/mod.rs`, `tests/reader_options.rs`, `tests/factory_util.rs`, `ConfigOption`, `SourceReaderContext`, `OptionRef`, `table/options.rs`, `connector-files/tests/reader.rs`, `tests/builder.rs`, `tests/binding.rs`, `file_source.rs`, `T`, `connector-base/src/source/mod.rs`, `fmt`, `file_source_end_to_end.rs`?**
  _High betweenness centrality (0.033) - this node is a cross-community bridge._
- **Are the 4 inferred relationships involving `CompletableFuture` (e.g. with `T` and `.checkpoint_coordinator()`) actually correct?**
  _`CompletableFuture` has 4 INFERRED edges - model-reasoned connections that need verification._
- **Should `LogicalType` be split into smaller, more focused modules?**
  _Cohesion score 0.03881511746680286 - nodes in this community are weakly interconnected._