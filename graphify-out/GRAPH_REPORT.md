# Graph Report - kor-23  (2026-11-09)

## Corpus Check
- 498 files · ~985,179 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 49 file(s) not represented in the graph (top: (none) 20, .a88d5993-77bc-44ce-880b-9f2a43b59ab4 1, .7c0f2bd7-3078-48e8-9af2-d8773fb949c5 1)

## Summary
- 15330 nodes · 41441 edges · 338 communities (272 shown, 66 thin omitted)
- Extraction: 97% EXTRACTED · 3% INFERRED · 0% AMBIGUOUS · INFERRED: 1386 edges (avg confidence: 0.72)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `2d6b0eb8`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- sink_operators.rs
- DynamicTableSource
- DataType
- coordination_recreate_tests.rs
- source/tracker.rs
- .fixture
- coordinator_tests.rs
- connector-api/src/lib.rs
- source/coordinator.rs
- broker_sink_fault.rs
- fetcher_tests.rs
- row_data.rs
- CheckpointJobVertex
- TestSplit
- connector-files/tests/support/mod.rs
- FileSourceSplit
- flink_ported.rs
- checkpoint_coordinator.rs
- sink_support/mod.rs
- WatermarkOutput
- provider_tests.rs
- src/factory_util.rs
- steps
- T
- SinkError
- source_operator.rs
- runner.rs
- source/fetcher.rs
- Interface contracts
- committable.rs
- connector-files/src/lib.rs
- FileSystemCheckpointStorage
- factory_interfaces.rs
- state/filesystem_checkpoint_storage.rs
- file_sink_end_to_end.rs
- Configuration
- OperatorId
- FileSystem
- Value
- tests/operator_state_backend.rs
- contracts.rs
- src/coordination.rs
- broker_enumerator.rs
- checkpoint_metadata.rs
- Koral SQL contract
- timestamps.rs
- Koral architecture
- OperatorError
- CompletedCheckpointStorageLocation
- source_operator_event_time.rs
- Watermark
- CompletedCheckpoint
- operator_chain.rs
- ExecutionAttemptId
- README.md
- broker_initializers_subscribers.rs
- OperatorStateDistributionMode
- CheckpointException
- LocalFileSystem
- FileWriterBucketState
- Contributing
- tests/handover.rs
- Boundedness
- TestProcessingTimeService
- tests/checkpoint_storage_loader.rs
- Flink port strategy
- tests/configuration.rs
- config/mod.rs
- exactly_once_kafka_writer.rs
- kafka_source_end_to_end.rs
- koral-connector-api
- InputChannelInfo
- koral-connector-conformance
- Change
- tests/factory_util.rs
- generator.rs
- ReadableConfig
- kafka_sink_builder.rs
- PendingFileRecoverable
- PartFileInfo
- FactoryRegistry
- CheckpointBarrier
- flink_kafka_internal_producer.rs
- CsvSchema
- src/handover.rs
- src/script.rs
- checkpoint_plan_calculator.rs
- CheckpointStorage
- TaskStateSnapshot
- connector-kafka/src/sink/mod.rs
- btreemap
- Parser
- CheckpointTask
- TopicPartition
- flink_sink_differential.rs
- ProgressiveState<T>
- transaction_coordinator_client.rs
- Connector-base source infrastructure
- super
- checkpoint_pending.rs
- kafka_sink_end_to_end.rs
- KafkaPartitionSplit
- duration
- Properties
- review_regressions.rs
- fetcher_support/mod.rs
- initializer.rs
- connector-files/tests/reader.rs
- sink_serializers_differential.rs
- Runtime connector coordination
- SourceEvent
- broker_split_reader.rs
- reader/split_reader.rs
- connector-base/tests/reader.rs
- FsOutputStream
- admin.rs
- connector-base/src/source/mod.rs
- checkpoint_completed.rs
- tests/job.rs
- OperatorCoordinatorHolder
- Output
- RunError
- file_source_end_to_end.rs
- tests/file_sink.rs
- KafkaCommittable
- tests/executor_notifier.rs
- checkpointed_input_gate.rs
- fs_local.rs
- local_recoverable_writer.rs
- ProcessingTimeService
- uri.rs
- transaction_abort_strategy.rs
- metadata.rs
- TestInProgressFileRecoverable
- tests/sink_writer.rs
- CsvRowDataDeserializationSchemaBuilder
- CheckpointConfig
- StateInputStream
- row_arrow.rs
- externalized_snapshot_location.rs
- subtask_checkpoint_coordinator.rs
- config_values.rs
- checkpoint_store.rs
- checkpoint/mod.rs
- CheckpointCoordinator
- tests/filesystem.rs
- CheckpointTriggerRequest
- tests/session.rs
- kafka_committer.rs
- CsvError
- SavepointRestoreSettings
- checkpoint_storage.rs
- table_factory.rs
- tests/processing_time.rs
- JavaError
- operator_coordinator_holder.rs
- tests/filesystem_checkpoint_storage.rs
- MemorySize
- TestingFileSystem
- koral/tests/support/mod.rs
- CheckpointStorageKind
- tests/split.rs
- broker_source_reader.rs
- DefaultOperatorStateBackend
- aligned_barrier_handler.rs
- standardcharsets
- file_source.rs
- src/session.rs
- broker_fault.rs
- tests.rs
- CsvGenerator<W>
- Clock
- ChangelogMode
- committable_serializer.rs
- tests/script.rs
- StorageConfigError
- KafkaSourceReader<T>
- Uri
- fs_write.rs
- sink_serializers.rs
- DiffGen
- TableDiffGen
- checkpoint_request_decider.rs
- CheckpointFailureReason
- tests/metadata_output_stream.rs
- Path
- ConfigurationUtils
- ProcessingTimeCallback
- process_restart.rs
- GenericRowData
- checkpoints_load_and_validate.rs
- Parser
- StdFileSystem
- SinkDiffGen
- arc
- SourceError
- Harness
- BigDecimal
- Override
- Override
- ZoneId
- random
- write_operator_backend_serialization_proxy
- Item
- NullListing
- CommitRequest
- CheckpointProperties
- CompletableFuture
- Broker
- source_output.rs
- SqlError
- config/time.rs
- impl_/stream_format_adapter.rs
- OwnershipError
- FailingMkdirsForPathFs
- LogicalType
- E
- T
- OperatorChainDiffGen
- tests/enumerate.rs
- src/time.rs
- flink_differential.rs
- Op
- kafka_passthrough.rs
- DataInputDeserializer<'a>
- PendingSplitsCheckpoint
- SerRun
- Run.java
- backchannel.rs
- World
- tests/assigners.rs
- fs_path.rs
- Field
- ReaderRegistrationEvent
- tests/data.rs
- RestoreTask
- org.apache.flink.table.data.RowData
- Class
- NamedFileSystem
- T
- BucketAssignerContext
- Utf8Reader
- test_architecture.py
- gen_ser_cases.py
- Run
- sql/src/types.rs
- splitter.rs
- NativeAllowanceTests
- ForeignStatus
- FileSourceReader<T, SplitT>
- FileWriter<IN>
- .get_readable_backchannel
- DateTimeBucketAssigner<T>
- decode_utf8_like_java
- Kafka connector
- OperatorCoordinator
- StreamStateHandle
- fs_path_corpus.rs
- tests/builder.rs
- TestOperatorContext
- object_identifier.rs
- unescape_java
- State
- tests/job_dir.rs
- FallbackKey
- kafka_benchmark.rs
- CheckpointedPosition
- CheckLauncherTests
- signal.rs
- ordering
- ReadableAdapter<'_, C>
- RowWisePartWriter<IN, BucketId>
- Connector contracts
- transaction_naming_strategy.rs
- File connector
- checkpoint_failure_manager.rs
- TestTask
- DeserRun
- ConfigError
- CSV format
- CheckpointFailureManager
- TailOutput
- Job<T>
- CountingFileSystem
- tests/time.rs
- DecimalData
- Class
- WriteNode
- TernaryBoolean
- CommitState
- TestingSplitEnumerator
- CheckpointFunctionError
- WatermarkEmitStrategy
- BackchannelFactory<TransactionFinished>
- OpenPart<W>
- Result
- CollectingInput
- .commit
- checkpoint_options.rs
- format_items
- client_config.rs
- .create_writer
- TestTimerState
- koral
- Current implementation support
- LoopProcessingTime
- TestSource
- OutputFileConfigBuilder
- RecoveryClaimMode
- ConfigOption
- ReadableBackchannel<T>
- Fault
- FlinkRuntimeException
- UnescapeRun
- ExclusiveDirError
- FailingU64Serializer
- RecordingVersionSerializer
- DocumentationPolicyTests
- U64Serializer
- NoHandle
- NoTimer
- Timer

## God Nodes (most connected - your core abstractions)
1. `OperatorId` - 208 edges
2. `SinkError` - 197 edges
3. `FileSourceSplit` - 159 edges
4. `CompletableFuture` - 159 edges
5. `ConfigOption` - 157 edges
6. `OperatorError` - 154 edges
7. `Configuration` - 153 edges
8. `SimpleVersionedSerializer` - 140 edges
9. `SourceError` - 133 edges
10. `TopicPartition` - 130 edges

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
- 2-file cycle: `crates/runtime/src/checkpointing/async_checkpoint.rs -> crates/runtime/src/checkpointing/subtask.rs -> crates/runtime/src/checkpointing/async_checkpoint.rs`
- 2-file cycle: `crates/runtime/src/checkpoint/plan.rs -> crates/runtime/src/checkpoint/restore.rs -> crates/runtime/src/checkpoint/plan.rs`
- 2-file cycle: `crates/runtime/src/core/metadata_output_stream.rs -> crates/runtime/src/state/storage.rs -> crates/runtime/src/core/metadata_output_stream.rs`
- 2-file cycle: `crates/runtime/src/state/filesystem.rs -> crates/runtime/src/state/storage.rs -> crates/runtime/src/state/filesystem.rs`

## Communities (338 total, 66 thin omitted)

### Community 0 - "sink_operators.rs"
Cohesion: 0.06
Nodes (66): CollectorError, DuplicateSummary, IncompleteBatch, RetriesExhausted, TooManyCommittables, UnknownCheckpoint, UnknownSubtask, Watermark (+58 more)

### Community 1 - "DynamicTableSource"
Cohesion: 0.03
Nodes (38): BoundedMode, GroupOffsets, Latest, SpecificOffsets, Timestamp, Unbounded, BoundedOptions, StartupMode (+30 more)

### Community 2 - "DataType"
Cohesion: 0.03
Nodes (92): Decoding, offsets_map(), reset_strategy(), kind_of(), kind_short(), NoSinkContext, NoSourceContext, row_text() (+84 more)

### Community 3 - "coordination_recreate_tests.rs"
Cohesion: 0.09
Nodes (28): a_blocking_replay_does_not_block_close(), a_failing_inner_provider_fails_the_job(), a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed(), a_panicking_inner_provider_fails_the_job(), a_panicking_replayed_call_fails_the_job(), a_panicking_reset_fails_the_job(), a_quiesce_that_wins_suppresses_a_later_failure(), a_replayed_checkpoint_callback_can_reenter_the_wrapper() (+20 more)

### Community 4 - "source/tracker.rs"
Cohesion: 0.12
Nodes (10): add_split_assignment(), corrupt(), i32_field(), read_i32(), remove_from_assignment(), SourceCoordinatorSerdeUtils, .CURRENT_VERSION, .VERSION_0 (+2 more)

### Community 6 - "coordinator_tests.rs"
Cohesion: 0.12
Nodes (37): context_assigns_splits_from_the_coordinator_thread(), context_async_error_after_close_does_not_fail_the_job(), context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator(), context_recovers_after_a_panic_while_holding_the_state_lock(), context_registers_readers_and_sends_them_to_the_enumerator(), context_rejects_splits_for_an_unregistered_reader(), context_sends_custom_events_to_a_reader(), context_signal_no_more_splits_sends_the_event() (+29 more)

### Community 7 - "connector-api/src/lib.rs"
Cohesion: 0.06
Nodes (16): AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, CombinedWatermarkStatus, DeferredOutput, IdlenessState, Active, Idle, Unknown (+8 more)

### Community 8 - "source/coordinator.rs"
Cohesion: 0.06
Nodes (12): SubtaskGateway, ContextState, ContextState<S>, CoordinatorState, ErrorHandlingExecutor, FailureSink, SourceCoordinator, SourceCoordinator<S, C, R> (+4 more)

### Community 9 - "broker_sink_fault.rs"
Cohesion: 0.10
Nodes (35): a_broker_restart_between_precommit_and_commit_loses_nothing(), a_commit_while_the_broker_is_down_is_retried(), a_committable_of_a_transaction_that_was_taken_over_fails_with_a_known_reason(), a_restore_aborts_only_the_transactions_after_the_restored_checkpoint(), barrier(), BOOTSTRAP, BROKER, child_commits_and_dies() (+27 more)

### Community 10 - "fetcher_tests.rs"
Cohesion: 0.10
Nodes (6): Reenter, Batch, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split

### Community 11 - "row_data.rs"
Cohesion: 0.05
Nodes (35): as_text(), convert_timestamp(), convert_type(), CsvToRowDataConverters, illegal_argument(), is_boolean(), is_number(), is_string() (+27 more)

### Community 12 - "CheckpointJobVertex"
Cohesion: 0.02
Nodes (54): SourceVertex, SinkVertex, SourceVertex, ChainTask, ChainVertex, a_vertex_with_no_operators_panics_with_an_empty_state_list(), an_all_running_vertex_is_never_checked_against_predecessors(), an_all_to_all_edge_wins_even_when_it_comes_before_a_pointwise_edge_panics() (+46 more)

### Community 13 - "TestSplit"
Cohesion: 0.07
Nodes (17): splits_assignment(), TestSplit, TestSplitSerializer, TestReader, ReaderAction, ScriptedReader, FailingSplitSerializer, ids() (+9 more)

### Community 14 - "connector-files/tests/support/mod.rs"
Cohesion: 0.02
Nodes (36): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, DatastreamWatermark, ReaderInfo, ReaderInfo<S>, SourceSplit, SplitEnumeratorContextExt (+28 more)

### Community 15 - "FileSourceSplit"
Cohesion: 0.04
Nodes (39): SplitSerializer, FileSplitAssigner, FileSplitAssignerProvider, is_local(), is_null_or_whitespace_only(), LocalityAwareSplitAssigner, LocatableSplitChooser, normalize_host_name() (+31 more)

### Community 16 - "flink_ported.rs"
Cohesion: 0.04
Nodes (104): CsvReaderFormat, a_failing_has_next_is_not_ignored_when_parse_errors_are_ignored(), a_null_literal_longer_than_the_encoder_buffer_is_an_io_error(), a_row_for_columns_the_schema_lacks_is_an_io_error(), a_value_of_the_wrong_class_is_a_panic_not_an_io_error(), all_options(), all_options_with(), an_array_without_an_element_separator_is_an_io_error() (+96 more)

### Community 17 - "checkpoint_coordinator.rs"
Cohesion: 0.04
Nodes (130): FailJobCallback, CheckpointPlanCalculator, TestExecutor, TestTimer, a_checkpoint_expires_when_the_canceller_fires(), a_completed_checkpoint_is_stored_before_the_committing_tasks_are_notified(), a_completed_checkpoint_reports_the_store_subsumed_id_to_the_committing_tasks(), a_completed_checkpoint_subsumes_older_pending_checkpoints() (+122 more)

### Community 18 - "sink_support/mod.rs"
Cohesion: 0.02
Nodes (39): cast_to_local_recoverable(), LOCAL_RECOVERABLE_MAGIC_NUMBER, LOCAL_RECOVERABLE_SERIALIZER_VERSION, LocalCommitter, LocalRecoverable, .SERIALIZER_VERSION, LocalRecoverableFsDataOutputStream, LocalRecoverableSerializer (+31 more)

### Community 19 - "WatermarkOutput"
Cohesion: 0.03
Nodes (44): WatermarkOutput, Batch, bounded(), ControlledPermit, ControlledRateLimiter, ControlledRateLimiterStrategy, CustomEvent, DEADLINE (+36 more)

### Community 20 - "provider_tests.rs"
Cohesion: 0.08
Nodes (25): CoordinatorExecutor, CoordinatorExecutorFactory, ScheduledExecutorFactory, CoordinatorServices, job_thread_name_suffix(), MAX_JOB_NAME_IN_THREAD_NAME, ProviderInner, SourceCoordinatorProvider (+17 more)

### Community 21 - "src/factory_util.rs"
Cohesion: 0.03
Nodes (56): ConfigOptions, ResolvedCatalogTable, all_keys(), all_keys_expanded(), Arc<dyn DecodingFormatFactory<I>>, Arc<dyn EncodingFormatFactory<I>>, AsFactory, check_watermark_options() (+48 more)

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "T"
Cohesion: 0.04
Nodes (12): DelegatingConfiguration, R, raw_value_from_option(), ReadableConfigOptions, CheckedFormat, ElementParse, ListConfigOptionBuilder, ParseValue (+4 more)

### Community 24 - "SinkError"
Cohesion: 0.03
Nodes (19): SinkError, RowSerializer, encode_committable(), Writer, ChangeFileWriter, Fixed, ChangeKafkaWriter<IN>, KafkaWriter<IN> (+11 more)

### Community 25 - "source_operator.rs"
Cohesion: 0.11
Nodes (32): a_finished_operator_does_not_transition_to_drained(), a_reader_that_rejects_an_abort_notification_fails_the_operator(), a_split_state_update_failure_is_returned(), add_splits_after_stop_before_first_emit_queues_without_panic(), add_splits_event_reaches_the_reader_and_the_snapshot(), an_unrestored_empty_context_starts_with_no_splits(), availability_ready(), close_delegates_to_the_reader() (+24 more)

### Community 26 - "runner.rs"
Cohesion: 0.06
Nodes (32): parse(), run(), run_until_signalled(), run_with_stop(), RunCommand, stop_on_signals(), USAGE, Engine (+24 more)

### Community 27 - "source/fetcher.rs"
Cohesion: 0.03
Nodes (42): Handover, Producer, Producer<T>, ProducerControl, ErrorHandler, FetcherResult, FetchTask, FetchTask<E> (+34 more)

### Community 28 - "Interface contracts"
Cohesion: 0.11
Nodes (18): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 4. Connectors and the engine, 5. Record formats and connector transport (+10 more)

### Community 29 - "committable.rs"
Cohesion: 0.11
Nodes (15): CHECKPOINT_VERSION, CheckpointEntry, CheckpointEntrySerializer, commit_state_from_ordinal(), COMMITTABLE_COLLECTOR_MAGIC_NUMBER, COMMITTABLE_COLLECTOR_VERSION, CommittableBytesSerializer, read_i32() (+7 more)

### Community 30 - "connector-files/src/lib.rs"
Cohesion: 0.04
Nodes (29): BulkFormatReader, RecordIterator, NO_OFFSET, Closeable, do_with_cleanup_on_exception(), for_each_remaining(), MutableRecordAndPosition, RecordAndPosition (+21 more)

### Community 32 - "factory_interfaces.rs"
Cohesion: 0.03
Nodes (34): KafkaDynamicTableFactory, Registered, Connector, PASSWORD, PATH, path(), SPECIAL, DynamicTableFactory (+26 more)

### Community 33 - "state/filesystem_checkpoint_storage.rs"
Cohesion: 0.03
Nodes (20): FinalizedCheckpointMetadataFile, FsCheckpointMetadataOutputStream, CHECKPOINT_DIR_PREFIX, CHECKPOINT_SHARED_STATE_DIR, CHECKPOINT_TASK_OWNED_STATE_DIR, create_checkpoint_directory(), DEFAULT_FILE_STATE_THRESHOLD, DEFAULT_WRITE_BUFFER_SIZE (+12 more)

### Community 34 - "file_sink_end_to_end.rs"
Cohesion: 0.07
Nodes (57): a_failed_commit_is_finished_by_the_restore_in_one_process(), a_kill_between_the_commit_and_the_notification_publishes_every_row_once(), a_kill_between_the_write_and_the_commit_publishes_every_row_once(), a_kill_in_the_middle_of_a_commit_is_finished_by_the_restore(), assert_killed_by_abort(), assert_published_once_after_a_kill_before_notification(), assert_restored_exactly_once_after_a_kill_before_commit(), child_commit_one_file_then_die() (+49 more)

### Community 35 - "Configuration"
Cohesion: 0.03
Nodes (53): Configuration, FsDataInputStream, ReaderContext, ReaderContext, Charset, Iso8859_1, UsAscii, Utf8 (+45 more)

### Community 36 - "OperatorId"
Cohesion: 0.03
Nodes (43): NoopGateway, SplitSerializer, EventQueue, JobContext, OperatorAccess, OperatorAccessFactory, OperatorGateway, TypedSourceStage (+35 more)

### Community 37 - "FileSystem"
Cohesion: 0.03
Nodes (21): LocalBlockLocation, BlockLocation, FileStatus, FileSystem, LocatedFileStatus, CountingFileSystem, add_splits_for_path_all_dir(), BlockSplittingRecursiveAllDirEnumerator (+13 more)

### Community 38 - "Value"
Cohesion: 0.04
Nodes (42): BulkWriteError, Io, Json, Unchecked, arrow_type(), bulk(), chain(), hex_units() (+34 more)

### Community 39 - "tests/operator_state_backend.rs"
Cohesion: 0.14
Nodes (25): a_short_element_is_accepted_at_restore_and_fails_when_read(), a_write_failure_during_snapshot_leaves_the_backend_usable(), an_offset_into_the_header_region_is_accepted_at_restore_and_fails_lazily_at_get(), checkpointed_function_restores_snapshots_and_receives_listener_notifications(), clear_keeps_the_name_and_snapshots_an_empty_list(), empty_update_on_a_fresh_name_keeps_the_empty_state(), get_returns_a_snapshot_of_the_list(), large_lists_round_trip_their_count_and_order() (+17 more)

### Community 40 - "contracts.rs"
Cohesion: 0.14
Nodes (26): checkpoint(), commit_all(), commit_report(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_counted_and_not_retried(), new_external(), NoContext (+18 more)

### Community 41 - "src/coordination.rs"
Cohesion: 0.06
Nodes (21): ComponentClosingUtils, Context, CoordinatorHandle, DeferrableCoordinator, DeferrableState, DrainGuard, InnerCoordinatorProvider, NamedCall (+13 more)

### Community 42 - "broker_enumerator.rs"
Cohesion: 0.05
Nodes (74): OffsetsInitializer, AdminFactory, as_enum_state(), assert_in_any_order(), Context, counting_admin_factory(), create_enumerator(), create_enumerator_bounded() (+66 more)

### Community 43 - "checkpoint_metadata.rs"
Cohesion: 0.12
Nodes (56): load_checkpoint_metadata(), store_checkpoint_metadata(), a_declared_byte_stream_length_far_larger_than_the_real_buffer_is_rejected_not_aborted(), a_file_state_handle_size_below_negative_one_is_rejected(), a_fully_finished_operator_state_with_coordinator_state_is_rejected(), a_negative_checkpoint_id_is_rejected(), a_negative_master_state_count_is_rejected(), a_non_utf8_file_path_is_rejected_at_store_time() (+48 more)

### Community 44 - "Koral SQL contract"
Cohesion: 0.17
Nodes (12): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+4 more)

### Community 45 - "timestamps.rs"
Cohesion: 0.04
Nodes (37): WatermarkGenerator, AsyncDataOutputToOutput, AsyncDataOutputToOutput<T>, SharedDataOutput, SharedTimestampAssigner, SharedWatermarkOutput, SourceOutputWithWatermarks, SourceOutputWithWatermarks<T> (+29 more)

### Community 46 - "Koral architecture"
Cohesion: 0.17
Nodes (12): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Flink layer map, Koral architecture, Module model (+4 more)

### Community 47 - "OperatorError"
Cohesion: 0.03
Nodes (37): WriterHarness, RegularOperatorChain<OUT, OP>, StreamOperatorWrapper, CommittableMessage, Committable, Summary, CommitterOperator, BoundedOneInput (+29 more)

### Community 48 - "CompletedCheckpointStorageLocation"
Cohesion: 0.03
Nodes (22): CheckpointedStateScope, Exclusive, Shared, CheckpointMetadataOutputStream, CheckpointStateOutputStream, CompletedCheckpointStorageLocation, MemoryBackendCheckpointStorageAccess, MemoryCheckpointStorageLocation (+14 more)

### Community 49 - "source_operator_event_time.rs"
Cohesion: 0.06
Nodes (32): AvailabilityFuture, AvailabilityState, DataInputStatus, EndOfData, EndOfInput, MoreAvailable, NothingAvailable, Stopped (+24 more)

### Community 50 - "Watermark"
Cohesion: 0.02
Nodes (48): Watermark, .MAX_WATERMARK, TestingWatermarkOutput, RecordCollector, RecordCollector, CollectingOutput, per_split_watermarks_behind_source_operator(), run_scenario() (+40 more)

### Community 51 - "CompletedCheckpoint"
Cohesion: 0.02
Nodes (47): CheckpointsCleaner, CleanerState, DEFAULT_PARALLEL_MODE, Checkpoint, CompletedCheckpoint, CompletedCheckpointDiscardObject, DiscardObject, DiscardPhase (+39 more)

### Community 52 - "operator_chain.rs"
Cohesion: 0.06
Nodes (39): RecordWriterOutput, AcknowledgeCheckpointEvent, a_record_flows_head_to_tail_through_the_chaining_outputs(), aborts_notify_tail_to_head(), an_operator_that_is_not_bounded_has_no_end_of_input(), an_operator_that_was_not_initialized_cannot_be_snapshotted(), an_operator_without_state_snapshots_an_empty_state(), build() (+31 more)

### Community 53 - "ExecutionAttemptId"
Cohesion: 0.02
Nodes (35): JOB_ID, JOB_ID, JOB_ID, JobContext, AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint, ExecutionAttemptId (+27 more)

### Community 54 - "README.md"
Cohesion: 0.11
Nodes (15): Koral agent instructions, Decisions, Flow, Not here, Phases and trust, Plan, Accepted, Decisions (+7 more)

### Community 55 - "broker_initializers_subscribers.rs"
Cohesion: 0.10
Nodes (29): ENV, EMPTY_TOPIC3, ENV, env(), partition_set(), PATTERN_TOPIC, retriever(), test_committed_group_offsets_initializer() (+21 more)

### Community 56 - "OperatorStateDistributionMode"
Cohesion: 0.22
Nodes (12): OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION, push_string(), push_u16_len(), read_operator_backend_serialization_proxy_header(), read_string(), read_u16_len(), read_u32(), read_u8() (+4 more)

### Community 57 - "CheckpointException"
Cohesion: 0.08
Nodes (10): CheckpointException, AsyncCheckpointState, Completed, Discarded, Running, OperatorChain, SubtaskCheckpointCoordinator, SubtaskCheckpointCoordinatorImpl (+2 more)

### Community 58 - "LocalFileSystem"
Cohesion: 0.06
Nodes (10): delete_file_or_directory(), LocalDataInputStream, LocalFileStatus, LocalFileSystem, LocalFileSystemFactory, mkdirs_internal(), regular_move_failure(), same_file() (+2 more)

### Community 59 - "FileWriterBucketState"
Cohesion: 0.06
Nodes (18): RowWiseBucketWriter, FileWriterBucket<IN>, FileWriterBucketState, FileWriterBucketStateSerializer, .MAGIC_NUMBER, PendingFileParser, upcast(), base() (+10 more)

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.16
Nodes (20): after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription(), basics_fifo_capacity_and_empty_poll(), cancellation_returns_registration_and_drops_only_unqueued_owned_item(), cancelled_parked_or_signalled_putter_does_not_strand_another(), concurrent_empty_poll_subscription_race_never_loses_a_wake(), concurrent_producers_and_consumers_deliver_every_value_once() (+12 more)

### Community 62 - "Boundedness"
Cohesion: 0.05
Nodes (24): Boundedness, Bounded, ContinuousUnbounded, BYTE_ARRAY_DESERIALIZER, check_deserializer(), DESERIALIZER, KafkaSourceBuilder, KafkaSourceBuilder<OUT> (+16 more)

### Community 63 - "TestProcessingTimeService"
Cohesion: 0.12
Nodes (3): RecordingWatermarkOutput, TestClock, TestProcessingTimeService

### Community 64 - "tests/checkpoint_storage_loader.rs"
Cohesion: 0.14
Nodes (29): config(), ConfigurableMock, configure_file_system_uses_cluster_config(), configure_job_manager_storage(), configure_job_manager_uses_cluster_config(), configured_checkpoint_directories_reject_what_flink_rejects(), custom_application_storage_is_used_or_configured(), default_checkpoint_storage() (+21 more)

### Community 65 - "Flink port strategy"
Cohesion: 0.25
Nodes (8): Flink port strategy, How to port a unit, Next steps, Not ported, on purpose, Rules, The strategy in one paragraph, What deviates from Flink, and why, What exists

### Community 67 - "tests/configuration.rs"
Cohesion: 0.03
Nodes (32): Accessor, Boolean, Bytes, Double, Float, Int, accessor_key(), Long (+24 more)

### Community 68 - "config/mod.rs"
Cohesion: 0.09
Nodes (8): ConfigOption<T>, FormatValue, ListConfigOptionBuilder<E>, OptionBuilder, prefixed_fallback_keys_are_deprecated(), ScalarParse, TypedConfigOptionBuilder, display_list()

### Community 69 - "exactly_once_kafka_writer.rs"
Cohesion: 0.06
Nodes (25): DeliveryGuarantee, AtLeastOnce, ExactlyOnce, None, a_failure_to_open_the_serializer_is_cannot_initialize_schema(), AbortContext, ExactlyOnceKafkaWriter, ExactlyOnceKafkaWriter<IN> (+17 more)

### Community 70 - "kafka_source_end_to_end.rs"
Cohesion: 0.05
Nodes (40): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_record_exactly_once() (+32 more)

### Community 71 - "koral-connector-api"
Cohesion: 0.55
Nodes (11): koral, koral-connector-api, koral-connector-base, koral-connector-files, koral-connector-kafka, koral-format-csv, koral-plan, koral-runtime (+3 more)

### Community 72 - "InputChannelInfo"
Cohesion: 0.07
Nodes (8): CancelCheckpointMarker, InputChannelInfo, InputEvent, Barrier, Cancellation, EndOfPartition, SingleCheckpointBarrierHandler, TestInput

### Community 75 - "Change"
Cohesion: 0.05
Nodes (34): Committer, CommitterInit, Sink, SinkWriter, SinkWriterContext, WriterInit, FileSink<Change>, KafkaSink<Change> (+26 more)

### Community 76 - "tests/factory_util.rs"
Cohesion: 0.06
Nodes (51): create_table_factory_helper(), create_table_context(), create_table_sink(), create_table_sink_with_partition_keys(), create_table_source(), create_table_source_with_config(), identifier(), registry() (+43 more)

### Community 77 - "generator.rs"
Cohesion: 0.11
Nodes (14): Buffered, Bool, Double, Float, Int, Long, Null, Number (+6 more)

### Community 78 - "ReadableConfig"
Cohesion: 0.06
Nodes (61): ReadableConfig, catch(), check_key_format(), Decoding, Encoding, key_decoding_format(), key_encoding_format(), NoSinkContext (+53 more)

### Community 79 - "kafka_sink_builder.rs"
Cohesion: 0.16
Nodes (20): a_prefix_of_64000_bytes_is_accepted(), a_prefix_of_more_than_64000_bytes_is_too_long(), assert_default_keys(), basic_builder(), BYTE_ARRAY_SERIALIZER, config(), DEFAULT_KAFKA_TRANSACTION_TIMEOUT_MS, DEFAULT_KEYS (+12 more)

### Community 80 - "PendingFileRecoverable"
Cohesion: 0.03
Nodes (36): PendingFile, BulkBucketWriter, BulkPartWriter, BulkPartWriterFactory, InProgressFileRecoverable, InProgressFileWriter, PendingFileRecoverable, cast_in_progress() (+28 more)

### Community 81 - "PartFileInfo"
Cohesion: 0.04
Nodes (22): EachChangeRollingPolicy, PartFileInfo, CheckpointRollingPolicy, DEFAULT_INACTIVITY_INTERVAL, DEFAULT_MAX_PART_SIZE, DEFAULT_ROLLOVER_INTERVAL, DefaultRollingPolicy, DefaultRollingPolicy<IN, BucketId> (+14 more)

### Community 82 - "FactoryRegistry"
Cohesion: 0.07
Nodes (16): dyn DecodingFormatFactory<I>, .NAME, dyn EncodingFormatFactory<I>, .NAME, FactoryInterface, .NAME, table_factory_candidates(), FactoryEntry (+8 more)

### Community 83 - "CheckpointBarrier"
Cohesion: 0.10
Nodes (10): AbstractAlignedBarrierHandlerState, BarrierHandlerState, ChannelState, CheckpointableInput, CheckpointableTask, CheckpointBarrier, CollectingBarriers, Controller (+2 more)

### Community 84 - "flink_kafka_internal_producer.rs"
Cohesion: 0.04
Nodes (34): get_transactional_producer(), a_record_times_out_after_two_minutes_unless_the_user_says_otherwise(), ClientError, DEFAULT_MAX_BLOCK_MS, DeliveryCallback, DeliveryFailure, FlinkKafkaInternalProducer, max_block() (+26 more)

### Community 85 - "CsvSchema"
Cohesion: 0.03
Nodes (19): Column, ColumnType, Array, Boolean, Number, NumberOrString, String, StringOrLiteral (+11 more)

### Community 86 - "src/handover.rs"
Cohesion: 0.13
Nodes (11): ActivePut, Availability, Available, Handover<T>, Inner, Lifecycle, ProducerState, PutError (+3 more)

### Community 87 - "src/script.rs"
Cohesion: 0.10
Nodes (16): column_definition(), ColumnDefinition, create_table(), insert_select(), is_reserved(), join(), name(), option_map() (+8 more)

### Community 88 - "checkpoint_plan_calculator.rs"
Cohesion: 0.06
Nodes (51): DistributionPattern, AllToAll, Pointwise, a_failed_fulfill_precondition_does_not_poison_the_plan(), a_finished_task_fails_the_plan_when_after_finish_checkpointing_is_disabled(), a_non_running_task_fails_the_plan_for_every_vertex_kind(), a_non_running_task_fails_the_plan_for_every_vertex_kind_with_the_after_finish_flag_on(), a_panicking_plan_calculation_fails_the_future() (+43 more)

### Community 89 - "CheckpointStorage"
Cohesion: 0.05
Nodes (63): CheckpointStorage, CheckpointStorageAccess, a_restore_with_a_real_holder_resets_the_coordinator_on_its_thread(), CompletedLocation, coordinator_state_handle(), FailingMetadataAccess, FailingMetadataStorage, MetadataFailure (+55 more)

### Community 90 - "TaskStateSnapshot"
Cohesion: 0.06
Nodes (9): TaskStateSnapshot, CheckpointMetaData, AsyncCheckpointRunnable, COMPLETED, DISCARDED, RUNNING, TaskStateManager, is_finished_on_restore() (+1 more)

### Community 91 - "connector-kafka/src/sink/mod.rs"
Cohesion: 0.11
Nodes (30): builder(), ConstantPartitioner, DEFAULT_TOPIC, KafkaRecordSerializationSchemaBuilder, KafkaRecordSerializationSchemaBuilder<IN>, KafkaRecordSerializationSchemaWrapper, KafkaRecordSerializationSchemaWrapper<IN>, serialize() (+22 more)

### Community 92 - "btreemap"
Cohesion: 0.03
Nodes (30): project_schema(), check_kinds(), Encoding, KafkaDynamicSink, ModelTableSink, NoProvider, NoSinkProvider, Plain (+22 more)

### Community 93 - "Parser"
Cohesion: 0.28
Nodes (4): Parser, units_to_string(), UriError, UriResult

### Community 94 - "CheckpointTask"
Cohesion: 0.03
Nodes (28): SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, ChainPlan, ChainPlanCalculator (+20 more)

### Community 95 - "TopicPartition"
Cohesion: 0.05
Nodes (30): Admin, ListOffsetsResultInfo, OffsetSpec, Earliest, ForTimestamp, Latest, get_split_owner(), index_by_partition() (+22 more)

### Community 96 - "flink_sink_differential.rs"
Cohesion: 0.06
Nodes (42): a_name_without_dashes_is_a_string_index_error(), a_subtask_that_is_not_a_number_is_a_number_format_error(), build_transactional_id(), extract_prefix(), extract_subtask_id(), parse_int(), separators(), substring() (+34 more)

### Community 98 - "transaction_coordinator_client.rs"
Cohesion: 0.06
Nodes (51): a_broker_without_end_txn_is_a_failure_that_is_not_retried(), a_busy_coordinator_is_asked_again_until_it_is_done(), a_commit_sends_the_producer_id_and_epoch_of_the_committable(), a_coordinator_lookup_that_is_not_ready_is_asked_again(), a_coordinator_that_stays_busy_is_a_retriable_timeout_after_max_block(), a_negative_producer_id_or_epoch_is_refused_before_anything_is_sent(), an_unreachable_cluster_is_retriable(), API_KEY_API_VERSIONS (+43 more)

### Community 99 - "Connector-base source infrastructure"
Cohesion: 0.25
Nodes (8): API and ownership, Connector-base source infrastructure, Integration gaps, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Test support, Upstream test mapping

### Community 100 - "super"
Cohesion: 0.05
Nodes (35): CheckpointTransaction, orders_by_checkpoint_then_transactional_id(), a_version_one_state_has_only_its_prefix(), collection_to_string(), KafkaWriterState, KafkaWriterStateSerializer, test_state_ser_de(), the_text_of_a_state_is_flinks() (+27 more)

### Community 102 - "checkpoint_pending.rs"
Cohesion: 0.07
Nodes (61): a_failing_metadata_write_stops_the_stream_there(), a_fully_finished_operator_state_rejects_put_state_and_coordinator_state(), a_non_null_subtask_state_is_stored_for_the_subtask(), a_null_subtask_state_leaves_the_operator_stateless(), a_panic_during_the_metadata_write_fails_the_promise(), a_panicking_canceller_does_not_skip_cleanup(), a_plan_without_tasks_is_rejected(), a_relative_handle_pointing_outside_the_checkpoint_dir_is_persisted_absolute() (+53 more)

### Community 103 - "kafka_sink_end_to_end.rs"
Cohesion: 0.05
Nodes (42): a_bounded_job_commits_at_the_end_of_the_input(), a_job_without_a_restore_publishes_every_checkpoint_exactly_once(), a_restore_in_one_process_commits_the_checkpoint_and_aborts_the_rest(), a_second_os_process_after_a_broker_restart_between_the_checkpoint_and_the_restore(), a_second_os_process_after_the_committer_died_after_the_broker_applied_the_commit(), a_second_os_process_after_the_committer_died_before_the_commit_request(), a_second_os_process_commits_the_prepared_checkpoint_and_aborts_the_rest(), a_second_os_process_commits_the_transactions_of_two_outstanding_checkpoints() (+34 more)

### Community 104 - "KafkaPartitionSplit"
Cohesion: 0.05
Nodes (34): SplitSerializer, AssignmentStatus, Assigned, Unassigned, KafkaSourceEnumState, check_no_trailing_bytes(), CURRENT_VERSION, deserialize_version0() (+26 more)

### Community 105 - "duration"
Cohesion: 0.03
Nodes (32): InputStatus, EndOfInput, MoreAvailable, NothingAvailable, ReaderOutput, SourceOutput, SourceReaderContext, RateLimiterStrategy (+24 more)

### Community 106 - "Properties"
Cohesion: 0.06
Nodes (47): KafkaSinkBuilder, KafkaSink, KafkaRecordSerializationSchema, Properties, CONTEXT, BROKER, close_ignores_the_failure_of_the_records_it_aborts(), commit() (+39 more)

### Community 107 - "review_regressions.rs"
Cohesion: 0.08
Nodes (16): SplitsChange, Addition, Removal, SplitsChange<'_, S>, GatedBatch, GatedReader, isolated(), ReentrantReader (+8 more)

### Community 108 - "fetcher_support/mod.rs"
Cohesion: 0.05
Nodes (19): Batch, DEADLINE, Event, Added, Close, Fetch, Paused, Removed (+11 more)

### Community 109 - "initializer.rs"
Cohesion: 0.07
Nodes (19): committed_offsets(), committed_offsets_with(), earliest(), format_partitions(), latest(), LatestOffsetsInitializer, NoStoppingOffsetsInitializer, offsets() (+11 more)

### Community 110 - "connector-files/tests/reader.rs"
Cohesion: 0.13
Nodes (17): Base, FileSourceReader, a_checkpoint_restores_without_loss_or_duplicates(), a_reader_option_that_is_invalid_is_rejected(), a_snapshot_before_any_record_keeps_the_split_without_a_position(), block_on_close(), create_reader(), LINES (+9 more)

### Community 111 - "sink_serializers_differential.rs"
Cohesion: 0.19
Nodes (10): SimpleStringEncoder, CASE_COUNT, CASES, in_progress(), local_recoverable(), optional_path(), pending(), string() (+2 more)

### Community 112 - "Runtime connector coordination"
Cohesion: 0.11
Nodes (17): Aligned checkpoint barriers, Checkpoint coordination, Commit semantics (Flink `CommittableManager`), Committer state, Coordinator contracts, Deliberately not ported, Dependencies, File-system checkpoint storage (+9 more)

### Community 114 - "SourceEvent"
Cohesion: 0.08
Nodes (5): SourceEvent, reader_context_routes_split_requests_and_source_events(), RecordingReaderContext, ReaderContext, SourceEventWrapper

### Community 115 - "broker_split_reader.rs"
Cohesion: 0.13
Nodes (33): COMMITTED_OFFSET, EARLIEST_OFFSET, is_valid_starting_marker(), is_valid_stopping_marker(), LATEST_OFFSET, MIGRATED, NO_STOPPING_OFFSET, verify_initial_offset() (+25 more)

### Community 116 - "reader/split_reader.rs"
Cohesion: 0.05
Nodes (30): CommitOffsetsTask, KafkaSourceFetcherManager, Manager, OffsetCommitter, Readers, client_error(), CLOSED_CONSUMERS, consumption_error() (+22 more)

### Community 117 - "connector-base/tests/reader.rs"
Cohesion: 0.04
Nodes (67): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_fetch_and_close_errors_preserve_first_and_suppressed_failures(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() (+59 more)

### Community 118 - "FsOutputStream"
Cohesion: 0.03
Nodes (11): FsOutputStream, LocalFileOperations, WriteMode, NoOverwrite, Overwrite, CollisionFs, ExistsGuardFs, FailingDeleteFs (+3 more)

### Community 119 - "admin.rs"
Cohesion: 0.10
Nodes (14): admin_client_config(), ADMIN_TIMEOUT, any_cause_is(), client_error(), ClientError, ClientErrorKind, Other, UnknownTopicOrPartition (+6 more)

### Community 120 - "connector-base/src/source/mod.rs"
Cohesion: 0.05
Nodes (21): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+13 more)

### Community 121 - "checkpoint_completed.rs"
Cohesion: 0.06
Nodes (36): can_subsume(), subsume(), a_failed_retry_does_not_discard_operator_state_handles_again(), a_failed_retry_does_not_discard_the_state_handles_again(), BlockingLocation, checkpoint_with(), checkpoint_with_job(), checkpoints_match_compares_ids_and_jobs_in_order() (+28 more)

### Community 122 - "tests/job.rs"
Cohesion: 0.12
Nodes (55): a_failed_run_names_the_last_checkpoint_it_completed(), a_failing_job_exits_nonzero_and_says_why_on_stderr(), a_missing_script_file_exits_nonzero(), a_relative_job_directory_runs_instead_of_panicking(), a_restore_path_that_is_not_a_checkpoint_of_the_job_exits_nonzero(), a_script_file_runs_through_the_engine_and_reports_its_checkpoint(), an_empty_job_directory_exits_nonzero_with_a_configuration_error(), args() (+47 more)

### Community 123 - "OperatorCoordinatorHolder"
Cohesion: 0.07
Nodes (9): BlockedEvent, CoordinatorState, GatewayState, HolderInner, IncompleteFuturesTracker, IncompleteTrackerState, NO_CHECKPOINT_ID, OperatorCoordinatorHolder (+1 more)

### Community 124 - "Output"
Cohesion: 0.07
Nodes (11): BroadcastingOutputCollector, BroadcastingOutputCollector<T>, chained(), ChainingOutput, ChainingOutput<T>, CountingOutput, CountingOutput<T>, ExceptionInChainedOperatorException (+3 more)

### Community 125 - "RunError"
Cohesion: 0.09
Nodes (22): classify(), RunError, Binding, Checkpoint, Commit, Config, Internal, Ownership (+14 more)

### Community 126 - "file_source_end_to_end.rs"
Cohesion: 0.04
Nodes (35): a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_continuous_source_does_not_read_files_it_already_processed_again(), a_job_without_a_restore_reads_every_line_exactly_once(), a_restored_job_reads_every_line_exactly_once(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_line_exactly_once(), CHILD_DIR_ENV_VAR, child_phase_one() (+27 more)

### Community 127 - "tests/file_sink.rs"
Cohesion: 0.05
Nodes (31): BulkBucketWriter<IN, BucketId>, BulkPartWriter<IN, BucketId>, BulkPartWriterFactory<IN>, BulkWriter, BulkWriterFactory, a_bulk_format_sink_flushes_and_finishes_a_file_when_it_closes_it(), a_bulk_part_writer_cannot_be_paused(), a_new_bucket_assigner_is_refused_only_after_a_customized_bucket_factory() (+23 more)

### Community 128 - "KafkaCommittable"
Cohesion: 0.08
Nodes (13): KafkaCommittable, KafkaCommittableSerializer, test_committable_ser_de(), the_layout_is_the_epoch_then_the_producer_id_then_the_id(), ChangeConverter, ChangeKafkaWriter, KafkaSink<IN>, PrecommittingStatefulSinkWriter (+5 more)

### Community 129 - "tests/executor_notifier.rs"
Cohesion: 0.12
Nodes (15): Delivered, ErrorDelivery, flink_basic_result_runs_callable_on_worker_and_handler_on_notify(), flink_exception_in_callable_is_delivered_to_the_handler(), flink_handler_panic_while_handling_a_result_reaches_the_notify_executor(), flink_handler_panic_while_handling_an_error_reaches_the_notify_executor(), flink_periodic_callable_errors_are_delivered_and_later_ticks_continue(), flink_periodic_registration_preserves_initial_delay_and_period() (+7 more)

### Community 130 - "checkpointed_input_gate.rs"
Cohesion: 0.11
Nodes (23): BufferOrEvent, CheckpointedInputGate, InputGate, a_buffer_is_returned_without_reaching_the_handler(), a_cancellation_marker_reaches_the_handler(), a_channel_finished_before_any_checkpoint_shrinks_the_next_targets(), a_finished_gate_never_delivers_later_events(), a_handler_error_propagates_through_the_gate() (+15 more)

### Community 131 - "fs_local.rs"
Cohesion: 0.13
Nodes (17): a_directory_cannot_be_opened_for_reading(), a_directory_status_is_a_directory_without_a_trailing_slash(), a_file_status_describes_the_file(), a_file_uri_and_a_scheme_less_uri_resolve_to_the_local_file_system(), a_missing_file_is_not_found_with_flinks_message(), a_modification_time_before_1970_is_negative(), an_opened_stream_reads_seeks_and_reports_its_position(), block_locations_of_a_foreign_status_are_refused() (+9 more)

### Community 132 - "local_recoverable_writer.rs"
Cohesion: 0.05
Nodes (35): a_commit_whose_unlink_fails_is_completed_by_the_recovery(), cleanup_recoverable_state_never_deletes_the_staging_file(), close_with_no_data_still_commits_an_empty_file(), commit_after_normal_close_publishes_the_written_bytes(), commit_after_persist_includes_data_written_after_persist(), commit_after_recovery_completes_a_commit_interrupted_after_the_link(), commit_after_recovery_errors_on_a_shorter_staging_file(), commit_after_recovery_finishes_an_interrupted_commit() (+27 more)

### Community 133 - "ProcessingTimeService"
Cohesion: 0.07
Nodes (12): ProcessingTimeService, RowsEncoder, F, BucketsBuilder, create_recoverable_writer(), DefaultBulkFormatBuilder<IN>, DefaultRowFormatBuilder<IN>, FileSink<IN> (+4 more)

### Community 134 - "uri.rs"
Cohesion: 0.14
Nodes (18): append_escape(), decode(), define_string(), is_iso_control(), is_space_char(), is_windows_root_dir(), join(), maybe_add_leading_dot() (+10 more)

### Community 135 - "transaction_abort_strategy.rs"
Cohesion: 0.09
Nodes (20): abort_transaction_of_subtask(), abort_transactions_with_prefix(), an_abort_that_fails_fails_the_strategy(), has_known_prefix(), INITIAL_CHECKPOINT_ID, listing_ignores_transactions_of_other_applications(), listing_test_downscale(), listing_test_downscale_with_intermediate_upscale() (+12 more)

### Community 136 - "metadata.rs"
Cohesion: 0.17
Nodes (34): BYTE_STREAM_STATE_HANDLE, decode_modified_utf8(), DeserializationContext, deserialize_coordinator_state(), deserialize_metadata(), deserialize_operator_state(), deserialize_operator_state_handle(), deserialize_properties() (+26 more)

### Community 137 - "TestInProgressFileRecoverable"
Cohesion: 0.14
Nodes (4): InProgressWrapperSerializer, PendingWrapperSerializer, TestInProgressFileRecoverable, TestPendingFileRecoverable

### Community 138 - "tests/sink_writer.rs"
Cohesion: 0.07
Nodes (61): RecoverableWriter, FileCommitter, BulkFormatBuilder, DEFAULT_BUCKET_CHECK_INTERVAL, DefaultBulkFormatBuilder, DefaultRowFormatBuilder, RowFormatBuilder, BucketAssigner (+53 more)

### Community 139 - "CsvRowDataDeserializationSchemaBuilder"
Cohesion: 0.13
Nodes (7): CsvRowDataDeserializationSchemaBuilder, Feature, AllowTrailingComma, EmptyStringAsNull, FailOnMissingColumns, IgnoreTrailingUnmappable, TrimSpaces

### Community 140 - "CheckpointConfig"
Cohesion: 0.07
Nodes (22): check_at_least_minimal(), check_max_concurrent(), check_min_pause(), check_tolerable(), CheckpointConfig, duration_to_millis(), millis_to_duration(), ExternalizedCheckpointRetention (+14 more)

### Community 141 - "StateInputStream"
Cohesion: 0.04
Nodes (10): same_entry(), same_file(), StateInputStream, StdInputStream, StdOutputStream, RecordingFs, ByteStateHandleInputStream, NoopStateInputStream (+2 more)

### Community 142 - "row_arrow.rs"
Cohesion: 0.08
Nodes (20): build(), Column, BigInt, Binary, Boolean, Date, Decimal, Double (+12 more)

### Community 143 - "externalized_snapshot_location.rs"
Cohesion: 0.10
Nodes (23): a_one_letter_scheme_is_a_windows_drive(), append_escape(), build_uri(), build_validates_with_flink_messages(), configured_paths_are_used_only_without_explicit_ones(), decode(), from_local_keeps_the_exact_path(), is_iso_control() (+15 more)

### Community 144 - "subtask_checkpoint_coordinator.rs"
Cohesion: 0.12
Nodes (43): a_chain_abort_error_still_notifies_the_state_manager(), a_chain_completion_error_still_notifies_the_state_manager(), a_deployed_as_finished_runnable_reports_finished_on_restore(), a_deployed_as_finished_runnable_skips_the_operator_loop(), a_stateless_snapshot_is_reported_as_none(), abort_barrier_does_not_lower_the_last_checkpoint_id(), abort_checkpoint_on_barrier_declines_and_broadcasts_marker(), abort_declines_before_aborting_the_chain() (+35 more)

### Community 145 - "config_values.rs"
Cohesion: 0.05
Nodes (5): remove_option_key(), remove_prefix_map(), StoredValue, enum_variants_string(), panic_message()

### Community 146 - "checkpoint_store.rs"
Cohesion: 0.08
Nodes (28): a_closed_cleaner_rejects_new_cleanups(), a_panicking_discard_completes_and_does_not_hang_close(), a_panicking_serial_discard_completes_and_does_not_hang_close(), a_panicking_subsumed_checkpoint_does_not_drop_the_others(), add_returns_the_subsumed_checkpoint_and_runs_post_cleanup(), adding_checkpoints_returns_the_latest(), an_executor_panic_after_the_increment_decrements_and_posts(), checkpoint() (+20 more)

### Community 147 - "checkpoint/mod.rs"
Cohesion: 0.04
Nodes (22): DEFAULT_MAX_QUEUED_REQUESTS, HEADER_MAGIC_NUMBER, METADATA_FORMAT_VERSION, resolve_checkpoint_exclusive_dir(), CheckpointCoordinatorConfiguration, CheckpointCoordinatorConfigurationBuilder, CheckpointRetentionPolicy, NeverRetainAfterTermination (+14 more)

### Community 148 - "CheckpointCoordinator"
Cohesion: 0.03
Nodes (22): CheckpointCoordinator, CoordinatorInner, CoordinatorRestoreBehavior, RestoreIfCheckpointPresent, RestoreOrReset, Skip, CoordinatorSnapshot, INVALID_CHECKPOINT_ID (+14 more)

### Community 149 - "tests/filesystem.rs"
Cohesion: 0.04
Nodes (28): a_create_failure_never_calls_delete_and_leaves_the_directory_alone(), a_failing_close_deletes_exactly_the_created_path_and_fails(), a_failing_sync_fails_close_and_get_handle(), a_write_at_or_above_threshold_flushes_immediately(), a_zero_threshold_always_produces_a_file(), allow_relative_paths_false_produces_an_absolute_file_handle(), an_inline_handles_name_is_the_full_would_be_path(), create_stream_gives_up_after_ten_attempts() (+20 more)

### Community 150 - "CheckpointTriggerRequest"
Cohesion: 0.11
Nodes (12): a_full_non_periodic_queue_rejects_the_new_request_without_completing_it(), a_minimum_pause_drop_is_returned_for_completion(), CheckpointRequestDecider, CheckpointTriggerRequest, decider(), FixedClock, NEXT_REQUEST_SEQUENCE, request() (+4 more)

### Community 151 - "tests/session.rs"
Cohesion: 0.10
Nodes (38): a_column_selected_twice_is_refused_by_the_projection(), a_column_type_the_sink_does_not_have_is_a_schema_mismatch(), a_different_column_count_is_a_schema_mismatch(), a_duplicate_table_name_is_refused(), a_nullable_column_cannot_feed_a_not_null_column(), a_script_becomes_a_source_projection_sink_plan(), a_script_that_fails_leaves_the_catalog_as_it_was(), a_script_with_two_inserts_is_refused() (+30 more)

### Community 152 - "kafka_committer.rs"
Cohesion: 0.10
Nodes (25): TransactionFinished, a_committable_that_cannot_be_read_fails_the_attempt(), a_fenced_request_is_described_for_both_naming_strategies(), Calls, committer(), drain(), EPOCH, KafkaCommitter (+17 more)

### Community 153 - "CsvError"
Cohesion: 0.05
Nodes (34): is_null(), CsvDecoder, finish(), CsvError, Io, Mapping, Parse, Location (+26 more)

### Community 154 - "SavepointRestoreSettings"
Cohesion: 0.07
Nodes (7): RecoveryClaimMode, Claim, NoClaim, SavepointRestoreSettings, explicit(), to_configuration_with_partial_settings(), to_configuration_writes_explicit_values()

### Community 156 - "table_factory.rs"
Cohesion: 0.10
Nodes (41): a_column_the_bridge_cannot_convert_is_refused_when_the_table_is_created(), a_copy_of_a_source_and_a_sink_is_the_same_table(), a_delete_is_refused_by_an_insert_only_sink_before_anything_is_sent(), a_failed_write_poisons_the_writer_for_every_later_call(), a_group_offsets_start_without_a_group_id_is_a_validation_error_not_a_panic(), a_key_prefix_requires_except_key_and_prefixed_fields(), a_minimal_table_becomes_a_source_with_flinks_defaults(), a_pooling_writer_is_creatable_without_transactions() (+33 more)

### Community 157 - "tests/processing_time.rs"
Cohesion: 0.15
Nodes (16): a_callback_can_cancel_its_own_timer(), a_cancelled_timer_never_fires(), a_fixed_delay_timer_reschedules_itself(), a_periodic_timer_at_max_stops_instead_of_spinning(), a_periodic_timer_reschedules_itself(), a_timer_fires_once_at_its_deadline(), callback(), DefaultMethodService (+8 more)

### Community 158 - "JavaError"
Cohesion: 0.07
Nodes (68): GeneratorError, Io, base64_encode(), check_nano_of_day(), civil_from_days(), date_time_exception(), double_to_string(), float_to_string() (+60 more)

### Community 159 - "operator_coordinator_holder.rs"
Cohesion: 0.10
Nodes (33): a_checkpoint_waits_for_pending_events_before_completing(), a_checkpoint_whose_gateways_were_reopened_fails(), a_coordinator_checkpoint_error_fails_the_result(), a_failed_attempt_fails_tracked_events_and_forwards_the_failure(), a_failing_pending_event_fails_the_checkpoint(), a_later_running_attempt_is_announced_to_the_coordinator(), a_partial_gateway_close_panics(), a_regressing_checkpoint_id_fails_the_checkpoint() (+25 more)

### Community 161 - "tests/filesystem_checkpoint_storage.rs"
Cohesion: 0.06
Nodes (19): FsCheckpointStorageAccess, a_directory_pointer_missing_metadata_names_the_file_and_tells_the_caller_to_use_it_directly(), a_relative_pointer_resolves_to_the_qualified_absolute_pointer(), checkpoint_id_zero_and_the_maximum_threshold_are_both_legal(), directory_layout_uses_the_exact_flink_names(), dispose_on_failure_is_idempotent_on_a_missing_directory(), dispose_on_failure_removes_the_whole_checkpoint_directory(), dispose_storage_location_refuses_non_empty_succeeds_once_empty_and_is_idempotent() (+11 more)

### Community 162 - "MemorySize"
Cohesion: 0.08
Nodes (15): decimal_digits(), leading_ascii_digits(), MemorySize, .MAX_VALUE, .ZERO, MemoryUnit, Bytes, GigaBytes (+7 more)

### Community 164 - "koral/tests/support/mod.rs"
Cohesion: 0.05
Nodes (31): decode_committable(), decode_rows(), decode_state(), MAX_RETRIES, PATH, Ping, schema(), sink_schema() (+23 more)

### Community 165 - "CheckpointStorageKind"
Cohesion: 0.10
Nodes (15): CheckpointStorageFactory, CheckpointStorageKind, ConfigurableCustom, Custom, FileSystem, JobManager, CheckpointStorageLoader, ConfigurableCheckpointStorage (+7 more)

### Community 166 - "tests/split.rs"
Cohesion: 0.12
Nodes (34): PendingSplitsCheckpointSerializer, a_checkpoint_prints_its_splits_and_paths(), a_checkpoint_with_a_wrong_magic_number_is_refused(), a_position_of_no_offset_and_zero_records_is_no_position(), a_split_describes_a_region_of_a_file(), a_truncated_checkpoint_is_an_end_of_file(), assert_checkpoints_equal(), assert_splits_equal() (+26 more)

### Community 167 - "broker_source_reader.rs"
Cohesion: 0.14
Nodes (33): Base, KafkaSourceReader, consume_records(), env(), get_split(), get_splits(), Harness, NUM_RECORDS_PER_SPLIT (+25 more)

### Community 168 - "DefaultOperatorStateBackend"
Cohesion: 0.11
Nodes (7): DefaultOperatorStateBackend, RawList, RegisteredStates, SimpleVersionedListState, SimpleVersionedListState<T>, SimpleVersionedListStateIterator, SimpleVersionedListStateIterator<T>

### Community 169 - "aligned_barrier_handler.rs"
Cohesion: 0.11
Nodes (27): a_cancellation_barrier_aborts_the_pending_checkpoint(), a_cancellation_for_a_completed_checkpoint_is_ignored(), a_cancellation_future_carries_the_typed_failure(), a_duplicate_barrier_on_one_channel_does_not_advance_the_alignment(), a_future_for_an_unstarted_checkpoint_panics(), a_late_barrier_for_a_completed_checkpoint_resumes_the_channel(), a_multi_channel_checkpoint_blocks_until_every_barrier_is_aligned(), a_multi_checkpoint_barrier_sequence_triggers_in_order() (+19 more)

### Community 170 - "standardcharsets"
Cohesion: 0.09
Nodes (5): Utf8StringRun, FormatRun, BigDecimalStringRun, DecimalRun, TimestampRun

### Community 171 - "file_source.rs"
Cohesion: 0.04
Nodes (38): TextLineInputFormat, .DEFAULT_CHARSET_NAME, a_bounded_source_assigns_the_files_it_found_and_then_signals_no_more_splits(), a_continuous_source_starts_with_the_files_found_and_discovers_new_ones(), a_file_enumerator_provider_creates_independent_enumerators(), a_reader_needs_a_tokio_runtime(), a_reader_runs_on_the_supplied_runtime(), a_restored_bounded_enumerator_assigns_the_checkpointed_splits() (+30 more)

### Community 172 - "src/session.rs"
Cohesion: 0.18
Nodes (13): Catalog, CatalogTable, DEFAULT_CATALOG, DEFAULT_DATABASE, CreateTemporaryTable, InsertSelect, SelectColumn, Statement (+5 more)

### Community 173 - "broker_fault.rs"
Cohesion: 0.12
Nodes (32): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_completed_checkpoint_commits_its_offsets_to_the_broker(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates() (+24 more)

### Community 174 - "tests.rs"
Cohesion: 0.06
Nodes (29): byte_source_description(), csv_error_to_java(), Bootstrapper, conversion_error(), Encoding, Utf16, Utf32, Utf8 (+21 more)

### Community 175 - "CsvGenerator<W>"
Cohesion: 0.21
Nodes (3): CsvGenerator<W>, Java, units()

### Community 176 - "Clock"
Cohesion: 0.08
Nodes (7): Clock, random_uuid_string(), relative_nanos(), RELATIVE_ORIGIN, SystemClock, clock_processing_time(), FixedClock

### Community 177 - "ChangelogMode"
Cohesion: 0.02
Nodes (129): V1, BindingIdentity, BindingRegistry, BindingRegistryBuilder, capability_mismatch(), check_identity(), ConfigurationFingerprint, ConnectorDefinition (+121 more)

### Community 178 - "committable_serializer.rs"
Cohesion: 0.13
Nodes (32): a_huge_list_count_is_rejected_without_allocating_it(), checkpoint_ids_survive_the_round_trip(), collector_with(), committable(), corrupt_inner_versions_and_fields_are_rejected(), frame(), frame_error(), frame_with_extra() (+24 more)

### Community 179 - "tests/script.rs"
Cohesion: 0.11
Nodes (28): parse_script(), a_clause_that_is_not_looked_at_is_not_dropped(), a_duplicate_option_key_is_refused_by_name(), a_large_table_is_checked_in_linear_time(), a_script_splits_into_its_statements_in_order(), a_syntax_error_names_the_position_not_the_text(), aliases_qualifiers_and_quoted_names(), column() (+20 more)

### Community 180 - "StorageConfigError"
Cohesion: 0.15
Nodes (10): ExternalizedSnapshotLocation, has_windows_drive(), parameter_or_configured(), SnapshotPath, StorageConfigError, DynamicCodeLoading, IllegalArgument, IllegalConfiguration (+2 more)

### Community 181 - "KafkaSourceReader<T>"
Cohesion: 0.08
Nodes (6): CommitState, KafkaSourceReader<T>, KafkaSourceReaderHooks, lock(), Offsets, KafkaPartitionSplitState

### Community 182 - "Uri"
Cohesion: 0.08
Nodes (9): directly_supported_plugins(), dyn FileSystem, FileSystemFactory, compare_ignoring_case(), compare_optional(), compare_utf16(), Uri, CountingFactory (+1 more)

### Community 183 - "fs_write.rs"
Cohesion: 0.15
Nodes (32): a_recoverable_of_another_writer_is_refused(), close_with_no_data(), commit_after_normal_close(), commit_after_persist(), commit_after_recovery(), concurrent_mkdirs(), create_without_overwrite_refuses_an_existing_file(), creating_file_in_current_directory_with_relative_path() (+24 more)

### Community 184 - "sink_serializers.rs"
Cohesion: 0.07
Nodes (25): FileCommitter<IN>, FileSinkCommittable, FileSinkCommittableSerializer, .MAGIC_NUMBER, a_failure_of_the_file_committer_is_returned(), assert_bucket_state_equals(), assert_committable_equals(), cleanup_in_progress_files() (+17 more)

### Community 185 - "DiffGen"
Cohesion: 0.15
Nodes (3): DiffGen, FakeRetriever, Thrower

### Community 187 - "checkpoint_request_decider.rs"
Cohesion: 0.19
Nodes (25): a_forced_request_runs_immediately_even_when_pending_is_full(), a_new_request_is_dropped_when_the_queue_holds_only_user_requests(), a_non_periodic_request_bypasses_the_minimum_pause(), a_periodic_checkpoint_is_dropped_inside_the_minimum_pause(), a_regular_request_is_queued_while_pending_is_full(), a_request_is_queued_while_too_many_checkpoints_are_cleaning(), abort_all_fails_every_queued_request(), an_empty_queue_chooses_nothing() (+17 more)

### Community 188 - "CheckpointFailureReason"
Cohesion: 0.06
Nodes (27): CheckpointFailureReason, .ALL, BlockingOutputExist, ChannelStateSharedStreamException, CheckpointAsyncException, CheckpointCoordinatorShutdown, CheckpointCoordinatorSuspend, CheckpointDeclined (+19 more)

### Community 189 - "tests/metadata_output_stream.rs"
Cohesion: 0.05
Nodes (14): an_empty_stream_still_creates_a_file_and_handle(), constructing_over_an_existing_target_is_rejected(), dropping_without_finalizing_leaves_the_target_absent_and_the_staging_file_in_place(), exclusive_checkpoint_dir_returns_the_constructor_argument(), FailingCloseFs, FailingCloseOutputStream, FirstPosFailsFs, FirstPosFailsOutputStream (+6 more)

### Community 190 - "Path"
Cohesion: 0.10
Nodes (9): DataOutputSerializer, check_path_arg(), has_windows_drive(), io::Error, Path, PathError, resolve(), build_server_uri() (+1 more)

### Community 191 - "ConfigurationUtils"
Cohesion: 0.05
Nodes (18): ConfigurationUtils, GlobalConfiguration, .HIDDEN_CONTENT, .SENSITIVE_KEYS, bool, convert_to_string(), Duration, f32 (+10 more)

### Community 192 - "ProcessingTimeCallback"
Cohesion: 0.12
Nodes (7): ProcessingTimeCallback, TimerHandle, NoClock, Clock, Handle, EmitPeriodicWatermark<T>, CancelSelf

### Community 193 - "process_restart.rs"
Cohesion: 0.05
Nodes (26): OperatorSubtaskState, subtask_state_bytes(), subtask_state_bytes(), operator_subtask_state(), subtask_state_bytes(), a_fresh_set_of_objects_restores_a_real_checkpoint_from_an_explicit_path(), a_second_os_process_restores_a_real_checkpoint_from_an_explicit_path(), CHILD_DIR_ENV_VAR (+18 more)

### Community 194 - "GenericRowData"
Cohesion: 0.02
Nodes (79): RowKind, Delete, Insert, UpdateAfter, UpdateBefore, UnsupportedRowKindByte, ALL, BridgeError (+71 more)

### Community 195 - "checkpoints_load_and_validate.rs"
Cohesion: 0.16
Nodes (27): load_and_validate_checkpoint(), a_byte_flip_and_truncation_sweep_never_panics_with_an_unexpected_message(), a_changed_max_parallelism_is_accepted_when_the_vertex_can_rescale(), a_corrupt_metadata_file_is_a_clean_error_not_a_panic(), a_later_vertex_claiming_the_same_operator_id_overwrites_the_earlier_one(), a_mapped_coordinator_only_state_is_kept(), a_mapped_fully_finished_operator_is_kept_intact(), a_max_parallelism_mismatch_panics() (+19 more)

### Community 196 - "Parser"
Cohesion: 0.28
Nodes (3): Parser, UriError, UriResult

### Community 199 - "arc"
Cohesion: 0.04
Nodes (26): DataInputDeserializer, read_i32(), SimpleVersionedSerialization, SimpleVersionedSerializer, TestStringSerializer, VERSION, BytesSerializer, validate_magic_number() (+18 more)

### Community 200 - "SourceError"
Cohesion: 0.03
Nodes (23): C, Source, SourceError, SourceReader, SplitEnumerator, SplitEnumeratorContext, unsupported_operation(), ContinuousFileSplitEnumerator (+15 more)

### Community 201 - "Harness"
Cohesion: 0.09
Nodes (6): Harness, read_i32(), RecordingGateway, RecordingGateways, SentEvent, TestCheckpointSerializer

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

### Community 207 - "write_operator_backend_serialization_proxy"
Cohesion: 0.22
Nodes (21): read_operator_backend_serialization_proxy(), write_operator_backend_serialization_proxy(), a_duplicate_state_name_is_rejected_on_read(), a_duplicate_state_name_is_rejected_on_write(), a_multibyte_names_length_is_measured_in_bytes(), a_name_longer_than_65535_bytes_is_rejected(), a_non_utf8_name_is_rejected(), a_non_zero_broadcast_state_count_is_rejected() (+13 more)

### Community 208 - "Item"
Cohesion: 0.16
Nodes (21): illegal(), Item, Fraction, Literal, Offset, Optional, Pad, ReducedYear (+13 more)

### Community 210 - "CommitRequest"
Cohesion: 0.09
Nodes (6): CommitRequest, publish(), Accept, AlwaysRetry, RetryAndFail, StateScript

### Community 212 - "CompletableFuture"
Cohesion: 0.05
Nodes (18): all_of(), Callback, CompletableFuture, CompletableFuture<T>, FutureError, CheckpointFailure, Failed, Timeout (+10 more)

### Community 213 - "Broker"
Cohesion: 0.08
Nodes (9): Broker, CONTAINER_LABEL, CONTAINER_PREFIX, free_port(), IMAGE, podman(), podman_ok(), RUN_ENV_VAR (+1 more)

### Community 214 - "source_output.rs"
Cohesion: 0.09
Nodes (15): TimestampAssigner, NoTimestamps, NoTimestamps, Assigner, RecordTimestampAssigner, delegates_watermarks_idleness_and_periodic_emission(), EmitEventTimestamp, events_are_before_watermarks() (+7 more)

### Community 215 - "SqlError"
Cohesion: 0.12
Nodes (14): SqlError, DuplicateColumn, DuplicateOption, DuplicateTable, InvalidOption, MultipleInserts, NoInsert, Plan (+6 more)

### Community 216 - "config/time.rs"
Cohesion: 0.13
Nodes (18): duration_overflow(), NANOS_PER_SECOND, nanos_per_unit(), parse_iso_component(), parse_iso_duration(), parse_iso_number(), parse_iso_total_nanos(), parse_unit() (+10 more)

### Community 217 - "impl_/stream_format_adapter.rs"
Cohesion: 0.16
Nodes (8): get_common_suffixes(), get_decompressor_suffix_for_file_name(), AdapterReader, AdapterReader<T>, BatchTracker, checked_down_cast(), open_stream(), TrackingFsDataInputStream

### Community 218 - "OwnershipError"
Cohesion: 0.09
Nodes (16): OwnershipError, CorruptIdentity, ForeignCheckpoint, GenerationExhausted, Io, MissingPlanRecord, NoCheckpoint, Owned (+8 more)

### Community 220 - "LogicalType"
Cohesion: 0.05
Nodes (36): arrow_type(), chain(), deserialization_matches_flink(), dump(), hex_units(), logical(), normalize(), run() (+28 more)

### Community 221 - "E"
Cohesion: 0.13
Nodes (3): MutableRecordAndPosition<E>, RecordAndPosition<E>, .NO_OFFSET

### Community 222 - "T"
Cohesion: 0.13
Nodes (6): Collector, KafkaValueOnlyDeserializationSchemaWrapper<T>, SourceOutputWrapper<'_, T>, SimpleCollector<T>, RecordingOutput<T>, T

### Community 223 - "OperatorChainDiffGen"
Cohesion: 0.16
Nodes (5): Built, NamedOutput, OperatorChainDiffGen, ThrowingRunnable, UnboundedOp

### Community 224 - "tests/enumerate.rs"
Cohesion: 0.12
Nodes (41): a_custom_file_filter_decides_what_is_enumerated(), a_directory_that_cannot_be_listed_fails_the_enumeration(), a_local_directory_is_enumerated_with_real_metadata(), a_path_that_does_not_exist_is_an_error(), create_enumerator(), enumerate(), Kind, BlockSplitting (+33 more)

### Community 225 - "src/time.rs"
Cohesion: 0.10
Nodes (10): LoopExecutor, LoopTimer, Periodic, Queued, ServiceInner, State, Cancelled, Created (+2 more)

### Community 226 - "flink_differential.rs"
Cohesion: 0.19
Nodes (19): CASES, enumerator_state_errors_match_flink(), flinks_multi_entry_states_deserialize_to_the_same_content(), java_message(), label(), offsets_initializer_validation_matches_flink(), offsets_initializers_match_flink(), partition_change_matches_flink() (+11 more)

### Community 228 - "kafka_passthrough.rs"
Cohesion: 0.15
Nodes (21): DrainedRecord, SharedBroker, BROKER, a_bounded_passthrough_writes_exactly_the_projected_columns_once(), a_job_killed_between_checkpoints_restores_without_loss_or_duplicates(), an_empty_bounded_source_finishes_and_writes_nothing(), assert_exactly(), BROKER (+13 more)

### Community 230 - "DataInputDeserializer<'a>"
Cohesion: 0.20
Nodes (4): DataInputDeserializer<'a>, eof(), HIGH_BIT, invalid()

### Community 231 - "PendingSplitsCheckpoint"
Cohesion: 0.08
Nodes (12): Cursor, Cursor<'a>, length_field(), PendingSplitsCheckpoint, PendingSplitsCheckpoint<SplitT>, PendingSplitsCheckpointSerializer<SplitT>, VERSION, VERSION_1_MAGIC_NUMBER (+4 more)

### Community 234 - "backchannel.rs"
Cohesion: 0.18
Nodes (12): BackchannelFactory, BackchannelImpl, ChannelKey, ChannelState, End, Readable, Writable, OpenEnd (+4 more)

### Community 235 - "World"
Cohesion: 0.07
Nodes (8): Event, Commit, Read, Write, WriterCreated, ModelCommitter, World, WorldState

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
Cohesion: 0.10
Nodes (3): AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent

### Community 240 - "tests/data.rs"
Cohesion: 0.08
Nodes (5): STRING_CASE_COUNT, STRING_CASES, STRINGS, UTF_CASE_COUNT, UTF_CASES

### Community 242 - "org.apache.flink.table.data.RowData"
Cohesion: 0.19
Nodes (3): RowDeStub, RowSerStub, Collector<RowData>

### Community 243 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 244 - "NamedFileSystem"
Cohesion: 0.12
Nodes (4): FileSystemKind, FileSystem, ObjectStore, NamedFileSystem

### Community 245 - "T"
Cohesion: 0.04
Nodes (29): FileRecords, FileRecords<T>, FileSourceRecordEmitter, FileSourceRecordEmitter<T, SplitT>, a_failed_close_keeps_the_reader_for_the_next_fetch(), EmptyFormat, EmptyReader, FileSourceSplitReader (+21 more)

### Community 246 - "BucketAssignerContext"
Cohesion: 0.05
Nodes (18): BasePathBucketAssigner, BasePathBucketAssigner<T>, BucketAssignerContext, BucketIdSerializer, DateTimeBucketAssigner, DEFAULT_FORMAT_STRING, DateTimeFormatter, CASE_COUNT (+10 more)

### Community 247 - "Utf8Reader"
Cohesion: 0.17
Nodes (9): char_desc(), INT_CR, INT_LF, INT_SPACE, is_iso_control(), TOKEN_BUFFER_LEN, conversion_error(), read_java() (+1 more)

### Community 248 - "test_architecture.py"
Cohesion: 0.18
Nodes (3): audit(), check(), FixtureCase

### Community 249 - "gen_ser_cases.py"
Cohesion: 0.29
Nodes (10): Table connector tests, D(), F(), long_text(), main(), opt(), R(), S() (+2 more)

### Community 251 - "sql/src/types.rs"
Cohesion: 0.23
Nodes (4): arrow_type(), decimal(), refuse(), UNBOUNDED

### Community 252 - "splitter.rs"
Cohesion: 0.17
Nodes (15): is_java_whitespace(), consume_in_quotes(), consume_unquoted(), hostile_splitter_inputs_do_not_panic(), process_tokens(), structured_options_splitter_table(), StructuredOptionsSplitter, Token (+7 more)

### Community 255 - "FileSourceReader<T, SplitT>"
Cohesion: 0.16
Nodes (3): FileSourceReader<T, SplitT>, FileSourceReaderHooks, FileSourceSplitState

### Community 256 - "FileWriter<IN>"
Cohesion: 0.13
Nodes (4): BucketerContext, BucketInspection<IN>, FileWriter<IN>, Inner<IN>

### Community 257 - ".get_readable_backchannel"
Cohesion: 0.25
Nodes (12): a_channel_exists_until_both_ends_are_closed_and_a_duplicate_does_not_keep_it(), BackchannelFactory<T>, channels_of_other_subtasks_and_prefixes_are_independent(), factory(), test_basic_send(), test_basic_send_two_threads(), test_duplicate_prefix(), test_poll_before_establish() (+4 more)

### Community 259 - "decode_utf8_like_java"
Cohesion: 0.43
Nodes (4): decode_utf8(), decode_utf8_like_java(), is_not_continuation(), malformed_utf8_is_replaced_as_the_jdk_does()

### Community 260 - "Kafka connector"
Cohesion: 0.15
Nodes (13): Building, Committing a transaction another producer opened, Deviations and deferrals, Flink classes, Kafka connector, Pin, Sink, Sink classes (+5 more)

### Community 261 - "OperatorCoordinator"
Cohesion: 0.11
Nodes (3): OperatorCoordinator, Provider, SourceCoordinatorProvider<R, S, C>

### Community 262 - "StreamStateHandle"
Cohesion: 0.03
Nodes (20): ByteStreamStateHandle, DEFAULT_MAX_STATE_SIZE, MemoryCheckpointOutputStream, MemoryCompletedCheckpointStorageLocation, MemoryMetadataOutputStream, NON_PERSISTENT_EXTERNAL_POINTER, OperatorStateMetaInfo, OperatorStatePartitions (+12 more)

### Community 263 - "fs_path_corpus.rs"
Cohesion: 0.28
Nodes (8): collection_round_trip_property(), list_of_maps_round_trips_or_is_rejected(), CORPUS, CORPUS_INPUTS, describe(), every_corpus_input_matches_the_reference(), outcome(), text()

### Community 264 - "tests/builder.rs"
Cohesion: 0.06
Nodes (60): Utf8, DeserializationSchema, KafkaRecordDeserializationSchema, KafkaValueOnlyDeserializationSchemaWrapper, value_only(), closed_consumers(), live_consumers(), live_readers() (+52 more)

### Community 267 - "unescape_java"
Cohesion: 0.29
Nodes (7): digit16(), illegal_argument(), is_octal(), parse_hex4(), unescape_java(), unescape_java_matches_commons_text(), unhex()

### Community 268 - "State"
Cohesion: 0.18
Nodes (11): State, DocEnd, DocStart, InArray, MissingName, MissingValue, NamedValue, NextEntry (+3 more)

### Community 269 - "tests/job_dir.rs"
Cohesion: 0.18
Nodes (17): a_checkpoint_outside_the_job_directory_cannot_be_judged_and_is_refused(), a_checkpoint_without_published_metadata_or_a_plan_record_is_told_apart_from_a_foreign_one(), a_crashed_writers_temporary_file_is_never_read_as_the_identity(), a_directory_has_one_owner_at_a_time_and_dropping_releases_it(), a_restore_is_judged_against_the_plan_of_the_checkpoint_it_names(), an_exhausted_generation_counter_is_refused(), an_identity_that_does_not_parse_is_refused_and_left_alone(), another_process_cannot_take_a_directory_while_a_process_owns_it() (+9 more)

### Community 271 - "kafka_benchmark.rs"
Cohesion: 0.20
Nodes (12): builtin_engine(), a_sink_that_needs_a_transactional_prefix_is_refused_at_planning(), an_unknown_connector_still_fails_binding(), SCRIPT, the_built_in_engine_binds_a_kafka_passthrough(), end_to_end_latency(), env_number(), micros_now() (+4 more)

### Community 272 - "CheckpointedPosition"
Cohesion: 0.11
Nodes (3): FileSourceSplitState<SplitT>, CheckpointedPosition, .NO_OFFSET

### Community 274 - "signal.rs"
Cohesion: 0.17
Nodes (8): a_second_signal_during_the_final_checkpoint_changes_nothing(), a_sigterm_takes_and_commits_a_final_checkpoint_releases_the_lock_and_exits_cleanly(), CHILD_ENV, Guard, run_child_and_signal(), sigint_stops_the_job_the_same_way(), signal(), wait_for()

### Community 275 - "ordering"
Cohesion: 0.10
Nodes (8): Job, READER, Emitted, RecordingOutput, a_wake_from_another_thread_completes_the_future_before_the_timeout(), block_on_with_timeout(), Flag, Unpark

### Community 277 - "RowWisePartWriter<IN, BucketId>"
Cohesion: 0.20
Nodes (3): RowWiseBucketWriter<IN, BucketId>, RowWisePartWriter<IN, BucketId>, RowWisePartWriterFactory<IN>

### Community 278 - "Connector contracts"
Cohesion: 0.25
Nodes (7): Config utilities, Configuration model, Connector contracts, Data serializers, File systems, Sink writer context and processing time, Source reader context

### Community 279 - "transaction_naming_strategy.rs"
Cohesion: 0.14
Nodes (9): a_producer_that_cannot_be_created_is_the_error(), incrementing_initializes_the_gap_left_by_aborted_checkpoints(), incrementing_requires_a_later_checkpoint(), incrementing_uses_the_next_checkpoint_id(), pooling_takes_the_first_offset_that_is_not_ongoing(), Recorder, recorder(), TransactionNamingStrategyContext (+1 more)

### Community 280 - "File connector"
Cohesion: 0.29
Nodes (6): Deviations and deferrals, File connector, Flink classes, Sink, Sink classes, Tests

### Community 281 - "checkpoint_failure_manager.rs"
Cohesion: 0.26
Nodes (13): callback(), counts_continuous_failures_and_ignores_uncounted_reasons(), failure_message_matches_upstream_text(), ignores_past_checkpoints(), negative_tolerable_failures_panics_with_upstream_text(), one_checkpoint_failure_counts_once(), properties(), savepoint_failures_do_not_count() (+5 more)

### Community 284 - "ConfigError"
Cohesion: 0.06
Nodes (43): ConfigError, ConfigEnum, .VARIANTS, ConfigValue, Map, Scalar, display_map(), escape_element() (+35 more)

### Community 285 - "CSV format"
Cohesion: 0.33
Nodes (5): CSV format, Differences from Flink, Flink classes, How the port is checked, Tests

### Community 286 - "CheckpointFailureManager"
Cohesion: 0.19
Nodes (4): CheckpointFailureManager, EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE, UNKNOWN_CHECKPOINT_ID, UNLIMITED_TOLERABLE_FAILURE_NUMBER

### Community 288 - "Job<T>"
Cohesion: 0.19
Nodes (3): Phase1, Checkpoint, Job<T>

### Community 292 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 293 - "WriteNode"
Cohesion: 0.17
Nodes (11): WriteNode, Array, Binary, Bool, Decimal, Double, Float, Int (+3 more)

### Community 295 - "TernaryBoolean"
Cohesion: 0.21
Nodes (4): TernaryBoolean, False, True, Undefined

### Community 296 - "CommitState"
Cohesion: 0.18
Nodes (7): CommitState, Committed, Failed, Received, Retry, commit_state_ordinal(), RequestSerializer

### Community 298 - "CheckpointFunctionError"
Cohesion: 0.29
Nodes (5): CheckpointFunctionError, CheckpointListener, checkpoint_listener_aborted_defaults_to_a_no_op(), CompleteOnlyListener, CounterFunction

### Community 299 - "WatermarkEmitStrategy"
Cohesion: 0.22
Nodes (5): WATERMARK_EMIT_STRATEGY, WatermarkEmitStrategy, OnEvent, OnPeriodic, .VARIANTS

### Community 308 - "Result"
Cohesion: 0.56
Nodes (3): illegal_surrogate(), Result, Utf8Writer<W>

### Community 310 - ".commit"
Cohesion: 0.28
Nodes (4): attempt_pending_owned(), CheckpointCommittables, CommitReport, StoredRequest

### Community 311 - "checkpoint_options.rs"
Cohesion: 0.16
Nodes (3): describe(), keys_defaults_and_deprecated_keys(), row()

### Community 312 - "format_items"
Cohesion: 0.31
Nodes (6): civil_from_days(), days_from_civil(), format_items(), format_offset(), format_value(), Moment

### Community 313 - "client_config.rs"
Cohesion: 0.42
Nodes (7): java_only_properties_do_not_reach_librdkafka_and_none_becomes_error(), NOT_FOR_LIBRDKAFKA, test_consumer_client_rack_supplier(), test_set_consumer_client_rack_ignores_null_and_empty(), the_client_default_isolation_level_is_read_uncommitted(), to_client_config(), to_consumer_config()

### Community 315 - "TestTimerState"
Cohesion: 0.22
Nodes (7): QueuedTimer, TestProcessingTimeServiceInner, TestTimerHandle, TestTimerState, Cancelled, Created, Done

### Community 316 - "koral"
Cohesion: 0.22
Nodes (8): Benchmark, Job identity and ownership, koral, Not covered, Notes, Registering a connector, The built-in engine, The job

### Community 317 - "Current implementation support"
Cohesion: 0.40
Nodes (5): Additional engine requirements, Current implementation support, Implemented, Kafka client feasibility, SQL runtime requirements

### Community 319 - "TestSource"
Cohesion: 0.08
Nodes (12): context_assigns_splits_from_an_external_thread(), context_rejects_attemptless_events_when_attempts_are_supported(), context_rejects_splits_for_an_unregistered_reader_from_another_thread(), coordinator_close_racing_an_in_flight_action_still_closes_the_enumerator(), EnumeratorState, ManualCoordinatorExecutor, ManualWorkerExecutor, MockSource (+4 more)

### Community 321 - "OutputFileConfigBuilder"
Cohesion: 0.29
Nodes (3): OutputFileConfigBuilder, .DEFAULT_PART_PREFIX, .DEFAULT_PART_SUFFIX

### Community 323 - "ConfigOption"
Cohesion: 0.07
Nodes (54): ConfigOption, config_error(), DELIVERY_GUARANTEE, DeliveryGuaranteeOption, IDENTIFIER, java_parse_int(), java_parse_long(), KEY_FIELDS (+46 more)

### Community 325 - "Fault"
Cohesion: 0.40
Nodes (5): Fault, NoCommitter, None, NoSinkProvider, NoSourceProvider

## Knowledge Gaps
- **547 isolated node(s):** `Bytes`, `KiloBytes`, `MegaBytes`, `GigaBytes`, `TeraBytes` (+542 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 3699 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **66 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Path` connect `Path` to `fs_local.rs`, `local_recoverable_writer.rs`, `StreamStateHandle`, `fs_path_corpus.rs`, `metadata.rs`, `broker_sink_fault.rs`, `tests/sink_writer.rs`, `StateInputStream`, `connector-files/tests/support/mod.rs`, `FileSourceSplit`, `flink_ported.rs`, `externalized_snapshot_location.rs`, `sink_support/mod.rs`, `signal.rs`, `CheckpointCoordinator`, `tests/filesystem.rs`, `checkpoint_storage.rs`, `state/filesystem_checkpoint_storage.rs`, `file_sink_end_to_end.rs`, `Configuration`, `tests/filesystem_checkpoint_storage.rs`, `FileSystem`, `tests/split.rs`, `file_source.rs`, `Uri`, `fs_write.rs`, `sink_serializers.rs`, `LocalFileSystem`, `FileWriterBucketState`, `tests/metadata_output_stream.rs`, `tests/checkpoint_storage_loader.rs`, `process_restart.rs`, `arc`, `SourceError`, `PendingFileRecoverable`, `impl_/stream_format_adapter.rs`, `OwnershipError`, `tests/enumerate.rs`, `kafka_passthrough.rs`, `PendingSplitsCheckpoint`, `tests/assigners.rs`, `fs_path.rs`, `connector-files/tests/reader.rs`, `sink_serializers_differential.rs`, `T`, `tests/job.rs`, `file_source_end_to_end.rs`, `tests/file_sink.rs`?**
  _High betweenness centrality (0.048) - this node is a cross-community bridge._
- **Are the 5 inferred relationships involving `OperatorId` (e.g. with `.operator_id()` and `.operator_id()`) actually correct?**
  _`OperatorId` has 5 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Bytes`, `KiloBytes`, `MegaBytes` to the rest of the system?**
  _547 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `sink_operators.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.05768194070080863 - nodes in this community are weakly interconnected._
- **Why does `SimpleVersionedSerializer` connect `arc` to `KafkaCommittable`, `source/tracker.rs`, `coordinator_tests.rs`, `connector-api/src/lib.rs`, `tests/builder.rs`, `TestInProgressFileRecoverable`, `tests/sink_writer.rs`, `source/coordinator.rs`, `TestSplit`, `FileSourceSplit`, `sink_support/mod.rs`, `source_operator.rs`, `committable.rs`, `factory_interfaces.rs`, `file_sink_end_to_end.rs`, `OperatorId`, `koral/tests/support/mod.rs`, `tests/split.rs`, `tests/operator_state_backend.rs`, `CommitState`, `DefaultOperatorStateBackend`, `source_operator_event_time.rs`, `Watermark`, `committable_serializer.rs`, `operator_chain.rs`, `sink_serializers.rs`, `FileWriterBucketState`, `Boundedness`, `TestSource`, `kafka_source_end_to_end.rs`, `SourceError`, `Harness`, `FailingU64Serializer`, `Change`, `RecordingVersionSerializer`, `U64Serializer`, `PendingFileRecoverable`, `PartFileInfo`, `flink_sink_differential.rs`, `flink_differential.rs`, `super`, `PendingSplitsCheckpoint`, `KafkaPartitionSplit`, `duration`, `ReaderRegistrationEvent`, `T`, `BucketAssignerContext`, `RunError`, `file_source_end_to_end.rs`?**
  _High betweenness centrality (0.028) - this node is a cross-community bridge._
- **Are the 3 inferred relationships involving `CompletableFuture` (e.g. with `.checkpoint_coordinator()` and `.quiesce()`) actually correct?**
  _`CompletableFuture` has 3 INFERRED edges - model-reasoned connections that need verification._
- **Should `DynamicTableSource` be split into smaller, more focused modules?**
  _Cohesion score 0.029421945309795777 - nodes in this community are weakly interconnected._