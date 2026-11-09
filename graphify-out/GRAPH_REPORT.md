# Graph Report - koral  (2026-11-09)

## Corpus Check
- 498 files · ~984,970 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 48 file(s) not represented in the graph (top: (none) 19, .a88d5993-77bc-44ce-880b-9f2a43b59ab4 1, .7c0f2bd7-3078-48e8-9af2-d8773fb949c5 1)

## Summary
- 15309 nodes · 41377 edges · 335 communities (280 shown, 55 thin omitted)
- Extraction: 97% EXTRACTED · 3% INFERRED · 0% AMBIGUOUS · INFERRED: 1385 edges (avg confidence: 0.72)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)
- PlanError
- ReadableConfig
- sink_support/mod.rs
- checkpoint_coordinator.rs
- Configuration
- SourceError
- OperatorError
- WatermarkOutput
- connector-base/src/source/mod.rs
- factory_interfaces.rs
- connector-api/src/lib.rs
- PendingFileRecoverable
- SinkError
- CompletedCheckpoint
- koral/tests/support/mod.rs
- FileSourceSplit
- flink_ported.rs
- FactoryRegistry
- coordinator_tests.rs
- Change
- LocalFileSystem
- ExecutionAttemptId
- TopicPartition
- sink_operators.rs
- connector-files/src/lib.rs
- sink/file_sink.rs
- CompletedCheckpointStorageLocation
- duration
- src/factory_util.rs
- DynamicTableSink
- tests/configuration.rs
- CheckpointTask
- Harness
- source_operator.rs
- OperatorId
- CheckpointCoordinatorConfiguration
- StreamStateHandle
- tests/factory_util.rs
- kafka_source_end_to_end.rs
- PartFileInfo
- broker_enumerator.rs
- Watermark
- filesystem/mod.rs
- JavaError
- CheckpointCoordinator
- source/coordinator.rs
- Override
- checkpoint_pending.rs
- transaction_coordinator_client.rs
- InputChannelInfo
- CsvSchema
- arc
- table/factory.rs
- KafkaPartitionSplit
- JobStatus
- source_operator_event_time.rs
- flink_kafka_internal_producer.rs
- local.rs
- flink_sink_differential.rs
- OperatorSubtaskState
- Executor
- OperatorCoordinatorHolder
- src/coordination.rs
- ConfigError
- config/value.rs
- runner.rs
- connector-base/tests/reader.rs
- record_serialization_schema_builder.rs
- checkpoint_plan_calculator.rs
- kafka_sink_end_to_end.rs
- KafkaWriterState
- file_source.rs
- coordination_recreate_tests.rs
- CollisionFs
- row_data.rs
- restore_vertex
- ConfigOption
- CheckpointTriggerRequest
- Reader
- file_sink_end_to_end.rs
- tests/builder.rs
- checkpoint_completed.rs
- KafkaRecordSerializationSchema
- OptionRef
- TableDiffGen.java
- T
- ChangelogMode
- kafka_source_enumerator.rs
- LogicalType
- TestEnv
- admin.rs
- checkpointed_input_gate.rs
- checkpoint_metadata.rs
- .fixture
- standardcharsets
- Records
- InProgressFileWriter
- tests/job.rs
- broker_fault.rs
- SourceEvent
- BucketAssignerContext
- tests/operator_state_backend.rs
- operator_coordinator_holder.rs
- fs_local.rs
- local_recoverable_writer.rs
- enumerators.rs
- ExecutionState
- checkpoint_store.rs
- OffsetsInitializer
- Value
- TestRecord
- CsvGenerator<W>
- StreamElement
- SplitsAssignment
- exactly_once_kafka_writer.rs
- transaction_abort_strategy.rs
- SinkDiffGen
- CheckpointException
- FutureError
- Broker
- tests/sink_writer.rs
- tests/enumerate.rs
- OperatorEventGateway
- CheckpointConfig
- operator_chain_differential.rs
- StdFileSystem
- TableDiffGen
- table_factory.rs
- subtask_checkpoint_coordinator.rs
- provider_tests.rs
- sink_serializers.rs
- kafka_writer.rs
- config_values.rs
- option.rs
- metadata.rs
- PendingCheckpoint
- src/eventtime.rs
- broker_sink_fault.rs
- committable_serializer.rs
- tests/filesystem.rs
- source_operator_watermarks.rs
- broker_sink_writer.rs
- RunError
- KafkaSourceReader<T>
- connector-kafka/src/sink/mod.rs
- CompletableFuture
- KafkaSourceEnumState
- checkpoint/mod.rs
- row_arrow.rs
- Properties
- contracts.rs
- ProcessingTimeService
- committable.rs
- broker_source_reader.rs
- process_restart.rs
- MemorySize
- review_regressions.rs
- tests/checkpoint_storage_loader.rs
- tests/session.rs
- tests/filesystem_checkpoint_storage.rs
- tests/split.rs
- state/mod.rs
- FsOutputStream
- Handover
- TestingFileSystem
- checkpoints_load_and_validate.rs
- src/script.rs
- types/src/lib.rs
- RecordsWithSplitIds
- format-csv/tests/row_schemas.rs
- aligned_barrier_handler.rs
- CsvParser
- tests/script.rs
- bounded
- KafkaCommittable
- RecordingCoordinatorContext
- OperatorChainDiffGen
- fs_write.rs
- CheckpointedPosition
- kafka_passthrough.rs
- DiffGen
- CsvError
- generator.rs
- CheckpointFailureReason
- RecordingFs
- README.md
- SplitFetcherManager
- tests/stream_format_adapter.rs
- transaction_naming_strategy.rs
- OwnershipError
- connector-files/tests/reader.rs
- Path
- externalized_snapshot_location.rs
- tests/handover.rs
- CheckpointJobVertex
- DefaultOperatorStateBackend
- bootstrap.rs
- ListSplit
- Parser
- uri.rs
- rate_limit.rs
- World
- checkpoint_request_decider.rs
- tests/metadata_output_stream.rs
- BigDecimal
- Parser
- CheckpointStorageKind
- StorageConfigError
- FakeFileSystem
- sql/src/catalog.rs
- ProcessingTimeCallback
- ZoneId
- random
- broker_split_reader.rs
- tests/processing_time.rs
- file_source_end_to_end.rs
- NullListing
- ConfigOption<T>
- tests/data.rs
- CsvRowDataDeserializationSchemaBuilder
- OperatorState
- config/time.rs
- StateInputStream
- CountingFileSystem
- tests/file_sink.rs
- sink_migration.rs
- AbstractId
- FailingMkdirsForPathFs
- Uri
- FileSourceReader<T, SplitT>
- E
- flink_differential.rs
- finished_state_checker.rs
- OperatorCoordinator
- ConfigurationUtils
- Item
- gen_ser_cases.py
- tests/job_dir.rs
- .get
- DataInputDeserializer<'a>
- SplitT
- parser.rs
- tests/serialization_schema.rs
- splitter.rs
- fs_path.rs
- Job
- LocalityAwareSplitAssigner
- pool.rs
- tests/assigners.rs
- Interface contracts
- Field
- Runtime connector coordination
- CheckpointStorageAccess
- TestProcessingTimeService
- SqlError
- kafka_benchmark.rs
- signal.rs
- DataOutputSerializer
- ChainTask
- steps
- test_architecture.py
- Class
- Node
- Utf8Reader
- Class
- TestTask
- LoopProcessingTime
- Run
- FulfillFailureTask
- CountingFileSystem
- sql/src/types.rs
- checkpoint_options.rs
- NodeIterator
- CountingFileSystem
- OperatorAccess
- Charset
- Kafka connector
- object_identifier.rs
- tests.rs
- JobEdge
- FileSystemCheckpointStorage
- TernaryBoolean
- Koral SQL contract
- Koral architecture
- ManualExecutor
- unescape_java
- State
- koral-connector-api
- JobContext
- SourceTask
- CsvRowDataSerializationSchemaBuilder
- CheckLauncherTests
- ConfigEnum
- Connector-base source infrastructure
- format_items
- CollectingOutput<T>
- koral
- ReadableAdapter<'_, C>
- PanickingTask
- .create_writer
- Connector contracts
- FileSourceBuilder<T>
- Flink port strategy
- DocumentationPolicyTests
- File connector
- decoder.rs
- DeserRun
- Contributing
- FlinkRuntimeException
- SignStyle
- FixedClock
- NoHandle
- Timer
- BackchannelFactory<TransactionFinished>
- OpenPart<W>
- ProgressiveState<T>
- koral-connector-conformance

## God Nodes (most connected - your core abstractions)
1. `OperatorId` - 208 edges
2. `SinkError` - 182 edges
3. `FileSourceSplit` - 159 edges
4. `CompletableFuture` - 159 edges
5. `ConfigOption` - 157 edges
6. `OperatorError` - 157 edges
7. `Configuration` - 153 edges
8. `SimpleVersionedSerializer` - 140 edges
9. `SourceError` - 133 edges
10. `TopicPartition` - 130 edges

## Surprising Connections (you probably didn't know these)
- `Registering a connector` --references--> `S()`  [INFERRED]
  crates/koral/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `Tests` --references--> `F()`  [INFERRED]
  crates/connector-files/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
- `How the port is checked` --references--> `S()`  [INFERRED]
  crates/format-csv/README.md → crates/format-csv/tests/fixtures/flink/gen_ser_cases.py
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
- 2-file cycle: `crates/plan/src/binding.rs -> crates/plan/src/error.rs -> crates/plan/src/binding.rs`
- 2-file cycle: `crates/plan/src/binding.rs -> crates/plan/tests/support/mod.rs -> crates/plan/src/binding.rs`
- 2-file cycle: `crates/table-factory/src/factories/factory.rs -> crates/table-factory/src/factories/table.rs -> crates/table-factory/src/factories/factory.rs`
- 2-file cycle: `crates/table-factory/src/factories/table.rs -> crates/table-factory/src/registry.rs -> crates/table-factory/src/factories/table.rs`

## Communities (335 total, 55 thin omitted)

### Community 0 - "PlanError"
Cohesion: 0.02
Nodes (126): ConfigOptions, BindingIdentity, BindingRegistry, BindingRegistryBuilder, capability_mismatch(), check_identity(), ConfigurationFingerprint, ConnectorDefinition (+118 more)

### Community 1 - "ReadableConfig"
Cohesion: 0.03
Nodes (77): ReadableConfig, Fixed, Constant, Context, DynamicKafkaRecordSerializationSchema, FlinkFixedPartitioner, the_fixed_partitioner_gives_each_instance_one_partition(), the_fixed_partitioner_refuses_a_negative_instance_id() (+69 more)

### Community 2 - "sink_support/mod.rs"
Cohesion: 0.02
Nodes (38): cast_to_local_recoverable(), LOCAL_RECOVERABLE_MAGIC_NUMBER, LOCAL_RECOVERABLE_SERIALIZER_VERSION, LocalCommitter, LocalRecoverable, .SERIALIZER_VERSION, LocalRecoverableFsDataOutputStream, LocalRecoverableSerializer (+30 more)

### Community 3 - "checkpoint_coordinator.rs"
Cohesion: 0.04
Nodes (127): CheckpointPlanCalculator, CheckpointStorage, TestExecutor, TestTimer, a_checkpoint_expires_when_the_canceller_fires(), a_completed_checkpoint_is_stored_before_the_committing_tasks_are_notified(), a_completed_checkpoint_reports_the_store_subsumed_id_to_the_committing_tasks(), a_completed_checkpoint_subsumes_older_pending_checkpoints() (+119 more)

### Community 4 - "Configuration"
Cohesion: 0.03
Nodes (46): Configuration, FsDataInputStream, FileSourceRecordEmitter, a_failed_close_keeps_the_reader_for_the_next_fetch(), EmptyFormat, EmptyReader, FileSourceSplitReader, FileSourceSplitReader<T, SplitT> (+38 more)

### Community 5 - "SourceError"
Cohesion: 0.03
Nodes (34): InputStatus, EndOfInput, MoreAvailable, NothingAvailable, Boundedness, Bounded, ContinuousUnbounded, C (+26 more)

### Community 6 - "OperatorError"
Cohesion: 0.03
Nodes (52): CommitterHarness, WriterHarness, chained(), ExceptionInChainedOperatorException, CommittableMessage, Committable, Summary, CommitterOperator (+44 more)

### Community 7 - "WatermarkOutput"
Cohesion: 0.03
Nodes (44): AscendingTimestampsWatermarks<T>, BoundedOutOfOrdernessWatermarks<T>, WatermarkGenerator, WatermarkOutput, AsyncDataOutputToOutput, AsyncDataOutputToOutput<T>, SharedDataOutput, SharedTimestampAssigner (+36 more)

### Community 8 - "connector-base/src/source/mod.rs"
Cohesion: 0.04
Nodes (29): ReaderOutput, SourceOutput, FetcherErrors, SingleThreadFetcherManager, RateLimiterStrategy, EofSourceOutput, EofSourceOutput<T, S, SplitStateT, H>, fetcher_errors() (+21 more)

### Community 9 - "factory_interfaces.rs"
Cohesion: 0.02
Nodes (53): BoundedMode, GroupOffsets, Latest, SpecificOffsets, Timestamp, Unbounded, BoundedOptions, StartupMode (+45 more)

### Community 10 - "connector-api/src/lib.rs"
Cohesion: 0.03
Nodes (33): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, DatastreamWatermark, ReaderInfo, SourceSplit, SplitEnumeratorContextExt, DefaultsEnumeratorContext (+25 more)

### Community 11 - "PendingFileRecoverable"
Cohesion: 0.03
Nodes (40): DataInputDeserializer, FileSinkCommittableSerializer, .MAGIC_NUMBER, validate_magic_number(), PendingFile, InProgressFileRecoverable, PendingFileRecoverable, cast_in_progress() (+32 more)

### Community 12 - "SinkError"
Cohesion: 0.03
Nodes (39): CommitRequest, Committer, CommitterInit, Sink, SinkError, SinkWriter, SinkWriterContext, WriterInit (+31 more)

### Community 13 - "CompletedCheckpoint"
Cohesion: 0.03
Nodes (19): CheckpointsCleaner, CleanerState, DEFAULT_PARALLEL_MODE, Checkpoint, CompletedCheckpoint, CompletedCheckpointDiscardObject, DiscardObject, DiscardPhase (+11 more)

### Community 14 - "koral/tests/support/mod.rs"
Cohesion: 0.04
Nodes (68): BridgeError, change_of_row(), check_topic_hashes(), OffsetIdentity, RecordIdentity, RecordIdentityMapper, rows_of_change(), topic_hash() (+60 more)

### Community 15 - "FileSourceSplit"
Cohesion: 0.03
Nodes (23): FileStatus, FileSystem, SplitSerializer, SimpleSplitAssigner, add_splits_for_path_all_dir(), BlockSplittingRecursiveAllDirEnumerator, BlockSplittingRecursiveEnumerator, DefaultFileFilter (+15 more)

### Community 16 - "flink_ported.rs"
Cohesion: 0.04
Nodes (103): a_failing_has_next_is_not_ignored_when_parse_errors_are_ignored(), a_null_literal_longer_than_the_encoder_buffer_is_an_io_error(), a_row_for_columns_the_schema_lacks_is_an_io_error(), a_value_of_the_wrong_class_is_a_panic_not_an_io_error(), all_options(), all_options_with(), an_array_without_an_element_separator_is_an_io_error(), any_cause_has_message() (+95 more)

### Community 17 - "FactoryRegistry"
Cohesion: 0.03
Nodes (33): Registered, FNV_OFFSET, ResolvedCatalogTable, DynamicTableFactory, DynamicTableSinkFactory, DynamicTableSourceFactory, create_dynamic_table_sink(), create_dynamic_table_source() (+25 more)

### Community 18 - "coordinator_tests.rs"
Cohesion: 0.05
Nodes (53): context_assigns_splits_from_an_external_thread(), context_assigns_splits_from_the_coordinator_thread(), context_async_error_after_close_does_not_fail_the_job(), context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator(), context_recovers_after_a_panic_while_holding_the_state_lock(), context_registers_readers_and_sends_them_to_the_enumerator(), context_rejects_attemptless_events_when_attempts_are_supported(), context_rejects_splits_for_an_unregistered_reader() (+45 more)

### Community 19 - "Change"
Cohesion: 0.04
Nodes (38): RowSerializer, BytesSerializer, EdgeAdapter, ProjectionOperator, build_downstream(), COMMIT_RETRIES, Downstream, RecordTimestamps (+30 more)

### Community 20 - "LocalFileSystem"
Cohesion: 0.03
Nodes (23): LocalFileSystem, FinalizedCheckpointMetadataFile, FsCheckpointMetadataOutputStream, CHECKPOINT_DIR_PREFIX, CHECKPOINT_SHARED_STATE_DIR, CHECKPOINT_TASK_OWNED_STATE_DIR, create_checkpoint_directory(), DEFAULT_FILE_STATE_THRESHOLD (+15 more)

### Community 21 - "ExecutionAttemptId"
Cohesion: 0.02
Nodes (21): JOB_ID, JOB_ID, JOB_ID, JobContext, AcknowledgeCheckpoint, CheckpointResponder, DeclineCheckpoint, ExecutionAttemptId (+13 more)

### Community 22 - "TopicPartition"
Cohesion: 0.05
Nodes (32): PartitionOffsetsRetriever, PartitionOffsetsRetrieverImpl, client_error(), CLOSED_CONSUMERS, consumption_error(), DEFAULT_MAX_POLL_RECORDS, io_error(), is_transient() (+24 more)

### Community 23 - "sink_operators.rs"
Cohesion: 0.06
Nodes (66): CollectorError, DuplicateSummary, IncompleteBatch, RetriesExhausted, TooManyCommittables, UnknownCheckpoint, UnknownSubtask, Watermark (+58 more)

### Community 24 - "connector-files/src/lib.rs"
Cohesion: 0.04
Nodes (31): get_common_suffixes(), get_decompressor_suffix_for_file_name(), FileRecords, FileRecords<T>, RecordIterator, NO_OFFSET, do_with_cleanup_on_exception(), for_each_remaining() (+23 more)

### Community 25 - "sink/file_sink.rs"
Cohesion: 0.05
Nodes (26): FileCommitter, BulkFormatBuilder, DEFAULT_BUCKET_CHECK_INTERVAL, DefaultBulkFormatBuilder, DefaultRowFormatBuilder, FlinkRuntimeException, RowFormatBuilder, BucketAssigner (+18 more)

### Community 26 - "CompletedCheckpointStorageLocation"
Cohesion: 0.03
Nodes (25): CheckpointedStateScope, Exclusive, Shared, CheckpointMetadataOutputStream, CheckpointStateOutputStream, CompletedCheckpointStorageLocation, DEFAULT_MAX_STATE_SIZE, MemoryBackendCheckpointStorageAccess (+17 more)

### Community 27 - "duration"
Cohesion: 0.03
Nodes (21): FetcherResult, FinishedHook, Inner, RecordsProcessed, SynchronizationBatch, ControlledPermit, CustomEvent, DEADLINE (+13 more)

### Community 28 - "src/factory_util.rs"
Cohesion: 0.03
Nodes (57): all_keys(), all_keys_expanded(), Arc<dyn DecodingFormatFactory<I>>, Arc<dyn EncodingFormatFactory<I>>, AsFactory, check_watermark_options(), CONNECTOR, deprecated_keys() (+49 more)

### Community 29 - "DynamicTableSink"
Cohesion: 0.03
Nodes (35): project_schema(), check_kinds(), Encoding, KafkaDynamicSink, ModelTableSink, NoProvider, NoSinkProvider, Plain (+27 more)

### Community 30 - "tests/configuration.rs"
Cohesion: 0.02
Nodes (40): Accessor, Boolean, Bytes, Double, Float, Int, accessor_key(), Long (+32 more)

### Community 31 - "CheckpointTask"
Cohesion: 0.04
Nodes (25): SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, SinglePlan, SinglePlanCalculator, ChainPlan, calculate() (+17 more)

### Community 32 - "Harness"
Cohesion: 0.04
Nodes (24): Batch, bounded(), ControlledRateLimiter, ControlledRateLimiterStrategy, Event, Added, Close, Fetch (+16 more)

### Community 33 - "source_operator.rs"
Cohesion: 0.05
Nodes (48): MockSplitEnumerator, splits_assignment(), TestSplit, TestSplitSerializer, TestReader, a_finished_operator_does_not_transition_to_drained(), a_reader_that_rejects_an_abort_notification_fails_the_operator(), a_split_state_update_failure_is_returned() (+40 more)

### Community 34 - "OperatorId"
Cohesion: 0.03
Nodes (26): SourceVertex, SinkVertex, SourceVertex, ChainVertex, COMMITTER_OPERATOR, PROJECTION_OPERATOR, SOURCE_OPERATOR, WRITER_OPERATOR (+18 more)

### Community 35 - "CheckpointCoordinatorConfiguration"
Cohesion: 0.03
Nodes (24): CheckpointCoordinatorConfiguration, CheckpointCoordinatorConfigurationBuilder, CheckpointRetentionPolicy, NeverRetainAfterTermination, RetainOnCancellation, RetainOnFailure, CheckpointType, .CHECKPOINT (+16 more)

### Community 36 - "StreamStateHandle"
Cohesion: 0.03
Nodes (14): ByteStreamStateHandle, MemoryCompletedCheckpointStorageLocation, OperatorStateMetaInfo, OperatorStatePartitions, OperatorStreamStateHandle, PhysicalStateHandleId, random_handle_name(), StreamStateHandle (+6 more)

### Community 37 - "tests/factory_util.rs"
Cohesion: 0.05
Nodes (58): DataType, create_table_factory_helper(), create_table_context(), create_table_sink(), create_table_sink_with_partition_keys(), create_table_source(), create_table_source_with_config(), identifier() (+50 more)

### Community 38 - "kafka_source_end_to_end.rs"
Cohesion: 0.04
Nodes (42): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_record_exactly_once() (+34 more)

### Community 39 - "PartFileInfo"
Cohesion: 0.04
Nodes (26): EachChangeRollingPolicy, PartFileInfo, CheckpointRollingPolicy, DEFAULT_INACTIVITY_INTERVAL, DEFAULT_MAX_PART_SIZE, DEFAULT_ROLLOVER_INTERVAL, DefaultRollingPolicy, DefaultRollingPolicy<IN, BucketId> (+18 more)

### Community 40 - "broker_enumerator.rs"
Cohesion: 0.07
Nodes (70): AdminFactory, as_enum_state(), assert_in_any_order(), Context, counting_admin_factory(), create_enumerator(), create_enumerator_bounded(), create_enumerator_full() (+62 more)

### Community 41 - "Watermark"
Cohesion: 0.03
Nodes (33): TimestampAssigner, Watermark, .MAX_WATERMARK, Object, TestingWatermarkOutput, RecordCollector, RecordCollector, Emitted (+25 more)

### Community 42 - "filesystem/mod.rs"
Cohesion: 0.05
Nodes (29): BulkBucketWriter, BulkBucketWriter<IN, BucketId>, BulkPartWriter, BulkPartWriter<IN, BucketId>, BulkPartWriterFactory, BulkPartWriterFactory<IN>, BulkWriter, BulkWriterFactory (+21 more)

### Community 43 - "JavaError"
Cohesion: 0.06
Nodes (67): base64_encode(), check_nano_of_day(), civil_from_days(), date_time_exception(), double_to_string(), float_to_string(), formatting_matches_java(), iso_local_date() (+59 more)

### Community 44 - "CheckpointCoordinator"
Cohesion: 0.05
Nodes (11): CheckpointCoordinator, CoordinatorInner, CoordinatorRestoreBehavior, RestoreIfCheckpointPresent, RestoreOrReset, Skip, CoordinatorSnapshot, INVALID_CHECKPOINT_ID (+3 more)

### Community 45 - "source/coordinator.rs"
Cohesion: 0.06
Nodes (10): ContextState, ContextState<S>, CoordinatorState, ErrorHandlingExecutor, FailureSink, SourceCoordinator, SourceCoordinator<S, C, R>, SourceCoordinatorContext (+2 more)

### Community 46 - "Override"
Cohesion: 0.05
Nodes (4): Boom, CollectingInput, Op, PlainOp

### Community 47 - "checkpoint_pending.rs"
Cohesion: 0.07
Nodes (63): InlineExecutor, a_failing_metadata_write_stops_the_stream_there(), a_fully_finished_operator_state_rejects_put_state_and_coordinator_state(), a_non_null_subtask_state_is_stored_for_the_subtask(), a_null_subtask_state_leaves_the_operator_stateless(), a_panic_during_the_metadata_write_fails_the_promise(), a_panicking_canceller_does_not_skip_cleanup(), a_plan_without_tasks_is_rejected() (+55 more)

### Community 48 - "transaction_coordinator_client.rs"
Cohesion: 0.06
Nodes (52): TransactionCoordinatorClient, a_broker_without_end_txn_is_a_failure_that_is_not_retried(), a_busy_coordinator_is_asked_again_until_it_is_done(), a_commit_sends_the_producer_id_and_epoch_of_the_committable(), a_coordinator_lookup_that_is_not_ready_is_asked_again(), a_coordinator_that_stays_busy_is_a_retriable_timeout_after_max_block(), a_negative_producer_id_or_epoch_is_refused_before_anything_is_sent(), an_unreachable_cluster_is_retriable() (+44 more)

### Community 49 - "InputChannelInfo"
Cohesion: 0.06
Nodes (13): AbstractAlignedBarrierHandlerState, BarrierHandlerState, ChannelState, CheckpointableInput, CheckpointableTask, CheckpointBarrier, CollectingBarriers, Controller (+5 more)

### Community 50 - "CsvSchema"
Cohesion: 0.03
Nodes (18): Column, ColumnType, Array, Boolean, Number, NumberOrString, String, StringOrLiteral (+10 more)

### Community 51 - "arc"
Cohesion: 0.05
Nodes (20): read_i32(), SimpleVersionedSerialization, SimpleVersionedSerializer, TestStringSerializer, VERSION, Cursor, length_field(), PendingSplitsCheckpointSerializer (+12 more)

### Community 52 - "table/factory.rs"
Cohesion: 0.06
Nodes (55): catch(), check_key_format(), Decoding, Encoding, key_decoding_format(), key_encoding_format(), NoSinkContext, NoSourceContext (+47 more)

### Community 53 - "KafkaPartitionSplit"
Cohesion: 0.05
Nodes (43): SplitSerializer, as_set(), construct_topic_splits(), get_assignment_status(), NUM_PARTITIONS_PER_TOPIC, NUM_READERS, test_backward_compatibility(), test_enum_state_serde() (+35 more)

### Community 54 - "JobStatus"
Cohesion: 0.03
Nodes (21): CheckpointIdCounter, INITIAL_CHECKPOINT_ID, StandaloneCheckpointIdCounter, JobStatus, Canceled, Cancelling, Created, Failed (+13 more)

### Community 55 - "source_operator_event_time.rs"
Cohesion: 0.05
Nodes (39): AvailabilityFuture, AvailabilityState, DataInputStatus, EndOfData, EndOfInput, MoreAvailable, NothingAvailable, Stopped (+31 more)

### Community 56 - "flink_kafka_internal_producer.rs"
Cohesion: 0.05
Nodes (23): get_transactional_producer(), a_record_times_out_after_two_minutes_unless_the_user_says_otherwise(), ClientError, DEFAULT_MAX_BLOCK_MS, DeliveryCallback, DeliveryFailure, FlinkKafkaInternalProducer, NEXT_IDENTITY (+15 more)

### Community 57 - "local.rs"
Cohesion: 0.04
Nodes (15): delete_file_or_directory(), LocalBlockLocation, LocalDataInputStream, LocalFileStatus, LocalFileSystemFactory, mkdirs_internal(), regular_move_failure(), same_file() (+7 more)

### Community 58 - "flink_sink_differential.rs"
Cohesion: 0.05
Nodes (44): a_name_without_dashes_is_a_string_index_error(), a_subtask_that_is_not_a_number_is_a_number_format_error(), build_transactional_id(), extract_prefix(), extract_subtask_id(), parse_int(), separators(), substring() (+36 more)

### Community 59 - "OperatorSubtaskState"
Cohesion: 0.04
Nodes (21): OperatorSubtaskState, TaskStateSnapshot, CheckpointMetaData, AsyncCheckpointRunnable, AsyncCheckpointState, Completed, Discarded, Running (+13 more)

### Community 60 - "Executor"
Cohesion: 0.05
Nodes (30): ManualExecutor, LoopExecutor, LoopTimer, Periodic, Queued, ServiceInner, State, Cancelled (+22 more)

### Community 61 - "OperatorCoordinatorHolder"
Cohesion: 0.06
Nodes (12): AcknowledgeCheckpointEvent, CoordinatorState, GatewayState, HolderInner, IncompleteFuturesTracker, IncompleteTrackerState, NO_CHECKPOINT_ID, OperatorCoordinatorHolder (+4 more)

### Community 62 - "src/coordination.rs"
Cohesion: 0.07
Nodes (20): ComponentClosingUtils, Context, CoordinatorHandle, DeferrableCoordinator, DeferrableState, DrainGuard, InnerCoordinatorProvider, NamedCall (+12 more)

### Community 63 - "ConfigError"
Cohesion: 0.04
Nodes (9): DelegatingConfiguration, R, raw_value_from_option(), ReadableConfigOptions, ConfigError, AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, T (+1 more)

### Community 64 - "config/value.rs"
Cohesion: 0.04
Nodes (48): java_trim(), bool, ConfigValue, Map, Scalar, display_map(), Duration, escape_element() (+40 more)

### Community 65 - "runner.rs"
Cohesion: 0.06
Nodes (31): parse(), run(), run_until_signalled(), run_with_stop(), RunCommand, stop_on_signals(), USAGE, Engine (+23 more)

### Community 66 - "connector-base/tests/reader.rs"
Cohesion: 0.06
Nodes (46): values(), EndOfStreamAt, Fence, FirstPoll, FirstPoll<F>, flink_add_split_to_existing_fetcher(), flink_add_splits_initializes_state_and_hands_to_manager(), flink_all_fetchers_shutdown_with_leftover_queue_element_reports_more_available() (+38 more)

### Community 67 - "record_serialization_schema_builder.rs"
Cohesion: 0.08
Nodes (33): Fixed, builder(), ConstantPartitioner, DEFAULT_TOPIC, KafkaRecordSerializationSchemaBuilder, KafkaRecordSerializationSchemaBuilder<IN>, KafkaRecordSerializationSchemaWrapper, KafkaRecordSerializationSchemaWrapper<IN> (+25 more)

### Community 68 - "checkpoint_plan_calculator.rs"
Cohesion: 0.07
Nodes (48): a_failed_fulfill_precondition_does_not_poison_the_plan(), a_finished_task_fails_the_plan_when_after_finish_checkpointing_is_disabled(), a_non_running_task_fails_the_plan_for_every_vertex_kind(), a_non_running_task_fails_the_plan_for_every_vertex_kind_with_the_after_finish_flag_on(), a_panicking_plan_calculation_fails_the_future(), a_pointwise_edge_with_divisible_deficient_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_divisible_excess_producer_parallelism_triggers_by_range(), a_pointwise_edge_with_excess_producer_parallelism_distinguishes_floor_from_ceiling_ranges() (+40 more)

### Community 69 - "kafka_sink_end_to_end.rs"
Cohesion: 0.06
Nodes (42): a_bounded_job_commits_at_the_end_of_the_input(), a_job_without_a_restore_publishes_every_checkpoint_exactly_once(), a_restore_in_one_process_commits_the_checkpoint_and_aborts_the_rest(), a_second_os_process_after_a_broker_restart_between_the_checkpoint_and_the_restore(), a_second_os_process_after_the_committer_died_after_the_broker_applied_the_commit(), a_second_os_process_after_the_committer_died_before_the_commit_request(), a_second_os_process_commits_the_prepared_checkpoint_and_aborts_the_rest(), a_second_os_process_commits_the_transactions_of_two_outstanding_checkpoints() (+34 more)

### Community 70 - "KafkaWriterState"
Cohesion: 0.05
Nodes (34): CheckpointTransaction, orders_by_checkpoint_then_transactional_id(), a_version_one_state_has_only_its_prefix(), collection_to_string(), KafkaWriterState, KafkaWriterStateSerializer, test_state_ser_de(), the_text_of_a_state_is_flinks() (+26 more)

### Community 71 - "file_source.rs"
Cohesion: 0.05
Nodes (40): TextLineInputFormat, .DEFAULT_CHARSET_NAME, a_bounded_source_assigns_the_files_it_found_and_then_signals_no_more_splits(), a_continuous_source_starts_with_the_files_found_and_discovers_new_ones(), a_file_enumerator_provider_creates_independent_enumerators(), a_reader_needs_a_tokio_runtime(), a_reader_runs_on_the_supplied_runtime(), a_restored_bounded_enumerator_assigns_the_checkpointed_splits() (+32 more)

### Community 72 - "coordination_recreate_tests.rs"
Cohesion: 0.09
Nodes (28): a_blocking_replay_does_not_block_close(), a_failing_inner_provider_fails_the_job(), a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed(), a_panicking_inner_provider_fails_the_job(), a_panicking_replayed_call_fails_the_job(), a_panicking_reset_fails_the_job(), a_quiesce_that_wins_suppresses_a_later_failure(), a_replayed_checkpoint_callback_can_reenter_the_wrapper() (+20 more)

### Community 73 - "CollisionFs"
Cohesion: 0.05
Nodes (6): CollisionFs, ExistsGuardFs, FailingDeleteFs, FailingMoveFs, NeverExistsFs, RecordingArgsFs

### Community 74 - "row_data.rs"
Cohesion: 0.04
Nodes (38): convert_row_type(), convert_type(), CsvToRowDataConverters, illegal_argument(), is_boolean(), is_null(), is_number(), is_string() (+30 more)

### Community 75 - "restore_vertex"
Cohesion: 0.09
Nodes (54): a_restore_with_a_real_holder_resets_the_coordinator_on_its_thread(), CompletedLocation, coordinator_state_handle(), FailingMetadataAccess, restore_checkpoint(), restore_coordinator(), restore_coordinator_full(), restore_coordinator_with() (+46 more)

### Community 76 - "ConfigOption"
Cohesion: 0.08
Nodes (49): ConfigOption, ALLOW_UNALIGNED_SOURCE_SPLITS, ELEMENT_QUEUE_CAPACITY, SOURCE_READER_CLOSE_TIMEOUT, SourceReaderOptions, config_error(), DELIVERY_GUARANTEE, IDENTIFIER (+41 more)

### Community 77 - "CheckpointTriggerRequest"
Cohesion: 0.07
Nodes (17): Clock, random_uuid_string(), relative_nanos(), RELATIVE_ORIGIN, SystemClock, a_full_non_periodic_queue_rejects_the_new_request_without_completing_it(), a_minimum_pause_drop_is_returned_for_completion(), CheckpointRequestDecider (+9 more)

### Community 78 - "Reader"
Cohesion: 0.05
Nodes (18): SplitFetcher, Batch, Event, Added, Close, Fetch, Paused, Removed (+10 more)

### Community 79 - "file_sink_end_to_end.rs"
Cohesion: 0.08
Nodes (55): a_failed_commit_is_finished_by_the_restore_in_one_process(), a_kill_between_the_commit_and_the_notification_publishes_every_row_once(), a_kill_between_the_write_and_the_commit_publishes_every_row_once(), a_kill_in_the_middle_of_a_commit_is_finished_by_the_restore(), assert_killed_by_abort(), assert_published_once_after_a_kill_before_notification(), assert_restored_exactly_once_after_a_kill_before_commit(), child_commit_one_file_then_die() (+47 more)

### Community 80 - "tests/builder.rs"
Cohesion: 0.06
Nodes (41): Utf8, Collector, DeserializationSchema, KafkaRecordDeserializationSchema, KafkaValueOnlyDeserializationSchemaWrapper, KafkaValueOnlyDeserializationSchemaWrapper<T>, value_only(), KafkaSourceFetcherManager (+33 more)

### Community 81 - "checkpoint_completed.rs"
Cohesion: 0.07
Nodes (35): subsume(), a_failed_retry_does_not_discard_operator_state_handles_again(), a_failed_retry_does_not_discard_the_state_handles_again(), BlockingLocation, checkpoint_with(), checkpoint_with_job(), checkpoints_match_compares_ids_and_jobs_in_order(), completed_checkpoint_discard_is_idempotent_and_releases_all_handles() (+27 more)

### Community 82 - "KafkaRecordSerializationSchema"
Cohesion: 0.07
Nodes (36): DeliveryGuarantee, AtLeastOnce, ExactlyOnce, None, a_prefix_of_64000_bytes_is_accepted(), a_prefix_of_more_than_64000_bytes_is_too_long(), assert_default_keys(), basic_builder() (+28 more)

### Community 83 - "OptionRef"
Cohesion: 0.05
Nodes (17): KafkaDynamicTableFactory, forward_options(), get(), get_optional(), IDENTIFIER, bool_option!, string_option!, optional_options() (+9 more)

### Community 85 - "T"
Cohesion: 0.07
Nodes (29): SourceOutputWrapper<'_, T>, a_channel_exists_until_both_ends_are_closed_and_a_duplicate_does_not_keep_it(), BackchannelFactory, BackchannelFactory<T>, BackchannelImpl, ChannelKey, channels_of_other_subtasks_and_prefixes_are_independent(), ChannelState (+21 more)

### Community 86 - "ChangelogMode"
Cohesion: 0.05
Nodes (15): RowKind, Delete, Insert, UpdateAfter, UpdateBefore, UnsupportedRowKindByte, ALL, mode() (+7 more)

### Community 87 - "kafka_source_enumerator.rs"
Cohesion: 0.07
Nodes (17): Admin, get_split_owner(), index_by_partition(), KafkaSourceEnumerator, lock(), PartitionChange, rdkafka_admin_factory(), Shared (+9 more)

### Community 88 - "LogicalType"
Cohesion: 0.05
Nodes (36): arrow_type(), chain(), deserialization_matches_flink(), dump(), hex_units(), logical(), normalize(), run() (+28 more)

### Community 89 - "TestEnv"
Cohesion: 0.07
Nodes (30): ENV, ENV, builder(), ENV, env(), execute_and_verify(), PartitionAndValue, run() (+22 more)

### Community 90 - "admin.rs"
Cohesion: 0.06
Nodes (25): admin_client_config(), ADMIN_TIMEOUT, any_cause_is(), client_error(), ClientError, ClientErrorKind, Other, UnknownTopicOrPartition (+17 more)

### Community 91 - "checkpointed_input_gate.rs"
Cohesion: 0.07
Nodes (28): BufferOrEvent, CancelCheckpointMarker, CheckpointedInputGate, InputEvent, Barrier, Cancellation, EndOfPartition, InputGate (+20 more)

### Community 92 - "checkpoint_metadata.rs"
Cohesion: 0.11
Nodes (58): load_checkpoint_metadata(), resolve_checkpoint_exclusive_dir(), store_checkpoint_metadata(), a_declared_byte_stream_length_far_larger_than_the_real_buffer_is_rejected_not_aborted(), a_file_state_handle_size_below_negative_one_is_rejected(), a_fully_finished_operator_state_with_coordinator_state_is_rejected(), a_negative_checkpoint_id_is_rejected(), a_negative_master_state_count_is_rejected() (+50 more)

### Community 93 - ".fixture"
Cohesion: 0.06
Nodes (3): ArchitectureTests, FixtureCase, NativeAllowanceTests

### Community 94 - "standardcharsets"
Cohesion: 0.05
Nodes (8): Utf8StringRun, FormatRun, Recorder, SerRun, UnescapeRun, BigDecimalStringRun, DecimalRun, TimestampRun

### Community 95 - "Records"
Cohesion: 0.06
Nodes (21): ErrorHandler, FetchTask, FetchTask<E>, native_call(), Runner, Runner<E, S>, RunningTask, Change (+13 more)

### Community 96 - "InProgressFileWriter"
Cohesion: 0.06
Nodes (12): InProgressFileWriter, OutputStreamBasedBucketWriter, OutputStreamBasedBucketWriter<IN, BucketId, F>, PartWriterFactory, RowWiseBucketWriter<IN, BucketId>, RowWisePartWriter, RowWisePartWriter<IN, BucketId>, RowWisePartWriterFactory (+4 more)

### Community 97 - "tests/job.rs"
Cohesion: 0.12
Nodes (55): a_failed_run_names_the_last_checkpoint_it_completed(), a_failing_job_exits_nonzero_and_says_why_on_stderr(), a_missing_script_file_exits_nonzero(), a_relative_job_directory_runs_instead_of_panicking(), a_restore_path_that_is_not_a_checkpoint_of_the_job_exits_nonzero(), a_script_file_runs_through_the_engine_and_reports_its_checkpoint(), an_empty_job_directory_exits_nonzero_with_a_configuration_error(), args() (+47 more)

### Community 98 - "broker_fault.rs"
Cohesion: 0.07
Nodes (36): a_broker_restart_between_the_checkpoint_and_the_restore_loses_and_duplicates_nothing(), a_broker_restart_while_the_job_reads_loses_and_duplicates_nothing(), a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_completed_checkpoint_commits_its_offsets_to_the_broker(), a_job_without_a_restore_reads_every_record_exactly_once(), a_restored_job_reads_every_record_exactly_once(), a_second_os_process_restores_after_a_broker_restart_without_loss_or_duplicates(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates() (+28 more)

### Community 99 - "SourceEvent"
Cohesion: 0.04
Nodes (9): SourceEvent, reader_context_routes_split_requests_and_source_events(), RecordingReaderContext, TestingReaderContext, AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent (+1 more)

### Community 100 - "BucketAssignerContext"
Cohesion: 0.05
Nodes (17): BasePathBucketAssigner<T>, BucketAssignerContext, BucketIdSerializer, DateTimeBucketAssigner, DateTimeBucketAssigner<T>, DEFAULT_FORMAT_STRING, CASE_COUNT, CASES (+9 more)

### Community 101 - "tests/operator_state_backend.rs"
Cohesion: 0.07
Nodes (33): CheckpointedFunction, CheckpointFunctionError, CheckpointListener, a_short_element_is_accepted_at_restore_and_fails_when_read(), a_write_failure_during_snapshot_leaves_the_backend_usable(), an_offset_into_the_header_region_is_accepted_at_restore_and_fails_lazily_at_get(), checkpoint_listener_aborted_defaults_to_a_no_op(), checkpointed_function_restores_snapshots_and_receives_listener_notifications() (+25 more)

### Community 102 - "operator_coordinator_holder.rs"
Cohesion: 0.14
Nodes (31): a_checkpoint_waits_for_pending_events_before_completing(), a_checkpoint_whose_gateways_were_reopened_fails(), a_coordinator_checkpoint_error_fails_the_result(), a_failed_attempt_fails_tracked_events_and_forwards_the_failure(), a_failing_pending_event_fails_the_checkpoint(), a_later_running_attempt_is_announced_to_the_coordinator(), a_partial_gateway_close_panics(), a_regressing_checkpoint_id_fails_the_checkpoint() (+23 more)

### Community 103 - "fs_local.rs"
Cohesion: 0.07
Nodes (20): a_directory_cannot_be_opened_for_reading(), a_directory_status_is_a_directory_without_a_trailing_slash(), a_file_status_describes_the_file(), a_file_uri_and_a_scheme_less_uri_resolve_to_the_local_file_system(), a_missing_file_is_not_found_with_flinks_message(), a_modification_time_before_1970_is_negative(), an_opened_stream_reads_seeks_and_reports_its_position(), block_locations_of_a_foreign_status_are_refused() (+12 more)

### Community 104 - "local_recoverable_writer.rs"
Cohesion: 0.05
Nodes (35): a_commit_whose_unlink_fails_is_completed_by_the_recovery(), cleanup_recoverable_state_never_deletes_the_staging_file(), close_with_no_data_still_commits_an_empty_file(), commit_after_normal_close_publishes_the_written_bytes(), commit_after_persist_includes_data_written_after_persist(), commit_after_recovery_completes_a_commit_interrupted_after_the_link(), commit_after_recovery_errors_on_a_shorter_staging_file(), commit_after_recovery_finishes_an_interrupted_commit() (+27 more)

### Community 105 - "enumerators.rs"
Cohesion: 0.07
Nodes (28): FileSplitAssigner, FileSplitAssignerProvider, ContinuousFileSplitEnumerator, lock(), State, StaticFileSplitEnumerator, a_failed_discovery_is_skipped_and_the_next_one_goes_on(), a_path_seen_before_is_not_assigned_again() (+20 more)

### Community 106 - "ExecutionState"
Cohesion: 0.04
Nodes (15): ExecutionState, Canceled, Canceling, Created, Deploying, Failed, Finished, Initializing (+7 more)

### Community 107 - "checkpoint_store.rs"
Cohesion: 0.07
Nodes (30): StateObject, a_closed_cleaner_rejects_new_cleanups(), a_panicking_discard_completes_and_does_not_hang_close(), a_panicking_serial_discard_completes_and_does_not_hang_close(), a_panicking_subsumed_checkpoint_does_not_drop_the_others(), add_returns_the_subsumed_checkpoint_and_runs_post_cleanup(), adding_checkpoints_returns_the_latest(), an_executor_panic_after_the_increment_decrements_and_posts() (+22 more)

### Community 108 - "OffsetsInitializer"
Cohesion: 0.06
Nodes (20): committed_offsets(), committed_offsets_with(), earliest(), format_partitions(), latest(), LatestOffsetsInitializer, NoStoppingOffsetsInitializer, offsets() (+12 more)

### Community 109 - "Value"
Cohesion: 0.05
Nodes (25): days_from_civil(), days_in_month(), DecimalData, .MAX_PRECISION, double_bits(), float_bits(), GenericArrayData, MILLIS_PER_DAY (+17 more)

### Community 110 - "TestRecord"
Cohesion: 0.06
Nodes (15): OnEventWatermarkGenerator, OutputLog, RecordingWatermarkOutput, RecordTimestampAssigner, SharedSplitOutput, SplitRecordOutput, TestReaderOutput, TestRecord (+7 more)

### Community 111 - "CsvGenerator<W>"
Cohesion: 0.15
Nodes (10): io_of(), CsvGenerator<W>, GeneratorError, Io, Java, illegal_surrogate(), Result, units() (+2 more)

### Community 112 - "StreamElement"
Cohesion: 0.06
Nodes (15): NO_TIMESTAMP, a_set_timestamp_survives_a_value_copy(), an_element_is_exactly_one_kind(), an_unset_timestamp_reads_as_no_timestamp(), copying_an_unset_timestamp_keeps_it_unset(), setting_and_erasing_a_timestamp_round_trips(), StreamElement, StreamElement<T> (+7 more)

### Community 113 - "SplitsAssignment"
Cohesion: 0.06
Nodes (14): ReaderInfo<S>, SplitsAssignment, SplitsAssignment<S>, write_checkpoint_bytes(), add_split_assignment(), corrupt(), i32_field(), read_i32() (+6 more)

### Community 114 - "exactly_once_kafka_writer.rs"
Cohesion: 0.07
Nodes (16): a_failure_to_open_the_serializer_is_cannot_initialize_schema(), AbortContext, ExactlyOnceKafkaWriter<IN>, failure(), INITIAL_CHECKPOINT_ID, is_fenced(), NamingContext, properties() (+8 more)

### Community 115 - "transaction_abort_strategy.rs"
Cohesion: 0.09
Nodes (20): abort_transaction_of_subtask(), abort_transactions_with_prefix(), an_abort_that_fails_fails_the_strategy(), has_known_prefix(), INITIAL_CHECKPOINT_ID, listing_ignores_transactions_of_other_applications(), listing_test_downscale(), listing_test_downscale_with_intermediate_upscale() (+12 more)

### Community 116 - "SinkDiffGen"
Cohesion: 0.09
Nodes (6): Ctx, NamingCtx, Range, Sc, SinkDiffGen, KafkaPartitioner<String>

### Community 117 - "CheckpointException"
Cohesion: 0.09
Nodes (6): CheckpointException, OperatorChain, SubtaskCheckpointCoordinator, SubtaskCheckpointCoordinatorImpl, TaskRunning, TestOperatorChain

### Community 118 - "FutureError"
Cohesion: 0.10
Nodes (15): all_of(), Callback, CompletableFuture<T>, FutureError, CheckpointFailure, Failed, Timeout, Inner (+7 more)

### Community 119 - "Broker"
Cohesion: 0.08
Nodes (9): Broker, CONTAINER_LABEL, CONTAINER_PREFIX, free_port(), IMAGE, podman(), podman_ok(), RUN_ENV_VAR (+1 more)

### Community 120 - "tests/sink_writer.rs"
Cohesion: 0.12
Nodes (46): FileWriter, ManuallyTriggeredProcessingTimeService, Timer, a_bucket_check_interval_that_is_not_positive_is_refused(), a_pending_file_has_the_size_of_what_was_written(), a_restored_bucket_with_only_pending_files_is_kept_until_they_are_committables(), BUCKET_ID, bucket_is_removed_when_not_active() (+38 more)

### Community 121 - "tests/enumerate.rs"
Cohesion: 0.11
Nodes (42): a_custom_file_filter_decides_what_is_enumerated(), a_directory_that_cannot_be_listed_fails_the_enumeration(), a_local_directory_is_enumerated_with_real_metadata(), a_path_that_does_not_exist_is_an_error(), create_enumerator(), enumerate(), Kind, BlockSplitting (+34 more)

### Community 122 - "OperatorEventGateway"
Cohesion: 0.06
Nodes (15): OperatorEventDispatcher, OperatorGateway, TaskOperatorEventGateway, RecordWriterOutput, RegularOperatorChain, RegularOperatorChain<OUT, OP>, StreamOperatorWrapper, OperatorEventGateway (+7 more)

### Community 123 - "CheckpointConfig"
Cohesion: 0.07
Nodes (22): check_at_least_minimal(), check_max_concurrent(), check_min_pause(), check_tolerable(), CheckpointConfig, duration_to_millis(), millis_to_duration(), ExternalizedCheckpointRetention (+14 more)

### Community 124 - "operator_chain_differential.rs"
Cohesion: 0.11
Nodes (26): Boom, broadcast_order(), build(), Built, chaining_output_statuses(), close_failures(), CollectingInput, complete_failures() (+18 more)

### Community 125 - "StdFileSystem"
Cohesion: 0.05
Nodes (6): LocalFileOperations, same_entry(), same_file(), StdFileSystem, StdOutputStream, RecordingFs

### Community 126 - "TableDiffGen"
Cohesion: 0.09
Nodes (4): RowDeStub, RowSerStub, TableDiffGen, Collector<RowData>

### Community 127 - "table_factory.rs"
Cohesion: 0.09
Nodes (40): a_column_the_bridge_cannot_convert_is_refused_when_the_table_is_created(), a_copy_of_a_source_and_a_sink_is_the_same_table(), a_delete_is_refused_by_an_insert_only_sink_before_anything_is_sent(), a_failed_write_poisons_the_writer_for_every_later_call(), a_group_offsets_start_without_a_group_id_is_a_validation_error_not_a_panic(), a_key_prefix_requires_except_key_and_prefixed_fields(), a_minimal_table_becomes_a_source_with_flinks_defaults(), a_pooling_writer_is_creatable_without_transactions() (+32 more)

### Community 128 - "subtask_checkpoint_coordinator.rs"
Cohesion: 0.12
Nodes (43): a_chain_abort_error_still_notifies_the_state_manager(), a_chain_completion_error_still_notifies_the_state_manager(), a_deployed_as_finished_runnable_reports_finished_on_restore(), a_deployed_as_finished_runnable_skips_the_operator_loop(), a_stateless_snapshot_is_reported_as_none(), abort_barrier_does_not_lower_the_last_checkpoint_id(), abort_checkpoint_on_barrier_declines_and_broadcasts_marker(), abort_declines_before_aborting_the_chain() (+35 more)

### Community 129 - "provider_tests.rs"
Cohesion: 0.07
Nodes (24): CoordinatorExecutor, CoordinatorExecutorFactory, ScheduledExecutorFactory, CoordinatorServices, MAX_JOB_NAME_IN_THREAD_NAME, ProviderInner, SourceCoordinatorProvider, Harness (+16 more)

### Community 130 - "sink_serializers.rs"
Cohesion: 0.07
Nodes (23): FileSinkCommittable, a_failure_of_the_file_committer_is_returned(), assert_bucket_state_equals(), assert_committable_equals(), cleanup_in_progress_files(), commit_multiple(), commit_pending_file(), committable_round_trip() (+15 more)

### Community 131 - "kafka_writer.rs"
Cohesion: 0.08
Nodes (13): max_block(), UNKNOWN_PRODUCER_ID_ERROR_MESSAGE, a_failure_after_the_writer_is_closed_is_ignored(), a_failure_reported_before_the_close_is_propagated_by_it(), an_unknown_producer_id_error_says_what_to_do(), CausedError, DefaultKafkaSinkContext, failure() (+5 more)

### Community 132 - "config_values.rs"
Cohesion: 0.05
Nodes (5): remove_option_key(), remove_prefix_map(), StoredValue, enum_variants_string(), panic_message()

### Community 133 - "option.rs"
Cohesion: 0.10
Nodes (17): CheckedFormat, ElementParse, FormatValue, ListConfigOptionBuilder, ListConfigOptionBuilder<E>, OptionBuilder, ParseValue, prefixed_fallback_keys_are_deprecated() (+9 more)

### Community 134 - "metadata.rs"
Cohesion: 0.12
Nodes (36): BYTE_STREAM_STATE_HANDLE, CheckpointMetadata, decode_modified_utf8(), DeserializationContext, deserialize_coordinator_state(), deserialize_metadata(), deserialize_operator_state(), deserialize_operator_state_handle() (+28 more)

### Community 135 - "PendingCheckpoint"
Cohesion: 0.08
Nodes (11): MetadataStreamWriter, now_millis(), PendingCheckpoint, PendingCheckpointDiscardObject, PendingCheckpointState, TaskAcknowledgeResult, Discarded, Duplicate (+3 more)

### Community 136 - "src/eventtime.rs"
Cohesion: 0.09
Nodes (12): CombinedWatermarkStatus, DeferredOutput, IdlenessState, Active, Idle, Unknown, ImmediateOutput, MultiplexerState (+4 more)

### Community 137 - "broker_sink_fault.rs"
Cohesion: 0.11
Nodes (35): a_broker_restart_between_precommit_and_commit_loses_nothing(), a_commit_while_the_broker_is_down_is_retried(), a_committable_of_a_transaction_that_was_taken_over_fails_with_a_known_reason(), a_restore_aborts_only_the_transactions_after_the_restored_checkpoint(), barrier(), BOOTSTRAP, BROKER, child_commits_and_dies() (+27 more)

### Community 138 - "committable_serializer.rs"
Cohesion: 0.09
Nodes (34): CommittableCollector, CommittableCollectorSerializer, a_huge_list_count_is_rejected_without_allocating_it(), checkpoint_ids_survive_the_round_trip(), collector_with(), committable(), corrupt_inner_versions_and_fields_are_rejected(), frame() (+26 more)

### Community 139 - "tests/filesystem.rs"
Cohesion: 0.08
Nodes (26): a_create_failure_never_calls_delete_and_leaves_the_directory_alone(), a_failing_close_deletes_exactly_the_created_path_and_fails(), a_failing_sync_fails_close_and_get_handle(), a_write_at_or_above_threshold_flushes_immediately(), a_zero_threshold_always_produces_a_file(), allow_relative_paths_false_produces_an_absolute_file_handle(), an_inline_handles_name_is_the_full_would_be_path(), create_stream_gives_up_after_ten_attempts() (+18 more)

### Community 140 - "source_operator_watermarks.rs"
Cohesion: 0.07
Nodes (12): TestReader, a_negative_close_timeout_is_accepted_and_acts_as_zero(), a_reader_is_built_from_the_configuration(), a_reader_needs_a_positive_queue_capacity(), CannotPause, pausing_fails(), reader_from(), CollectingOutput (+4 more)

### Community 141 - "broker_sink_writer.rs"
Cohesion: 0.10
Nodes (39): ExactlyOnceKafkaWriter, CONTEXT, BROKER, close_ignores_the_failure_of_the_records_it_aborts(), commit(), CONTEXT, eos_writer_with_transaction_id(), exactly_once() (+31 more)

### Community 142 - "RunError"
Cohesion: 0.09
Nodes (21): cause_chain(), failed_in_chain(), RunError, Binding, Checkpoint, Config, Internal, Operator (+13 more)

### Community 143 - "KafkaSourceReader<T>"
Cohesion: 0.06
Nodes (11): CommitOffsetsTask, Manager, OffsetCommitter, Readers, KafkaRecordEmitter, CommitState, KafkaSourceReader<T>, lock() (+3 more)

### Community 144 - "connector-kafka/src/sink/mod.rs"
Cohesion: 0.10
Nodes (26): TransactionFinished, WritableBackchannel, a_committable_that_cannot_be_read_fails_the_attempt(), a_fenced_request_is_described_for_both_naming_strategies(), Calls, committer(), drain(), EPOCH (+18 more)

### Community 145 - "CompletableFuture"
Cohesion: 0.06
Nodes (8): CompletableFuture, BlockedEvent, OperatorEvent, SubtaskGateway, T, RecordingGateway, RecordedResets, RecordingCoordinator

### Community 146 - "KafkaSourceEnumState"
Cohesion: 0.09
Nodes (21): AssignmentStatus, Assigned, Unassigned, KafkaSourceEnumState, check_no_trailing_bytes(), CURRENT_VERSION, deserialize_version0(), deserialize_version1() (+13 more)

### Community 147 - "checkpoint/mod.rs"
Cohesion: 0.09
Nodes (23): DEFAULT_MAX_QUEUED_REQUESTS, CheckpointFailureManager, EXCEEDED_CHECKPOINT_TOLERABLE_FAILURE_MESSAGE, FailJobCallback, UNKNOWN_CHECKPOINT_ID, UNLIMITED_TOLERABLE_FAILURE_NUMBER, HEADER_MAGIC_NUMBER, METADATA_FORMAT_VERSION (+15 more)

### Community 148 - "row_arrow.rs"
Cohesion: 0.07
Nodes (21): build(), Column, BigInt, Binary, Boolean, Date, Decimal, Double (+13 more)

### Community 149 - "Properties"
Cohesion: 0.08
Nodes (22): java_only_properties_do_not_reach_librdkafka_and_none_becomes_error(), NOT_FOR_LIBRDKAFKA, test_consumer_client_rack_supplier(), test_set_consumer_client_rack_ignores_null_and_empty(), the_client_default_isolation_level_is_read_uncommitted(), to_client_config(), to_consumer_config(), BYTE_ARRAY_DESERIALIZER (+14 more)

### Community 151 - "contracts.rs"
Cohesion: 0.12
Nodes (27): checkpoint(), commit_all(), commit_report(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_counted_and_not_retried(), new_external(), NoContext (+19 more)

### Community 152 - "ProcessingTimeService"
Cohesion: 0.10
Nodes (9): ProcessingTimeService, BucketsBuilder, create_recoverable_writer(), DefaultBulkFormatBuilder<IN>, DefaultRowFormatBuilder<IN>, FileSink<Change>, FileSink<IN>, runtime_exception() (+1 more)

### Community 153 - "committable.rs"
Cohesion: 0.08
Nodes (24): CommitState, Committed, Failed, Received, Retry, CHECKPOINT_VERSION, CheckpointCommittables, CheckpointEntry (+16 more)

### Community 154 - "broker_source_reader.rs"
Cohesion: 0.16
Nodes (33): Base, KafkaSourceReader, consume_records(), env(), get_split(), get_splits(), Harness, IntegerSchema (+25 more)

### Community 155 - "process_restart.rs"
Cohesion: 0.08
Nodes (19): JobManagerTaskRestore, a_fresh_set_of_objects_restores_a_real_checkpoint_from_an_explicit_path(), a_second_os_process_restores_a_real_checkpoint_from_an_explicit_path(), CHILD_DIR_ENV_VAR, child_phase_one(), child_phase_two(), COMMITTER_OP, initialized_committer() (+11 more)

### Community 156 - "MemorySize"
Cohesion: 0.08
Nodes (14): decimal_digits(), leading_ascii_digits(), MemorySize, .MAX_VALUE, .ZERO, MemoryUnit, Bytes, GigaBytes (+6 more)

### Community 157 - "review_regressions.rs"
Cohesion: 0.09
Nodes (16): SplitsChange, Addition, Removal, SplitsChange<'_, S>, GatedBatch, GatedReader, isolated(), ReentrantReader (+8 more)

### Community 158 - "tests/checkpoint_storage_loader.rs"
Cohesion: 0.12
Nodes (31): config(), ConfigurableMock, configure_file_system_uses_cluster_config(), configure_job_manager_storage(), configure_job_manager_uses_cluster_config(), configured_checkpoint_directories_reject_what_flink_rejects(), custom_application_storage_is_used_or_configured(), default_checkpoint_storage() (+23 more)

### Community 159 - "tests/session.rs"
Cohesion: 0.09
Nodes (37): a_column_selected_twice_is_refused_by_the_projection(), a_column_type_the_sink_does_not_have_is_a_schema_mismatch(), a_connector_that_is_only_a_sink_cannot_be_read(), a_different_column_count_is_a_schema_mismatch(), a_duplicate_table_name_is_refused(), a_nullable_column_cannot_feed_a_not_null_column(), a_script_becomes_a_source_projection_sink_plan(), a_script_that_fails_leaves_the_catalog_as_it_was() (+29 more)

### Community 160 - "tests/filesystem_checkpoint_storage.rs"
Cohesion: 0.07
Nodes (18): a_directory_pointer_missing_metadata_names_the_file_and_tells_the_caller_to_use_it_directly(), a_relative_pointer_resolves_to_the_qualified_absolute_pointer(), checkpoint_id_zero_and_the_maximum_threshold_are_both_legal(), directory_layout_uses_the_exact_flink_names(), dispose_on_failure_is_idempotent_on_a_missing_directory(), dispose_on_failure_removes_the_whole_checkpoint_directory(), dispose_storage_location_refuses_non_empty_succeeds_once_empty_and_is_idempotent(), empty_pointer_error_text_is_pinned() (+10 more)

### Community 161 - "tests/split.rs"
Cohesion: 0.12
Nodes (33): a_checkpoint_prints_its_splits_and_paths(), a_checkpoint_with_a_wrong_magic_number_is_refused(), a_position_of_no_offset_and_zero_records_is_no_position(), a_split_describes_a_region_of_a_file(), a_truncated_checkpoint_is_an_end_of_file(), assert_checkpoints_equal(), assert_splits_equal(), checkpoint_repeated_serialization() (+25 more)

### Community 162 - "state/mod.rs"
Cohesion: 0.13
Nodes (34): OPERATOR_BACKEND_SERIALIZATION_PROXY_VERSION, push_string(), push_u16_len(), read_operator_backend_serialization_proxy(), read_operator_backend_serialization_proxy_header(), read_string(), read_u16_len(), read_u32() (+26 more)

### Community 163 - "FsOutputStream"
Cohesion: 0.09
Nodes (5): FsOutputStream, WriteMode, NoOverwrite, Overwrite, DeleteAlwaysFailsFs

### Community 164 - "Handover"
Cohesion: 0.11
Nodes (15): ActivePut, Availability, Available, Handover, Handover<T>, Inner, Lifecycle, Producer (+7 more)

### Community 166 - "checkpoints_load_and_validate.rs"
Cohesion: 0.16
Nodes (27): load_and_validate_checkpoint(), a_byte_flip_and_truncation_sweep_never_panics_with_an_unexpected_message(), a_changed_max_parallelism_is_accepted_when_the_vertex_can_rescale(), a_corrupt_metadata_file_is_a_clean_error_not_a_panic(), a_later_vertex_claiming_the_same_operator_id_overwrites_the_earlier_one(), a_mapped_coordinator_only_state_is_kept(), a_mapped_fully_finished_operator_is_kept_intact(), a_max_parallelism_mismatch_panics() (+19 more)

### Community 167 - "src/script.rs"
Cohesion: 0.11
Nodes (15): column_definition(), create_table(), insert_select(), is_reserved(), join(), name(), option_map(), RESERVED (+7 more)

### Community 168 - "types/src/lib.rs"
Cohesion: 0.07
Nodes (18): AcceptedChange, check_nulls(), EventClock, Invalid, Change, Nullability, Reference, Schema (+10 more)

### Community 169 - "RecordsWithSplitIds"
Cohesion: 0.07
Nodes (7): Reenter, Batch, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split, RecordsWithSplitIds

### Community 170 - "format-csv/tests/row_schemas.rs"
Cohesion: 0.10
Nodes (23): both_decoders_read_every_message_alike(), both_encoders_write_every_row_alike(), config(), context(), MESSAGES, neutral_decoder(), OPTION_SETS, physical() (+15 more)

### Community 171 - "aligned_barrier_handler.rs"
Cohesion: 0.11
Nodes (27): a_cancellation_barrier_aborts_the_pending_checkpoint(), a_cancellation_for_a_completed_checkpoint_is_ignored(), a_cancellation_future_carries_the_typed_failure(), a_duplicate_barrier_on_one_channel_does_not_advance_the_alignment(), a_future_for_an_unstarted_checkpoint_panics(), a_late_barrier_for_a_completed_checkpoint_resumes_the_channel(), a_multi_channel_checkpoint_blocks_until_every_barrier_is_aligned(), a_multi_checkpoint_barrier_sequence_triggers_in_order() (+19 more)

### Community 172 - "CsvParser"
Cohesion: 0.14
Nodes (9): CsvParser, Token, EndArray, EndObject, FieldName, StartArray, StartObject, ValueNull (+1 more)

### Community 173 - "tests/script.rs"
Cohesion: 0.11
Nodes (28): parse_script(), a_clause_that_is_not_looked_at_is_not_dropped(), a_duplicate_option_key_is_refused_by_name(), a_large_table_is_checked_in_linear_time(), a_script_splits_into_its_statements_in_order(), a_syntax_error_names_the_position_not_the_text(), aliases_qualifiers_and_quoted_names(), column() (+20 more)

### Community 174 - "bounded"
Cohesion: 0.13
Nodes (23): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_fetch_and_close_errors_preserve_first_and_suppressed_failures(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() (+15 more)

### Community 175 - "KafkaCommittable"
Cohesion: 0.10
Nodes (9): KafkaCommittable, KafkaCommittableSerializer, test_committable_ser_de(), the_layout_is_the_epoch_then_the_producer_id_then_the_id(), ChangeConverter, ChangeKafkaWriter, KafkaSink<IN>, PrecommittingStatefulSinkWriter (+1 more)

### Community 176 - "RecordingCoordinatorContext"
Cohesion: 0.07
Nodes (9): a_fire_racing_stop_cannot_rearm_the_scheduler(), a_minimum_pause_reschedule_racing_stop_cannot_rearm(), FinishedPlanContext, gate_fixture(), gate_fixture_with_pause(), GateTimer, HolderExecutor, RecordedResets (+1 more)

### Community 177 - "OperatorChainDiffGen"
Cohesion: 0.11
Nodes (6): Built, NamedOutput, OperatorChainDiffGen, TailOutput, ThrowingRunnable, UnboundedOp

### Community 178 - "fs_write.rs"
Cohesion: 0.15
Nodes (32): a_recoverable_of_another_writer_is_refused(), close_with_no_data(), commit_after_normal_close(), commit_after_persist(), commit_after_recovery(), concurrent_mkdirs(), create_without_overwrite_refuses_an_existing_file(), creating_file_in_current_directory_with_relative_path() (+24 more)

### Community 179 - "CheckpointedPosition"
Cohesion: 0.08
Nodes (9): FileSourceSplitState<SplitT>, deserialize_v1(), FileSourceSplitSerializer, .INSTANCE, read_string_array(), VERSION, write_string_array(), CheckpointedPosition (+1 more)

### Community 180 - "kafka_passthrough.rs"
Cohesion: 0.15
Nodes (21): DrainedRecord, SharedBroker, BROKER, a_bounded_passthrough_writes_exactly_the_projected_columns_once(), a_job_killed_between_checkpoints_restores_without_loss_or_duplicates(), an_empty_bounded_source_finishes_and_writes_nothing(), assert_exactly(), BROKER (+13 more)

### Community 181 - "DiffGen"
Cohesion: 0.15
Nodes (3): DiffGen, FakeRetriever, Thrower

### Community 182 - "CsvError"
Cohesion: 0.16
Nodes (7): CsvDecoder, finish(), CsvError, Io, Mapping, Parse, Location

### Community 183 - "generator.rs"
Cohesion: 0.07
Nodes (25): Buffered, Bool, Double, Float, Int, Long, Null, Number (+17 more)

### Community 184 - "CheckpointFailureReason"
Cohesion: 0.06
Nodes (27): CheckpointFailureReason, .ALL, BlockingOutputExist, ChannelStateSharedStreamException, CheckpointAsyncException, CheckpointCoordinatorShutdown, CheckpointCoordinatorSuspend, CheckpointDeclined (+19 more)

### Community 185 - "RecordingFs"
Cohesion: 0.09
Nodes (4): dropping_without_finalizing_leaves_the_target_absent_and_the_staging_file_in_place(), FailingCloseFs, FirstPosFailsFs, RecordingFs

### Community 186 - "README.md"
Cohesion: 0.08
Nodes (20): Koral agent instructions, Decisions, Flow, Not here, Phases and trust, Plan, Accepted, Decisions (+12 more)

### Community 187 - "SplitFetcherManager"
Cohesion: 0.10
Nodes (5): Shared, Shared<E, S>, SingleThreadFetcherManager<E, S>, SplitFetcherManager, SplitFetcherManager<E, S>

### Community 188 - "tests/stream_format_adapter.rs"
Cohesion: 0.14
Nodes (27): a_compressed_file_is_refused_instead_of_read_as_plain_data(), a_missing_file_is_not_found(), a_non_positive_fetch_size_is_refused(), a_restore_skipping_past_the_end_of_the_file_yields_no_records(), a_seek_ends_the_batch(), batches_carry_the_position_before_their_first_record(), build_splits(), config_with_fetch_size() (+19 more)

### Community 189 - "transaction_naming_strategy.rs"
Cohesion: 0.10
Nodes (12): a_producer_that_cannot_be_created_is_the_error(), incrementing_initializes_the_gap_left_by_aborted_checkpoints(), incrementing_requires_a_later_checkpoint(), incrementing_uses_the_next_checkpoint_id(), pooling_takes_the_first_offset_that_is_not_ongoing(), Recorder, recorder(), TransactionNamingStrategyContext (+4 more)

### Community 190 - "OwnershipError"
Cohesion: 0.09
Nodes (16): OwnershipError, CorruptIdentity, ForeignCheckpoint, GenerationExhausted, Io, MissingPlanRecord, NoCheckpoint, Owned (+8 more)

### Community 191 - "connector-files/tests/reader.rs"
Cohesion: 0.13
Nodes (16): Base, FileSourceReader, a_checkpoint_restores_without_loss_or_duplicates(), a_reader_option_that_is_invalid_is_rejected(), a_snapshot_before_any_record_keeps_the_split_without_a_position(), block_on_close(), create_reader(), LINES (+8 more)

### Community 192 - "Path"
Cohesion: 0.19
Nodes (7): check_path_arg(), has_windows_drive(), io::Error, Path, PathError, resolve(), build_uri()

### Community 193 - "externalized_snapshot_location.rs"
Cohesion: 0.10
Nodes (23): a_one_letter_scheme_is_a_windows_drive(), append_escape(), build_uri(), build_validates_with_flink_messages(), configured_paths_are_used_only_without_explicit_ones(), decode(), from_local_keeps_the_exact_path(), is_iso_control() (+15 more)

### Community 194 - "tests/handover.rs"
Cohesion: 0.17
Nodes (20): after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription(), basics_fifo_capacity_and_empty_poll(), cancellation_returns_registration_and_drops_only_unqueued_owned_item(), cancelled_parked_or_signalled_putter_does_not_strand_another(), concurrent_empty_poll_subscription_race_never_loses_a_wake(), concurrent_producers_and_consumers_deliver_every_value_once() (+12 more)

### Community 195 - "CheckpointJobVertex"
Cohesion: 0.09
Nodes (7): DefaultCheckpointPlanCalculator, CheckpointJobVertex, CheckpointPlanCalculatorContext, StateVertex, rescalable_vertex(), vertex_with_no_tasks(), vertex_with_two_tasks()

### Community 196 - "DefaultOperatorStateBackend"
Cohesion: 0.11
Nodes (6): DefaultOperatorStateBackend, RawList, RegisteredStates, SimpleVersionedListState<T>, SimpleVersionedListStateIterator, SimpleVersionedListStateIterator<T>

### Community 197 - "bootstrap.rs"
Cohesion: 0.13
Nodes (10): Bootstrapper, conversion_error(), Encoding, Utf16, Utf32, Utf8, Utf16Reader, Utf32Reader (+2 more)

### Community 198 - "ListSplit"
Cohesion: 0.09
Nodes (6): AssignedSerializer, EnumState, ListEnumerator, ListReader, ListSplit, SplitSerializer

### Community 199 - "Parser"
Cohesion: 0.28
Nodes (4): Parser, units_to_string(), UriError, UriResult

### Community 200 - "uri.rs"
Cohesion: 0.12
Nodes (19): append_escape(), build_server_uri(), decode(), define_string(), is_iso_control(), is_space_char(), is_windows_root_dir(), join() (+11 more)

### Community 202 - "rate_limit.rs"
Cohesion: 0.13
Nodes (9): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+1 more)

### Community 203 - "World"
Cohesion: 0.07
Nodes (7): Event, Read, SourceNotified, Write, WriterCreated, World, WorldState

### Community 204 - "checkpoint_request_decider.rs"
Cohesion: 0.19
Nodes (25): a_forced_request_runs_immediately_even_when_pending_is_full(), a_new_request_is_dropped_when_the_queue_holds_only_user_requests(), a_non_periodic_request_bypasses_the_minimum_pause(), a_periodic_checkpoint_is_dropped_inside_the_minimum_pause(), a_regular_request_is_queued_while_pending_is_full(), a_request_is_queued_while_too_many_checkpoints_are_cleaning(), abort_all_fails_every_queued_request(), an_empty_queue_chooses_nothing() (+17 more)

### Community 205 - "tests/metadata_output_stream.rs"
Cohesion: 0.11
Nodes (10): an_empty_stream_still_creates_a_file_and_handle(), constructing_over_an_existing_target_is_rejected(), exclusive_checkpoint_dir_returns_the_constructor_argument(), FailingCloseOutputStream, FirstPosFailsOutputStream, NoExclusiveDirStream, std_fs(), the_target_does_not_exist_until_finalized() (+2 more)

### Community 206 - "BigDecimal"
Cohesion: 0.12
Nodes (8): ArithmeticError, BIG_INTEGER_MAX_POWER_TEN, BigDecimal, character_digit(), DIGIT_BLOCKS, increment(), NumberFormatError, parse_exponent()

### Community 207 - "Parser"
Cohesion: 0.30
Nodes (3): Parser, UriError, UriResult

### Community 208 - "CheckpointStorageKind"
Cohesion: 0.12
Nodes (11): CheckpointStorageFactory, CheckpointStorageKind, ConfigurableCustom, Custom, FileSystem, JobManager, CheckpointStorageLoader, ConfigurableCheckpointStorage (+3 more)

### Community 209 - "StorageConfigError"
Cohesion: 0.16
Nodes (9): ExternalizedSnapshotLocation, has_windows_drive(), parameter_or_configured(), SnapshotPath, StorageConfigError, DynamicCodeLoading, IllegalArgument, IllegalConfiguration (+1 more)

### Community 211 - "sql/src/catalog.rs"
Cohesion: 0.15
Nodes (14): Catalog, CatalogTable, DEFAULT_CATALOG, DEFAULT_DATABASE, ColumnDefinition, CreateTemporaryTable, InsertSelect, SelectColumn (+6 more)

### Community 212 - "ProcessingTimeCallback"
Cohesion: 0.10
Nodes (8): ProcessingTimeCallback, TimerHandle, BucketInspection<IN>, Clock, clock_processing_time(), EmitPeriodicWatermark<T>, CancelSelf, RecordCallback

### Community 213 - "ZoneId"
Cohesion: 0.18
Nodes (9): date_time_exception(), NOT_IN_JAVA, offset_id(), Rules, Fixed, Region, ZoneId, ZoneIdError (+1 more)

### Community 214 - "random"
Cohesion: 0.13
Nodes (10): main(), hx(), main(), main(), case(), config(), hexunits(), main() (+2 more)

### Community 215 - "broker_split_reader.rs"
Cohesion: 0.21
Nodes (25): add_splits(), assign_splits(), assign_splits_and_fetch_until_finish(), create_reader(), create_reader_with(), Fixture, fixture(), NUM_SUBTASKS (+17 more)

### Community 216 - "tests/processing_time.rs"
Cohesion: 0.17
Nodes (15): a_callback_can_cancel_its_own_timer(), a_cancelled_timer_never_fires(), a_fixed_delay_timer_reschedules_itself(), a_periodic_timer_at_max_stops_instead_of_spinning(), a_periodic_timer_reschedules_itself(), a_timer_fires_once_at_its_deadline(), callback(), DefaultMethodService (+7 more)

### Community 217 - "file_source_end_to_end.rs"
Cohesion: 0.11
Nodes (20): a_restored_job_reads_every_line_exactly_once(), a_second_os_process_restores_the_checkpoint_without_loss_or_duplicates(), assert_every_line_exactly_once(), CHILD_DIR_ENV_VAR, child_phase_one(), DynSource, FETCH_SIZE_BYTES, FILES (+12 more)

### Community 220 - "tests/data.rs"
Cohesion: 0.08
Nodes (5): STRING_CASE_COUNT, STRING_CASES, STRINGS, UTF_CASE_COUNT, UTF_CASES

### Community 221 - "CsvRowDataDeserializationSchemaBuilder"
Cohesion: 0.13
Nodes (7): CsvRowDataDeserializationSchemaBuilder, Feature, AllowTrailingComma, EmptyStringAsNull, FailOnMissingColumns, IgnoreTrailingUnmappable, TrimSpaces

### Community 222 - "OperatorState"
Cohesion: 0.13
Nodes (5): FullyFinishedOperatorStateError, OperatorState, assign_states(), check_parallelism_preconditions(), vertex_is_fully_finished()

### Community 223 - "config/time.rs"
Cohesion: 0.13
Nodes (18): duration_overflow(), NANOS_PER_SECOND, nanos_per_unit(), parse_iso_component(), parse_iso_duration(), parse_iso_number(), parse_iso_total_nanos(), parse_unit() (+10 more)

### Community 224 - "StateInputStream"
Cohesion: 0.09
Nodes (5): StateInputStream, StdInputStream, ByteStateHandleInputStream, NoopStateInputStream, read_all()

### Community 225 - "CountingFileSystem"
Cohesion: 0.09
Nodes (4): FileSystemKind, FileSystem, ObjectStore, CountingFileSystem

### Community 226 - "tests/file_sink.rs"
Cohesion: 0.14
Nodes (13): BasePathBucketAssigner, a_bulk_format_sink_flushes_and_finishes_a_file_when_it_closes_it(), a_bulk_part_writer_cannot_be_paused(), a_new_bucket_assigner_is_refused_only_after_a_customized_bucket_factory(), a_row_format_sink_writes_commits_and_restores_through_serialized_state(), a_write_to_a_part_file_after_it_was_closed_fails(), base(), bulk_builder() (+5 more)

### Community 227 - "sink_migration.rs"
Cohesion: 0.16
Nodes (14): RowWiseBucketWriter, FileWriterBucketStateSerializer, .MAGIC_NUMBER, base(), BUCKET_ID, bucket_path(), bucket_writer(), copy_tree() (+6 more)

### Community 228 - "AbstractId"
Cohesion: 0.11
Nodes (3): AbstractId, .SIZE, hash_of()

### Community 230 - "Uri"
Cohesion: 0.13
Nodes (5): compare_ignoring_case(), compare_optional(), compare_utf16(), Uri, CountingFactory

### Community 231 - "FileSourceReader<T, SplitT>"
Cohesion: 0.14
Nodes (4): FileSourceReader<T, SplitT>, FileSourceReaderHooks, FileSourceRecordEmitter<T, SplitT>, FileSourceSplitState

### Community 232 - "E"
Cohesion: 0.13
Nodes (3): MutableRecordAndPosition<E>, RecordAndPosition<E>, .NO_OFFSET

### Community 233 - "flink_differential.rs"
Cohesion: 0.19
Nodes (19): CASES, enumerator_state_errors_match_flink(), flinks_multi_entry_states_deserialize_to_the_same_content(), java_message(), label(), offsets_initializer_validation_matches_flink(), offsets_initializers_match_flink(), partition_change_matches_flink() (+11 more)

### Community 234 - "finished_state_checker.rs"
Cohesion: 0.29
Nodes (20): a_vertex_with_no_operators_panics_with_an_empty_state_list(), an_all_running_vertex_is_never_checked_against_predecessors(), an_all_to_all_edge_wins_even_when_it_comes_before_a_pointwise_edge_panics(), an_all_to_all_edge_wins_over_a_pointwise_edge_even_with_an_all_running_predecessor_panics(), an_all_to_all_edge_wins_over_a_pointwise_edge_from_the_same_predecessor_panics(), expect_panic(), fully_finished_vertex_with_a_fully_finished_predecessor_is_allowed(), fully_finished_vertex_with_a_partially_finished_predecessor_panics() (+12 more)

### Community 235 - "OperatorCoordinator"
Cohesion: 0.11
Nodes (3): OperatorCoordinator, Provider, SourceCoordinatorProvider<R, S, C>

### Community 236 - "ConfigurationUtils"
Cohesion: 0.10
Nodes (6): ConfigurationUtils, GlobalConfiguration, .HIDDEN_CONTENT, .SENSITIVE_KEYS, convert_to_string(), parse_string_map()

### Community 237 - "Item"
Cohesion: 0.20
Nodes (18): DateTimeFormatter, illegal(), Item, Fraction, Literal, Offset, Optional, Pad (+10 more)

### Community 238 - "gen_ser_cases.py"
Cohesion: 0.17
Nodes (15): Table connector tests, CSV format, Differences from Flink, Flink classes, How the port is checked, Tests, D(), F() (+7 more)

### Community 239 - "tests/job_dir.rs"
Cohesion: 0.18
Nodes (17): a_checkpoint_outside_the_job_directory_cannot_be_judged_and_is_refused(), a_checkpoint_without_published_metadata_or_a_plan_record_is_told_apart_from_a_foreign_one(), a_crashed_writers_temporary_file_is_never_read_as_the_identity(), a_directory_has_one_owner_at_a_time_and_dropping_releases_it(), a_restore_is_judged_against_the_plan_of_the_checkpoint_it_names(), an_exhausted_generation_counter_is_refused(), an_identity_that_does_not_parse_is_refused_and_left_alone(), another_process_cannot_take_a_directory_while_a_process_owns_it() (+9 more)

### Community 240 - ".get"
Cohesion: 0.12
Nodes (9): QueuedTimer, RecordingWatermarkOutput, TestClock, TestProcessingTimeServiceInner, TestTimerHandle, TestTimerState, Cancelled, Created (+1 more)

### Community 241 - "DataInputDeserializer<'a>"
Cohesion: 0.20
Nodes (4): DataInputDeserializer<'a>, eof(), HIGH_BIT, invalid()

### Community 242 - "SplitT"
Cohesion: 0.19
Nodes (3): Cursor<'a>, PendingSplitsCheckpoint<SplitT>, PendingSplitsCheckpointSerializer<SplitT>

### Community 243 - "parser.rs"
Cohesion: 0.15
Nodes (10): CharSource, DecoderFeatures, Utf8Reader, CsvParserFeatures, java_index_of(), java_substring(), java_substring_from(), java_trim() (+2 more)

### Community 244 - "tests/serialization_schema.rs"
Cohesion: 0.20
Nodes (14): arrow_type(), bulk(), chain(), hex_units(), io_chain(), logical(), options(), parse_row() (+6 more)

### Community 245 - "splitter.rs"
Cohesion: 0.17
Nodes (15): is_java_whitespace(), consume_in_quotes(), consume_unquoted(), hostile_splitter_inputs_do_not_panic(), process_tokens(), structured_options_splitter_table(), StructuredOptionsSplitter, Token (+7 more)

### Community 246 - "fs_path.rs"
Cohesion: 0.13
Nodes (6): child_paths_resolve_like_flinks_path_constructor(), make_qualified(), parsing(), path(), path_from_string(), suffix_checks_the_child_before_the_parent_like_flink()

### Community 247 - "Job"
Cohesion: 0.26
Nodes (6): a_checkpoint_taken_before_any_split_was_assigned_restores_the_whole_input(), a_continuous_source_does_not_read_files_it_already_processed_again(), a_job_without_a_restore_reads_every_line_exactly_once(), child_phase_two(), Job, phase_two()

### Community 248 - "LocalityAwareSplitAssigner"
Cohesion: 0.19
Nodes (7): is_local(), is_null_or_whitespace_only(), LocalityAwareSplitAssigner, LocatableSplitChooser, normalize_host_name(), SplitWithInfo, partitions_compare_by_key_regardless_of_registration_order()

### Community 249 - "pool.rs"
Cohesion: 0.18
Nodes (7): Pool, Pool<T>, Recycler, Shared, State, a_pool_hands_out_what_was_added_and_recycled(), polling_an_empty_pool_waits_for_a_recycled_object()

### Community 250 - "tests/assigners.rs"
Cohesion: 0.20
Nodes (12): create_split(), ids(), test_assignment_all_for_remote_host(), test_assignment_all_for_same_host(), test_assignment_mixed_local_host(), test_assignment_multi_local_host(), test_assignment_of_many_splits_randomly(), test_assignment_some_for_remote_host() (+4 more)

### Community 251 - "Interface contracts"
Cohesion: 0.11
Nodes (18): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 4. Connectors and the engine, 5. Record formats and connector transport (+10 more)

### Community 252 - "Field"
Cohesion: 0.11
Nodes (18): Field, AlignedWeekOfMonth, ClockHourOfAmPm, ClockHourOfDay, DayOfMonth, DayOfYear, HourOfAmPm, HourOfDay (+10 more)

### Community 253 - "Runtime connector coordination"
Cohesion: 0.11
Nodes (17): Aligned checkpoint barriers, Checkpoint coordination, Commit semantics (Flink `CommittableManager`), Committer state, Coordinator contracts, Deliberately not ported, Dependencies, File-system checkpoint storage (+9 more)

### Community 254 - "CheckpointStorageAccess"
Cohesion: 0.11
Nodes (3): CheckpointStorageAccess, OrderStorageAccess, MockStorage

### Community 256 - "SqlError"
Cohesion: 0.12
Nodes (14): SqlError, DuplicateColumn, DuplicateOption, DuplicateTable, InvalidOption, MultipleInserts, NoInsert, Plan (+6 more)

### Community 257 - "kafka_benchmark.rs"
Cohesion: 0.20
Nodes (12): builtin_engine(), a_sink_that_needs_a_transactional_prefix_is_refused_at_planning(), an_unknown_connector_still_fails_binding(), SCRIPT, the_built_in_engine_binds_a_kafka_passthrough(), end_to_end_latency(), env_number(), micros_now() (+4 more)

### Community 258 - "signal.rs"
Cohesion: 0.17
Nodes (8): a_second_signal_during_the_final_checkpoint_changes_nothing(), a_sigterm_takes_and_commits_a_final_checkpoint_releases_the_lock_and_exits_cleanly(), CHILD_ENV, Guard, run_child_and_signal(), sigint_stops_the_job_the_same_way(), signal(), wait_for()

### Community 260 - "ChainTask"
Cohesion: 0.13
Nodes (3): ChainPlanCalculator, ChainTask, TaskEvents

### Community 261 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 263 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 264 - "Node"
Cohesion: 0.23
Nodes (8): as_text(), convert_timestamp(), Node, Array, Null, Object, Text, dump()

### Community 265 - "Utf8Reader"
Cohesion: 0.29
Nodes (3): conversion_error(), read_java(), Utf8Reader

### Community 266 - "Class"
Cohesion: 0.12
Nodes (16): Class, Alpha, AlphaNum, AlphaNumDash, Digit, DigitDot, Hex, Path (+8 more)

### Community 272 - "sql/src/types.rs"
Cohesion: 0.23
Nodes (4): arrow_type(), decimal(), refuse(), UNBOUNDED

### Community 273 - "checkpoint_options.rs"
Cohesion: 0.16
Nodes (3): describe(), keys_defaults_and_deprecated_keys(), row()

### Community 275 - "NodeIterator"
Cohesion: 0.22
Nodes (6): IterState, Closed, HasValue, MayHaveValue, NeedResync, NodeIterator

### Community 277 - "OperatorAccess"
Cohesion: 0.15
Nodes (4): EventQueue, OperatorAccess, OperatorGateway, ReaderContext

### Community 278 - "Charset"
Cohesion: 0.21
Nodes (8): Charset, Iso8859_1, UsAscii, Utf8, decode_utf8(), decode_utf8_like_java(), is_not_continuation(), malformed_utf8_is_replaced_as_the_jdk_does()

### Community 279 - "Kafka connector"
Cohesion: 0.15
Nodes (13): Building, Committing a transaction another producer opened, Deviations and deferrals, Flink classes, Kafka connector, Pin, Sink, Sink classes (+5 more)

### Community 281 - "tests.rs"
Cohesion: 0.26
Nodes (10): Chunked, err(), feature(), hex_units(), lossy_hex(), normalize_lone_surrogates(), run(), tokenizer_matches_jackson() (+2 more)

### Community 282 - "JobEdge"
Cohesion: 0.21
Nodes (6): has_active_upstream_vertex(), some_tasks_must_be_triggered(), DistributionPattern, AllToAll, Pointwise, JobEdge

### Community 284 - "TernaryBoolean"
Cohesion: 0.19
Nodes (4): TernaryBoolean, False, True, Undefined

### Community 285 - "Koral SQL contract"
Cohesion: 0.15
Nodes (12): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+4 more)

### Community 286 - "Koral architecture"
Cohesion: 0.17
Nodes (12): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Flink layer map, Koral architecture, Module model (+4 more)

### Community 289 - "unescape_java"
Cohesion: 0.29
Nodes (7): digit16(), illegal_argument(), is_octal(), parse_hex4(), unescape_java(), unescape_java_matches_commons_text(), unhex()

### Community 290 - "State"
Cohesion: 0.18
Nodes (11): State, DocEnd, DocStart, InArray, MissingName, MissingValue, NamedValue, NextEntry (+3 more)

### Community 291 - "koral-connector-api"
Cohesion: 0.55
Nodes (11): koral, koral-connector-api, koral-connector-base, koral-connector-files, koral-connector-kafka, koral-format-csv, koral-plan, koral-runtime (+3 more)

### Community 296 - "ConfigEnum"
Cohesion: 0.25
Nodes (4): ConfigEnum, .VARIANTS, RecoveryClaimMode, .VARIANTS

### Community 297 - "Connector-base source infrastructure"
Cohesion: 0.22
Nodes (9): API and ownership, Connector-base source infrastructure, Integration gaps, Native split fetchers, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Test support (+1 more)

### Community 298 - "format_items"
Cohesion: 0.31
Nodes (6): civil_from_days(), days_from_civil(), format_items(), format_offset(), format_value(), Moment

### Community 300 - "koral"
Cohesion: 0.22
Nodes (8): Benchmark, Job identity and ownership, koral, Not covered, Notes, Registering a connector, The built-in engine, The job

### Community 304 - "Connector contracts"
Cohesion: 0.25
Nodes (7): Config utilities, Configuration model, Connector contracts, Data serializers, File systems, Sink writer context and processing time, Source reader context

### Community 306 - "Flink port strategy"
Cohesion: 0.25
Nodes (8): Flink port strategy, How to port a unit, Next steps, Not ported, on purpose, Rules, The strategy in one paragraph, What deviates from Flink, and why, What exists

### Community 308 - "File connector"
Cohesion: 0.29
Nodes (6): Deviations and deferrals, File connector, Flink classes, Sink, Sink classes, Tests

### Community 309 - "decoder.rs"
Cohesion: 0.33
Nodes (6): char_desc(), INT_CR, INT_LF, INT_SPACE, is_iso_control(), TOKEN_BUFFER_LEN

### Community 311 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 314 - "SignStyle"
Cohesion: 0.50
Nodes (4): SignStyle, ExceedsPad, Normal, NotNegative

## Knowledge Gaps
- **544 isolated node(s):** `Bytes`, `KiloBytes`, `MegaBytes`, `GigaBytes`, `TeraBytes` (+539 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 3695 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **55 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Path` connect `Path` to `sink_support/mod.rs`, `DataOutputSerializer`, `Configuration`, `SourceError`, `sink_serializers.rs`, `signal.rs`, `metadata.rs`, `broker_sink_fault.rs`, `connector-api/src/lib.rs`, `PendingFileRecoverable`, `PendingCheckpoint`, `tests/filesystem.rs`, `FileSourceSplit`, `flink_ported.rs`, `LocalFileSystem`, `checkpoint_storage.rs`, `sink/file_sink.rs`, `CompletedCheckpointStorageLocation`, `process_restart.rs`, `tests/configuration.rs`, `tests/checkpoint_storage_loader.rs`, `tests/filesystem_checkpoint_storage.rs`, `tests/split.rs`, `filesystem/mod.rs`, `fs_write.rs`, `arc`, `CheckpointedPosition`, `kafka_passthrough.rs`, `local.rs`, `tests/stream_format_adapter.rs`, `OwnershipError`, `connector-files/tests/reader.rs`, `externalized_snapshot_location.rs`, `file_source.rs`, `uri.rs`, `tests/metadata_output_stream.rs`, `file_sink_end_to_end.rs`, `file_source_end_to_end.rs`, `InProgressFileWriter`, `tests/job.rs`, `tests/file_sink.rs`, `sink_migration.rs`, `Uri`, `fs_local.rs`, `local_recoverable_writer.rs`, `enumerators.rs`, `fs_path.rs`, `tests/sink_writer.rs`, `tests/enumerate.rs`, `tests/assigners.rs`, `StdFileSystem`?**
  _High betweenness centrality (0.048) - this node is a cross-community bridge._
- **Are the 5 inferred relationships involving `OperatorId` (e.g. with `.operator_id()` and `.operator_id()`) actually correct?**
  _`OperatorId` has 5 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Bytes`, `KiloBytes`, `MegaBytes` to the rest of the system?**
  _544 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `PlanError` be split into smaller, more focused modules?**
  _Cohesion score 0.022623520381367914 - nodes in this community are weakly interconnected._
- **Why does `SimpleVersionedSerializer` connect `arc` to `sink_support/mod.rs`, `sink_serializers.rs`, `SourceError`, `OperatorError`, `factory_interfaces.rs`, `connector-api/src/lib.rs`, `PendingFileRecoverable`, `source_operator_watermarks.rs`, `SinkError`, `koral/tests/support/mod.rs`, `FileSourceSplit`, `committable_serializer.rs`, `KafkaSourceEnumState`, `Change`, `coordinator_tests.rs`, `sink/file_sink.rs`, `committable.rs`, `duration`, `tests/split.rs`, `source_operator.rs`, `kafka_source_end_to_end.rs`, `PartFileInfo`, `source/coordinator.rs`, `KafkaCommittable`, `CheckpointedPosition`, `KafkaPartitionSplit`, `source_operator_event_time.rs`, `flink_sink_differential.rs`, `runner.rs`, `DefaultOperatorStateBackend`, `KafkaWriterState`, `ListSplit`, `tests/builder.rs`, `file_source_end_to_end.rs`, `sink_migration.rs`, `SourceEvent`, `tests/operator_state_backend.rs`, `flink_differential.rs`, `SplitsAssignment`, `SplitT`?**
  _High betweenness centrality (0.039) - this node is a cross-community bridge._
- **Are the 3 inferred relationships involving `CompletableFuture` (e.g. with `.checkpoint_coordinator()` and `.quiesce()`) actually correct?**
  _`CompletableFuture` has 3 INFERRED edges - model-reasoned connections that need verification._
- **Should `ReadableConfig` be split into smaller, more focused modules?**
  _Cohesion score 0.029764736981231825 - nodes in this community are weakly interconnected._