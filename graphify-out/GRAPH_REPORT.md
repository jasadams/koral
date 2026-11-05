# Graph Report - flink-connector-runtime  (2026-11-05)

## Corpus Check
- 88 files · ~85,686 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 8 file(s) not represented in the graph (top: (none) 7, .toml 1)

## Summary
- 2561 nodes · 6369 edges · 120 communities (90 shown, 30 thin omitted)
- Extraction: 94% EXTRACTED · 6% INFERRED · 0% AMBIGUOUS · INFERRED: 374 edges (avg confidence: 0.6)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `c89c4cf5`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- committer_op
- fetcher_support/mod.rs
- TimestampAssigner
- coordination_recreate_tests.rs
- SimpleVersionedSerializer
- ArchitectureTests
- coordinator_tests.rs
- src/eventtime.rs
- SourceCoordinatorContext<S>
- tests/executor_notifier.rs
- fetcher_tests.rs
- MockReader
- ThreadCoordinatorExecutor
- TestSplit
- context.rs
- SplitEnumerator
- Harness
- Watermark
- TestRecord
- Split
- provider_tests.rs
- Context
- steps
- WatermarkOutput
- SinkError
- source_operator.rs
- S
- source/fetcher.rs
- Interface contracts
- CommitRequest
- SplitEnumeratorContext
- SourceError
- S
- sink_operators.rs
- Writer
- T
- provider.rs
- RecreateOnResetOperatorCoordinator
- Harness
- tests/reader.rs
- TransactionalSink
- src/coordination.rs
- Committer
- CommittableMessage
- Koral SQL contract
- T
- Koral architecture
- tests/fetcher.rs
- TestReaderOutput
- operator.rs
- watermark_to_data_output.rs
- FakeWriter
- types/src/lib.rs
- SubtaskGateway
- README.md
- change_batch.rs
- SourceReader
- contracts.rs
- JobId
- S
- Contributing
- tests/handover.rs
- source.rs
- util.rs
- SourceOutput
- Flink port strategy
- 4. Connectors and the engine
- source_operator_event_time.rs
- Current implementation support
- koral-connector-api
- Koral
- koral-connector-conformance
- source_operator_watermarks.rs
- ProcessingTimeCallback
- tests/processing_time.rs
- test_utils.rs
- SourceOperator<T, S>
- test_utils/mod.rs
- StreamRecord<T>
- Executor
- ProgressiveTimestampsAndWatermarks<T>
- tests/tracker.rs
- Handover
- source/reader.rs
- RecordingReaderContext
- SplitFetcherManager<E, S>
- TestProcessingTimeService
- ScriptedReader
- SplitsChange
- Event
- CompletableFuture
- connector-api/src/lib.rs
- AvailabilityFuture
- ProgressiveState<T>
- RecordsWithSplitIds
- Connector-base source infrastructure
- MockSplitEnumerator
- TriggerContext
- ReaderAvailability
- IncompleteTask
- SourceReaderBase<E, T, S, SplitStateT, H, EM, M>
- fetcher_support/review_regressions.rs
- Reader
- SourceReaderContext
- Runtime connector coordination
- Fence
- tests/reader.rs
- rate_limit.rs
- SourceOutputWithWatermarks<T>
- SourceReaderHooks
- CompletableFuture<T>
- InjectingManager
- Fence
- SourceEvent

## God Nodes (most connected - your core abstractions)
1. `T` - 73 edges
2. `WatermarkOutput` - 57 edges
3. `SourceError` - 55 edges
4. `TestSplit` - 51 edges
5. `Watermark` - 49 edges
6. `SinkError` - 44 edges
7. `SimpleVersionedSerializer` - 42 edges
8. `TestRecord` - 40 edges
9. `SourceCoordinatorContext<S>` - 38 edges
10. `Harness` - 35 edges

## Surprising Connections (you probably didn't know these)
- `insert()` --references--> `AcceptedChange`  [INFERRED]
  crates/types/tests/change_batch.rs → crates/types/src/lib.rs
- `RecordingWatermarkOutput` --implements--> `WatermarkOutput`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs
- `SharedSplitOutput` --implements--> `WatermarkOutput`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs
- `TestReaderOutput` --implements--> `WatermarkOutput`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs
- `WatermarkedSplitOutput` --implements--> `WatermarkOutput`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs

## Import Cycles
- 1-file cycle: `crates/runtime/src/streamrecord.rs -> crates/runtime/src/streamrecord.rs`
- 1-file cycle: `crates/runtime/src/watermarkstatus.rs -> crates/runtime/src/watermarkstatus.rs`
- 2-file cycle: `crates/runtime/src/source/output.rs -> crates/runtime/src/source/timestamps.rs -> crates/runtime/src/source/output.rs`

## Communities (120 total, 30 thin omitted)

### Community 0 - "committer_op"
Cohesion: 0.23
Nodes (21): already_committed_counts_as_committed(), checkpoint_with_missing_subtask_is_not_committed(), committable(), committable_before_its_summary_is_rejected(), committer_error_fails_the_attempt(), committer_op(), complete_checkpoint_commits_every_committable(), duplicate_summary_is_rejected() (+13 more)

### Community 1 - "fetcher_support/mod.rs"
Cohesion: 0.14
Nodes (4): SourceSplit, DEADLINE, park(), Probe

### Community 2 - "TimestampAssigner"
Cohesion: 0.25
Nodes (4): TimestampAssigner, RecordTimestampAssigner, RecordTimestampAssigner, RecordTimestampAssigner

### Community 3 - "coordination_recreate_tests.rs"
Cohesion: 0.08
Nodes (30): TestEvent, a_blocking_replay_does_not_block_close(), a_failing_inner_provider_fails_the_job(), a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed(), a_panicking_inner_provider_fails_the_job(), a_panicking_replayed_call_fails_the_job(), a_panicking_reset_fails_the_job(), a_quiesce_that_wins_suppresses_a_later_failure() (+22 more)

### Community 4 - "SimpleVersionedSerializer"
Cohesion: 0.06
Nodes (17): read_i32(), SimpleVersionedSerialization, SimpleVersionedSerializer, SplitsAssignment, TestStringSerializer, VERSION, SplitSerializer, add_split_assignment() (+9 more)

### Community 5 - "ArchitectureTests"
Cohesion: 0.08
Nodes (4): audit(), check(), ArchitectureTests, CheckLauncherTests

### Community 6 - "coordinator_tests.rs"
Cohesion: 0.12
Nodes (36): context_assigns_splits_from_the_coordinator_thread(), context_async_error_after_close_does_not_fail_the_job(), context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator(), context_recovers_after_a_panic_while_holding_the_state_lock(), context_registers_readers_and_sends_them_to_the_enumerator(), context_rejects_splits_for_an_unregistered_reader(), context_sends_custom_events_to_a_reader(), context_signal_no_more_splits_sends_the_event() (+28 more)

### Community 7 - "src/eventtime.rs"
Cohesion: 0.09
Nodes (12): CombinedWatermarkStatus, DeferredOutput, IdlenessState, Active, Idle, Unknown, ImmediateOutput, MultiplexerState (+4 more)

### Community 9 - "tests/executor_notifier.rs"
Cohesion: 0.11
Nodes (15): Delivered, ErrorDelivery, flink_basic_result_runs_callable_on_worker_and_handler_on_notify(), flink_exception_in_callable_is_delivered_to_the_handler(), flink_handler_panic_while_handling_a_result_reaches_the_notify_executor(), flink_handler_panic_while_handling_an_error_reaches_the_notify_executor(), flink_periodic_callable_errors_are_delivered_and_later_ticks_continue(), flink_periodic_registration_preserves_initial_delay_and_period() (+7 more)

### Community 10 - "fetcher_tests.rs"
Cohesion: 0.10
Nodes (6): Reenter, Batch, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split

### Community 11 - "MockReader"
Cohesion: 0.12
Nodes (3): Batch, MockReader, ReaderState

### Community 12 - "ThreadCoordinatorExecutor"
Cohesion: 0.16
Nodes (4): context_assigns_splits_from_an_external_thread(), context_rejects_attemptless_events_when_attempts_are_supported(), context_rejects_splits_for_an_unregistered_reader_from_another_thread(), ThreadCoordinatorExecutor

### Community 13 - "TestSplit"
Cohesion: 0.09
Nodes (8): coordinator_close_racing_an_in_flight_action_still_closes_the_enumerator(), EnumeratorState, TestingSplitEnumerator, TestSource, ThreadHarness, TestSplit, TestSplitSerializer, VersionCheckingSerializer

### Community 14 - "context.rs"
Cohesion: 0.08
Nodes (13): DefaultsEnumeratorContext, enumerator_assign_split_delegates_to_assign_splits(), enumerator_context_routes_events_no_more_splits_and_registrations(), enumerator_coordinator_thread_and_backlog_routing(), enumerator_processing_backlog_default_is_unsupported(), NonCloneSplit, reader_context_current_parallelism_default_is_unsupported(), reader_context_emit_watermark_default_is_unsupported() (+5 more)

### Community 15 - "SplitEnumerator"
Cohesion: 0.14
Nodes (3): C, SplitEnumerator, SplitEnumeratorContextExt

### Community 16 - "Harness"
Cohesion: 0.17
Nodes (3): bounded(), Harness, TestReader

### Community 17 - "Watermark"
Cohesion: 0.12
Nodes (9): Watermark, .MAX_WATERMARK, TestingWatermarkOutput, CollectingDataOutput, CollectingDataOutput<T>, DataOutputEvent, Watermark, WatermarkStatus (+1 more)

### Community 18 - "TestRecord"
Cohesion: 0.13
Nodes (9): OnEventWatermarkGenerator, SharedSplitOutput, TestEmitter, TestRecord, Active, Idle, Value, values() (+1 more)

### Community 19 - "Split"
Cohesion: 0.12
Nodes (8): ControlledRateLimiter, ControlledRateLimiterStrategy, HookLog, LimiterState, Split, splits(), TestHooks, TestState

### Community 20 - "provider_tests.rs"
Cohesion: 0.11
Nodes (15): CoordinatorExecutor, ManualCoordinatorExecutor, ManualWorkerExecutor, Harness, harness(), NUM_SUBTASKS, OPERATOR_NAME, provider_async_handler_exception_fails_the_job() (+7 more)

### Community 21 - "Context"
Cohesion: 0.12
Nodes (5): SourceError, Context, OperatorCoordinator, Provider, SourceCoordinatorProvider<R, S, C>

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "WatermarkOutput"
Cohesion: 0.09
Nodes (15): AscendingTimestampsWatermarks<T>, BoundedOutOfOrdernessWatermarks<T>, WatermarkGenerator, WatermarkOutput, OnEventWatermarks, OnPeriodicWatermarks, delegates_watermarks_idleness_and_periodic_emission(), EmitEventTimestamp (+7 more)

### Community 24 - "SinkError"
Cohesion: 0.16
Nodes (7): CommitterInit, Sink, SinkError, SinkWriter, WriterInit, decode_state(), SinkWriterOperator

### Community 25 - "source_operator.rs"
Cohesion: 0.06
Nodes (29): AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent, a_finished_operator_does_not_transition_to_drained(), add_splits_after_stop_before_first_emit_queues_without_panic(), add_splits_event_reaches_the_reader_and_the_snapshot(), availability_ready() (+21 more)

### Community 26 - "S"
Cohesion: 0.13
Nodes (3): ReaderInfo, ReaderInfo<S>, SplitsAssignment<S>

### Community 27 - "source/fetcher.rs"
Cohesion: 0.06
Nodes (26): ErrorHandler, FetcherResult, FetchTask, FetchTask<E>, FinishedHook, Inner, native_call(), RecordsProcessed (+18 more)

### Community 28 - "Interface contracts"
Cohesion: 0.14
Nodes (14): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 5. Record formats and connector transport, 6. Operators and state backends (+6 more)

### Community 29 - "CommitRequest"
Cohesion: 0.13
Nodes (6): CommitRequest, CommitState, Committed, Failed, Received, Retry

### Community 30 - "SplitEnumeratorContext"
Cohesion: 0.15
Nodes (3): SplitEnumeratorContext, unsupported_operation(), MockSource

### Community 32 - "S"
Cohesion: 0.15
Nodes (8): Source, ContextState, CoordinatorState, ErrorHandlingExecutor, FailureSink, SourceCoordinator, SourceCoordinatorContext, write_checkpoint_bytes()

### Community 33 - "sink_operators.rs"
Cohesion: 0.29
Nodes (15): barrier_after_end_of_input_emits_nothing(), barrier_flushes_then_emits_summary_and_committables(), batch(), element_after_end_of_input_is_refused(), end_of_input_emits_at_last_checkpoint_plus_one_in_batch_mode(), end_of_input_follows_the_last_barrier_checkpoint(), open_writer(), second_end_of_input_is_a_no_op() (+7 more)

### Community 34 - "Writer"
Cohesion: 0.29
Nodes (3): encode_committable(), values(), Writer

### Community 36 - "provider.rs"
Cohesion: 0.10
Nodes (9): CoordinatorExecutorFactory, OPERATOR_ID, ScheduledExecutorFactory, OperatorId, CoordinatorServices, ProviderInner, SourceCoordinatorProvider, Split (+1 more)

### Community 38 - "Harness"
Cohesion: 0.10
Nodes (5): Harness, read_i32(), RecordingGateways, SentEvent, TestCheckpointSerializer

### Community 39 - "tests/reader.rs"
Cohesion: 0.19
Nodes (12): flink_deferred_watermark_multiplexer_combines_on_periodic_emit(), flink_duplicate_watermark_output_registration_panics(), flink_gated_rate_limiter_rejects_zero_events(), flink_immediate_updates_account_for_deferred_state(), flink_missing_watermark_output_panics(), flink_reader_output_reuses_split_identity(), flink_removing_a_low_split_unblocks_the_watermark(), flink_removing_highest_does_not_retract_the_watermark() (+4 more)

### Community 40 - "TransactionalSink"
Cohesion: 0.13
Nodes (14): decode_committable(), decode_rows(), External, Fault, KnownFailure, None, RetryTimes, RewriteTo (+6 more)

### Community 41 - "src/coordination.rs"
Cohesion: 0.12
Nodes (17): ComponentClosingUtils, CoordinatorHandle, DeferrableCoordinator, DeferrableState, DrainGuard, InnerCoordinatorProvider, NamedCall, NO_CHECKPOINT (+9 more)

### Community 42 - "Committer"
Cohesion: 0.19
Nodes (6): Committer, attempt_pending(), CheckpointCommittables, CommitReport, CommittableCollector, CommitterOperator

### Community 43 - "CommittableMessage"
Cohesion: 0.15
Nodes (10): CollectorError, DuplicateSummary, IncompleteBatch, RetriesExhausted, TooManyCommittables, UnknownCheckpoint, UnknownSubtask, CommittableMessage (+2 more)

### Community 44 - "Koral SQL contract"
Cohesion: 0.18
Nodes (11): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+3 more)

### Community 45 - "T"
Cohesion: 0.09
Nodes (23): T, SharedDataOutput, SharedTimestampAssigner, SharedWatermarkOutput, SourceOutputWithWatermarks, WatermarkToDataOutput, EmitPeriodicWatermark, F (+15 more)

### Community 46 - "Koral architecture"
Cohesion: 0.20
Nodes (10): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Koral architecture, Module model, Product boundary (+2 more)

### Community 47 - "tests/fetcher.rs"
Cohesion: 0.14
Nodes (26): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_fetch_and_close_errors_preserve_first_and_suppressed_failures(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() (+18 more)

### Community 49 - "operator.rs"
Cohesion: 0.10
Nodes (15): DataInputStatus, EndOfData, EndOfInput, MoreAvailable, NothingAvailable, Stopped, OperatingMode, DataFinished (+7 more)

### Community 50 - "watermark_to_data_output.rs"
Cohesion: 0.06
Nodes (21): DataOutput, StreamRecord, RecordingDataOutput, RecordingDataOutput<T>, WatermarkStatus, Active, .ACTIVE_STATUS, Idle (+13 more)

### Community 52 - "types/src/lib.rs"
Cohesion: 0.09
Nodes (15): AcceptedChange, BoundSchema, ChangeBatch, check_nulls(), Invalid, Change, Nullability, Reference (+7 more)

### Community 53 - "SubtaskGateway"
Cohesion: 0.09
Nodes (5): ExecutionAttemptId, OperatorEvent, SubtaskGateway, ContextState<S>, RecordingGateway

### Community 55 - "change_batch.rs"
Cohesion: 0.22
Nodes (7): accepts_complete_changes(), change_order_must_increase_and_ids_must_be_unique(), decimal_value_beyond_its_precision_is_refused(), insert(), ints(), reference_outside_the_values_is_refused(), schema()

### Community 57 - "contracts.rs"
Cohesion: 0.39
Nodes (16): checkpoint(), commit_all(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_counted_and_not_retried(), new_external(), restored_writer_state_round_trips_buffered_rows_and_batch_identity(), retries_exhausted_is_an_error_and_publishes_nothing() (+8 more)

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.17
Nodes (20): after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription(), basics_fifo_capacity_and_empty_poll(), cancellation_returns_registration_and_drops_only_unqueued_owned_item(), cancelled_parked_or_signalled_putter_does_not_strand_another(), concurrent_empty_poll_subscription_race_never_loses_a_wake(), concurrent_producers_and_consumers_deliver_every_value_once() (+12 more)

### Community 62 - "source.rs"
Cohesion: 0.18
Nodes (4): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, RecordingEnumeratorContext

### Community 63 - "util.rs"
Cohesion: 0.10
Nodes (5): Clock, relative_nanos(), RELATIVE_ORIGIN, SystemClock, FixedClock

### Community 64 - "SourceOutput"
Cohesion: 0.08
Nodes (11): ReaderOutput, SourceOutput, T, IdlenessAwareWatermarkOutput, IdlenessKind, Main, IdlenessState, MainOutputHandle<T> (+3 more)

### Community 65 - "Flink port strategy"
Cohesion: 0.22
Nodes (8): Flink port strategy, How to port a unit, Next steps, Not ported, on purpose, Rules, The strategy in one paragraph, What deviates from Flink, and why, What exists

### Community 67 - "4. Connectors and the engine"
Cohesion: 0.50
Nodes (4): 4. Connectors and the engine, Binding and capabilities, Sink execution and commit, Source execution and recovery

### Community 69 - "source_operator_event_time.rs"
Cohesion: 0.17
Nodes (20): OperatorEventGateway, SourceOperator, TimestampsAndWatermarks, create_operator(), create_operator_with_restored(), creating_split_output_on_split_addition(), event_generator(), main_and_per_split_watermark_idleness() (+12 more)

### Community 70 - "Current implementation support"
Cohesion: 0.40
Nodes (5): Additional engine requirements, Current implementation support, Implemented, Kafka client feasibility, SQL runtime requirements

### Community 71 - "koral-connector-api"
Cohesion: 0.67
Nodes (4): koral-connector-api, koral-connector-base, koral-runtime, koral-types

### Community 72 - "Koral"
Cohesion: 0.67
Nodes (3): Check the contracts, Koral, Project contracts

### Community 75 - "source_operator_watermarks.rs"
Cohesion: 0.10
Nodes (4): CollectingOutput, NoopGateway, per_split_watermarks_behind_source_operator(), run_scenario()

### Community 76 - "ProcessingTimeCallback"
Cohesion: 0.15
Nodes (6): ProcessingTimeCallback, ProcessingTimeService, TimerHandle, EmitPeriodicWatermark<T>, CancelSelf, RecordCallback

### Community 77 - "tests/processing_time.rs"
Cohesion: 0.19
Nodes (15): a_callback_can_cancel_its_own_timer(), a_cancelled_timer_never_fires(), a_fixed_delay_timer_reschedules_itself(), a_periodic_timer_at_max_stops_instead_of_spinning(), a_periodic_timer_reschedules_itself(), a_timer_fires_once_at_its_deadline(), callback(), DefaultMethodService (+7 more)

### Community 78 - "test_utils.rs"
Cohesion: 0.13
Nodes (9): QueuedTimer, RecordingWatermarkOutput, TestClock, TestProcessingTimeServiceInner, TestTimerHandle, TestTimerState, Cancelled, Created (+1 more)

### Community 80 - "test_utils/mod.rs"
Cohesion: 0.13
Nodes (7): ControlledPermit, CustomEvent, DEADLINE, OutputLog, RecordingWatermarkOutput, SplitRecordOutput, TestRecordOutput

### Community 82 - "StreamRecord<T>"
Cohesion: 0.18
Nodes (6): NO_TIMESTAMP, a_set_timestamp_survives_a_value_copy(), an_unset_timestamp_reads_as_no_timestamp(), copying_an_unset_timestamp_keeps_it_unset(), setting_and_erasing_a_timestamp_round_trips(), StreamRecord<T>

### Community 83 - "Executor"
Cohesion: 0.30
Nodes (3): Executor, ExecutorNotifier, ScheduledExecutor

### Community 84 - "ProgressiveTimestampsAndWatermarks<T>"
Cohesion: 0.21
Nodes (3): BoxedWatermarkOutput, ProgressiveTimestampsAndWatermarks<T>, SplitLocalOutputs<T>

### Community 85 - "tests/tracker.rs"
Cohesion: 0.24
Nodes (10): splits_assignment(), ids(), recording_the_same_split_twice_collapses_it(), restore_uses_the_version_stored_in_the_snapshot(), test_get_and_remove_splits_after_some_checkpoint(), test_get_and_remove_uncheckpointed_assignment(), test_on_checkpoint(), test_on_checkpoint_complete() (+2 more)

### Community 86 - "Handover"
Cohesion: 0.10
Nodes (15): ActivePut, Availability, Available, Handover, Handover<T>, Inner, Lifecycle, Producer (+7 more)

### Community 87 - "source/reader.rs"
Cohesion: 0.12
Nodes (5): FetcherErrors, fetcher_errors(), RateLimitingSourceOutput, RecordEmitter, SourceReaderManager

### Community 89 - "SplitFetcherManager<E, S>"
Cohesion: 0.10
Nodes (5): Shared, Shared<E, S>, SingleThreadFetcherManager<E, S>, SplitFetcherManager, SplitFetcherManager<E, S>

### Community 92 - "SplitsChange"
Cohesion: 0.22
Nodes (5): SplitReader, SplitsChange, Addition, Removal, SplitsChange<'_, S>

### Community 93 - "Event"
Cohesion: 0.20
Nodes (8): Event, Added, Close, Fetch, Paused, Removed, Returned, Wake

### Community 94 - "CompletableFuture"
Cohesion: 0.31
Nodes (5): Callback, CompletableFuture, Inner, State, Ready

### Community 95 - "connector-api/src/lib.rs"
Cohesion: 0.11
Nodes (7): AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, Boundedness, Bounded, ContinuousUnbounded, DatastreamWatermark, Object

### Community 99 - "Connector-base source infrastructure"
Cohesion: 0.22
Nodes (9): API and ownership, Connector-base source infrastructure, Integration gaps, Native split fetchers, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Test support (+1 more)

### Community 102 - "TriggerContext"
Cohesion: 0.29
Nodes (5): EventClock, TriggerContext, Ambiguous, None, Single

### Community 105 - "SourceReaderBase<E, T, S, SplitStateT, H, EM, M>"
Cohesion: 0.11
Nodes (9): InputStatus, EndOfInput, MoreAvailable, NothingAvailable, MoveToNextSplitError, FinishCurrentFetch, UnknownSplit, SingleThreadFetcherManager<E, S> (+1 more)

### Community 107 - "fetcher_support/review_regressions.rs"
Cohesion: 0.08
Nodes (13): Records, GatedBatch, GatedReader, isolated(), ReentrantReader, ReentrantTask, review_close_drainer_runs_while_retired_fetcher_occupies_supplied_blocking_pool(), review_m1_custom_wake_reenters_controls_and_assignment() (+5 more)

### Community 108 - "Reader"
Cohesion: 0.06
Nodes (15): Batch, Event, Added, Close, Fetch, Paused, Removed, Returned (+7 more)

### Community 111 - "SourceReaderContext"
Cohesion: 0.24
Nodes (8): SourceReaderContext, SingleThreadFetcherManager, EofSourceOutput, RecordEvaluator, SingleThreadMultiplexSourceReaderBase, SourceReaderBase, SplitContext, SplitStateHandle

### Community 112 - "Runtime connector coordination"
Cohesion: 0.25
Nodes (7): Commit semantics (Flink `CommittableManager`), Coordinator contracts, Deliberately not ported, Runtime connector coordination, Sink lifecycle, Source coordination, Test support

### Community 117 - "tests/reader.rs"
Cohesion: 0.15
Nodes (21): values(), EndOfStreamAt, flink_add_split_to_existing_fetcher(), flink_eof_evaluator_removes_split_and_suppresses_marker(), flink_eof_on_one_split_leaves_the_other_split_intact(), flink_eof_removal_survives_emitter_error_with_collect_time_state(), flink_fetcher_error_surfaces_instead_of_idle_or_end(), flink_finished_split_is_released_and_recycled_exactly_once() (+13 more)

### Community 120 - "rate_limit.rs"
Cohesion: 0.14
Nodes (10): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+2 more)

### Community 129 - "CompletableFuture<T>"
Cohesion: 0.18
Nodes (5): CompletableFuture<T>, FutureError, Failed, Timeout, Pending

### Community 132 - "InjectingManager"
Cohesion: 0.18
Nodes (4): FirstPoll<F>, flink_add_splits_initializes_state_and_hands_to_manager(), flink_pause_resume_routes_exact_assigned_splits(), InjectingManager

### Community 139 - "Fence"
Cohesion: 0.20
Nodes (4): Fence, FirstPoll, flink_all_fetchers_shutdown_with_leftover_queue_element_reports_more_available(), harness_event()

### Community 145 - "SourceEvent"
Cohesion: 0.16
Nodes (4): SourceEvent, reader_context_routes_split_requests_and_source_events(), RecordingReaderContext, SourceEventWrapper

## Knowledge Gaps
- **78 isolated node(s):** `Unknown`, `Active`, `Idle`, `MoreAvailable`, `NothingAvailable` (+73 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 596 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **30 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `WatermarkOutput` connect `WatermarkOutput` to `SourceOutput`, `fetcher_support/mod.rs`, `T`, `source_operator_event_time.rs`, `src/eventtime.rs`, `T`, `test_utils.rs`, `test_utils/mod.rs`, `Watermark`, `TestRecord`, `TestReaderOutput`, `ProgressiveTimestampsAndWatermarks<T>`, `watermark_to_data_output.rs`, `source/reader.rs`, `rate_limit.rs`, `SourceOutputWithWatermarks<T>`, `connector-api/src/lib.rs`?**
  _High betweenness centrality (0.056) - this node is a cross-community bridge._
- **Are the 71 inferred relationships involving `T` (e.g. with `CompletableFuture` and `.complete()`) actually correct?**
  _`T` has 71 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Unknown`, `Active`, `Idle` to the rest of the system?**
  _78 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `fetcher_support/mod.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.14333333333333334 - nodes in this community are weakly interconnected._
- **Why does `SourceError` connect `Context` to `fetcher_support/mod.rs`, `coordinator_tests.rs`, `SourceCoordinatorContext<S>`, `TestSplit`, `SplitEnumerator`, `source_operator.rs`, `SplitEnumeratorContext`, `SourceError`, `S`, `provider.rs`, `RecreateOnResetOperatorCoordinator`, `src/coordination.rs`, `T`, `operator.rs`, `SubtaskGateway`, `SourceOutput`, `source/reader.rs`, `connector-api/src/lib.rs`, `MockSplitEnumerator`, `SourceReaderBase<E, T, S, SplitStateT, H, EM, M>`, `rate_limit.rs`?**
  _High betweenness centrality (0.040) - this node is a cross-community bridge._
- **Are the 7 inferred relationships involving `WatermarkOutput` (e.g. with `.on_event()` and `.on_periodic_emit()`) actually correct?**
  _`WatermarkOutput` has 7 INFERRED edges - model-reasoned connections that need verification._
- **Should `coordination_recreate_tests.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.08257229832572298 - nodes in this community are weakly interconnected._