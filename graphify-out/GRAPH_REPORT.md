# Graph Report - flink-connector-runtime  (2026-11-05)

## Corpus Check
- 78 files · ~74,733 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 8 file(s) not represented in the graph (top: (none) 7, .toml 1)

## Summary
- 2149 nodes · 5273 edges · 97 communities (76 shown, 21 thin omitted)
- Extraction: 94% EXTRACTED · 6% INFERRED · 0% AMBIGUOUS · INFERRED: 299 edges (avg confidence: 0.63)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `083faa8a`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- sink_operators.rs
- fetcher_support/mod.rs
- WatermarkOutput
- coordination_recreate_tests.rs
- SimpleVersionedSerializer
- ArchitectureTests
- coordinator_tests.rs
- src/eventtime.rs
- SourceCoordinatorContext<S>
- tests/executor_notifier.rs
- SplitReader
- MockReader
- ManualCoordinatorExecutor
- TestSplit
- context.rs
- TestSource
- Harness
- SourceReaderBase<E, T, S, SplitStateT, H, EM, M>
- test_utils/mod.rs
- Split
- provider_tests.rs
- Context
- steps
- duration
- SinkError
- ReaderRegistrationEvent
- S
- SplitFetcher<E, S>
- Interface contracts
- CommitRequest
- SplitEnumerator
- SourceError
- S
- .lock
- transactional_sink.rs
- CompletableFuture
- provider.rs
- RecreateOnResetOperatorCoordinator
- Harness
- SplitEnumeratorContext
- TransactionalSink
- src/coordination.rs
- Committer
- CommittableMessage
- Koral SQL contract
- tests/tracker.rs
- Koral architecture
- tests/fetcher.rs
- TestReaderOutput
- coordinator.rs
- MockSplitEnumerator
- OperatorId
- types/src/lib.rs
- SubtaskGateway
- README.md
- manager.rs
- SourceReader
- contracts.rs
- JobId
- FetcherErrors
- Contributing
- tests/handover.rs
- source.rs
- util.rs
- QuiesceableContext
- Flink port strategy
- 4. Connectors and the engine
- Current implementation support
- koral-connector-api
- Koral
- koral-connector-conformance
- Handover
- SplitFetcherManager<E, S>
- RecordsWithSplitIds
- source/fetcher.rs
- Connector-base source infrastructure
- ReaderOutput
- fetcher_support/review_regressions.rs
- Reader
- S
- Runtime connector coordination
- Fence
- Records
- tests/reader.rs
- rate_limit.rs
- Watermark
- T
- SourceReaderHooks
- T
- InjectingManager
- Fence
- SourceEvent

## God Nodes (most connected - your core abstractions)
1. `SourceError` - 50 edges
2. `WatermarkOutput` - 44 edges
3. `SinkError` - 44 edges
4. `SourceCoordinatorContext<S>` - 38 edges
5. `TestSplit` - 37 edges
6. `SimpleVersionedSerializer` - 36 edges
7. `TestRecord` - 36 edges
8. `Harness` - 35 edges
9. `SourceEvent` - 34 edges
10. `SplitEnumeratorContext` - 31 edges

## Surprising Connections (you probably didn't know these)
- `RecordingWatermarkOutput` --implements--> `WatermarkOutput`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs
- `SharedSplitOutput` --implements--> `WatermarkOutput`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs
- `TestReaderOutput` --implements--> `WatermarkOutput`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs
- `WatermarkedSplitOutput` --implements--> `WatermarkOutput`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs
- `RecordTimestampAssigner` --implements--> `TimestampAssigner`  [INFERRED]
  crates/connector-base/src/test_utils/mod.rs → crates/connector-api/src/eventtime.rs

## Import Cycles
- None detected.

## Communities (97 total, 21 thin omitted)

### Community 0 - "sink_operators.rs"
Cohesion: 0.10
Nodes (38): already_committed_counts_as_committed(), barrier_after_end_of_input_emits_nothing(), barrier_flushes_then_emits_summary_and_committables(), batch(), checkpoint_with_missing_subtask_is_not_committed(), committable(), committable_before_its_summary_is_rejected(), committer_error_fails_the_attempt() (+30 more)

### Community 1 - "fetcher_support/mod.rs"
Cohesion: 0.08
Nodes (9): Batch, DEADLINE, Paused, Gate, Native, park(), Probe, Reader (+1 more)

### Community 2 - "WatermarkOutput"
Cohesion: 0.10
Nodes (16): NO_TIMESTAMP, TimestampAssigner, WatermarkGenerator, WatermarkOutput, RecordOutput, SourceOutputWithWatermarks, delegates_watermarks_idleness_and_periodic_emission(), EmitEventTimestamp (+8 more)

### Community 3 - "coordination_recreate_tests.rs"
Cohesion: 0.08
Nodes (30): TestEvent, a_blocking_replay_does_not_block_close(), a_failing_inner_provider_fails_the_job(), a_failure_that_wins_the_race_is_delivered_and_later_failures_are_suppressed(), a_panicking_inner_provider_fails_the_job(), a_panicking_replayed_call_fails_the_job(), a_panicking_reset_fails_the_job(), a_quiesce_that_wins_suppresses_a_later_failure() (+22 more)

### Community 4 - "SimpleVersionedSerializer"
Cohesion: 0.07
Nodes (16): read_i32(), SimpleVersionedSerialization, SimpleVersionedSerializer, SplitsAssignment, TestStringSerializer, VERSION, add_split_assignment(), corrupt() (+8 more)

### Community 5 - "ArchitectureTests"
Cohesion: 0.08
Nodes (4): audit(), check(), ArchitectureTests, CheckLauncherTests

### Community 6 - "coordinator_tests.rs"
Cohesion: 0.14
Nodes (30): context_assigns_splits_from_the_coordinator_thread(), context_async_error_after_close_does_not_fail_the_job(), context_call_async_runs_the_callable_on_the_worker_and_the_handler_on_the_coordinator(), context_recovers_after_a_panic_while_holding_the_state_lock(), context_registers_readers_and_sends_them_to_the_enumerator(), context_rejects_splits_for_an_unregistered_reader(), context_sends_custom_events_to_a_reader(), context_signal_no_more_splits_sends_the_event() (+22 more)

### Community 7 - "src/eventtime.rs"
Cohesion: 0.09
Nodes (12): CombinedWatermarkStatus, DeferredOutput, IdlenessState, Active, Idle, Unknown, ImmediateOutput, MultiplexerState (+4 more)

### Community 8 - "SourceCoordinatorContext<S>"
Cohesion: 0.15
Nodes (3): ReaderInfo, SourceCoordinatorContext<S>, replacing_a_generation_releases_the_old_executor_handles()

### Community 9 - "tests/executor_notifier.rs"
Cohesion: 0.08
Nodes (18): Executor, ExecutorNotifier, ScheduledExecutor, Delivered, ErrorDelivery, flink_basic_result_runs_callable_on_worker_and_handler_on_notify(), flink_exception_in_callable_is_delivered_to_the_handler(), flink_handler_panic_while_handling_a_result_reaches_the_notify_executor() (+10 more)

### Community 10 - "SplitReader"
Cohesion: 0.17
Nodes (3): SourceSplit, SplitReader, SplitsChange<'_, S>

### Community 11 - "MockReader"
Cohesion: 0.08
Nodes (11): Batch, Event, Added, Close, Fetch, Paused, Removed, Returned (+3 more)

### Community 12 - "ManualCoordinatorExecutor"
Cohesion: 0.09
Nodes (12): context_assigns_splits_from_an_external_thread(), context_rejects_attemptless_events_when_attempts_are_supported(), context_rejects_splits_for_an_unregistered_reader_from_another_thread(), coordinator_close_racing_an_in_flight_action_still_closes_the_enumerator(), coordinator_does_not_redistribute_duplicate_reported_splits(), coordinator_redistributes_splits_after_a_checkpoint(), coordinator_redistributes_splits_before_any_checkpoint(), ManualCoordinatorExecutor (+4 more)

### Community 13 - "TestSplit"
Cohesion: 0.09
Nodes (7): EnumeratorState, TestCheckpointSerializer, TestingSplitEnumerator, ThreadHarness, TestSplit, TestSplitSerializer, VersionCheckingSerializer

### Community 14 - "context.rs"
Cohesion: 0.08
Nodes (13): DefaultsEnumeratorContext, enumerator_assign_split_delegates_to_assign_splits(), enumerator_context_routes_events_no_more_splits_and_registrations(), enumerator_coordinator_thread_and_backlog_routing(), enumerator_processing_backlog_default_is_unsupported(), NonCloneSplit, reader_context_current_parallelism_default_is_unsupported(), reader_context_emit_watermark_default_is_unsupported() (+5 more)

### Community 15 - "TestSource"
Cohesion: 0.12
Nodes (7): Boundedness, Bounded, ContinuousUnbounded, coordinator_fails_the_job_when_enumerator_creation_fails(), coordinator_fails_the_job_when_enumerator_creation_panics(), MockSource, TestSource

### Community 16 - "Harness"
Cohesion: 0.11
Nodes (5): bounded(), Harness, ReaderContextLog, RecordingReaderContext, TestReader

### Community 17 - "SourceReaderBase<E, T, S, SplitStateT, H, EM, M>"
Cohesion: 0.08
Nodes (4): SourceReaderContext, ReaderAvailability, SingleThreadMultiplexSourceReaderBase<E, T, S, SplitStateT, H, EM>, SourceReaderBase<E, T, S, SplitStateT, H, EM, M>

### Community 18 - "test_utils/mod.rs"
Cohesion: 0.08
Nodes (17): ControlledPermit, CustomEvent, DEADLINE, OnEventWatermarkGenerator, OutputLog, RecordingWatermarkOutput, RecordTimestampAssigner, SharedSplitOutput (+9 more)

### Community 19 - "Split"
Cohesion: 0.11
Nodes (8): ControlledRateLimiter, ControlledRateLimiterStrategy, HookLog, LimiterState, Split, splits(), TestHooks, TestState

### Community 20 - "provider_tests.rs"
Cohesion: 0.13
Nodes (15): CoordinatorExecutor, ManualWorkerExecutor, TestOperatorContext, Harness, harness(), NUM_SUBTASKS, OPERATOR_NAME, provider_async_handler_exception_fails_the_job() (+7 more)

### Community 21 - "Context"
Cohesion: 0.10
Nodes (4): Context, OperatorCoordinator, Provider, SourceCoordinatorProvider<R, S, C>

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "duration"
Cohesion: 0.10
Nodes (6): AscendingTimestampsWatermarks, AscendingTimestampsWatermarks<T>, BoundedOutOfOrdernessWatermarks, BoundedOutOfOrdernessWatermarks<T>, T, Object

### Community 24 - "SinkError"
Cohesion: 0.19
Nodes (5): Sink, SinkError, SinkWriter, WriterInit, SinkWriterOperator

### Community 25 - "ReaderRegistrationEvent"
Cohesion: 0.09
Nodes (4): AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent

### Community 27 - "SplitFetcher<E, S>"
Cohesion: 0.12
Nodes (9): Runner<E, S>, Custom, SplitFetcher<E, S>, Task, Add, Custom, Fetch, PauseOrResume (+1 more)

### Community 28 - "Interface contracts"
Cohesion: 0.14
Nodes (14): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 5. Record formats and connector transport, 6. Operators and state backends (+6 more)

### Community 29 - "CommitRequest"
Cohesion: 0.12
Nodes (7): CommitRequest, CommitState, Committed, Failed, Received, Retry, publish()

### Community 30 - "SplitEnumerator"
Cohesion: 0.14
Nodes (3): C, Source, SplitEnumerator

### Community 31 - "SourceError"
Cohesion: 0.23
Nodes (3): SourceError, SourceCoordinator<S, C, R>, write_checkpoint_bytes()

### Community 32 - "S"
Cohesion: 0.21
Nodes (5): ContextState, CoordinatorState, SourceCoordinator, SourceCoordinatorContext, SplitAssignmentTracker

### Community 33 - ".lock"
Cohesion: 0.33
Nodes (3): DeferrableCoordinator, DrainGuard, panic_message()

### Community 34 - "transactional_sink.rs"
Cohesion: 0.15
Nodes (8): decode_committable(), decode_rows(), decode_state(), encode_committable(), MAX_RETRIES, schema(), values(), Writer

### Community 35 - "CompletableFuture"
Cohesion: 0.14
Nodes (4): CompletableFuture, ExecutionAttemptId, OperatorEvent, RecordingGateway

### Community 36 - "provider.rs"
Cohesion: 0.27
Nodes (5): CoordinatorExecutorFactory, ScheduledExecutorFactory, CoordinatorServices, ProviderInner, SourceCoordinatorProvider

### Community 39 - "SplitEnumeratorContext"
Cohesion: 0.16
Nodes (3): DatastreamWatermark, SplitEnumeratorContext, unsupported_operation()

### Community 40 - "TransactionalSink"
Cohesion: 0.23
Nodes (9): External, Fault, KnownFailure, None, RetryTimes, RewriteTo, UnknownError, TransactionalCommitter (+1 more)

### Community 41 - "src/coordination.rs"
Cohesion: 0.23
Nodes (9): ComponentClosingUtils, CoordinatorHandle, DeferrableState, InnerCoordinatorProvider, NamedCall, NO_CHECKPOINT, RecreateCall, RecreateShared (+1 more)

### Community 42 - "Committer"
Cohesion: 0.23
Nodes (4): Committer, CommitterInit, attempt_pending(), CheckpointCommittables

### Community 43 - "CommittableMessage"
Cohesion: 0.11
Nodes (13): CollectorError, DuplicateSummary, IncompleteBatch, RetriesExhausted, TooManyCommittables, UnknownCheckpoint, UnknownSubtask, CommitReport (+5 more)

### Community 44 - "Koral SQL contract"
Cohesion: 0.18
Nodes (11): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+3 more)

### Community 45 - "tests/tracker.rs"
Cohesion: 0.24
Nodes (10): splits_assignment(), ids(), recording_the_same_split_twice_collapses_it(), restore_uses_the_version_stored_in_the_snapshot(), test_get_and_remove_splits_after_some_checkpoint(), test_get_and_remove_uncheckpointed_assignment(), test_on_checkpoint(), test_on_checkpoint_complete() (+2 more)

### Community 46 - "Koral architecture"
Cohesion: 0.20
Nodes (10): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Koral architecture, Module model, Product boundary (+2 more)

### Community 47 - "tests/fetcher.rs"
Cohesion: 0.12
Nodes (26): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_fetch_and_close_errors_preserve_first_and_suppressed_failures(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue() (+18 more)

### Community 52 - "types/src/lib.rs"
Cohesion: 0.06
Nodes (27): AcceptedChange, BoundSchema, ChangeBatch, check_nulls(), EventClock, Invalid, Change, Nullability (+19 more)

### Community 55 - "manager.rs"
Cohesion: 0.14
Nodes (10): ErrorHandler, FetcherResult, FetchTask, FetchTask<E>, FinishedHook, Runner, SplitFetcher, SynchronizationBatch<E> (+2 more)

### Community 57 - "contracts.rs"
Cohesion: 0.39
Nodes (16): checkpoint(), commit_all(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_counted_and_not_retried(), new_external(), restored_writer_state_round_trips_buffered_rows_and_batch_identity(), retries_exhausted_is_an_error_and_publishes_nothing() (+8 more)

### Community 59 - "FetcherErrors"
Cohesion: 0.13
Nodes (3): FetcherErrors, fetcher_errors(), SourceReaderManager

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.07
Nodes (26): Reenter, Batch, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split, after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation() (+18 more)

### Community 62 - "source.rs"
Cohesion: 0.13
Nodes (5): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, SplitEnumeratorContextExt, RecordingEnumeratorContext

### Community 63 - "util.rs"
Cohesion: 0.13
Nodes (4): Clock, relative_nanos(), RELATIVE_ORIGIN, SystemClock

### Community 64 - "QuiesceableContext"
Cohesion: 0.22
Nodes (5): QuiesceableContext, QuiesceState, Active, Failed, Quiescing

### Community 65 - "Flink port strategy"
Cohesion: 0.22
Nodes (8): Flink port strategy, How to port a unit, Next steps, Not ported, on purpose, Rules, The strategy in one paragraph, What deviates from Flink, and why, What exists

### Community 67 - "4. Connectors and the engine"
Cohesion: 0.50
Nodes (4): 4. Connectors and the engine, Binding and capabilities, Sink execution and commit, Source execution and recovery

### Community 70 - "Current implementation support"
Cohesion: 0.40
Nodes (5): Additional engine requirements, Current implementation support, Implemented, Kafka client feasibility, SQL runtime requirements

### Community 71 - "koral-connector-api"
Cohesion: 0.67
Nodes (4): koral-connector-api, koral-connector-base, koral-runtime, koral-types

### Community 72 - "Koral"
Cohesion: 0.67
Nodes (3): Check the contracts, Koral, Project contracts

### Community 86 - "Handover"
Cohesion: 0.10
Nodes (15): ActivePut, Availability, Available, Handover, Handover<T>, Inner, Lifecycle, Producer (+7 more)

### Community 89 - "SplitFetcherManager<E, S>"
Cohesion: 0.13
Nodes (3): Shared<E, S>, SingleThreadFetcherManager<E, S>, SplitFetcherManager<E, S>

### Community 97 - "source/fetcher.rs"
Cohesion: 0.13
Nodes (9): Inner, native_call(), RecordsProcessed, RunningTask, Change, Fetch, SplitFetcherTask, State (+1 more)

### Community 99 - "Connector-base source infrastructure"
Cohesion: 0.22
Nodes (9): API and ownership, Connector-base source infrastructure, Integration gaps, Native split fetchers, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Test support (+1 more)

### Community 105 - "ReaderOutput"
Cohesion: 0.11
Nodes (9): InputStatus, EndOfInput, MoreAvailable, NothingAvailable, ReaderOutput, MoveToNextSplitError, FinishCurrentFetch, UnknownSplit (+1 more)

### Community 107 - "fetcher_support/review_regressions.rs"
Cohesion: 0.14
Nodes (13): SplitsChange, Addition, Removal, GatedReader, isolated(), ReentrantReader, review_close_drainer_runs_while_retired_fetcher_occupies_supplied_blocking_pool(), review_m1_custom_wake_reenters_controls_and_assignment() (+5 more)

### Community 108 - "Reader"
Cohesion: 0.15
Nodes (9): Event, Added, Close, Fetch, Removed, Returned, Wake, Harness (+1 more)

### Community 111 - "S"
Cohesion: 0.27
Nodes (10): SourceOutput, SingleThreadFetcherManager, EofSourceOutput, RateLimitingSourceOutput, RecordEmitter, RecordEvaluator, SingleThreadMultiplexSourceReaderBase, SourceReaderBase (+2 more)

### Community 112 - "Runtime connector coordination"
Cohesion: 0.25
Nodes (7): Commit semantics (Flink `CommittableManager`), Coordinator contracts, Deliberately not ported, Runtime connector coordination, Sink lifecycle, Source coordination, Test support

### Community 115 - "Records"
Cohesion: 0.12
Nodes (3): Records, GatedBatch, ReentrantTask

### Community 117 - "tests/reader.rs"
Cohesion: 0.11
Nodes (32): values(), EndOfStreamAt, flink_add_split_to_existing_fetcher(), flink_deferred_watermark_multiplexer_combines_on_periodic_emit(), flink_duplicate_watermark_output_registration_panics(), flink_eof_evaluator_removes_split_and_suppresses_marker(), flink_eof_on_one_split_leaves_the_other_split_intact(), flink_eof_removal_survives_emitter_error_with_collect_time_state() (+24 more)

### Community 120 - "rate_limit.rs"
Cohesion: 0.14
Nodes (10): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+2 more)

### Community 121 - "Watermark"
Cohesion: 0.14
Nodes (4): Watermark, .MAX_WATERMARK, TestingWatermarkOutput, RecordingWatermarkOutput

### Community 129 - "T"
Cohesion: 0.06
Nodes (13): Callback, CompletableFuture<T>, FutureError, Failed, Timeout, Inner, State, Pending (+5 more)

### Community 132 - "InjectingManager"
Cohesion: 0.13
Nodes (6): FirstPoll<F>, flink_add_splits_initializes_state_and_hands_to_manager(), flink_all_fetchers_shutdown_with_leftover_queue_element_reports_more_available(), flink_pause_resume_routes_exact_assigned_splits(), harness_event(), InjectingManager

### Community 139 - "Fence"
Cohesion: 0.22
Nodes (4): Fence, FirstPoll, flink_gated_rate_limiter_rejects_zero_events(), flink_reader_output_reuses_split_identity()

### Community 145 - "SourceEvent"
Cohesion: 0.13
Nodes (4): SourceEvent, reader_context_routes_split_requests_and_source_events(), RecordingReaderContext, SourceEventWrapper

## Knowledge Gaps
- **61 isolated node(s):** `Unknown`, `Active`, `Idle`, `MoreAvailable`, `NothingAvailable` (+56 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 510 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **21 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `WatermarkOutput` connect `WatermarkOutput` to `T`, `src/eventtime.rs`, `S`, `TestReaderOutput`, `test_utils/mod.rs`, `duration`, `SinkError`, `Watermark`, `T`, `rate_limit.rs`, `source.rs`?**
  _High betweenness centrality (0.051) - this node is a cross-community bridge._
- **Are the 7 inferred relationships involving `WatermarkOutput` (e.g. with `.on_event()` and `.on_periodic_emit()`) actually correct?**
  _`WatermarkOutput` has 7 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Unknown`, `Active`, `Idle` to the rest of the system?**
  _61 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `sink_operators.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.09508196721311475 - nodes in this community are weakly interconnected._
- **Why does `SourceError` connect `SourceError` to `.lock`, `CompletableFuture`, `provider.rs`, `RecreateOnResetOperatorCoordinator`, `coordinator_tests.rs`, `ReaderOutput`, `src/coordination.rs`, `TestSplit`, `S`, `TestSource`, `coordinator.rs`, `MockSplitEnumerator`, `Context`, `SplitEnumerator`, `SinkError`, `rate_limit.rs`, `source.rs`?**
  _High betweenness centrality (0.047) - this node is a cross-community bridge._
- **Should `fetcher_support/mod.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.07822410147991543 - nodes in this community are weakly interconnected._
- **Why does `SplitEnumeratorContext` connect `SplitEnumeratorContext` to `coordinator_tests.rs`, `SourceCoordinatorContext<S>`, `TestSplit`, `context.rs`, `TestSource`, `coordinator.rs`, `MockSplitEnumerator`, `SplitEnumerator`, `SinkError`, `S`, `rate_limit.rs`, `source.rs`?**
  _High betweenness centrality (0.045) - this node is a cross-community bridge._