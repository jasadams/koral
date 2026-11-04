# Graph Report - flink-connector-runtime  (2026-11-04)

## Corpus Check
- 55 files · ~47,484 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 7 file(s) not represented in the graph (top: (none) 6, .toml 1)

## Summary
- 1378 nodes · 3081 edges · 83 communities (56 shown, 27 thin omitted)
- Extraction: 94% EXTRACTED · 6% INFERRED · 0% AMBIGUOUS · INFERRED: 176 edges (avg confidence: 0.56)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `5f180b15`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- sink_operators.rs
- Reader
- io
- WatermarkOutput
- SplitsChange
- ArchitectureTests
- SplitFetcherManager<E, S>
- .update_combined_watermark
- Event
- tests/executor_notifier.rs
- SplitReader
- Batch
- Records
- SplitEnumeratorContextExt
- tests/context.rs
- enumerator_coordinator_thread_and_backlog_routing
- IncompleteTask
- fetcher_support/mod.rs
- steps
- SplitFetcher<E, S>
- Interface contracts
- SinkError
- Koral SQL contract
- Koral architecture
- tests/fetcher.rs
- types/src/lib.rs
- README.md
- SplitFetcher
- transactional_sink.rs
- FetcherErrors
- Contributing
- tests/handover.rs
- RecordingEnumeratorContext
- manager.rs
- S
- 4. Connectors and the engine
- Current implementation support
- koral-checkpoint
- Koral
- koral-connector-conformance
- DefaultsEnumeratorContext
- Handover
- watermark.rs
- S
- RecordsWithSplitIds
- source/fetcher.rs
- Connector-base source infrastructure
- koral-connector-base
- SourceReaderBase<E, T, S, SplitStateT, H, EM, M>
- fetcher_support/review_regressions.rs
- Reader
- S
- Runtime connector coordination
- Fence
- SplitFetcherTask
- tests/reader.rs
- rate_limit.rs
- Watermark
- T
- MockReader
- Harness
- Split
- recording_multiplexer
- TestRecord
- SourceReaderHooks
- SplitEnumeratorContext
- reader_support/mod.rs
- InjectingManager
- Handover<T>
- ProducerControl
- TestReaderOutput
- SplitFetcherTask
- Fence
- Event
- RecordingReaderContext
- .poll
- SourceEvent
- sequence_output

## God Nodes (most connected - your core abstractions)
1. `T` - 51 edges
2. `Harness` - 35 edges
3. `TestRecord` - 32 edges
4. `WatermarkOutput` - 30 edges
5. `Records` - 28 edges
6. `SinkError` - 28 edges
7. `Reader` - 25 edges
8. `SourceReaderBase<E, T, S, SplitStateT, H, EM, M>` - 24 edges
9. `Handover` - 23 edges
10. `SplitReader` - 23 edges

## Surprising Connections (you probably didn't know these)
- `cancelled_close_wait_keeps_fetcher_owned_until_a_later_join()` --calls--> `park()`  [INFERRED]
  crates/connector-base/tests/fetcher.rs → crates/connector-base/tests/handover.rs
- `flink_native_errors_wake_reader_and_failed_empty_assignment_is_not_reaped()` --calls--> `park()`  [INFERRED]
  crates/connector-base/tests/fetcher.rs → crates/connector-base/tests/handover.rs
- `flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined()` --calls--> `park()`  [INFERRED]
  crates/connector-base/tests/fetcher.rs → crates/connector-base/tests/handover.rs
- `QueueState` --references--> `T`  [INFERRED]
  crates/connector-base/src/handover.rs → crates/connector-base/src/source/reader.rs
- `Inner` --references--> `T`  [INFERRED]
  crates/connector-base/src/handover.rs → crates/connector-base/src/source/reader.rs

## Import Cycles
- 2-file cycle: `crates/connector-base/src/source/context.rs -> crates/connector-base/src/source/reader.rs -> crates/connector-base/src/source/context.rs`

## Communities (83 total, 27 thin omitted)

### Community 0 - "sink_operators.rs"
Cohesion: 0.10
Nodes (36): already_committed_counts_as_committed(), barrier_after_end_of_input_emits_nothing(), barrier_flushes_then_emits_summary_and_committables(), batch(), checkpoint_with_missing_subtask_is_not_committed(), committable(), committable_before_its_summary_is_rejected(), committer_error_fails_the_attempt() (+28 more)

### Community 1 - "Reader"
Cohesion: 0.16
Nodes (3): Paused, Gate, Reader

### Community 2 - "io"
Cohesion: 0.21
Nodes (8): NO_TIMESTAMP, RecordOutput, SourceOutputWithWatermarks, TimestampAssigner, WatermarkGenerator, flink_source_output_uses_no_timestamp_and_emits_event_before_watermark(), sequence_output(), RecordTimestampAssigner

### Community 3 - "WatermarkOutput"
Cohesion: 0.20
Nodes (3): WatermarkOutput, WatermarkOutputMultiplexer, EmitEventTimestamp

### Community 4 - "SplitsChange"
Cohesion: 0.22
Nodes (5): SplitsChange, Addition, Removal, GatedReader, ReentrantReader

### Community 5 - "ArchitectureTests"
Cohesion: 0.08
Nodes (4): audit(), check(), ArchitectureTests, CheckLauncherTests

### Community 8 - "Event"
Cohesion: 0.20
Nodes (8): bounded(), Event, Added, Close, Fetch, Removed, Returned, Wake

### Community 9 - "tests/executor_notifier.rs"
Cohesion: 0.08
Nodes (18): Executor, ExecutorNotifier, ScheduledExecutor, Delivered, ErrorDelivery, flink_basic_result_runs_callable_on_worker_and_handler_on_notify(), flink_exception_in_callable_is_delivered_to_the_handler(), flink_handler_panic_while_handling_a_result_reaches_the_notify_executor() (+10 more)

### Community 14 - "tests/context.rs"
Cohesion: 0.10
Nodes (8): enumerator_assign_split_delegates_to_assign_splits(), NonCloneSplit, reader_context_current_parallelism_default_is_unsupported(), reader_context_emit_watermark_default_is_unsupported(), splits_assignment_constructors_and_display(), TestDatastreamWatermark, TestEvent, typed_call_async_periodic_delivers_each_result_in_order()

### Community 18 - "fetcher_support/mod.rs"
Cohesion: 0.14
Nodes (5): DEADLINE, Native, park(), Probe, Signal

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 27 - "SplitFetcher<E, S>"
Cohesion: 0.16
Nodes (7): SplitFetcher<E, S>, Task, Add, Custom, Fetch, PauseOrResume, Remove

### Community 28 - "Interface contracts"
Cohesion: 0.14
Nodes (14): 10. Applications, composition and cross-cutting services, 11. Required proof of the boundaries, 12. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 5. Record formats and connector transport, 6. Operators and state backends (+6 more)

### Community 43 - "SinkError"
Cohesion: 0.05
Nodes (29): CommitRequest, CommitState, Committed, Failed, Received, Retry, Committer, CommitterInit (+21 more)

### Community 44 - "Koral SQL contract"
Cohesion: 0.18
Nodes (11): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+3 more)

### Community 46 - "Koral architecture"
Cohesion: 0.20
Nodes (10): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Koral architecture, Module model, Product boundary (+2 more)

### Community 47 - "tests/fetcher.rs"
Cohesion: 0.15
Nodes (16): cancelled_close_wait_keeps_fetcher_owned_until_a_later_join(), flink_close_continues_draining_after_native_batch_recycle_failure(), flink_close_drains_retired_fetchers_and_recycles_queued_batches(), flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined(), flink_dropping_final_batch_does_not_claim_records_processed(), flink_empty_and_removed_splits_keep_finished_ids_in_native_batches(), flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue(), flink_idle_and_sticky_availability_follow_finished_batch_enqueue() (+8 more)

### Community 52 - "types/src/lib.rs"
Cohesion: 0.06
Nodes (27): AcceptedChange, BoundSchema, ChangeBatch, check_nulls(), EventClock, Invalid, Change, Nullability (+19 more)

### Community 55 - "SplitFetcher"
Cohesion: 0.17
Nodes (5): ErrorHandler, FetchTask<E>, Runner, Runner<E, S>, SynchronizationBatch<E>

### Community 57 - "transactional_sink.rs"
Cohesion: 0.08
Nodes (34): checkpoint(), commit_all(), committer_of(), committing_twice_does_not_duplicate_rows(), known_failure_is_not_retried(), new_external(), restored_writer_state_round_trips_buffered_rows_and_batch_identity(), retries_exhausted_is_an_error_and_publishes_nothing() (+26 more)

### Community 59 - "FetcherErrors"
Cohesion: 0.08
Nodes (5): FetcherErrors, fetcher_errors(), ReaderAvailability, SingleThreadFetcherManager<E, S>, SourceReaderManager

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.07
Nodes (25): Reenter, Probe, Reader, registered_full_put_wake_keeps_last_records_until_enqueue_before_finished_callback(), Split, after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription() (+17 more)

### Community 62 - "RecordingEnumeratorContext"
Cohesion: 0.21
Nodes (4): BoxedCallable, BoxedHandler, BoxedPeriodicCallable, RecordingEnumeratorContext

### Community 63 - "manager.rs"
Cohesion: 0.17
Nodes (3): FinishedHook, Shared, SplitFetcherManager

### Community 67 - "4. Connectors and the engine"
Cohesion: 0.50
Nodes (4): 4. Connectors and the engine, Binding and capabilities, Sink execution and commit, Source execution and recovery

### Community 70 - "Current implementation support"
Cohesion: 0.40
Nodes (5): Additional engine requirements, Current implementation support, Implemented, Kafka client feasibility, SQL runtime requirements

### Community 71 - "koral-checkpoint"
Cohesion: 1.00
Nodes (3): koral-operator-api, koral-runtime, koral-types

### Community 72 - "Koral"
Cohesion: 0.67
Nodes (3): Check the contracts, Koral, Project contracts

### Community 76 - "DefaultsEnumeratorContext"
Cohesion: 0.20
Nodes (6): ReaderInfo, SplitsAssignment, DefaultsEnumeratorContext, enumerator_context_routes_events_no_more_splits_and_registrations(), TestSplit, typed_call_async_delivers_success_and_error()

### Community 86 - "Handover"
Cohesion: 0.23
Nodes (8): ActivePut, Availability, Available, Inner, Lifecycle, ProducerControl, ProducerState, QueueState

### Community 88 - "watermark.rs"
Cohesion: 0.15
Nodes (9): CombinedWatermarkStatus, IdlenessState, Active, Idle, Unknown, ImmediateOutput, MultiplexerState, PartialWatermark (+1 more)

### Community 97 - "source/fetcher.rs"
Cohesion: 0.20
Nodes (9): Handover, Producer, FetcherResult, FetchTask, Inner, native_call(), RecordsProcessed, State (+1 more)

### Community 99 - "Connector-base source infrastructure"
Cohesion: 0.25
Nodes (8): API and ownership, Connector-base source infrastructure, Integration gaps, Native split fetchers, Pinned upstream and adaptations, Source coordination contexts, Source reader base, Upstream test mapping

### Community 105 - "SourceReaderBase<E, T, S, SplitStateT, H, EM, M>"
Cohesion: 0.12
Nodes (9): ReaderOutput, InputStatus, EndOfInput, MoreAvailable, NothingAvailable, MoveToNextSplitError, FinishCurrentFetch, UnknownSplit (+1 more)

### Community 107 - "fetcher_support/review_regressions.rs"
Cohesion: 0.27
Nodes (8): isolated(), review_close_drainer_runs_while_retired_fetcher_occupies_supplied_blocking_pool(), review_m1_custom_wake_reenters_controls_and_assignment(), review_m1_reader_wake_reenters_manager_and_fetcher(), review_m2_blocked_native_recycle_does_not_block_close_timeout(), review_m3_expired_drainer_is_reaped_before_needed_successor(), review_m3_retry_cannot_overtake_retained_native_batch_recycle(), review_minor_warns_for_drainer_only_timeout()

### Community 108 - "Reader"
Cohesion: 0.27
Nodes (4): SplitFetcher, Harness, Split, splits()

### Community 111 - "S"
Cohesion: 0.26
Nodes (9): SourceReaderContext, SingleThreadFetcherManager, EofSourceOutput, RecordEvaluator, SingleThreadMultiplexSourceReaderBase, SingleThreadMultiplexSourceReaderBase<E, T, S, SplitStateT, H, EM>, SourceReaderBase, SplitContext (+1 more)

### Community 112 - "Runtime connector coordination"
Cohesion: 0.50
Nodes (4): Commit semantics (Flink `CommittableManager`), Deliberately not ported, Runtime connector coordination, Sink lifecycle

### Community 117 - "tests/reader.rs"
Cohesion: 0.12
Nodes (23): EndOfStreamAt, flink_add_split_to_existing_fetcher(), flink_availability_tracks_current_fetch_and_queue(), flink_eof_evaluator_removes_split_and_suppresses_marker(), flink_eof_on_one_split_leaves_the_other_split_intact(), flink_eof_removal_survives_emitter_error_with_collect_time_state(), flink_fetcher_error_surfaces_instead_of_idle_or_end(), flink_finish_error_clears_current_fetch_without_recycle() (+15 more)

### Community 120 - "rate_limit.rs"
Cohesion: 0.13
Nodes (11): GatedPermit, GatedRateLimiter, GatedState, no_op(), NoOpRateLimiter, NoOpRateLimiterStrategy, per_checkpoint(), PerCheckpointRateLimiterStrategy (+3 more)

### Community 121 - "Watermark"
Cohesion: 0.20
Nodes (3): Watermark, .MAX_WATERMARK, RecordingWatermarkOutput

### Community 122 - "T"
Cohesion: 0.14
Nodes (6): SourceOutput, SourceOutputWithWatermarks<T>, EofSourceOutput<T, S, SplitStateT, H>, RateLimitingSourceOutput, RateLimitingSourceOutput<T>, T

### Community 123 - "MockReader"
Cohesion: 0.13
Nodes (3): Batch, MockReader, ReaderState

### Community 125 - "Split"
Cohesion: 0.15
Nodes (5): ControlledRateLimiter, ControlledRateLimiterStrategy, Paused, Split, splits()

### Community 126 - "recording_multiplexer"
Cohesion: 0.21
Nodes (12): flink_deferred_watermark_multiplexer_combines_on_periodic_emit(), flink_duplicate_watermark_output_registration_panics(), flink_immediate_updates_account_for_deferred_state(), flink_missing_watermark_output_panics(), flink_removing_a_low_split_unblocks_the_watermark(), flink_removing_highest_does_not_retract_the_watermark(), flink_removing_lowest_does_not_immediately_advance(), flink_watermark_multiplexer_advances_on_idleness_and_reactivates() (+4 more)

### Community 127 - "TestRecord"
Cohesion: 0.13
Nodes (10): OnEventWatermarkGenerator, OutputLog, SharedSplitOutput, SplitRecordOutput, TestEmitter, TestRecord, Active, Idle (+2 more)

### Community 128 - "SourceReaderHooks"
Cohesion: 0.17
Nodes (3): RecordEmitter, SourceReaderHooks, SplitContext<T, S, SplitStateT>

### Community 129 - "SplitEnumeratorContext"
Cohesion: 0.17
Nodes (3): DatastreamWatermark, SplitEnumeratorContext, unsupported_operation()

### Community 130 - "reader_support/mod.rs"
Cohesion: 0.17
Nodes (8): ControlledPermit, CustomEvent, DEADLINE, HookLog, LimiterState, TestHooks, TestReader, TestState

### Community 132 - "InjectingManager"
Cohesion: 0.19
Nodes (5): flink_add_splits_initializes_state_and_hands_to_manager(), flink_all_fetchers_shutdown_with_leftover_queue_element_reports_more_available(), flink_pause_resume_routes_exact_assigned_splits(), harness_event(), InjectingManager

### Community 134 - "ProducerControl"
Cohesion: 0.36
Nodes (4): Producer<T>, PutError, Interrupted, Released

### Community 138 - "SplitFetcherTask"
Cohesion: 0.25
Nodes (5): RunningTask, Change, Custom, Fetch, SplitFetcherTask

### Community 139 - "Fence"
Cohesion: 0.22
Nodes (4): Fence, FirstPoll, flink_gated_rate_limiter_rejects_zero_events(), flink_reader_output_reuses_split_identity()

### Community 140 - "Event"
Cohesion: 0.29
Nodes (7): Event, Added, Close, Fetch, Removed, Returned, Wake

### Community 145 - "SourceEvent"
Cohesion: 0.17
Nodes (3): SourceEvent, reader_context_routes_split_requests_and_source_events(), RecordingReaderContext

## Knowledge Gaps
- **55 isolated node(s):** `koral-connector-base`, `Custom`, `Fetch`, `Fetch`, `Change` (+50 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 343 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **27 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `SplitReader` connect `SplitReader` to `source/fetcher.rs`, `Reader`, `SplitsChange`, `Records`, `S`, `SplitFetcher`, `rate_limit.rs`, `S`, `MockReader`, `tests/handover.rs`, `manager.rs`?**
  _High betweenness centrality (0.058) - this node is a cross-community bridge._
- **Are the 24 inferred relationships involving `T` (e.g. with `Handover` and `.poll()`) actually correct?**
  _`T` has 24 INFERRED edges - model-reasoned connections that need verification._
- **What connects `koral-connector-base`, `Custom`, `Fetch` to the rest of the system?**
  _55 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `sink_operators.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.10463659147869674 - nodes in this community are weakly interconnected._
- **Why does `Records` connect `Records` to `source/fetcher.rs`, `Reader`, `InjectingManager`, `SplitReader`, `Batch`, `Reader`, `MockReader`, `S`, `tests/fetcher.rs`, `SplitFetcherTask`, `SplitFetcher`, `rate_limit.rs`, `FetcherErrors`, `Harness`, `tests/handover.rs`, `manager.rs`?**
  _High betweenness centrality (0.037) - this node is a cross-community bridge._
- **Are the 3 inferred relationships involving `Harness` (e.g. with `SourceReaderContext` and `SplitFetcher`) actually correct?**
  _`Harness` has 3 INFERRED edges - model-reasoned connections that need verification._
- **Should `ArchitectureTests` be split into smaller, more focused modules?**
  _Cohesion score 0.08362369337979095 - nodes in this community are weakly interconnected._