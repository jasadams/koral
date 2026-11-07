# Connector-base source infrastructure

This crate ports Flink's bounded handover and native split-fetcher implementation.
It has no engine runtime, graph-facing source reader, native client or checkpoint
implementation. Its only shared contract is `koral-connector-api`. The manager uses a
supplied Tokio runtime handle and owns/joins its fetcher tasks; it creates no
per-connector executor or generic task-service framework.

## API and ownership

`Handover<T>::new(capacity)` takes an explicit nonzero item bound. `producer()`
returns an owned handle without a fixed registration ceiling, matching upstream.
Each non-cloneable `Producer<T>` can have one outstanding `put(&mut self, item)`.
Successful put transfers the item once into the FIFO. A full queue suspends
through Tokio `Notify`. `PutError::Interrupted(item)` and `Released(item)`
return the original item without enqueueing it.

`ProducerControl::wake_up()` targets exactly one producer. Requests coalesce and
remain sticky until a put encounters a full queue; an immediately successful put
does not consume the flag. Capacity wins if a woken producer resumes after space
has become available, as upstream. This is a graceful interruption, not terminal
shutdown. The caller must stop/retry according to its own fetcher lifecycle.

`release()` is permanent and idempotent, returning false while a put is active,
including after wakeup but before that future resumes. Call again after it exits.
Dropping a producer releases it automatically. Control handles are weak and
cannot recreate released state or target a replacement producer. Dropping a put
future removes its notification registrations and drops its unqueued item; use
targeted wakeup when the caller needs the item back. Dropping/canceling a put
does not clear an unconsumed sticky wakeup request.

Consumer usage is `poll()`, then `availability().wait().await` if empty.
Availability is a snapshot: once ready, it stays ready. Empty and last-item polls
reset the queue's current snapshot. `notify_available()` can signal without data;
consumers inspect their external control/error condition and poll again to reset
availability. Availability does not reserve an item and never means End.
No callback is invoked while queue/lifecycle mutexes are held. Poisoned internal
mutexes panic rather than silently continue with potentially inconsistent state.

The item bound covers queued elements, not producer count, pending producer items,
item bytes, row credits, native buffers or whole-process RSS. Each producer owns
at most one pending item. There is no historical producer-ID map or retained waiter
registry; producer state follows live handles and active futures. Caller-retained old
availability snapshots/control handles/released producer objects are caller-owned
and can retain their own small allocations. Rust's deliberate `mem::forget`
leaks are outside RAII cleanup guarantees.

## Pinned upstream and adaptations

Apache Flink revision **`c48b1f1746dfd8d38858fd35468f5ab90797513d`**:

- Implementation: `flink-connectors/flink-connector-base/src/main/java/org/apache/flink/connector/base/source/reader/synchronization/FutureCompletingBlockingQueue.java`.
- Tests: `flink-connectors/flink-connector-base/src/test/java/org/apache/flink/connector/base/source/reader/synchronization/FutureCompletingBlockingQueueTest.java`.
- Source URL prefix: `https://github.com/apache/flink/blob/c48b1f1746dfd8d38858fd35468f5ab90797513d/`.
- Upstream root `LICENSE` and `NOTICE` are retained in
  `../../licenses/flink/`. The crate `NOTICE` retains the applicable ASF
  attribution. Upstream's other root notices describe components not copied here.
  Only trailing blank lines in the copied NOTICE are normalized. Source and
  adapted tests carry ASF headers and modification statements.

| Upstream responsibility | Rust implementation |
|---|---|
| Queue capacity and FIFO | `Handover`, mutex-protected `VecDeque` |
| `currentFuture`, available/unavailable transitions | `Availability`, atomic completion plus Tokio notification |
| `put`, `waitOnPut`, per-producer condition/flag | `Producer::put`, Tokio notifications, private lifecycle state |
| `wakeUpPuttingThread`, `releaseProducer` | `ProducerControl::wake_up/release`, RAII drop |
| `waitingPutters` across signalled interval | `ActivePut` guard, including cancellation cleanup |
| `poll`, size, empty, remaining capacity | `poll`, `len`, `is_empty`, `remaining_capacity` |

Explicit Rust-specific deviations:

1. Async futures replace Java blocking threads. Tokio owns notification waiter
   bookkeeping; no custom scheduler/waker list is introduced. Dequeue broadcasts
    space to registered producers rather than selecting one condition. This
   avoids FLINK-37663 stranded-producer failures, including cancellation after a
   signal. Contending producer fairness is unspecified; queued items remain FIFO.
2. Opaque handles replace integer thread IDs. There is no fixed producer ceiling;
   inactive release permanently disables
   that handle. A stale control cannot recreate state. There is one active put per
   producer, enforced by Rust's mutable borrow.
3. Availability is returned as a snapshot with async `wait`, not a shared Java
   `CompletableFuture`. Reset creates a new snapshot; old snapshots remain ready.
   Completion state changes under the lock, but wake callbacks run after unlocking
   to allow reentrancy. There is no reflection or shared runtime sentinel.
4. Capacity is explicit, so the Java default-capacity/options collaborator is not
   ported. There is no production blocking `take` (upstream is test-only), no
   nullable element convention, and no `peek`: returning a borrowed item across
   the lock is unsafe, while cloning arbitrary `T` under the lock can reenter.
   `Option<T>` can still be used as an element type without ambiguity.
5. Future cancellation replaces thread interruption and drops the unqueued owned
   item. Targeted interruption returns it. Release returns an explicit busy result
   instead of silently refusing. No public engine contract changes are needed.

For handover, Tokio notification facilities and
Rust ownership replace `ConditionAndFlag`, `Condition`, `CompletableFuture`, and
`AvailabilityProvider.AVAILABLE`. Flink options, runtime reflection, exception
wrappers and Java testing utilities are not dependencies of the Rust slice.

## Upstream test mapping

All names below refer to `FutureCompletingBlockingQueueTest` at the pinned revision.
Rust tests are in `tests/handover.rs` unless stated otherwise.

| Upstream test(s) | Rust evidence |
|---|---|
| `testBasics`, `testPoll`, `testPollEmptyQueue`, `testSpecifiedQueueCapacity` | `basics_fifo_capacity_and_empty_poll` (peek excluded as above) |
| `testWakeUpPut` | `targeted_wakeup_is_sticky_until_a_full_put_and_coalesces` |
| `testWakeUpDoesNotStrandAnotherPutter` (FLINK-37663) | `flink_37663_woken_putter_does_not_strand_another_putter` |
| `testReleaseProducerBoundsTheWakeupState` | `producer_churn_drops_state_and_does_not_retain_history` (10,000 lifecycles) |
| `testReleaseProducerOnlyRemovesTheTargetState` | `release_is_targeted_idempotent_and_stale_handles_cannot_recreate_state` (unknown numeric IDs replaced by expired weak handles) |
| `testReleaseProducerIsRefusedWhileTheProducerIsParked`, `testReleaseProducerIsRefusedAfterSignalBeforePutterReacquiresLock` | `release_refused_while_parked_and_after_signal_before_resume` (both intervals deterministic) |
| `testInterruptedPutterDoesNotPreventProducerRelease` | `cancellation_returns_registration_and_drops_only_unqueued_owned_item`, `cancelled_parked_or_signalled_putter_does_not_strand_another` |
| `testConcurrency` | `concurrent_producers_and_consumers_deliver_every_value_once` (5 producers, 5 consumers, 50,000 exact independent expected values, wake-driven consumers) |
| `testUnavailableWhenEmpty`, `testImmediatelyAvailableAfterPut`, `testFutureBecomesAvailableAfterPut`, `testUnavailableWhenBecomesEmpty` | `availability_snapshots_survive_drain_and_late_subscription` |
| `testAvailableAfterNotifyAvailable`, `testFutureBecomesAvailableAfterNotifyAvailable`, `testPollResetsAvailability` | `explicit_notification_resets_without_idle_spin` |
| `testQueueDefaultCapacity`, `testQueueUsesShortCircuitFuture` | Deliberately not ported: explicit bounds and no Java/runtime sentinel |

Additional Rust cases cover multiple consumers and false-positive availability,
empty-poll/subscription races (10,000 wake-driven handovers), canceled signalled
putters, registration without a fixed ceiling, stale handles and drop ownership.
`src/handover_tests.rs` checks all four callback paths with actual reentry after
checking both locks nonblockingly (a broken implementation fails without hanging).
Deterministic lifecycle tests first register an actual pending future/waker, then
require a wake before continuation with a 10-second bound. Concurrency tests use
Tokio tasks, bounded deadlines and `JoinSet` abort-on-drop cleanup; no consumer
busy-spin, sleep-based scheduling guesses or ignored tests are used.

## Native split fetchers

The reader-tree paths below are relative to
`flink-connectors/flink-connector-base/src/main/java/org/apache/flink/connector/base/source/reader/`
at the pinned revision above.

| Rust under `src/source/` | Upstream implementation |
|---|---|
| `records.rs` | `RecordsWithSplitIds.java` |
| `split_reader.rs` | `splitreader/SplitReader.java`, `SplitsChange`, `SplitsAddition`, `SplitsRemoval`; `SourceSplit` lives in connector-api |
| `fetcher.rs` | `fetcher/SplitFetcher`, `FetchTask`, `SplitFetcherTask`, `AddSplitsTask`, `RemoveSplitsTask`, `PauseOrResumeSplitsTask` |
| `manager.rs` | `fetcher/SplitFetcherManager`, `SingleThreadFetcherManager` |

Built-in Java task classes are a Rust command enum. Splits remain generic shared
descriptors with exact string IDs; the helper does not encode transport positions
or change the engine's source/connector/checkpoint interfaces. `FetchTask` retains
its fetched-but-not-put batch across a wakeup and enqueues before announcing finished
splits. The consuming reader normally recycles processed batches; manager close
recycles the batches it drains. Dropping a batch is not evidence of
`recycle()` or permission to close a reader waiting for records processing.

Owner-approved mappings are:

- Inject an existing Tokio handle instead of constructing a private cached pool;
  the manager retains and joins its own tasks using Tokio `JoinSet`.
- Remove the extra handover producer-registration ceiling to preserve upstream
  replacement fetchers overlapping a retired fetcher's shutdown. Item capacity
  stays bounded; no fetcher-creation refusal policy is added.
- Preserve Java's reentrant fetcher-control locking using `parking_lot`'s
  reentrant mutex and Tokio notifications for native idle/resume waits. Wake
  callbacks may reenter controls; no new callback restriction is imposed.
- Run the single serial close drainer on its own manager-owned named `std::thread`
  instead of the supplied runtime's bounded blocking pool, matching upstream's
  cached-executor guarantee that submitted drain work runs while retired fetchers
  block on the queue.

`close(timeout)` remains the upstream-style helper: it requests shutdown and drains
queued records, but can warn/return on timeout while native tasks still exist.
The manager retains those tasks; cancellation of the close wait also retains them.
Keep the manager and supplied runtime alive and continue joining until actual
termination. This helper return is **not** Koral participant Closed.

`tests/fetcher.rs` maps scenarios from `SplitFetcherTest`, `SplitFetcherManagerTest`
and `SplitFetcherPauseResumeSplitReaderTest` in its source comments. Evidence includes:

- `flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue`.
- `flink_idle_shutdown_requires_final_batch_recycle_not_drop_or_empty_poll`.
- `flink_close_continues_draining_after_native_batch_recycle_failure`.
- `flink_native_errors_wake_reader_and_failed_empty_assignment_is_not_reaped`.
- `flink_replacement_fetcher_starts_while_retired_reader_still_owns_producer`.
- `flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined`.

`src/source/fetcher_tests.rs` additionally registers a full-put wake before testing
targeted interruption. Native test readers assert serialized access. These are
native-thread/lifecycle tests with mock readers, not file/Kafka I/O qualification.

## Source reader base

`src/source/{reader,rate_limit}.rs` port the layer above the fetchers. Paths are
relative to the pinned Flink tree.

| Rust | Upstream implementation |
|---|---|
| `reader.rs` | connector-base `SourceReaderBase`, `SingleThreadMultiplexSourceReaderBase`, `RecordEmitter`, `RecordEvaluator` |
| `rate_limit.rs` | core `RateLimiter`, `RateLimiterStrategy`, `GatedRateLimiter`, `NoOpRateLimiter` |
| `reader_options.rs` | connector-base `SourceReaderOptions` and core `PipelineOptions.ALLOW_UNALIGNED_SOURCE_SPLITS` |

`SingleThreadMultiplexSourceReaderBase::from_configuration` is the constructor taking a
`Configuration`: it reads the element queue capacity, the close timeout (milliseconds) and
whether unaligned source splits are allowed from the options in `reader_options.rs`, and
refuses a capacity that is not positive with the text of
`FutureCompletingBlockingQueue`, `capacity must be > 0`. A negative close timeout acts as
zero (`close_timeout()` returns the value used; the accessor has no Flink counterpart), as in Flink, where `close` then skips its drain loop and `awaitTermination` returns at once.
`tests/reader_options.rs` checks the keys, defaults, parsing and this constructor.

`SourceOutputWithWatermarks` lives in `koral-runtime` `source::output`, as Flink
places the type in its runtime module. The reader tests use the `TestRecordOutput`
seam and the `WatermarkedSplitOutput` recording double in `test_utils` because this
crate must not depend on the runtime crate.

## Test support

The `test-utils` feature exposes `test_utils`: split/record readers, the reader
context and output recorders, the controlled rate limiter and the async harness
shared by this crate's tests. The crate
dev-depends on itself with that feature; the architecture checker allows a self
edge only as a dev-dependency that activates a declared feature.

The flink-core `SourceSplit`, `SourceEvent`, `SourceOutput`, `ReaderOutput`,
`InputStatus`, `Watermark`, `WatermarkOutput`, `WatermarkGenerator`,
`TimestampAssigner` and `WatermarkOutputMultiplexer` contracts now live in
`koral-connector-api` (`source`, `io`, `eventtime`); this crate re-exports the
ones its reader layer requires plus the multiplexer and listener types that keep
the reader-facing module paths stable.

The reader owns per-split mutable state, iterates records across splits, and on
fetch completion removes finished split state, releases the split output, invokes
the finish hook and recycles the batch exactly once. It exposes upstream's
availability, snapshot, checkpoint-completion, add/no-more-splits, event,
pause/resume and close behaviour, plus the optional EOF-record evaluator,
per-split watermark/idleness multiplexing and rate limiting.

Split state is shared with the emitter as `Rc<RefCell<_>>` so the EOF wrapper can
read the live state during `collect`, as Java's shared mutable object allows; the
descriptor is captured at that instant, the marker is suppressed before the inner
output, and the pending removal is issued immediately after the emitter returns,
including on error. This is the Rust mapping of Flink's non-thread-safe reader.

`SourceEvent` is downcastable (`Any`) because Java callers cast marker events.
`DataOutput`/`SourceOutput::collect` are fallible so a downstream emission error
surfaces through `poll_next` as Java's chained-operator exception does. Optional
EOF/rate-limit features are constructor-final, matching upstream.

Known port boundaries: the Guava-backed `perSecond` strategy is an external-library
feature (like the JVM/MDC exclusions); the traits remain available for a connector
implementation. `SourceOperator` performs eager split-output pre-registration in
`emit_next`/`handle_add_splits`; this reader base still creates its own split
outputs on first use, and the tests pre-register explicitly where needed.
`close(timeout)` keeps the manager-helper semantics above and is not participant
Closed.

`tests/reader.rs` maps `SourceReaderTestBase`, `SourceReaderBaseTest`,
`WatermarkOutputMultiplexerTest` and `GatedRateLimiterTest` scenarios in its
source comments, with 42 reader tests. The `SourceOutputWithWatermarksTest`
scenarios live with that type in `crates/runtime/tests/source_output.rs`.

## Source coordination contexts

`koral-connector-api` `source` ports the flink-core connector-facing coordination API.

| Rust | Upstream (flink-core `api/connector/source/`) |
|---|---|
| `SourceReaderContext` | `SourceReaderContext.java` |
| `SplitEnumeratorContext<S>` | `SplitEnumeratorContext.java` |
| `SplitEnumeratorContextExt<S>` | Java's generic `callAsync` methods |
| `ReaderInfo<S>` | `ReaderInfo.java` |
| `SplitsAssignment<S>` | `SplitsAssignment.java` |

`SourceReaderBase` and `SingleThreadMultiplexSourceReaderBase` implement the
`koral-connector-api` `SourceReader` contract. Checkpoint ids are `u64`. The trait's
`is_available` returns a `'static` boxed future built from the reader's
`availability()` snapshot, so the operator can retain it across `poll_next` calls;
every returned future wakes when the queue gains data. `close` is async because it
awaits the fetcher manager's close/drain, joining the native tasks when that
completes within `close_timeout`. `SourceReaderBase` stores the supplied
`Rc<dyn SourceReaderContext>` and exposes it through `context()`, matching Flink's
protected `context` field; every reader
constructor takes it after `hooks`. A connector supplies the same `Rc` to its
reader and to its hooks when a hook needs to request splits or send events.

`SourceEvent` is `Any + Send` so a boxed event can cross the reader/coordinator
boundary; call `as_any` on the trait object (`event.as_ref().as_any()`) to
recover the concrete payload. Java's marker interface is `Serializable`, a
stronger cross-process requirement than Rust's `Send`.

`SplitEnumeratorContext` is object-safe. Java's generic `<T> callAsync(...)` is
not dynamically dispatchable in Rust, so the trait exposes erased `*_boxed`
registrations and the blanket `SplitEnumeratorContextExt` restores the typed
`call_async`/`call_async_periodic` form. A downcast mismatch is a registration
contract violation and panics rather than dropping a result.

`ReaderInfo` shares its reported-split slice through `Arc<[S]>`, mirroring Java's
shared `ReaderInfo` references without requiring `S: Clone`. `SplitsAssignment`
uses a deterministic `BTreeMap`; upstream does not define assignment-map
iteration order. Java stores and returns the caller's mutable map; Rust owns the
map and returns a shared view, so callers cannot mutate an assignment in place.
`Display` is diagnostic and follows Rust's map formatting rather than Java's
exact `HashMap.toString` text.

`SourceReaderContext::emit_watermark` takes `DatastreamWatermark`, the
`org.apache.flink.api.common.watermark.Watermark` interface with `identifier()`,
not the event-time `Watermark` used by `ReaderOutput`.

Accepted exclusions: `metricGroup`, `getConfiguration`, `getUserCodeClassLoader`
and `getJobInfo` are JVM/runtime integration boundaries already excluded from
this port. The default-throwing Java methods (`currentParallelism`,
`emitWatermark`, attempt-aware event dispatch, attempt reader maps,
`setIsProcessingBacklog`) map to documented panics.

`tests/context.rs` has 16 cases covering registration data, routing, default
methods, typed async delivery and `SourceEvent`'s `Send` boundary; the reader
target adds `flink_reader_context_is_shared_with_the_start_hook`.

## Integration gaps

The next slice must supply graph-facing source controls and connector-owned
recovery. The queue does not close automatically on producer exhaustion and does
not declare source End outside the reader's upstream End logic. The reader/fetcher
owner must explicitly notify control/error changes and supervise tasks through
shutdown.

The source operator and source coordinator are implemented in `koral-runtime`;
the checkpoint integration and concrete connectors remain future slices. Generic
items can represent caller-owned batches; this alone does not establish those
batches' admission or recovery correctness. Parent canonical documentation owns
the approved architecture/status changes. The classified connector-base role
allows only `koral-connector-api`, Tokio and the owner-pinned `parking_lot` in this
slice; no contract crate gains an implementation dependency and
conformance/test-support leakage remains forbidden.

Focused checks: `RUSTC_WRAPPER= scripts/check test -p koral-connector-base --locked`
and `RUSTC_WRAPPER= scripts/check clippy -p koral-connector-base --all-targets --locked -- -D warnings`.
