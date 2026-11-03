# Connector-base handover

This crate implements the first dependency slice of the Flink connector
infrastructure port: bounded reader/fetcher handover. It has no engine/runtime,
source reader, fetcher manager, native client or checkpoint implementation.
The existing public contract crates are unchanged and are not dependencies of
this slice. The implementation creates no executor, tasks, threads or timers.

## API and ownership

`Handover<T>::new(capacity, max_producers)` takes explicit nonzero bounds.
`producer()` immediately refuses with `None` at the producer bound. Each
non-cloneable `Producer<T>` can have one outstanding `put(&mut self, item)`.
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

Bounds cover queued elements plus at most one pending item per registered producer,
not item bytes, row credits, native buffers or whole-process RSS. The semaphore
only counts this queue's producer registrations; it is not an executor/admission
pool for engine work. There is no historical producer-ID map or retained waiter
registry. Storage follows live handles and active futures. Caller-retained old
availability snapshots/control handles/released producer objects are caller-owned
and can retain their own small allocations. Rust's deliberate `mem::forget`
leaks are outside RAII cleanup guarantees. Producer bounds must not exceed
Tokio's `Semaphore::MAX_PERMITS` (construction panics otherwise).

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
   space to the bounded producer set rather than selecting one condition. This
   avoids FLINK-37663 stranded-producer failures, including cancellation after a
   signal. Contending producer fairness is unspecified; queued items remain FIFO.
2. Opaque handles replace integer thread IDs. Registration is eagerly bounded,
   unlike upstream's lazily allocated map; inactive release permanently disables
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

Required collaborators stop here: Tokio notification/semaphore facilities and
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
| `testReleaseProducerBoundsTheWakeupState` | `producer_churn_is_bounded_and_drop_releases_registration` (10,000 lifecycles) |
| `testReleaseProducerOnlyRemovesTheTargetState` | `release_is_targeted_idempotent_and_stale_handles_cannot_recreate_state` (unknown numeric IDs replaced by expired weak handles) |
| `testReleaseProducerIsRefusedWhileTheProducerIsParked`, `testReleaseProducerIsRefusedAfterSignalBeforePutterReacquiresLock` | `release_refused_while_parked_and_after_signal_before_resume` (both intervals deterministic) |
| `testInterruptedPutterDoesNotPreventProducerRelease` | `cancellation_returns_registration_and_drops_only_unqueued_owned_item`, `cancelled_parked_or_signalled_putter_does_not_strand_another` |
| `testConcurrency` | `concurrent_producers_and_consumers_deliver_every_value_once` (5 producers, 5 consumers, 50,000 exact independent expected values, wake-driven consumers) |
| `testUnavailableWhenEmpty`, `testImmediatelyAvailableAfterPut`, `testFutureBecomesAvailableAfterPut`, `testUnavailableWhenBecomesEmpty` | `availability_snapshots_survive_drain_and_late_subscription` |
| `testAvailableAfterNotifyAvailable`, `testFutureBecomesAvailableAfterNotifyAvailable`, `testPollResetsAvailability` | `explicit_notification_resets_without_idle_spin` |
| `testQueueDefaultCapacity`, `testQueueUsesShortCircuitFuture` | Deliberately not ported: explicit bounds and no Java/runtime sentinel |

Additional Rust cases cover multiple consumers and false-positive availability,
empty-poll/subscription races (10,000 wake-driven handovers), canceled signalled
putters, refusal at the producer limit, stale handles and drop ownership.
`src/handover_tests.rs` checks all four callback paths with actual reentry after
checking both locks nonblockingly (a broken implementation fails without hanging).
Deterministic lifecycle tests first register an actual pending future/waker, then
require a wake before continuation with a 10-second bound. Concurrency tests use
Tokio tasks, bounded deadlines and `JoinSet` abort-on-drop cleanup; no consumer
busy-spin, sleep-based scheduling guesses or ignored tests are used.

## Integration gaps

The next slice must supply fetcher/reader integration, fetch task ownership and
shutdown, errors/control interpretation, split lifecycle and connector-owned
recovery. This queue does not close automatically on producer exhaustion and
does not declare source End. The reader/fetcher owner must explicitly notify
control/error changes and supervise tasks through shutdown.

No adapters to `SourceReader`, row-credit/coherent-change accounting, actor fencing,
checkpoint cuts, sink lifecycle, task services or native I/O are implemented.
Generic items can represent caller-owned batches; this alone does not establish
those batches' admission or recovery correctness. Parent canonical documentation
owns the approved architecture/status changes. The new classified connector-base
role allows only Tokio in this slice; no contract crate gains an implementation
dependency and conformance/test-support leakage remains forbidden.

Focused checks: `RUSTC_WRAPPER= scripts/check test -p koral-connector-base --locked`
and `RUSTC_WRAPPER= scripts/check clippy -p koral-connector-base --all-targets --locked -- -D warnings`.
