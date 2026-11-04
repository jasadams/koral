# Runtime connector coordination

`committer::CommitterOperator` is a serialized, wake-driven **driver**, not an
executor, scheduler, checkpoint coordinator, bootstrap or checkpoint store. It
consumes the existing `koral-operator-api::Committer` port and checkpoint DTOs.
`executor_notifier::ExecutorNotifier` is the direct port of Flink's source
coordinator callback handoff between a worker executor and a mailbox executor.
There are no public-contract changes or production conformance dependencies.

## Ownership and integration

- Composition supplies a fresh committer constructed for the driver's exact
  `ActorId` and durable binding. Participant callbacks must already enforce full
  actor identity: `Notice` contains operation/key, not an actor field. Never rebind
  an old participant to a replacement actor/driver. This slice does not construct
  participants or provide their task supervisor.
- The coordinator offers `Batch { actor, materials }` from
  `Decision::Published` (publication and its ordered authorizations) or from
  `Decision::Recovered` (selected checkpoint and complete authorized commit list).
  Recovery must be the first admission. Do not reconstruct a list from remembered
  checkpoint IDs, a writer, raw materials or only the selected manifest: historical
  obligations matter. The coordinator must not truncate or mutate a recovered list.
- Each Published predecessor must equal the admitted scalar frontier, including
  None for a new/root chain. A later batch cannot overtake a returned Busy batch;
  checkpoint numbers need not be consecutive. A non-root historical starting
  frontier must come from Recover. Empty Published input has no commit token to
  validate, so its publishing owner must be current; historical empty baselines
  use Recover. Historical nonempty captures with current commit authorization
  remain valid, without equating capture owner to execution owner.
- Admission validates **every** material/authorization and the complete publication
  pairing before accepting any actor-local obligation. It checks current owner,
  actor, binding, preparation uniqueness, ordering, counts and serialized size.
  A publication/list may span components; only this actor's component transfers
  to this driver. The coordinator still owns routing to the other actors. Admission
  does not assert that all components were dispatched or acknowledged.
- `Admission::Busy` and `Refused` return the original owned `Batch`, unchanged;
  neither dispatches work. A too-large individual input refuses; insufficient
  remaining capacity backpressures. `Bounds::materials` caps the entire offered
  material count and actor-local retained inventory, so checkpoint bookkeeping is
  bounded too. Empty publications advance a scalar frontier without storing empty
  checkpoint entries. Zero is a valid checkpoint, not an uninitialized sentinel.
- `Bounds::bytes` caps the complete incoming manifest or sum of recovered envelope
  wire sizes, and the sum of retained actor-local envelope wire sizes. It does not
  promise whole-process RSS or bound externally referenced artifact contents.
  Authorization/key bookkeeping has bounded fixed-size entries. An active
  participant request holds one additional copy of its bounded material; native
  resources and completion delivery remain the participant/supervisor's responsibility.
- No submission occurs during admission. `poll_event` submits at most one
  resolution at a time, with an explicitly monotonic operation ID shared with
  Finish. Checkpoint-ordered materials ensure the oldest checkpoint completes
  before a later checkpoint is attempted. Retired checkpoints are rejected by
  one monotonic frontier, not an unbounded historical ticket/key set. The trusted
  store remains responsible for exclusive durable preparation decisions.
- `RetryNeeded` transfers no material. Runtime must explicitly arrange a timer or
  control and call `next_attempt` with the exact actor/operation/key token. Busy
  consumes no attempt; accepted Retryable results do. Only unresolved material is
  retried, with identical material/authorization and a fresh operation ID. Attempts
  include the first accepted request; exhaustion stops and retains the obligation.
  There is no internal timer, retry loop or idle self-wake. Machine classifications
  use typed accessors; diagnostic text is never parsed.
  Terminal resolution failures and exhausted Retryable failures retain their
  safe optional diagnostic, readable through `Failure::diagnostic()`.
- `Event::Completed` **transfers** the material and acknowledgement obligation to
  its recipient. That owner must retain it through an exact durable
  `Decisions::Acknowledge`; local Committed/AlreadyCommitted is not a durable ack
  and cannot issue an `EpochRelease`. The next checkpoint may proceed after external
  completion/handoff; durable ack and any writer-release gate remain coordinator
  work. Before delivery, an unread native completion still consumes driver capacity.
- InDoubt, Fatal, exhaustion, refusal and unexpected operation/key/control results
  latch a failure and gate admission/dispatch. They never drop the queued material.
  `Ready` cannot clear active work, failure or close. After failure the runtime
  stops ordinary polling; `into_parts` transfers the live participant, all remaining
  materials and submitted resolution/Finish tickets to its supervising owner.
- Cancellation, Finish, join and Drop never manufacture Commit, Abandon,
  acknowledgement or epoch release. Finish freezes dispatch after acceptance;
  queued authorized work remains retained for explicit handoff/recovery. Close only
  delegates resource joining and caches the successful close report, independently
  of failure. Unread notices remain in the participant, readable after close or
  through `into_parts`; the driver retains their descriptors/tickets. The underlying
  Participant contract requires supervised native ownership after port Drop.
  Unacknowledged durable publications still own cold-recovery obligations after
  process loss; dropping a Rust descriptor is not retirement evidence.

The driver does not verify a store's physical durability or replace current
external fencing at the connector effect boundary. Those remain required
integration qualifications. Tests use two independently implemented fake external
protocols and a trusted serialized-store fixture, not production delivery evidence.

## Upstream mapping and adaptations

Apache Flink revision **`c48b1f1746dfd8d38858fd35468f5ab90797513d`**, source prefix
`https://github.com/apache/flink/blob/c48b1f1746dfd8d38858fd35468f5ab90797513d/`:

Implementation sources under
`flink-runtime/src/main/java/org/apache/flink/streaming/runtime/operators/sink/`:

| Upstream | Rust responsibility |
|---|---|
| `CommitterOperator.java` (`initializeState`, `commitAndEmitCheckpoints`, `commitAndEmit`, `emit`, `close`) | `admit`, checkpoint-ordered `pending`, `poll_event`, owning `Completion`, `finish`/`poll_closed` |
| `committables/CommittableCollector.java` | Bounded chronological inventory and scalar retirement frontier |
| `committables/CheckpointCommittableManagerImpl.java` | Whole-batch completeness validation, unresolved-only selection and bounded retries |
| `committables/CommitRequestImpl.java` | One active operation, typed resolution, attempt count and explicit `Retry` token |
| `committables/SubtaskCommittableManager.java` | Complete single-subtask collection, successful handoff, retained unresolved material |

Necessary integration deviations:

1. Koral's actual durable authorization replaces `notifyCheckpointComplete(long)`.
   Neither an integer notification nor End/Finish/close grants commit permission.
   Bounded input still needs its final publication through the coordinator.
2. Complete immutable `Publication` material sets and authorized recovered lists
   replace summary/material messages. There is one subtask; no rescaling, EOI
   legacy merge, Java migration or downstream/global-committer topology is ported.
3. Checkpoint manifests already serialize the complete inventory; no second
   collector snapshot/serializer or recovery frontier is introduced. Selected
   frontier is used only for lineage admission; per-material authorization is mandatory.
4. Asynchronous participant polling replaces Java's synchronous commit collection.
   Explicit external retry triggers replace upstream's tight retry loop. Updating
   material on retry would invalidate Koral authorization and is not permitted.
5. Known/unknown failures cannot become discarded terminal failures as in the
   upstream manager: Koral retains obligations and poisons/gates the attempt.
6. Successful material is handed to the durable-ack owner rather than emitted as a
   second summary/material stream. No metrics/options/supplier/state-backend helper
   is needed for this slice. Construction, timers and metrics remain runtime integration.

Upstream root LICENSE and NOTICE are retained in `../../licenses/flink/`.
This crate's NOTICE and adapted source/tests retain ASF attribution and modification
statements. No Java code or Flink dependency is linked.

## Translated tests

Rust cases run in the `tests/committer.rs` target, including its `support/mod.rs`
supervisor regression. Each runs both an opaque object-name marker committer and
a binary-token transaction committer. Both implement public
ports; only test supervision/notification scaffolding is shared. Their persisted
external inventories survive fresh participant construction. `support/store.rs`
stores manifest bytes and uses actual `Decisions` + `StoreReceipt` validation to
mint private authorizations/acknowledgements. Its restore authority deliberately
refuses bootstrap: no writer/source restoration is claimed here.

| Upstream scenario | Rust test |
|---|---|
| `SinkV2CommitterOperatorTest.testEmitCommittables` | `flink_emit_complete_batches_in_checkpoint_order_and_handoff_ack_obligation` |
| `ensureAllCommittablesArrivedBeforeCommitting`, `CheckpointCommittableManagerImplTest.testCommit` completeness | `flink_all_material_must_arrive_before_effect_and_authorizations_must_match` |
| `testStateRestoreWithScaling` recovery portion only | `flink_recovery_orders_historical_material_and_cold_lost_ack_rechecks_terminal_evidence` (no scaling) |
| `testNumberOfRetries` (zero/one retries) | `flink_retry_exhaustion_stops_and_retains_obligations_instead_of_dropping_checkpoint` (one/two total attempts) |
| `CheckpointCommittableManagerImplTest.testUpdateCommittableSummary` | `flink_duplicate_summary_and_zero_equal_old_checkpoints_refuse` |
| `CommittableCollectorTest.testGetCheckpointCommittablesUpTo` | Ordered multi-checkpoint emission/recovery cases; no numeric permission callback |
| `SubtaskCommittableManagerTest.testSuccessfulCommittables` | `flink_retry_only_unresolved_material_waits_for_explicit_woken_next_attempt` plus failure retention (Koral never silently discards failed material) |
| `testEmitCommittablesBatch`, `testHandleEndInputInStreamingMode` | Authorization-preserving deviation: `cancellation_finish_and_drop_never_dispatch_or_abandon_queued_obligations`; final checkpoint remains required |

Copy/migration/serializer/rescaling and gauge-registration tests are deliberately
not translated: those mechanisms are absent, not implemented under different names.
Additional Koral cases cover complete actor/binding/fence validation, duplicate or
conflicting recovered material, count/byte admission before effects, Busy/refusal
ownership, malformed notices, real registered wakers with scoped callbacks,
delayed resource completion after cancellation/Drop, close-after-failure and
late failure after Closed. No sleeps, ignored tests or busy-polling harness are used.
Review regressions also cover backpressured predecessor continuity, historical
initialization, empty current-owner validation and preserved terminal/exhaustion
diagnostics. A real child thread is barrier-blocked inside each model's existing
effect to check its executing reservation: resources stay charged, close remains
Pending, callback identity stays scoped, and replacement submission cannot enter
until the effect returns and completion accounting is published. This repairs
the test supervisor, not a claimed production native supervisor implementation.

## Executor notifier

`executor_notifier::ExecutorNotifier` is the direct port of
`flink-runtime/src/main/java/org/apache/flink/runtime/source/coordinator/ExecutorNotifier.java`
at the pinned revision. It runs a callable on a worker executor and then submits
one handler task to a mailbox-style executor per result. The periodic overload
registers one fixed-rate task on the worker executor, matching
`ScheduledExecutorService#scheduleAtFixedRate`.

| Upstream (`flink-runtime/.../source/coordinator/`) | Rust |
|---|---|
| `ExecutorNotifier.workerExecutor` | `Arc<dyn ScheduledExecutor>` |
| `ExecutorNotifier.executorToNotify` | `Arc<dyn Executor>` |
| `notifyReadyAsync(Callable<T>, BiConsumer<T, Throwable>)` | `notify_ready_async` |
| periodic `notifyReadyAsync(..., initialDelayMs, periodMs)` | `notify_ready_async_periodic` |
| `Callable.call()` checked exception | `io::Result<T>` |
| reused `BiConsumer` | one-shot `FnOnce`, periodic `Fn` |

Rust-specific mappings:

1. `Executor` and `ScheduledExecutor` are minimal ports of
   `java.util.concurrent.Executor`/`ScheduledExecutorService`; the notifier does
   not embed a Tokio handle, so the coordinator supplies its actual mailbox and
   worker executors.
2. Callable failures are returned as `io::Result` and delivered to the handler.
   Panics are not caught: a callable panic unwinds on the worker executor, and a
   handler panic reaches the notify executor's uncaught-panic path. This follows
   the reader-port panic policy rather than Java's `catch (Throwable)`.
3. Registration returns no cancellation handle because upstream ignores the
   `ScheduledFuture`; the executor owner controls shutdown. A scheduled executor
   must not run concurrent executions of the same fixed-rate task.
4. The periodic handler is shared (`Fn + Send + Sync`) because Java reuses one
   `BiConsumer` instance; each tick still submits exactly one notify task.
   A zero period is rejected before registration, as upstream rejects a
   non-positive period. The executor traits return no rejection result, so a Rust
   executor handles its own shutdown rejection; Java's notifier catches
   `RejectedExecutionException` and attempts the error handler, which is also
   normally rejected during shutdown.

`crates/runtime/tests/executor_notifier.rs` maps every `ExecutorNotifierTest`
case and adds deterministic periodic cases. Manual queue executors replace real
threads and latches; no sleeps, busy polls or Tokio scheduling are used. Explicit
panic capture exists only in the test notify executor double, never in production;
the zero-period test uses `#[should_panic]`.

Focused checks:

```sh
RUSTC_WRAPPER= scripts/check test -p koral-runtime --locked
RUSTC_WRAPPER= scripts/check clippy -p koral-runtime --all-targets --locked -- -D warnings
```
