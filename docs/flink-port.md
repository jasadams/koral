# Flink port strategy

Read this before touching connectors, sinks, sources or `koral-runtime`.

## The strategy in one paragraph

Koral is a SQL-first streaming engine that does not exist yet. Everything at its
**edges** — connectors and the operator drivers that run them — is a faithful port of
Apache Flink, because Flink has run that design in production for a decade. The
**engine** in the middle (SQL, values, operators, state) is Koral's own, not a port.
Today only the edges exist. Flink is the source of truth for the edges; the engine
adapts to it, not the reverse, except where SQL semantics force a difference.

Pinned reference: `apache/flink` commit `c48b1f1746dfd8d38858fd35468f5ab90797513d`.
Clone it outside the repository (for example `git clone https://github.com/apache/flink
/tmp/flink && git -C /tmp/flink checkout c48b1f17…`). Read the Java and its tests; do
not work from memory or from Koral's older designs.

## Rules

1. **Port, don't design.** For any edge question, the answer is in the Flink source.
   Read the class and its test, port the behaviour and the test scenarios.
2. **Nothing Flink lacks, unless a concrete problem demands it.** Flink has run
   without it for ten years. Do not add checks, states, protocols or abstractions
   "in case". Add one after a real failure, with the failure recorded in the change.
   An earlier, much heavier Koral design (prepare/release/epoch/authorization
   handshakes, ticketed `Participant` ports, fingerprinted bindings, a checkpoint
   authority crate) was deleted for exactly this reason. Do not rebuild it.
3. **Deviations need the owner.** Differences caused by Rust, by Koral's SQL values or
   by our interfaces are allowed, but the owner approves them. Do not decide silently.
   Bring the question as a short discussion with a recommendation, not a menu.
4. **Light beats complete.** Smaller than the Java is a good sign. Fewer traits, fewer
   error variants, fewer fields. Leave out metrics, class-loader plumbing, legacy
   compatibility and anything for a feature we do not run.
5. **Document every non-port** next to the code (see `crates/runtime/README.md`
   "Deliberately not ported"). A reader must be able to tell a deliberate omission
   from a missed one.
6. **Test first, with Flink's scenarios.** Port the upstream tests for each unit.
   Add a regression test before fixing a bug. Say what you ran; never claim unrun
   checks passed.
7. **Local commits only, after independent review.** No push or publication without
   authorization. `scripts/check` is the gate. See `CONTRIBUTING.md`.

## What deviates from Flink, and why

Only these are SQL-first or Rust-forced. Anything else is a bug or needs approval.

| Deviation | Reason |
|---|---|
| `koral-types`: typed Arrow `ChangeBatch` with before/after row images, original event clocks, logical change order, exact decimal and nullability checks | SQL semantics must be exact (AGENTS.md). Flink sinks take `RowData` with a `RowKind`, which cannot carry this |
| Sink `write` takes a borrowed `&ChangeBatch` | Our value type; the runtime owns row ownership and flow control |
| Committables and writer states are `Vec<u8>` | Flink serializes them at the checkpoint boundary anyway; avoids generics plus a serializer parameter on `dyn` traits |
| Synchronous sink traits, `Result<_, SinkError>` | Flink runs sinks on the task mailbox and throws; the Rust equivalents |
| Two `CommitRequest` driver methods are `pub` + `#[doc(hidden)]` | Java package-private has no cross-crate equivalent |
| Tokio `Handle` injected; fetcher manager owns and joins its tasks | Mapping for Flink's executor service; no private pool or runtime |
| Handover has no producer-registration ceiling; data queue stays bounded | Matches upstream behaviour |
| `parking_lot::ReentrantMutex` plus Tokio notifications | Preserves Java `ReentrantLock` re-entry |
| `Source::split_serializer` and `enumerator_checkpoint_serializer` return `Arc<dyn … + Send + Sync>` | The coordinator and the operator share one serializer across injected executors |
| `SourceCoordinatorContext` keeps its mutable state in a mutex and takes an injected `CoordinatorExecutor` | Executor callbacks must be `'static`; this crate creates no threads and the injector owns executor shutdown |
| `SourceCoordinatorProvider` takes injected coordinator/worker executor factories, a closing executor and a timer | This crate creates no threads; Flink's provider creates its thread factory and the wrapper its closing thread |
| `SourceCoordinator::close` marks the coordinator closed and closes the enumerator; an in-flight event-loop action closes the enumerator when it returns. It does not wait for queued executor work | Executor lifecycle belongs to the injected factory; replacing a generation drops the provider's handles, and the factory owns shutdown |
| `SourceCoordinator` shares the `Source` as `Arc<dyn Source>` | Flink shares a serializable source value; Rust needs shared ownership across recreated coordinators |
| Coordinator thread names append the job id but not the job name | Rust `Context` exposes the job id only; Flink appends both |
| `CheckpointCoordinatorConfiguration` omits unaligned, backlog, FLIP-147, output-recovery and directory-creation fields | Those features are deferred; the ported fields keep Flink's defaults, clamping and validation |
| `CompletableFuture::all_of` is fail-fast and returns ordered values | This is Flink's `FutureUtils.combineAll`/`ConjunctFuture`, not Java `CompletableFuture.allOf`, which waits for all inputs and returns no values |
| Checkpoint configuration uses `i64`/`i32` fields and `DISABLED_CHECKPOINT_INTERVAL = i64::MAX` | Java uses signed `long`/`int`; keeping signed types preserves the negative validation and avoids conflating a user-set `i64::MAX` with unsigned arithmetic. The later scheduler guards `initialDelay + 1` overflow |
| Continuation overloads keep the contextual name: `CheckpointException::new_with_message`, `CompletableFuture::then_apply_async_with_executor` | The minimum-parameter overload keeps the base name; the explicit-overload forms carry `_with_<param>` per the port rules. Java's no-argument executor overload is absent because no thread is created |
| `CheckpointCoordinatorConfiguration::is_periodic_checkpointing_configured` is a Koral addition | Flink keeps this query on `CheckpointCoordinator`; the config exposes it so later callers can ask before a coordinator exists |
| Checkpoint storage combines the coordinator and worker views into one `CheckpointStorageAccess`, has no location-reference transport and no file merging/task-owned toolset | The in-memory backend needs no serialized location reference; tasks receive the checkpoint id and ask the access for a stream. Durable and file backends are deferred |
| In-memory metadata keeps caller bytes in memory; there is no `_metadata` file or envelope. The pointer is `memory://<job>/chk-<id>` instead of Flink's constant `<checkpoint-not-externally-addressable>`, and `resolve_checkpoint` echoes any pointer | The Koral in-memory decision drops the Java metadata envelope. Flink's storage resolves only filesystem pointers and rejects others; the port has no durable pointer to resolve yet, so it returns an empty-metadata location. Durable pointer resolution belongs to the deferred storage work |
| In-memory streams enforce the size bound at close with Flink's message and return `None` for an empty stream | Matches `MemoryCheckpointOutputStream.closeAndGetHandle` and `NonPersistentMetadataCheckpointStorageLocation`; the stream consumes its box on close, so a second close is unrepresentable and drop is the abort path |
| Storage trait boundaries: `resolve_checkpoint` sits on `CheckpointStreamFactory`; `state_size` is on `StreamStateHandle`; `discard_state` returns a future; `ByteStreamStateHandle` has no handle name/UUID, equality or size statistics | Rust keeps the object-safe shape the port uses; Flink's factory has duplicate/can-fast-duplicate instead, `getStateSize` is on `StateObject`, `discardState` throws, and the handle metadata is not needed for in-memory state |
| Storage validates `maxStateSize > 0` and `checkpointId >= 0`; other Flink checks are absent with their features | These two checks are cheap and kept; savepoint/location-reference validation is deferred with those interfaces |
| `max_state_size` is `usize`; Flink's `maxStateSize` is an `int` | Rust sizes are unsigned; the constructor rejects zero, and a value above `i32::MAX` is accepted rather than narrowed. No current caller configures such a size |
| `CheckpointIdCounter::shutdown` has no `JobStatus` parameter | The standalone counter retains nothing, so the status cannot alter its shutdown |
| Store shutdown continues discarding after an error and still runs the subsumed cleanup, returning the first error | Flink aborts the loop on the first throw and skips `cleanSubsumedCheckpoints`, clearing only in `finally`; the port keeps going so the store is always empty and every discard is attempted. The first error is still surfaced |
| Pending-checkpoint `dispose` releases its monitor before calling the cleaner | Rust `Mutex` is not re-entrant; an inline executor may re-enter the checkpoint. Flink holds the monitor across `cleanCheckpoint`. The order otherwise matches: clean, then mark disposed/clear, then cancel with panics suppressed |
| Pending and completed completion futures carry `Arc<CompletedCheckpoint>`; the pending canceller is a callback | Rust ownership; the future clones its value, and the runtime has no `ScheduledFuture` or scheduler handle. Flink's `ScheduledFuture.cancel(false)` becomes invoking the callback |
| Operator state is a named split-distributed list per subtask packed into `OperatorSubtaskState::list_state` as a versioned Koral envelope, coordinator state is `Option<Vec<u8>>`, and `TaskStateSnapshot` maps operator ids to those bytes | Flink's `OperatorSubtaskState` holds sets of state handles for keyed, operator, channel and broadcast state. The envelope carries a format version, sorted state names and length-prefixed element bytes, replacing Flink's handle metadata and per-state streams |
| `DefaultOperatorStateBackend::snapshot` returns the same empty/registered-empty result as Flink, expressed as `Ok(None)`/`Ok(Some(_))`; empty restored bytes mean an empty backend | Flink returns a null `OperatorStateHandle` for an empty backend and still snapshots a registered empty list |
| `SimpleVersionedListState::get` iterates over a copy of the stored bytes; an iterator created before a later `add` or `update` does not see the change | Flink returns the live `internalList` underneath the lazy wrapper. The copy avoids holding a `RefCell` borrow across user deserialization and costs O(n) per `get` |
| Restore rejects an element shorter than the eight-byte versioned-serializer header | Flink accepts it in the state handle and later fails a `checkArgument` inside `readVersionAndDeSerialize`; the port reports the corrupt state at restore |
| `StateInitializationContext` exposes only the operator list-state store, and `is_restored` follows the task restore checkpoint id even when this operator had no state | Flink also exposes keyed state and raw operator/keyed partitions; the port has neither |
| `CheckpointedFunction` and `CheckpointListener` return `Result<(), CheckpointFunctionError>`; `notify_checkpoint_aborted` is a trait default no-op | Flink declares `throws Exception`; the caller maps it into the task's checkpoint failure. Upstream's `CheckpointListener.notifyCheckpointComplete` has no default, while `AbstractStreamOperator` supplies an empty implementation |
| `CheckpointPlan` carries only `tasks_to_wait_for`; the pending checkpoint omits finished-task and master-state reporting, stats and the metadata write | Those members serve FLIP-147, master hooks, statistics and durable metadata, all deferred. In-memory finalize opens and finalizes an empty metadata stream |
| `SubtaskCheckpointCoordinatorImpl` keeps the Flink ordering for ignore/aborted/prepare/barrier-broadcast/snapshot/report, prefix-only aborted-id pruning, eldest-insertion eviction and notification fallbacks, but has no channel state, alignment timer, priority events, synchronous-phase watchdog, file-merging storage, local recovery or statistics | Those features are deferred. The chain is a narrow `OperatorChain` trait; its barrier broadcast takes the `stream_task` `CheckpointBarrier`, and per-operator snapshots are one `OperatorSnapshotFutures` future in place of keyed/operator/channel future sets |
| The abort-time close of an async runnable runs synchronously; `cancel` discards registered runnables and marks the coordinator closed | Flink submits the close to the async operations pool. Rust's close only cancels futures, so running it inline has the same observable state |
| `TaskStateManager` exposes report, decline and completion/abort notification; the task manager RPC envelope, local state store, checkpoint-id tracker and statistics are deferred. Its `decline_checkpoint` is the task-side seam that a composition root implements over the existing `CheckpointResponder` | Flink's `Environment.declineCheckpoint` routes to the responder; the port keeps one task-side trait so the coordinator carries no job/attempt ids. `AsyncExceptionHandler` is absent because the decline path is infallible here |
| An async report failure declines with `CheckpointAsyncException` (the report error in the message) without discarding the materialized operator state; a materialization failure wraps the error but preserves an original `CheckpointException` reason | Matches Flink's `declineWithoutDiscard` and `handleExecutionException`; Rust has no cause chain, so the report error is carried in the message. The port has no uploaded state handles to clean, so discard is observable only on the futures |
| When the task is not running, an abort notification does not cancel the async runnable or record the aborted id; the task state manager is still notified | Matches Flink's `notifyCheckpoint` early branch and its `finally` notification |
| Registration after `close` closes the runnable quietly and returns normally; a duplicate checkpoint id is closed and rejected with Flink's message | Flink's closed branch closes quietly and registers no entry; the runnable is still submitted and observes its discarded state. The duplicate branch throws `IOException` |
| `AsyncCheckpointRunnable::run` catches a panic to complete its finished future and unregister before resuming the panic; it does not decline, clean up or cancel futures on that path | Flink catches a Java `Exception` through `handleExecutionException` or `declineWithoutDiscard`, which cleans up and/or declines. Rust's panic path is narrower: it only supplies the `finally` guarantee and resumes the panic |
| The abort barrier does not clear a cached checkpoint storage location (`clearCacheFor`); the storage cache is absent | Flink clears the cache entry for the aborted checkpoint. The in-memory port has no caching worker view, so there is nothing to clear |
| A stateless task reports `None` when every operator state is empty | Matches Flink's null `TaskStateSnapshot` for stateless tasks |
| Committable collector state uses a Koral identity committable serializer and Flink's version-2 byte order: magic, checkpoint list, subtask list, then each subtask's `[id][request list][numCommittables][numFailed]`; request ordinals are RECEIVED, RETRY, FAILED, COMMITTED | Flink injects a committable serializer and migrates SinkV1 state. Koral committables are already connector-serialized bytes; checkpoint ids are `u64`, the subtask count is derived from the summaries, and failed counts are recomputed from request states. A golden-bytes test pins the layout |
| Restoring a request replays `retry_later` up to `MAX_RESTORED_REQUEST_RETRIES` (10,000) and rejects larger counts; serialization also rejects requests above the bound. Flink restores an arbitrary `int` retry count | The public `CommitRequest` API has no state/retry constructor, and the ticket keeps commit-12 code in `koral-runtime`. The bound prevents corrupt state from spinning up to 2^31 times, and rejecting at write time keeps every written state restorable. Exactly 10,000 is accepted |
| The collector rejects trailing bytes at collector, checkpoint, subtask and request levels, and rejects more requests than a summary announced | Flink's deserializers do not check trailing bytes and rely on the summary/manager for the request bound. Koral makes both checks explicit; they are stricter, not different valid-state behaviour |
| Requests store their owning subtask; serialization groups them, restored requests are subtask-grouped, and committing keeps one committer call with every pending request in the stored order | Flink keeps per-subtask managers and commits their pending requests. Koral keeps a flat request list with owners, groups it when serializing, and restores in subtask order |
| Commit attempts run over one owner-preserving flat request list and report retry exhaustion from that helper; the stored request order is kept on both success and error | Flink commits each checkpoint manager's pending requests. The port no longer splits finished/pending requests and then appends pending ones, so an error path preserves the original order and reports `RetriesExhausted` once |
| `CheckpointTask`/`CheckpointJobVertex` are narrow execution-graph traits | Flink reads `Execution`/`ExecutionJobVertex`; the port takes only attempt id, vertex id/name, operator ids, subtask index, parallelism and max parallelism, and assigns initial state through `set_initial_state` |
| A repeat pending-checkpoint discard is a no-op after the first | Flink falls through and repeats the idempotent state/location disposal; the port releases once, and a repeat must observe the checkpoint disposed |
| `CheckpointTriggerRequest` breaks timestamp ties with a monotonic sequence | Flink's comparator falls back to `identityHashCode`; a sequence is reproducible and keeps the ordered set total. The savepoint priority branch remains for the deferred savepoint types |
| Base checkpoint locations are initialised in the constructor when periodic checkpointing is enabled; the lazy first-trigger path is absent | Flink also initialises lazily on the first trigger when it skipped the constructor path. With a disabled interval a manual trigger does not initialise base locations. |
| `DefaultCheckpointPlanCalculator` calculates only the all-tasks-running plan on the injected main executor | FLIP-147 after-tasks-finish planning is deferred, so finished tasks are rejected as `allowCheckpointsAfterTasksFinished = false`; Flink also carries finished tasks and fully-finished vertices |
| `CheckpointCoordinator` uses a `parking_lot::ReentrantMutex` operation lock plus short-lived mutexes for the pending map and request decider. Rejected, queue-full and minimum-pause requests are returned in a private-field, `#[must_use]` `RequestDecision`; the caller completes them after releasing the decider lock, then runs the reschedule callback. A queue-full rejection returns before any supplier runs; a `pop_last` drop follows the supplier queries, and a minimum-pause drop follows the supplier queries and precedes its reschedule data | Flink synchronizes on one `Object` monitor and completes the rejected request before calling the suppliers and `rescheduleTrigger`. The port defers completions past the decider lock so no inner lock is held across a future-completion or reschedule callback; only the coordinator's reentrant lock is held there, as in Flink. The pending map is a `BTreeMap`; monotonic ids make id order equal to `LinkedHashMap` insertion order |
| Coordinator aborts go through `PendingCheckpoint::abort_with_exception` and the job-level failure counter | The whole `CheckpointException` (reason and message) reaches the pending checkpoint; the throwable cause has no Rust equivalent. Task-level failure routing, aborted-message delivery, statistics and master hooks are deferred with their features; shutdown aborts use the coordinator-shutdown reason |
| Trigger-to-task dispatch uses `CheckpointTask::trigger_checkpoint`; the periodic scheduler uses the injected `Timer` with generation fencing instead of `ScheduledFuture.cancel`, and the checkpoint canceller is a timer plus a cancellation flag | The narrow task trait stands in for `Execution.triggerCheckpoint`; acknowledgements and declines cross the task-to-coordinator responder in `checkpoint::messages`. The `Timer` has no cancel, so cancelled tasks stay queued until their delay and are generation-fenced no-ops; the canceller checks the flag and the checkpoint's disposed state. |
| The scheduler's first delay is zero, a restart waits for the minimum pause, and the next interval is added with a saturating add; `i64::MAX` means no next trigger | Flink uses `initialTriggeringDelay` from configuration and a plain `long` add. The port has no initial-delay option yet; the restart rule and saturation plus the `i64::MAX` check are implemented. The generation check and re-arm run under the coordinator's reentrant lock, so the three scheduler fields change together. |
| A minimum-pause reschedule is skipped when periodic scheduling is stopped or shut down | Flink's `rescheduleTrigger` has no scheduling check and can re-arm a timer after a stop. The port checks `periodic_scheduling` under the coordinator lock, so it differs only while periodic scheduling is off, where a periodic request is already rejected by the pre-check. |
| The trigger plan is calculated on the injected main executor; id allocation, storage location, pending registration and dispatch run on the coordinator executor. The storage location is initialised before the pending checkpoint is created, unlike Flink's id -> pending/register -> location order | Flink mixes the timer, executor and main executor across the same chain; the port uses the two injected executors and creates no thread. A location failure therefore fails before a pending checkpoint exists rather than aborting a registered one. |
| Trigger failures keep a typed plan reason; counter and storage errors map to `IoException`, and other failures map to `TriggerCheckpointFailure` | Flink's `getCheckpointException` keeps a `CheckpointException`, maps `IOException` to `IO_EXCEPTION`, and otherwise falls back to `TRIGGER_CHECKPOINT_FAILURE`. A panic after registration aborts the pending checkpoint (reported with its id) and is not counted again under the no-pending id. |
| Acknowledgement and decline messages carry the typed job, checkpoint id, attempt id and optional `TaskStateSnapshot`; checkpoint metrics, the serialized-error envelope and task-manager location info are absent | Flink's RPC payload has metrics and a serialized `CheckpointException`; the port passes values in-process. Unknown and late acknowledgements drop the state bytes with the message because the in-memory port has no state handles to discard |
| Completing a checkpoint notifies the plan's committing tasks and then every operator-coordinator context | Matches Flink's `sendAcknowledgeMessages` order; task-side aborted messages remain deferred |
| The queued-request pump after a trigger or completion runs on the injected coordinator executor instead of Flink's timer executor | The `Timer` contract schedules one-shot callbacks, not `execute`; with an inline executor the pump can run before the completion timestamp is stored. The request decision itself is under the coordinator lock |
| A finalize failure aborts the pending checkpoint and returns `FinalizeCheckpointFailure` from the acknowledge call; a completed-store failure completes the request future with that typed reason, cleans the failed completed checkpoint and reports it to the failure manager. Both messages append the failure text: `Could not finalize/complete the pending checkpoint N. <error>` | Flink wraps the cause in `CheckpointException`, chains the cause and distinguishes `PossibleInconsistentStateException`; Rust has no cause chain, so the text is carried in the message, shared-state cleanup is deferred and the in-memory store has no uncertain-store path. Flink's pending promise keeps the raw storage error on a finalize failure, as the port's pending completion does. The `PartialFinishingNotSupportedByStateException` -> `CheckpointDeclinedTaskClosing` mapping is FLIP-147 and deferred |
| `CheckpointResponder::acknowledge_checkpoint` returns `Result<bool, CheckpointException>`; the task-side caller sees the completion failure | Flink's responder is `void` and the task's checkpoint handler catches and logs the `CheckpointException`; the port has no logging boundary, so the error is returned |
| `receive_acknowledge_message` returns `Result<bool, CheckpointException>`; a wrong-job acknowledgement returns `Ok(false)`, while a completion failure returns the error | Flink returns false for a wrong job and throws the completion failure from the acknowledge path |
| Recently expired checkpoint ids are remembered (bounded to 16) when an expiry aborts the pending checkpoint, so a late acknowledgement reports the message as formerly pending | Matches Flink's `recentExpiredCheckpoints`; shutdown and subsumed aborts are not remembered, as upstream |
| The pending checkpoint's completion future fails with a typed `CheckpointFailure` carrying the `CheckpointException` | Flink completes it exceptionally with the `CheckpointException`; the Rust future keeps the reason instead of a cause chain |
| A panic inside the completion try block fails the request future with a message, removes the pending entry, pumps the queue and resumes the panic | Flink catches exceptions, completes the promise exceptionally and rethrows; Rust panics are not exceptions, so the port completes the future before resuming the payload |
| Restore assigns only same-parallelism serialized list state; key-group, channel, broadcast/union and rescale repartitioning are absent | The in-memory checkpoint has no keyed/channel state. A recorded parallelism change panics with a Koral message instead of repartitioning |
| Restore skips statistics, in-flight-data extraction, master-hook restore/reset, finished-state checks and savepoint paths; operator-coordinator resets are wired (SKIP for subtasks, RESTORE_OR_RESET for all, RESTORE_IF_CHECKPOINT_PRESENT for initial) | Those need the stats tracker, FLIP-147, master hooks and savepoints. Coordinator state is restored from the checkpoint; triggering snapshots operator coordinators before the task barriers. `forceFullSnapshot = latest.isUnclaimed()` and the keyed-vertex max-parallelism agreement check are likewise deferred |
| Restore refuses checkpoint state without a matching operator (`There is no operator for the state ...`) unless `allow_non_restored_state` is set; inside a vertex with collected state, an operator absent from the checkpoint receives an empty subtask state; a vertex with no collected subtask state receives no initial state at all | Matches `StateAssignmentOperation.checkStateMappingCompleteness`, `hasNonFinishedState` and the per-operator empty state; the port's `OperatorState` counts collected subtask states like Flink |
| Restore panics on a shut-down coordinator and on max-parallelism mismatches with Flink's messages | Flink throws `IllegalStateException`; no ported caller catches it. The changed-max message prints the vertex id rather than the `ExecutionJobVertex` string, and the port always refuses a changed max parallelism instead of adopting the recorded value when `canRescaleMaxParallelism` allows |
| Restore matches generated operator ids only; user-defined operator ids are absent | Flink's `OperatorIDPair` user-defined/generated selection and the master-hook reset on the no-checkpoint path are deferred with the coordinator and UID features |
| The event valve is the holder gateway's mark/close/blocked-event state; there is no separate valve object at the pin | Flink's `SubtaskGatewayImpl` provides the same blocking; `AcknowledgeCheckpointEvent` opens the gateway and the holder waits for tracked sends before completing a coordinator checkpoint. A failed mark (regressing id) completes the checkpoint result exceptionally; the global-failure handler is deferred. The tracker removes completed sends and fails the sends currently in flight on an attempt failure; it is holder-wide rather than per-attempt |
| `reset_to_checkpoint` recreates every gateway and announces each running attempt before resetting the coordinator, after opening all gateways | Matches Flink's open -> re-setup -> reset order; `context.resetFailed` has no Koral equivalent |
| Readiness is an explicit `subtask_ready` entry point; a send from a non-running attempt panics ("SubtaskGateway is not ready, task not yet running.") | Flink waits for `hasSwitchedToRunning` and fails over the task on event loss; the composition root must call `subtask_ready` on the coordinator thread, and `trigger_task_failover`/loss tolerance are deferred |
| A restarted/aborted checkpoint's abort notifications to coordinators run outside the abort's guarded region | Flink's `finally` sends aborted messages even when the abort or failure manager throws; task-side aborted messages remain deferred |
| Restore coordinator-reset failures panic | Flink lets the exception propagate out of restore; the Rust restore signatures return `bool`/`Option` and have no error channel |
| `handle_event_from_operator` ignores an acknowledge event for a subtask without a gateway; `close` does not assert the coordinator thread; `create` announces running attempts before any executor task is current | Flink would NPE on the missing gateway and asserts the main thread in `close`; the composition root calls `subtask_ready`/`create` on its own thread. `BATCH_CHECKPOINT_ID` is absent with batch snapshots |
| Triggering snapshots every coordinator before the task barriers: each context checkpoint future is awaited, its state acknowledged into the pending checkpoint, and tasks are triggered only afterwards; a failure aborts the pending checkpoint before the barrier | Flink also snapshots master hooks between the coordinator snapshots and the task barriers and maps an IO cause to `IoException`; master hooks and the cause chain are deferred. Coordinator snapshots use the injected coordinator executor |
| Subtask events and sends use in-process `Box<dyn OperatorEvent>` and `CompletableFuture<()>` | Flink serializes events and returns `Acknowledge`; the port passes values because delivery is in-process |
| The coordinator checkpoint coordinator, executor and subtask access are injected | No threads, execution graph or scheduler main-thread executor exist in Koral; the composition root supplies `CoordinatorExecutor` and `SubtaskAccessFactory`. The coordinator store, event serialization, global-failure handler and batch-snapshot path are deferred |
| Snapshot failures abort the pending checkpoint with the `TriggerCheckpointFailure` message; the cause text is not carried | Flink wraps the cause in `CheckpointException`; Rust has no cause chain, and the IO-cause mapping is deferred. `maybeCompleteCheckpoint` after task dispatch is not ported: acks complete the pending checkpoint through the normal acknowledgement path |
| A partial gateway close panics inside the holder executor task and leaves the coordinator checkpoint result incomplete | Matches Flink's partial-close `IllegalStateException`; the result is failed by the checkpoint timeout rather than a catch-all |
| Restore must run on the coordinator thread because `reset_to_checkpoint` asserts it; the global restore holds the checkpoint lock while resetting | Flink asserts the scheduler main thread; the composition root must call restore on that injected executor |
| `AbstractAlignedBarrierHandlerState` is merged into the two aligned states (`WaitingForFirstBarrier`/`CollectingBarriers`), which duplicate its barrier handling | The shared base has no independent state beyond `ChannelState`; the merge keeps the aligned-only port smaller. The ticket name `AlignedCheckpointState` does not exist at the pin |
| Trigger and resume I/O failures are mapped to `CheckpointException(IoException)` and propagate; a trigger failure does not abort the checkpoint, and a failed resume retains the blocked set | Flink rethrows `IOException` without aborting. I/O errors are `CheckpointException(IoException)` in the port, and `unblock_all_channels` clears only after every resume succeeds, so a retry can resume the remaining channels |
| `process_end_of_partition` uses `saturating_sub(1)` and `close` fails a pending future with a message | Flink decrements a signed count and cancels the future. Channel counts are non-negative in the port, and the future has no cancellation state |
| `stream_task` ports only the aligned barrier path; the ticket's `AlignedCheckpointState` maps to the pinned `AbstractAlignedBarrierHandlerState`/`CollectingBarriers` because no class with the older name exists | Unaligned and alternating checkpoints, alignment announcements and timeouts, priority events, the base `CheckpointBarrierHandler`, metrics and the clock are deferred (later task-side work) |
| `CheckpointedInputGate` polls `InputGate` buffers and routes barriers, cancellation markers and end-of-partition through the aligned handler; `BufferOrEvent`/`InputEvent` are reduced to the aligned path. It implements `is_finished` and `close`, and polling after the input ends returns `None`; `InputGate::poll_next` returning `None` is the reduced end-of-input signal | Flink exposes a separate gate `isFinished` flag and its `handleEmptyBuffer` sets it; the port records the empty poll in `is_finished`. The gate also has `getAvailableFuture`/`resumeGateConsumption` (their StreamTask/network consumers are later task-side work), the EndOfData arm (deferred with record-processing and FLIP-147), processed-byte accounting (deferred with metrics), the output/fetched-channel-state arms (deferred with FLIP-147/unaligned), announcements, event flags, priority events and alternating/unaligned barriers |
| The gate does not hold back data from a blocked channel; the test gate only records the blocked set | Flink's aligned path relies on the network layer to stop reading blocked channels; `MockInputGate` in `AlignedCheckpointsTest` is likewise order-preserving and does not buffer |
| `CheckpointedInputGate::close` closes the barrier handler, and a finished gate is polled as `None` | Flink's `handleEmptyBuffer` sets `isFinished`; its test cleanup asserts `isFinished` after every case. `SubtaskCheckpointCoordinator` and `AsyncCheckpointRunnable` are ported in `checkpointing`; connecting the source and sink operators remains in the later operator-wiring slice |
| `CheckpointBarrier` carries the id and timestamp only; `CancelCheckpointMarker` carries its id | Checkpoint options, the unaligned flag, serialization and savepoint typing are deferred with the unaligned/savepoint work |
| A pending checkpoint is aborted on end-of-partition with `CheckpointDeclinedInputEndOfStream` | Flink aborts in the default mode and only completes on end-of-partition under FLIP-147 checkpoints-after-tasks-finished, which is deferred |
| An aligned barrier handler future for a checkpoint id above the current one panics with "Checkpoint N has not been started at all" | Flink throws `IllegalStateException`; no ported caller catches it |
| `CheckpointableInput` keeps blocking, resuming, channel info, checkpoint start/stop and gate index | Announcements, priority-event conversion and the full input-gate interface are deferred with the alternating/unaligned path |
| The holder-wide incomplete-send tracker fails the sends currently in flight on an attempt failure, not a per-attempt tracker | Flink scopes a tracker to each execution attempt, so a later attempt starts clean; the holder-wide tracker no longer poisons later sends |
| A pending checkpoint disposed before its snapshots start reports the trigger failure under the no-checkpoint id; a disposal after the snapshots start reports under the checkpoint id | Flink reports through the disposed pending checkpoint; the pre-start port path has no pending id and reports under `-1` |
| `finish_triggering` may run twice when the pump itself panics | The second call only clears the flag and pumps again; Flink's finally has the same idempotent shape |
| The calculator keeps the vertices and re-reads their current attempts on every calculation; Flink's null-current-attempt check is not representable | The narrow task trait stands for one attempt, so a caller with no attempt omits the task. A failover between plans is observed because the attempts are read inside the calculation |
| `allow_checkpoints_after_tasks_finished` is stored as the FLIP-147 seam but does not plan finished tasks yet | With the flag enabled the not-enabled gate is skipped and the running-task checks still decide; the finished-task plan arrives with FLIP-147 |
| Plan-calculation failures complete the hand-rolled future with a typed `CheckpointFailure`; a panic completes it as `Failed(message)` | Flink wraps a `CheckpointException` in a `CompletionException`. The coordinator reads the typed reason from the future; a panicking calculation is not a checkpoint failure and keeps the message form |
| `finalize` marks the checkpoint disposed before calling the cleaner; `dispose` marks it after. During the window the negative acknowledged-task counter fences late acknowledgements, canceller installation, a second dispose cleanup and a late `finalize` | Flink holds the monitor across the cleaner; the port releases it for re-entrancy, so the `-1` counter also means "disposing". Flink's `finalize` throws synchronously with "checkpoint is discarded" before its promise-failing block, so the panic and message match. A repeat dispose still completes the failure/cancellation bookkeeping but does not clean twice |
| A panic during the in-memory metadata write completes the completion promise exceptionally and is resumed | Flink catches `Throwable`, completes the promise and rethrows through `rethrowIOException`; the port preserves the panic payload |
| Finalize clones the pending operator states into the completed checkpoint, so the pending object keeps its own copy until dropped | Flink shares one map; both are equivalent because the checkpoint is not mutated after finalize, and the completed copy must outlive the pending object |
| The in-memory store has no shared-state registry and no externalized checkpoint requirement; `new(max)` uses a direct executor while `with_executor` injects one | Durable/incremental shared state is deferred; the direct executor mirrors Flink's test-visible constructor without creating a thread |
| `CheckpointsCleaner` runs one discard task per checkpoint in both modes and waits for started discards on close | Flink's parallel mode schedules handle discards separately; the in-memory handle discard is one no-op task, and the close contract is the same |
| `CheckpointsCleaner::clean_checkpoint` is generic over the `Checkpoint` trait; `add_subsumed_checkpoint` and the completed store stay `CompletedCheckpoint`-typed | Flink takes the interface; `PendingCheckpoint` is the second implementor. Subsumption and the store only ever see completed checkpoints |
| A failed discard clears the state-handle list before the retry | Matches Flink's `finally` clearing operator state, so a retry repeats only metadata and location |
| `CompletedCheckpoint` keeps the operator-state map plus a list of state handles; no shared-state registry, master-hook state or completed-checkpoint statistics | The in-memory port needs both the serialized operator state and testable handle payloads; durable/shared state is deferred |
| `CompletedCheckpoint::state_size` sums the operator states plus the retained state handles | Flink's `getStateSize` sums operator states; the port also counts its testable handle payloads. The metadata handle is not part of the reported size |
| `mark_as_discarded` marks immediately; `discard` serializes concurrent callers, releases metadata then state handles then the location, returns the first error after all steps, and allows a retry after failure | Flink is not thread-safe and re-runs the work on a retry; the port makes the single-release guarantee explicit and keeps the same order/error collection |
| `discard_async` runs one executor task for the whole discard | Flink schedules handle discards separately; the in-memory store has no per-handle cleanup work, and a dropped executor task leaves the future pending as an executor rejection would |
| `num_retain` is `usize`; Flink uses an `int` | Rust collection sizes are unsigned; a value above `i32::MAX` is accepted rather than narrowed |
| `CheckpointFailureManager` exposes the job-level path only for now | The task-level path, `handleCheckpointException`, statistics and master hooks need `PendingCheckpoint`, the stats tracker and master hooks; the deferred parts are named in the runtime README |
| Failure callbacks take a message string, not a `Throwable` | Rust errors have no cause chain; the port keeps the formatted upstream message |
| Not ported in this slice: `CheckpointException` cause constructors, `CheckpointCoordinatorConfiguration.getInitialTriggeringDelay`, `JobVertexID.writeTo/fromByteBuf`, savepoint `CheckpointType`/`CheckpointProperties` factories (only the `SAVEPOINT` marker constant exists), and Java serialization of `AbstractID` | No cause chain on Rust errors, no execution graph yet, no Netty, savepoints deferred, and no Java codec |
| `AbstractId` is a Rust value type with `getrandom`; `JobId`/`OperatorId` stay `u128` newtypes | `getrandom` is the approved randomness source; the existing ids predate the shared abstract type and changing them would break accepted call sites |
| Close drainer runs on its own named `std::thread` | Mirrors Flink's cached-pool guarantee |
| Rust precondition panics, `close` returns `()` | Idiomatic equivalents of Java checks |
| `DataOutput` is shared as `Rc<RefCell<dyn DataOutput<T>>>`; record emission borrows the `StreamRecord` | Java passes and reuses one mutable output and record; Rust has no shared mutable reference, and the source output must retain the value for the watermark generator after emitting it |
| A sink failure during watermark or status emission panics | Flink rethrows it as an unchecked `ExceptionInChainedOperatorException`; `WatermarkOutput` has no error channel, while record emission still returns `io::Result` |
| The source output allocates a `StreamRecord` per record; Java reuses one | Rust ownership cannot hand out a reused mutable record while retaining the value for the watermark generator; observable behaviour is unchanged |
| `TimestampsAndWatermarks` has no `pauseOrResumeSplits`, and its generators come from `WatermarkGeneratorFactory` instead of `WatermarkStrategy` | Watermark alignment is deferred, and Koral has no `WatermarkStrategy`/metrics-context port; the assigner and generator contracts are separate |
| `SourceOperator::emit_next` takes a shared `Rc<RefCell<dyn DataOutput<T>>>` and caches the reader's availability future in a cloneable shared future (`Arc<Mutex<...>>`); the first output is pinned for the operator's lifetime | Java passes one reused mutable output and returns the same `CompletableFuture`; Rust needs shared ownership and the trait's boxed future cannot be cloned. Flink asserts later outputs are the same instance; this port documents that later arguments are ignored |
| `SourceOperator::initialize_state` takes restored splits directly and `snapshot_state` returns them | The operator-state backend and task-side checkpoint plumbing are deferred; the caller supplies/consumes the split list |
| `SourceOperator::close` returns the reader's async close future for the task integration to drive | The operator has no injected executor and must not block; dropping the reader does not run the future |
| `SourceOperator` stop handles drain and no-drain only | Savepoint/final-checkpoint modes belong to the deferred task-side integration |
| `SplitEnumeratorContext` is `Send + Sync`; `SourceReader::is_available` returns a `'static` boxed future and `close` is async | The coordinator shares one context across its executors; the operator retains the availability future without borrowing the reader and joins native fetch tasks on close. The availability contract is unchanged: a returned future must complete once data arrives |
| Source checkpoint ids are `u64` | Rust has no in-band `-1`; the batch-snapshot sentinel that needs `Option` arrives with that feature |
| `Source: Send + Sync`, `SplitEnumerator: Send`, `SplitEnumeratorContext: Send + Sync` | The coordinator, its executors and the operator share these values across threads; Java serializes the source per subtask instead |
| `SourceReader::handle_source_events` returns `io::Result`; `notify_checkpoint_aborted` returns `()` | Upstream `handleSourceEvents` cannot fail and `notifyCheckpointAborted` throws; the Rust reader hook already returns `io::Result`, and the sink-side abort notification also has no failure channel |
| `ComponentClosingUtils` runs the close on an injected executor and arms `close_timeout` on an injected timer | This crate creates no threads and Rust cannot interrupt one safely; the future still completes exceptionally at the deadline, and a late completion is ignored |
| `SplitAssignmentTracker` keeps per-subtask split `Vec`s instead of `LinkedHashSet` | Order is preserved and duplicates are collapsed by `PartialEq`, as upstream's set does; only the concrete container differs |
| `ExecutionAttemptId` is `(subtask, attempt)`, `JobId` is `u128`, `reset_to_checkpoint`/`subtask_reset` take `Option<u64>` | Flink uses opaque random ids and a `-1` sentinel; Koral's ids are explicit and the sentinel is expressed in the type |
| `SourceCoordinatorSerdeUtils` ports the assignment codec and the coordinator-checkpoint version envelope | The batch-snapshot payload (reader count and assignment-tracker state) is not ported with batch snapshots |
| `Source::declare_watermarks` not ported | Flink's `declareWatermarks` returns datastream-v2 `WatermarkDeclaration` sets, which this port does not model; `DatastreamWatermark` itself is ported, and the upstream default is empty |

The `connector-base` and `runtime` READMEs list the remaining per-unit mappings.

## What exists

| Flink unit | Koral location | State |
|---|---|---|
| `FutureCompletingBlockingQueue` | `connector-base` `handover` | Done |
| `SplitFetcher`, `SplitFetcherManager`, fetch tasks | `connector-base` `fetcher` | Done |
| `SourceReaderBase`, `SingleThreadMultiplexSourceReaderBase`, emitters, rate limiters | `connector-base` `reader` | Done |
| `SourceReaderContext`, `SplitEnumeratorContext`, `ReaderInfo`, `SplitsAssignment` | `connector-api` `source` | Done |
| `InputStatus`, `SourceSplit`, `SourceEvent`, `SourceOutput`, `ReaderOutput` | `connector-api` `io`, `source` | Done |
| `Watermark`, `WatermarkOutput`, `WatermarkGenerator`, `TimestampAssigner`, `WatermarkOutputMultiplexer` | `connector-api` `eventtime` | Done |
| `Clock`, `SystemClock` | `connector-api` `util::clock` | Done |
| `SourceOutputWithWatermarks` | `runtime` `source::output` | Done |
| `DataOutput`, `WatermarkToDataOutput` | `runtime` `source::output` | Done |
| `StreamRecord`, `WatermarkStatus` | `runtime` `streamrecord`, `watermarkstatus` | Done |
| `TimestampsAndWatermarks` (+ listener, generator factory) | `runtime` `source::timestamps` | Done |
| `ProgressiveTimestampsAndWatermarks`, `NoOpTimestampsAndWatermarks` | `runtime` `source::timestamps` | Done (metrics/alignment/input-activity clocks deferred) |
| `SourceOperator` | `runtime` `source::operator` | Done (no metrics, alignment, backlog, latency or task-side checkpoint wiring) |
| `SourceReaderBase` per-split watermarks behind `SourceOperator` | `connector-conformance` | Done (cross-crate conformance) |
| `ProcessingTimeService` | `runtime` `processing_time` | Done (contract and deterministic test service; production driver not built) |
| `Source`, `SplitEnumerator`, `SourceReader`, `Boundedness` | `connector-api` `source` | Done (interfaces) |
| `SimpleVersionedSerializer`, `SimpleVersionedSerialization` | `connector-api` `io` | Done |
| `OperatorCoordinator` (+ `Context`, `SubtaskGateway`, `Provider`), `ComponentClosingUtils` | `runtime` `coordination` | Done (see README for non-ports) |
| `OperatorID`, `AbstractID`, `JobVertexID`, `ExecutionState` | `runtime` `jobgraph` | Done (see README for non-ports) |
| Checkpoint value types and `CheckpointCoordinatorConfiguration` | `runtime` `checkpoint::value` | Done (see README for non-ports) |
| `CheckpointIDCounter`, `StandaloneCheckpointIDCounter` | `runtime` `checkpoint::id_counter` | Done |
| `CheckpointFailureManager` | `runtime` `checkpoint::failure_manager` | Job-level path done; task-level/stats/master-hook paths deferred with `PendingCheckpoint` |
| `CompletedCheckpoint`, `JobStatus` | `runtime` `checkpoint::completed`, `jobgraph` | Done for the id/timestamps/properties/location/handles/discard surface; operator state, master hooks and stats deferred |
| `CheckpointSubsumeHelper` | `runtime` `checkpoint::subsume` | Done; synchronous-savepoint branch retained but unreachable with savepoints deferred |
| `CompletedCheckpointStore`, `StandaloneCompletedCheckpointStore` | `runtime` `checkpoint::store` | In-memory store done; shared-state registry, externalized metadata and durable recovery deferred |
| `CheckpointsCleaner` | `runtime` `checkpoint::cleaner` | Done; cleanup runs on the injected executor |
| Checkpoint storage interfaces and `JobManagerCheckpointStorage` | `runtime` `state::storage` | In-memory storage done; durable/file storage and savepoint locations deferred |
| `DefaultOperatorStateBackend` (list part), `PartitionableListState`, `SimpleVersionedListState` | `runtime` `state::operator_state_backend` | Done (split-distributed list only; keyed/broadcast/union state, migration and async/file-merging snapshots deferred) |
| `StateInitializationContext` (+Impl), `FunctionSnapshotContext`, `CheckpointedFunction`, `CheckpointListener` | `runtime` `state::checkpoint_hooks` | Done (operator list-state store only; keyed store and raw partitions deferred) |
| `SubtaskCheckpointCoordinator` (+Impl), `AsyncCheckpointRunnable`, task-side `OperatorSnapshotFutures` | `runtime` `checkpointing` | Done for operator list state; channel state, alignment timers, priority events, sync-phase watchdog, local recovery and statistics deferred |
| `TaskStateManager` | `runtime` `state::task_state_manager` | Reduced to snapshot reporting, decline and completion/abort notification |
| `AddSplitEvent`, `NoMoreSplitsEvent`, `ReaderRegistrationEvent`, `RequestSplitEvent`, `SourceEventWrapper` | `runtime` `source::event` | Done |
| `SplitAssignmentTracker`, `SourceCoordinatorSerdeUtils` | `runtime` `source::tracker` | Done |
| `CompletableFuture` | `runtime` `concurrent` | Done (hand-rolled; no Tokio/futures) |
| `ExecutorNotifier` | `runtime` `executor_notifier` | Done |
| `Sink`, `SinkWriter`, `Committer`, `CommitRequest` | `connector-api` `sink` | Done |
| `SinkWriterOperator` | `runtime` `sink_writer` | Done |
| `CommitterOperator`, `CommittableCollector`, committable managers, `CommittableCollectorSerializer` | `runtime` `committer`, `committable` | Done for checkpoint-ordered commits and version-2 state; SinkV1 state, metrics and rescaling merge are deferred |
| `SourceCoordinator`, `SourceCoordinatorContext` | `runtime` `source::coordinator` | Done (see README for non-ports) |
| `SourceCoordinatorProvider`, `RecreateOnResetOperatorCoordinator` | `runtime` `source::provider`, `coordination` | Done (see README for non-ports) |
| Checkpoint coordinator and storage, source/sink snapshot wiring | not started | Add when a runtime needs it, following Flink's barrier and notify-complete model |
| Connector discovery factories, configuration, formats | not started | Add with the first concrete connector, following Flink's factory and `ConfigOption` style |
| File and Kafka connectors | not started | Implement Flink's interfaces; guarantees are each connector's own and need real fault tests |

`docs/support-matrix.md` is the status authority and lists the tests. Exact
upstream paths and the per-unit mapping are in the crate READMEs and the
`koral-connector-api` file headers.

## Not ported, on purpose

Flink's planner, general operators, keyed, broadcast and union state backends,
execution-graph scheduler, RPC and deployment, rescaling, metrics, post-commit
topology, SinkV1 legacy and global committer. The engine will have its own versions
of the ones we need.

## How to port a unit

1. Find the Java class and its tests in the pinned checkout. List its collaborators.
2. Write the mapping: what each Java member becomes, and what you leave out. Anything
   not mechanical goes to the owner before code.
3. Port tests first (they are the spec), then the code. Keep names recognisable.
4. Keep the crate boundaries: `connector-api` holds the connector contracts; `connector-base`
   and `runtime` do not import each other; only the composition root links
   implementations. `scripts/architecture-policy.json` enforces this.
5. Record non-ports in the crate README, update `docs/support-matrix.md`, run
   `scripts/check`, get an independent review, then commit locally.

## Next steps

1. Investigate the one-off failure of `crates/connector-base/tests/fetcher.rs:117`
   (passed on rerun and 100/100 repeats; cause unknown).
2. When a runtime exists: checkpoint barriers, snapshots and `notifyCheckpointComplete`
   wiring, in Flink's model. Row-based backpressure (previously `RowCredit`) returns
   when the runtime needs flow control.
3. Then the file and Kafka connectors.
