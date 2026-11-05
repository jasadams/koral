# Runtime connector coordination

Small drivers and the reader-side output, each a port of one Flink unit at the pinned commit
`c48b1f1746dfd8d38858fd35468f5ab90797513d`:

| Module | Flink unit | Role |
|---|---|---|
| `sink_writer::SinkWriterOperator` | `streaming.runtime.operators.sink.SinkWriterOperator` | Drives one writer on its task: write, flush and prepare at barriers, watermark, end of input |
| `committable` | `sink.committables.CommittableCollector`, `CheckpointCommittableManagerImpl`, `SubtaskCommittableManager`, `CommittableMessage` | Groups committables by checkpoint and subtask; commits a checkpoint only when every subtask has reported |
| `committer::CommitterOperator` | `sink.CommitterOperator` | Commits checkpoints as they complete, with retries; commits restored checkpoints before taking input |
| `executor_notifier::ExecutorNotifier` | `runtime.source.coordinator.ExecutorNotifier` | Hands callbacks from a worker to the mailbox executor |
| `source::output::SourceOutputWithWatermarks` | `streaming.api.operators.source.SourceOutputWithWatermarks` | Assigns timestamps, emits the record before the generated watermark, and emits periodic watermarks on demand |
| `coordination` | `operators.coordination.{OperatorCoordinator,ComponentClosingUtils}` | Coordinator/provider/gateway contracts and injected-executor closing |
| `jobgraph::OperatorId` | `jobgraph.OperatorID` | A `u128` newtype |
| `source::event` | `source.event.*` | Add-splits, no-more-splits, reader-registration, request-split and wrapped connector events |
| `source::tracker` | `source.coordinator.{SplitAssignmentTracker,SourceCoordinatorSerdeUtils}` | Assignment history and its wire format |
| `concurrent::CompletableFuture` | `java.util.concurrent.CompletableFuture` | Hand-rolled; no Tokio or `futures` |

None of these is an executor, scheduler, checkpoint coordinator or store. The
sink drivers and source output run on the caller's task; coordinator callbacks run
on the completing or registering thread, and the closing helper runs its sequence
on the injected executor.

## Sink lifecycle

- `open` creates the writer with the restored checkpoint and writer states
  (Flink `initializeState`). A restored committer commits everything up to the
  restored checkpoint before it accepts messages.
- `process_element` borrows a `ChangeBatch`. The caller releases its row lease
  after the call returns. Elements after end of input are refused.
- `prepare_snapshot_pre_barrier(cp)` flushes and returns a summary and one
  committable message per committable. Without a committer it still calls
  `prepare_commit` and returns nothing, as Flink does.
- `snapshot_state(cp)` returns writer states for the checkpoint.
- `end_input` flushes with end-of-input and emits at the last checkpoint plus one.
  A second call is a no-op.
- `CommitterOperator::process_message` buffers messages.
  `notify_checkpoint_complete(cp)` commits and removes checkpoints up to `cp`,
  in order. `end_input` commits everything only when `commit_at_end_of_input` is set
  (Flink: no checkpointing, or batch mode); otherwise the final checkpoint commits.
  The restored checkpoint id is given to `open` by the caller and is not persisted.

## Commit semantics (Flink `CommittableManager`)

- A checkpoint commits only after every subtask in it has sent its summary and
  all its committables. Otherwise the call fails the attempt.
- Each attempt calls `Committer::commit` with the pending requests. Requests
  still `Received` afterward are committed. `retry_later` is attempted again, up
  to `retries` additional attempts. A request still pending after that fails
  the attempt.
- A known failure is counted and not retried. An `Err` return from `commit`
  fails the attempt.
- A summary is accepted once per checkpoint and subtask. A committable must
  follow its summary and cannot exceed the announced count.

## Coordinator contracts

`coordination` has no store or checkpoint coordinator context: Flink's
`CoordinatorStore`, `getCheckpointCoordinator`, metrics and classloader access are
deferred with those features. `ComponentClosingUtils` starts no thread; the
closing sequence runs on the injected `Executor`, the injected `Timer` completes
the future exceptionally at `close_timeout`, and callers observe the result with
`when_complete` rather than blocking the coordinator thread. The executor and
timer must make progress independently of the coordinator thread.

`source::event` ports the five standard events. The events keep raw split bytes;
`AddSplitEvent` also keeps its serializer version, while
`ReaderRegistrationEvent` reads with the serializer's current version, as
upstream does.
Watermark-alignment, reported watermark and backlog events belong to deferred
features and are absent.

Further non-ports: `Context.getJobInfo` (job identity is the caller's), typed
`Acknowledge` (an event send completes with `()`), typed `Throwable` reasons
(strings cross the boundary), upstream's deserializing `AddSplitEvent.splits` and
`ReaderRegistrationEvent.splits` (the events keep raw split bytes; the operator
owns the serializer), and
`tryShutdownExecutorElegantly`/`shutdownExecutorForcefully` (there are no
executors to shut down here).

## Deliberately not ported

- Post-commit emission (`CommittableSummary` with failed counts,
  `CommittableWithLineage` to a downstream operator) and the post-commit topology.
- Collector merge for rescaled state. Koral has no rescaling in scope.
- Legacy SinkV1 committables and the global committer.
- `hasGloballyReceivedAll` (the summary carries no subtask count; the committer path does not use it).
- Metrics and the `UserCodeClassLoader`/`ProcessingTimeService` contexts.

`CommitRequest` transitions used by the driver (`select_for_attempt`,
`commit_if_no_error`) are `#[doc(hidden)]` on the connector-api type. Connectors
must not call them.

The drivers depend only on `koral-connector-api` and `koral-types`. They do not
depend on checkpoint, connector or conformance crates.

`RecordOutput` is a Rust seam standing in for
`PushingAsyncDataInput.DataOutput` until that carrier is ported; it is the only
record sink `SourceOutputWithWatermarks` needs.

## Test support

The `test-utils` feature exposes `test_utils` recording collaborators used by
`tests/source_output.rs`, and available to later conformance tests that drive a
source operator. The crate also dev-depends on itself with that feature so its
tests see the same module; the architecture checker allows a self edge only as a
dev-dependency that names at least one feature, and it rejects activating any
crate's `test-utils` feature outside dev-dependencies or through `default`.
