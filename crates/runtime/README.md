# Runtime connector coordination

Small drivers and the reader-side output, each a port of one Flink unit at the pinned commit
`c48b1f1746dfd8d38858fd35468f5ab90797513d`:

| Module | Flink unit | Role |
|---|---|---|
| `operators::{StreamOperator, OneInputStreamOperator, Input, Output, BoundedOneInput, OperatorEventGateway, OperatorEventHandler, StopMode}` | `streaming.api.operators.{StreamOperator,OneInputStreamOperator,Input,Output,BoundedOneInput}`, `runtime.operators.coordination.{OperatorEventGateway,OperatorEventHandler}` | Flink's operator contract with `AbstractStreamOperator`'s lifecycle (`initializeState`, `open`, `prepareSnapshotPreBarrier`, `snapshotState`, `notifyCheckpointComplete`, `notifyCheckpointAborted`, `finish`, `close`) as the defaults. `endInput` is `BoundedOneInput`, as in Flink: the chain's `finish` calls it for every operator after the head. See "Operator contract" below |
| `operators::{AbstractStreamOperator, StreamOperatorParameters, StreamOperatorStateHandler, StreamTaskStateInitializer, StreamTaskStateInitializerImpl}` | `streaming.api.operators.{AbstractStreamOperator,StreamOperatorParameters,StreamOperatorStateHandler,StreamTaskStateInitializer,StreamTaskStateInitializerImpl}` | The operator's fields (id, output, processing time service, state handler), its watermark forwarding, and the state handler that snapshots the registered operator list state into one `OperatorSnapshotFutures`; the initializer builds an operator's `StateInitializationContext` from the task restore |
| `chain::{RegularOperatorChain, StreamOperatorWrapper, RecordWriterOutput}` | `streaming.runtime.tasks.{OperatorChain,RegularOperatorChain,StreamOperatorWrapper}`, `streaming.runtime.io.RecordWriterOutput` | The operators of a task and both paths through them. Initialization, opening, `snapshotState`, completion and closing run tail to head; `prepareSnapshotPreBarrier` and `finish` run head to tail; `snapshotState` ends with each registered operator's `AcknowledgeCheckpointEvent`; `closeAllOperators` and the notifications close or notify every operator and throw the first failure; `broadcastEvent` carries a barrier or cancellation in-band to the non-chained outputs; `finishOperators` quiesces each operator's timers and finishes it behind the mails already in the mailbox (`StreamOperatorWrapper.finish`), with the mailbox run by the task's yielder |
| `chain::{ChainingOutput, BroadcastingOutputCollector, CountingOutput, ExceptionInChainedOperatorException}` | `streaming.runtime.tasks.{ChainingOutput,BroadcastingOutputCollector,ExceptionInChainedOperatorException}`, `streaming.api.operators.CountingOutput` | The data path: an operator's output calls the next operator's `Input` in the same call; a status is announced only when it changes and an idle output drops watermarks; a downstream failure comes back wrapped as `ExceptionInChainedOperatorException`; an operator with no downstream has an empty broadcast |
| `chain::{OperatorEventDispatcher, TaskOperatorEventGateway}` | `streaming.runtime.tasks.OperatorEventDispatcherImpl`, `runtime.taskmanager.TaskOperatorEventGateway` | Routes a coordinator's events to the operator they are for and gives an operator its gateway to the coordinator; the chain acknowledges a checkpoint to every operator that registered a handler |
| `streamrecord::StreamElement` | `streaming.runtime.streamrecord.StreamElement` | A record, a watermark or a watermark status. A barrier and the end of the input are not elements: inside a chain they are the lifecycle above, and between tasks they are network events (`stream_task::InputEvent`) |
| `sink_writer::SinkWriterOperator` | `streaming.runtime.operators.sink.SinkWriterOperator` | A one-input operator: writes (with the record's own timestamp and the current watermark as `SinkWriter.Context`), flushes and emits `CommittableMessage` records through its `Output` at the pre-barrier hook and at the end of the input, forwards watermarks downstream and hands them to the writer. `initialize_operator_state` creates the writer with the restored checkpoint and the `writer_raw_states` list |
| `committable` | `sink.committables.CommittableCollector`, `CheckpointCommittableManagerImpl`, `SubtaskCommittableManager`, `CommittableMessage` | Groups committables by checkpoint and subtask; commits a checkpoint only when every subtask has reported |
| `committable::CommittableCollectorSerializer` | `sink.committables.CommittableCollectorSerializer` | Version-2 committer state: magic number, checkpoint/subtask/request lists, retry counts and request states |
| `committer::CommitterOperator` | `sink.CommitterOperator` | A one-input operator over `CommittableMessage`: buffers what the writer emits, commits checkpoints as they complete, with retries; its state is the `streaming_committer_raw_states` list, and it re-commits up to the restored checkpoint id when it initializes |
| `tasks::mailbox::{TaskMailbox, Mail, MailOptions, MailboxExecutor, MailboxProcessor, MailboxDefaultAction, MailboxController, DefaultActionSuspension}` | `streaming.runtime.tasks.mailbox.{TaskMailbox,TaskMailboxImpl,Mail,MailboxExecutorImpl,MailboxProcessor,MailboxDefaultAction}`, `api.common.operators.MailboxExecutor` | The task thread's queue of mails (any thread puts, the mailbox thread takes, urgent mails first, priorities, deferrable mails), its executor (`execute`, `submit`, `yield`) and the loop that runs the default action between mails, suspends it while there is no input and resumes it from any thread. A mail is a `Send` closure that receives the task's context |
| `tasks::{TimerService, SystemProcessingTimeService, ProcessingTimeServiceImpl, TimerCallbacks, ScheduledExecutorService, ScheduledFuture, NeverCompleteFuture, TaskContext}` | `streaming.runtime.tasks.{TimerService,SystemProcessingTimeService,ProcessingTimeServiceImpl,ProcessingTimeServiceUtil}`, `util.concurrent.NeverCompleteFuture`, and `StreamTask`'s `deferCallbackToMailbox` | The processing-time service of a task: the system clock and timers on an injected one-thread scheduled executor (the composition root's), quiescing and shutdown phases, and the operator-facing service whose timers put a mail in the task's mailbox so the operator's callback runs on the task thread. `TaskContext` is what a mail may do to the task |
| `tasks::{StreamTask, StreamTaskHandle, StreamTaskKind, SourceOperatorStreamTask, CreatedOperator, OperatorFactoryContext, ErasedInput, ErasedOutput, chaining_output, Environment, Task, TaskInvokable, TaskInvokableRemote}`, `availability::{AvailabilityProvider, AvailabilityFuture}`, `state::TaskStateManagerImpl` | `streaming.runtime.tasks.{StreamTask,SourceOperatorStreamTask}`, `runtime.taskmanager.Task`, `runtime.execution.Environment`, `runtime.io.AvailabilityProvider`, `runtime.state.TaskStateManagerImpl` | The task that runs one operator chain on the mailbox: restore, invoke (default action with availability-driven suspend), the mails for checkpoint triggers, notifications, operator events and timers, FLIP-147's final-checkpoint wait, clean up; and the reduced `Task` with its execution state machine and its checkpoint-coordinator adapter |
| `source::wiring::{JobContext, SenderGateway, OperatorAccess, OperatorAccessFactory, ReaderContext, SubtaskEventDelivery}`, `test_utils::EventQueues` | `OperatorCoordinator.Context`, `OperatorEventGateway`, `SubtaskAccess` (`flink-runtime`, `operators/coordination`) | The wiring between a source operator and its coordinator that every composition needs; the transport is the two traits `OperatorCoordinatorEventSender` and `SubtaskEventDelivery` (the job: the coordinator thread and the task's mailbox; the conformance tests: queues pumped by hand) |
| `executor_notifier::ExecutorNotifier` | `runtime.source.coordinator.ExecutorNotifier` | Hands callbacks from a worker to the mailbox executor |
| `source::output::SourceOutputWithWatermarks` | `streaming.api.operators.source.SourceOutputWithWatermarks` | Assigns timestamps, emits the record before the generated watermark, and emits periodic watermarks on demand |
| `source::output::{DataOutput, WatermarkToDataOutput, AsyncDataOutputToOutput}` | `streaming.runtime.io.PushingAsyncDataInput.DataOutput`, `streaming.api.operators.source.WatermarkToDataOutput`, `streaming.runtime.tasks.SourceOperatorStreamTask.AsyncDataOutputToOutput` | The record/watermark/status sink, the monotonic watermark-to-output adapter, and the adapter that makes the source's output the chain's |
| `source::timestamps::TimestampsAndWatermarks` | `streaming.api.operators.source.TimestampsAndWatermarks` | Event-time logic contract; the progressive and no-op implementations are below |
| `source::timestamps::{ProgressiveTimestampsAndWatermarks, NoOpTimestampsAndWatermarks}` | `streaming.api.operators.source.{ProgressiveTimestampsAndWatermarks,NoOpTimestampsAndWatermarks}` | Per-split generators, multiplexed watermarks, idleness and periodic emission; timestamp-only no-op mode |
| `source::operator::SourceOperator` | `streaming.api.operators.SourceOperator` | The head of a source chain: restored splits (the `SourceReaderState` list), registration, operator events (`OperatorEventHandler`), snapshots, checkpoint notifications, stop/drain and cached availability. `emit_next` writes to the `DataOutput` it is given; a source task gives it `AsyncDataOutputToOutput` over the chain's main operator output |
| `streamrecord::StreamRecord` | `streaming.runtime.streamrecord.StreamRecord` | One value with an optional event-time timestamp |
| `watermarkstatus::WatermarkStatus` | `streaming.runtime.watermarkstatus.WatermarkStatus` | Idle/active status emitted by a source |
| `processing_time::ProcessingTimeService` | `streaming.runtime.tasks.ProcessingTimeService` | Processing-time service contract: the clock, the periodic schedules and `quiesce`, on top of `koral_connector_api::processing_time::ProcessingTimeService` (current time, one-shot timers), as in Flink |
| `coordination` | `operators.coordination.{OperatorCoordinator,ComponentClosingUtils}` | Coordinator/provider/gateway contracts and injected-executor closing |
| `graph::{Transformation, StreamOperatorFactory, ChainingStrategy, StreamGraph, StreamNode, StreamEdge, StreamGraphGenerator, StreamGraphHasherV2, StreamGraphUserHashHasher}`, `graph::{is_chainable, are_operators_chainable}` | `flink-core api.dag.Transformation`, `streaming.api.transformations.{SourceTransformation,OneInputTransformation}`, `streaming.api.operators.{StreamOperatorFactory,ChainingStrategy}`, `streaming.api.graph.{StreamGraph,StreamNode,StreamEdge,StreamGraphGenerator,StreamGraphHasher,StreamGraphHasherV2,StreamGraphUserHashHasher}`, `streaming.runtime.translators.{SourceTransformationTranslator,AbstractOneInputTransformationTranslator}`, `StreamingJobGraphGenerator.{isChainable,areOperatorsChainable}` | The operators of a job and the edges between them. Transformations (a source, a one-input operator) become stream nodes; every edge is a forward edge and keeps its parallelism; an edge is chainable by Flink's strategies. `StreamGraphHasherV2` is Flink's algorithm byte for byte (Guava's Murmur3, `uid` and chained-successor rules), compared with the Java class's output for thirteen pipelines (`tests/stream_graph_differential.rs`). Not ported: slot sharing, resources, partitioners and exchange modes, side outputs, state keys, iterations, batch execution, buffer timeouts, the lineage graph, `disableAutoGeneratedUIDs`, and the multiple-input chained sources; a factory also names the element types of its edges (`ElementType`), because a Rust factory is a trait object and Java's generics are not there to check an edge (Rust-forced) |
| `graph::{StreamingJobGraphGenerator, JobGraph, JobVertex, OperatorIdPair, StreamConfig}`, `graph::compute_default_max_parallelism`, `jobgraph::OperatorId::from_bytes` | `streaming.api.graph.{StreamingJobGraphGenerator,StreamConfig}` and `util.OperatorChainInfo`, `runtime.OperatorIDPair`, `runtime.jobgraph.{JobGraph,JobVertex}`, `runtime.state.KeyGroupRangeAssignment.computeDefaultMaxParallelism` | Chains the stream graph into vertices: a source starts a chain, a chainable edge continues it, any other edge starts the chain at its target. A vertex's id is its head operator's hash, its name lists the chain (`a -> (b, c -> d)`), and each operator has an `OperatorIdPair` (the `StreamGraphHasherV2` id and the `setUidHash` id), last chained first as Flink adds them. `StreamConfig` holds an operator's id, name, factory, edge types, chained outputs and chain position; the head's holds the others'. Vertex order, ids, names and pairs are compared with the Java classes for thirteen pipelines. Not ported: asynchronous serialization, the dynamic and progressive graph, `preValidate`, the network edges, non-chained outputs and physical edges, slot sharing, resources, managed memory, the vertex description, chained sources, coordinators (they arrive with the source operator factory), and a config's serializers and state settings (Java serialization of user types) |
| `graph::StreamOperatorFactory::{create_output, create_stream_operator, as_coordinated}`, `tasks::{ErasedInput, ErasedOutput, CreatedOperator, OperatorFactoryContext, chaining_output}`, `source::operator_factory::{SourceOperatorFactory, CoordinatedOperatorFactory}`, `sink_writer::SinkWriterOperatorFactory`, `committer::CommitterOperatorFactory` | `StreamOperatorFactory.createStreamOperator`, `StreamOperatorFactoryUtil.createOperator`, `OperatorChain.{createOutputCollector,createChainedOperator}`, `SourceOperatorFactory`, `CoordinatedOperatorFactory`, `SinkWriterOperatorFactory`, `CommitterOperatorFactory` | The task builds its chain from the head's `StreamConfig`: for each operator the ones chained after it first, then an output that feeds them (`ChainingOutput`, or a broadcast for several, counted by a `CountingOutput`), then the operator from its factory with its processing time service and mailbox priority (the chain index from the head at 0). Element types are erased at the edges (`ErasedInput`/`ErasedOutput`) and recovered by the factory that knows them (Rust-forced: `dyn` hides the type parameters). The source factory creates the reader where the task runs and the `SourceCoordinator` on the job's executors; `RecreateOnResetOperatorCoordinator` is not used (deferred with the coordinator executor factories). Not ported: chained sources, side outputs, record writer outputs, watermark gauges |
| `jobgraph::OperatorId` | `jobgraph.OperatorID` | A `u128` newtype |
| `source::event` | `source.event.*` | Add-splits, no-more-splits, reader-registration, request-split and wrapped connector events |
| `source::tracker` | `source.coordinator.{SplitAssignmentTracker,SourceCoordinatorSerdeUtils}` | Assignment history and its wire format |
| `source::coordinator` | `source.coordinator.{SourceCoordinator,SourceCoordinatorContext}` | Owns the split enumerator, tracks readers and gateways, and runs every mutation on an injected coordinator executor |
| `source::provider::SourceCoordinatorProvider` | `source.coordinator.SourceCoordinatorProvider` | Builds the source coordinator from injected executor factories and wraps it for reset |
| `coordination::RecreateOnResetOperatorCoordinator` | `operators.coordination.RecreateOnResetOperatorCoordinator` | Replaces the coordinator on reset, queuing calls while the old one closes |
| `concurrent::CompletableFuture` | `java.util.concurrent.CompletableFuture` | Hand-rolled; no Tokio or `futures`; includes the continuation and `allOf` helpers the checkpoint port calls |
| `jobgraph::{AbstractId,JobVertexId,ExecutionState}` | `util.AbstractID`, `jobgraph.JobVertexID`, `execution.ExecutionState` | Shared 128-bit id, vertex id and task lifecycle state |
| `checkpoint::store` | `checkpoint.{CompletedCheckpointStore,StandaloneCompletedCheckpointStore}` | Bounded completed-checkpoint store with subsumption and shutdown discard |
| `checkpoint::cleaner` | `checkpoint.CheckpointsCleaner` | Asynchronous cleanup of subsumed/failed-storing checkpoints and close tracking |
| `checkpoint::completed` | `checkpoint.CompletedCheckpoint` and its discard object | Completed checkpoint value, discard flags and handle/location release |
| `checkpoint::subsume` | `checkpoint.CheckpointSubsumeHelper` | Bounded retention with latest/non-savepoint protection |
| `checkpoint::id_counter` | `checkpoint.{CheckpointIDCounter,StandaloneCheckpointIDCounter}` | Atomic checkpoint id counter starting at 1 |
| `state::storage` | `runtime.state.{CheckpointStorage,CheckpointStorageAccess,CheckpointStorageLocation,CheckpointStreamFactory,CheckpointStateOutputStream,CompletedCheckpointStorageLocation,StreamStateHandle,StateObject,PhysicalStateHandleID,OperatorStreamStateHandle,OperatorStateHandle.{Mode,StateMetaInfo}}` and `state.memory.{ByteStreamStateHandle,MemCheckpointStreamFactory.MemoryCheckpointOutputStream}` | In-memory checkpoint storage; readable/identified/named state handles (byte and delegating operator-partition kinds) and bounded streams |
| `core::fs` | `core.fs.{FileSystem,FSDataOutputStream}`, trimmed to the local file system | Re-exports `koral_connector_api::fs::{LocalFileOperations as LocalFileSystem, FsOutputStream, StdFileSystem, WriteMode}`: the injectable local file operations and the one production implementation over `std::fs`, which now live in `koral-connector-api` with the recoverable writer |
| `core::recoverable` | `core.fs.local.{LocalRecoverable,LocalRecoverableWriter,LocalRecoverableFsDataOutputStream,LocalRecoverableSerializer}` | Re-exports the local recoverable writer of `koral_connector_api::fs`, where it lives with Flink's `RecoverableWriter` interfaces; the checkpoint metadata stream uses it directly |
| `core::metadata_output_stream` | `runtime.state.filesystem.FsCheckpointMetadataOutputStream` | The checkpoint `_metadata` file's output stream: a `LocalRecoverableFsDataOutputStream` published only once `close_and_finalize_checkpoint` succeeds |
| `state::filesystem` | `runtime.state.filesystem.{FileStateHandle,RelativeFileStateHandle,FsCheckpointStreamFactory,FsCheckpointStreamFactory.FsCheckpointStateOutputStream,FsCompletedCheckpointStorageLocation}` | File-backed state handles and the file checkpoint stream factory, inlining state below a configurable threshold; pointer-resolved completed-checkpoint locations |
| `state::filesystem_checkpoint_storage` | `runtime.state.filesystem.{AbstractFsCheckpointStorageAccess,FsCheckpointStorageAccess,FsCheckpointStorageLocation}` and `runtime.state.storage.FileSystemCheckpointStorage` | Durable, directory-based checkpoint storage: `<job-id>/chk-<id>/{shared,taskowned}` and the access/location/top-level-policy types that lay it out |
| `state::operator_backend_serialization_proxy` | `runtime.state.OperatorBackendSerializationProxy` | Koral version-1 read/write of the operator-state-stream header (registered state names and distribution modes), read either from a bounded buffer or straight off a stream ahead of the partition data |
| `checkpoint::failure_manager` | `checkpoint.CheckpointFailureManager` | Continuous-failure accounting and the tolerable-failure decision |
| `checkpoint::pending` | `checkpoint.PendingCheckpoint` | Task and coordinator acknowledgement, finalize into a completed checkpoint, abort/dispose and the pending discard object |
| `checkpoint::decider` | `checkpoint.{CheckpointRequestDecider,CheckpointCoordinator.CheckpointTriggerRequest}` | Queues, drops or admits checkpoint requests by force/savepoint/periodic priority, pending and cleaning bounds, and the minimum pause |
| `checkpoint::plan_calculator` | `checkpoint.{DefaultCheckpointPlan,DefaultCheckpointPlanCalculator}` | All-tasks-running plan (every source triggers, every task waits and commits) and the FLIP-147 after-tasks-finish plan (only running tasks with no running precedent trigger; finished tasks and fully finished job vertices are tracked and fulfilled into `OperatorState`); runs on the injected main executor |
| `checkpoint::coordinator` | `checkpoint.CheckpointCoordinator` (construction, trigger, scheduler, aborts, shutdown, acknowledgement/decline, completion, restore) | Starts the id counter, calculates the plan, creates and dispatches pending checkpoints, runs the periodic scheduler, aborts pending/queued checkpoints through the failure manager, completes acknowledged checkpoints into the store with subsumption and completion notifications, and restores state (from the store, or from an explicit checkpoint path via `restore_savepoint`) |
| `stream_task` | `io.network.api.{CheckpointBarrier,CancelCheckpointMarker}`, `partition.consumer.CheckpointableInput`, `jobgraph.tasks.CheckpointableTask` and `streaming.runtime.io.checkpointing.{SingleCheckpointBarrierHandler,BarrierHandlerState,WaitingForFirstBarrier,CollectingBarriers,ChannelState}` | Aligned barrier values and handler: blocks consumption for the first barrier, triggers on the last aligned barrier, resumes late channels, and aborts on cancellation, subsumption or end of partition |
| `coordination::holder` | `operators.coordination.{OperatorCoordinatorHolder,SubtaskGatewayImpl,IncompleteFuturesTracker}` and `checkpoint.OperatorCoordinatorCheckpointContext` | Wraps one coordinator on its injected executor; the holder delivers checkpoint, abort and reset hooks, and its gateways valve events at checkpoint completion and track unacknowledged sends |
| `checkpoint::messages` | `checkpoint.{AcknowledgeCheckpoint,DeclineCheckpoint}` and `taskmanager.CheckpointResponder` | Typed task-to-coordinator acknowledgement/decline messages and the responder seam |
| `checkpoint::restore` | `checkpoint.{JobManagerTaskRestore,StateAssignmentOperation,TaskStateAssignment}` | Same-parallelism state assignment onto task attempts with Flink's operator-mapping (an operator's user-defined id when the checkpoint has state under it, else its generated id; `allowNonRestoredState` skips state no operator maps to) and parallelism checks; a vertex whose operator states are all fully finished skips the parallelism checks and deploys every subtask as finished on restore |
| `checkpoint::finished_state_checker` | `checkpoint.VertexFinishedStateChecker` | Validates that a checkpoint with partially or fully finished operator states can still be restored onto the current job graph: every operator in a vertex must agree on its finished state, a fully finished vertex needs fully finished predecessors, and a partially finished vertex needs its `AllToAll`-connected predecessors fully finished and its `Pointwise`-connected ones at least partially finished; run by `CheckpointCoordinator::restore_initial_checkpoint_if_present` and `restore_savepoint` |
| `checkpoint::metadata` | `checkpoint.{Checkpoints,metadata.{CheckpointMetadata,MetadataV2V3SerializerBase,MetadataV3Serializer}}` | The `_metadata` header (Flink's magic number, version 3) and body: checkpoint id, operator states (operator id, parallelism, coordinator state, subtask states with their managed operator state handle), (a Koral addition) checkpoint properties, `resolve_checkpoint_exclusive_dir` pointer resolution, and `load_and_validate_checkpoint`'s operator-to-vertex mapping and validation |
| `state::operator_state_backend` | `runtime.state.{DefaultOperatorStateBackend,DefaultOperatorStateBackendSnapshotStrategy,PartitionableListState,OperatorStateRestoreOperation}` and `streaming.api.operators.util.SimpleVersionedListState` | Named split-distributed lists: registration, get/update/add/clear over versioned element bytes, and snapshot/restore through a real `CheckpointStreamFactory` and the operator backend serialization proxy |
| `state::checkpoint_hooks` | `runtime.state.{StateInitializationContextImpl,FunctionSnapshotContext}`, `streaming.api.checkpoint.CheckpointedFunction` and `api.common.state.CheckpointListener` | Operator initialization/snapshot hooks, completion/abort notifications, the task-restore checkpoint id and the operator list-state store |
| `state::task_state_manager` | `taskmanager.TaskStateManager` | Task-side snapshot reporting, decline and completion/abort notification seam |
| `checkpointing::subtask` | `streaming.runtime.tasks.{SubtaskCheckpointCoordinator,SubtaskCheckpointCoordinatorImpl}` | The task's checkpointing: the synchronous phase over the real chain (pre-barrier hook, barrier, snapshots into the checkpoint's storage location), aborted-id tracking, the asynchronous report and discard |
| `checkpointing::async_checkpoint` | `streaming.runtime.tasks.AsyncCheckpointRunnable` and the task-side `OperatorSnapshotFutures` | Finalizes per-operator futures, reports the task snapshot, declines failures and discards on abort/close |
| `checkpoint::{operator_state,plan}` | `checkpoint.{OperatorState,OperatorSubtaskState,FullyFinishedOperatorState,FinishedOperatorSubtaskState}`, `runtime.state.TaskStateSnapshot`, `checkpoint.{CheckpointPlan,FinishedTaskStateProvider}` | At most one managed-operator-state handle per subtask, a coordinator-state handle per operator, `fully_finished`/`finished`/`is_task_(deployed_as_)finished` flags standing in for Flink's finished-state subclasses, and the narrow execution-graph plan view (`CheckpointPlan` with `FinishedTaskStateProvider` as its supertrait) used by the pending checkpoint |
| `jobgraph::{JobEdge,DistributionPattern}` | `jobgraph.{JobEdge,DistributionPattern}` | Edge source vertex and distribution pattern, restricted to what the after-tasks-finish plan calculation needs |
| `options`, `util` | `configuration.{CheckpointingOptions,StateRecoveryOptions,ExternalizedCheckpointRetention}` (options with a consumer here) and `util.TernaryBoolean` | Done; unconsumed options are not ported (see the deviations table) |
| `checkpoint::checkpoint_config` | `streaming.api.environment.CheckpointConfig` | Interval, timeout, minimum pause, concurrency, tolerable failures, retention and checkpoint directory; `configure` returns errors |
| `state::externalized_snapshot_location`, `state::checkpoint_storage_loader` | `runtime.state.storage.ExternalizedSnapshotLocation`, `runtime.state.{CheckpointStorageLoader,CheckpointStorageFactory,ConfigurableCheckpointStorage}` | `SnapshotPath` follows `Path(String)` and `java.net.URI` exactly; only the `file` scheme can be opened; factories are registered by name |
| `checkpoint::value` | `runtime.checkpoint.{CheckpointType,CheckpointProperties,CheckpointRetentionPolicy,CheckpointFailureReason,CheckpointException}` and `jobgraph.tasks.CheckpointCoordinatorConfiguration`, plus `core.execution.RecoveryClaimMode` and `jobgraph.SavepointRestoreSettings` | Checkpoint value types and the coordinator's in-scope configuration; real savepoint types, unaligned and batch fields are deferred. `RecoveryClaimMode` keeps only `CLAIM`/`NO_CLAIM` (the deprecated `LEGACY` is out of scope), and `SavepointRestoreSettings` has `none()` and the configuration conversions. `CheckpointCoordinatorConfiguration::enable_checkpoints_after_tasks_finish` carries the already-resolved flag; the `execution.checkpointing.checkpoints-after-tasks-finish` option is defined in `options`, nothing in this crate reads it, and the composition root supplies its resolved value as the flag |

These are library components: executors and timers are injected, and the
runtime code creates no threads. The sink drivers and source output run on the
caller's task; coordinator callbacks run
on the injected `CoordinatorExecutor`, and the closing helper runs its sequence
on the injected executor.

## Sink lifecycle

- `initialize_operator_state` (reached through `initialize_state`) creates the writer with
  the restored checkpoint and the writer states of the `writer_raw_states` list (Flink
  `initializeState`). A restored committer, which the chain initializes first, commits
  everything up to the restored checkpoint before the writer, and any input, exists.
- `process_element` takes one `Change` record and borrows it. The caller releases its row
  lease after the call returns. Elements after end of input are refused.
- `prepare_snapshot_pre_barrier(cp)` flushes and emits a summary and one committable record per
  committable through the operator's output. Without a committer it still calls
  `prepare_commit` and emits nothing, as Flink does.
- `snapshot_operator_state` writes the writer's states to the `writer_raw_states` list.
- `end_input` (`BoundedOneInput`) flushes with end-of-input and emits at the last checkpoint
  plus one. A second call is a no-op.
- `CommitterOperator::process_element` buffers the records the writer emitted.
  `notify_checkpoint_complete(cp)` commits and removes checkpoints up to `cp`,
  in order. `end_input` commits everything only when `commit_at_end_of_input` is set
  (Flink: no checkpointing, or batch mode); otherwise, a checkpoint taken after
  `end_input` commits the final batch once it completes. With checkpointing
  and FLIP-147's task-side final-checkpoint wait deferred (see "Aligned
  checkpoint barriers" below), nothing makes a finite-input task wait for
  that checkpoint before finishing, so in this port a finite-input job's
  final batch is committed by the job's own final checkpoint (the composition root's
  driver takes it).
- Both operators forward a watermark and a watermark status to their output, as
  `AbstractStreamOperator` does; the writer also hands the watermark to the writer.

## Operator contract

Each difference from Flink here is Rust-forced; the module documentation of
`operators::stream_operator` is the full list. In short:

- Java's `throws Exception` is `Result<_, OperatorError>`. `Output` does not throw a checked
  exception in Java because `ChainingOutput` wraps a failure in the unchecked
  `ExceptionInChainedOperatorException`; Rust has no unchecked exceptions, so `Output` returns
  the same `Result` and `ChainingOutput` returns the same wrapper.
- `StreamOperator<OUT>` has no type parameter (a chain of operators with different outputs is
  `StreamOperator<?>` in Java; Rust has no wildcard). `Output<OUT>` and `Input<IN>` carry the types.
- `AbstractStreamOperator`'s behaviour is the default of each `StreamOperator` method, over the
  two accessors an operator implements (`operator_id`, `state_handler_slot`); the struct
  `AbstractStreamOperator` holds the base's fields. There is no inheritance.
- Java overloads `initializeState` and `snapshotState` (`StreamOperator` and
  `CheckpointedStreamOperator`); the second pair is `initialize_operator_state` and
  `snapshot_operator_state`. `instanceof BoundedOneInput` is `as_bounded_one_input`.
- A stream record is borrowed (`&StreamRecord<T>`): Flink reuses one record object and a receiver
  copies what it keeps. `CopyingChainingOutput` and `CopyingBroadcastingOutputCollector` are
  Java-only: a `Change` is immutable behind `Arc`s.
- `SourceOperator::close` drives the reader's asynchronous `close` future with an injected
  `ReaderCloser`; Flink's `SourceReader.close()` blocks, and this crate creates no threads or
  runtime.
- The committer operator is constructed with its committer. Flink creates it in `initializeState`
  from a `committerSupplier`, and learns whether the sink has a committer from its type
  (`SupportsCommitter`); `Sink::create_committer` returns `None` for a sink without one, so the
  composition root must create it to know.

Not ported (deferred with the feature, or Java-only): keyed state and timers (`KeyContext`,
`setKeyContextElement*`, `InternalTimeServiceManager`, `StreamOperatorStateHandler`'s keyed part,
raw state streams), metrics (`getMetricGroup`, `LatencyMarker`, `WatermarkGauge`, `Counter` other
than `CountingOutput`'s cell), side outputs (`OutputTag`), `RecordAttributes` and `WatermarkEvent`
(experimental), `CheckpointOptions` (aligned checkpoints only), the multiple-input interfaces, the
chained sources of a multiple-input task, `StreamOperatorFactory` and the chain's construction from a
`StreamConfig` (the executable job graph is a later ticket: the composition root assembles the
chain and passes it to `RegularOperatorChain::new`, the shape of Flink's `@VisibleForTesting`
constructor), `FinishedOperatorChain` and the abstract `OperatorChain` (folded into
`RegularOperatorChain`), the quiescing of the processing time service and the mailbox deferral of
`finish` (the stream task, next ticket), `alignedBarrierTimeout`, channel state, the committer's
post-commit emission, and the legacy SinkV1 writer state.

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

## Committer state

The source, writer and committer operators hold `Rc` list state and are `!Send`; they stay on the
task's thread.

`CommittableCollectorSerializer` ports Flink's version-2 committable collector
state. Koral committables are already connector-serialized bytes, so the inner
serializer is an identity writer (version 0 plus length) rather than Flink's
committable object serializer. The outer layout follows Flink's v2 order: magic
number, checkpoint ids and subtask count, then each subtask's request list,
expected count and failed count; request state ordinals are Flink's RECEIVED,
RETRY, FAILED, COMMITTED. A golden-bytes test pins the layout. Requests are
stored with their owning subtask so serialization can group them; committing
still calls the committer once with every pending request in checkpoint order
and keeps the original request order after attempts; retry exhaustion is
reported once from the attempt helper.

Restoring a request builds it with its saved retry count and state
(`CommitRequest::restored`, Flink's `CommitRequestImpl(committable, numRetries,
state)`), whatever the count. Restored requests are grouped by subtask, so
interleaved arrivals commit in subtask order after restore. Restore never
preallocates from an untrusted list count. As in Flink's deserializers, bytes
after a decoded value are ignored at every level, and a subtask that carries
more requests than its summary announced is restored as written (the commit
then refuses the incomplete batch). A merge keeps the receiver's subtask count
for a checkpoint both collectors hold and takes a checkpoint only the other one
holds whole. SinkV1 (version 1) state, metrics,
subtask-count rescaling and FLINK-37747 emit synchronization are deferred.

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

Further non-ports: `Context.getJobInfo` (reduced to `job_id` and `job_name`), typed
`Acknowledge` (an event send completes with `()`), typed `Throwable` reasons
(strings cross the boundary), upstream's deserializing `AddSplitEvent.splits` and
`ReaderRegistrationEvent.splits` (the events keep raw split bytes; the operator
owns the serializer), and
`tryShutdownExecutorElegantly`/`shutdownExecutorForcefully` (there are no
executors to shut down here).

## Checkpoint coordination

`checkpoint::messages` carries `AcknowledgeCheckpoint` and `DeclineCheckpoint`
and the `CheckpointResponder` seam; checkpoint metrics and the serialized-error
envelope are deferred. The responder's acknowledge method returns the completion
error to the caller; Flink's responder is `void` because its task handler catches
and logs the exception.

`CheckpointCoordinator::receive_acknowledge_message` stores each task's list
state, treats duplicate and unknown attempts as no-ops, completes the checkpoint
when every task has acknowledged, and reports late acknowledgements for recently
expired ids. A deployed-as-finished snapshot instead reports
`report_task_finished_on_restore` and skips the list-state loop entirely; a
snapshot whose operators called their finish method also reports
`report_task_has_finished_operators` after the list-state loop runs. A decline
aborts the pending checkpoint with the task's typed exception. Completion
finalizes the pending checkpoint (calling `fulfill_finished_task_status` on the
plan before writing the metadata, so fully finished and finished-on-restore
operators are filled in), adds it to the completed
store (subsuming the oldest retained checkpoint), records the success in the
failure manager, completes the request future, removes the pending entry, pumps
queued requests, aborts older pending checkpoints with `CHECKPOINT_SUBSUMED`,
updates the last-completion clock and notifies the plan's committing tasks with
`(checkpoint id, timestamp, last subsumed id)`. A finalize failure aborts the
pending checkpoint and returns `FINALIZE_CHECKPOINT_FAILURE` from the
acknowledge call. A store failure completes the request future with that typed
reason, cleans the failed completed checkpoint and reports it to the failure
manager. Both messages append the storage failure text because Rust errors have
no cause chain. A panic in the completion try block fails the request future
with a message, removes the pending entry, pumps the queue and resumes the
panic. The remove-and-pump step is the panic-safe finally equivalent: it runs on
success, error and panic.

Not ported with this slice: shared-state registration on acknowledgement,
checkpoint metrics, statistics, operator-coordinator completion notifications
(they need `OperatorCoordinatorHolder`), aborted-message delivery and savepoint
branches. Unknown or late acknowledgements drop the message's in-memory state
bytes; the in-memory port has no external state handles to discard.

`CheckpointCoordinator::restore_latest_checkpointed_state_to_all`,
`restore_latest_checkpointed_state_to_subtasks` and
`restore_initial_checkpoint_if_present` read the latest completed checkpoint and
assign each task a `JobManagerTaskRestore` with its per-subtask operator-state
snapshot. The assignment validates every vertex before assigning any state: each
checkpointed operator must map to a vertex, each recorded maximum parallelism
must be compatible with the vertex, and the parallelism must be unchanged. A
vertex whose operators are all recorded as fully finished is exempt from those
checks and is instead deployed as finished on restore
(`TaskStateSnapshot::finished_on_restore`) on every subtask, regardless of its
recorded parallelism; a vertex mixing a fully finished operator with one that
is not panics with Flink's message. Inside a vertex with collected subtask
state, an operator absent from the checkpoint receives an empty subtask state;
a vertex with no collected subtask state receives no initial state.
`allow_non_restored_state` skips unmatched checkpoint state.
`restore_initial_checkpoint_if_present` and `restore_savepoint` additionally
run `checkpoint::finished_state_checker::validate_operators_finished_state`
first (Flink's `VertexFinishedStateChecker`, run only when
`checkForPartiallyFinishedOperators` is set, which at the pin is only for
those two entry points; the initial restore's own reason is JobManager
failover's guarantee that the job graph matches exactly, and
`restore_savepoint` passes the same flag unconditionally): every operator in
a vertex must agree on being all running,
partially finished or fully finished, a fully finished vertex's predecessors
must all be fully finished too, and a partially finished vertex's predecessors
must be fully finished if reached over an `AllToAll` edge (which wins over a
`Pointwise` edge from the same predecessor) or at least partially finished if
reached over `Pointwise`; any violation panics with Flink's message. Rescale
repartitioning, key-group/channel/broadcast state, statistics, in-flight data,
master-hook restore/reset, savepoints and the keyed-vertex max-parallelism
agreement check are deferred with their features.

`CheckpointCoordinator::restore_savepoint` is the one restore entry point
that recovers a brand-new process rather than an in-memory completed-checkpoint
store: it resolves an explicit `file:` pointer through the job's own
`CheckpointStorageAccess`, loads and validates the `_metadata` at that path,
adds the resulting checkpoint to the completed-checkpoint store, advances the
checkpoint id counter past the restored id (the next checkpoint taken is
`restored id + 1`), then runs the same internal restore as
`restore_initial_checkpoint_if_present` -- including the finished-state
checker -- with `errorIfNoCheckpoint` set, since a checkpoint it just added
must be findable. `SavepointRestoreSettings` supplies the path,
`allow_non_restored_state` (default `false`) and the `RecoveryClaimMode`:
`CLAIM` keeps the coordinator's own configured `CheckpointProperties`, while
`NO_CLAIM` (the default) uses `CheckpointProperties::for_unclaimed_snapshot`
(a `SAVEPOINT`-typed, unclaimed snapshot with every discard flag `false`),
matching Flink's own choice of properties by claim mode rather than by
whatever `_metadata` happened to record. A pointer-resolution, decoding or
store failure is an `io::Result` `Err`; the checker, the mapping/parallelism
checks and `errorIfNoCheckpoint` still panic, since no ported caller catches
Flink's exceptions there; a decoded checkpoint id whose next id would
overflow (`i64::MAX`) is an `Err`, checked before the checkpoint is added
to the store. Statistics, master hooks, `registerSharedStatesAfterRestored`
(there is no shared-state registry) and real savepoint triggering remain
deferred. See `tests/process_restart.rs` for the whole-process restart this
restores from: the test binary re-executes itself once per phase, so a
real second OS process writes a real `_metadata` under a temp directory
and a third restores a fresh store, counter, coordinator and storage
access from that directory's explicit pointer; an in-process variant runs
the same two phases for speed.
Operator-coordinator contexts are restored or reset by the
global variant, reset only when a checkpoint exists by the initial variant, and
skipped by the subtasks variant. Triggering snapshots every coordinator before
the task barriers: each holder marks its gateways, the returned state is
acknowledged into the pending checkpoint, and only then are tasks triggered. A
snapshot or acknowledgement failure aborts the pending checkpoint before any
task barrier. The holder requires a queued `CoordinatorExecutor`; readiness is
signalled with `subtask_ready`, and the `hasSwitchedToRunning` future and
event-loss task failover are deferred. Restore coordinator failures panic
because the restore signature has no error channel; the holder-wide tracker
fails the sends currently in flight on an attempt failure, where Flink scopes a
tracker to each attempt. A pending checkpoint disposed before its snapshots
start reports the trigger failure under the no-checkpoint id; once snapshots
have started, the disposed arm reports under the checkpoint id.

## Aligned checkpoint barriers

`stream_task` ports the aligned path only: `CheckpointBarrier`,
`CancelCheckpointMarker`, `InputChannelInfo`, `CheckpointableInput`,
`CheckpointableTask`, and `SingleCheckpointBarrierHandler` with the
`WaitingForFirstBarrier`/`CollectingBarriers` states and `ChannelState`. A
barrier on every open channel triggers `trigger_checkpoint_on_barrier`.
`enable_checkpoints_after_tasks_finish` (FLIP-147's job-side flag, a
constructor parameter rather than read from configuration) changes
`process_end_of_partition`: off, a pending checkpoint aborts on end of
partition, matching Flink's default mode; on, a finished channel's end of
partition counts as aligned for any pending checkpoint instead, routed
through `BarrierHandlerState::end_of_partition_received` and
`ChannelState::channel_finished`, which drops the channel from the handler's
own blocked-channel bookkeeping so a later abort does not try to resume it.
FLIP-147's task side (`StreamTask`'s final-checkpoint wait, so a finishing
task's last checkpoint still happens before it finishes) has no stand-in
here, so a finite-input job's final batch is still not committed by a final
checkpoint, even with this flag set. Unaligned and alternating checkpoints,
alignment announcements and timeouts, priority events, metrics/clock and the
base `CheckpointBarrierHandler` are deferred with later task-side work. The
`CheckpointedInputGate`, `InputGate`, `BufferOrEvent` and `InputEvent` wire the
handler to buffer/event polling. The gate implements `is_finished` and `close`,
and polling after the input ends returns `None`; `InputGate::poll_next`
returning `None` is the reduced end-of-input signal, where Flink exposes a
separate `isFinished` flag on the gate. `getAvailableFuture`,
`resumeGateConsumption`, the EndOfData arm, processed-byte accounting and the
output/fetched-channel-state arms are deferred to the later
StreamTask/network, record-processing/FLIP-147, metrics and
FLIP-147/unaligned work respectively. A cancellation marker reaches
the handler with its channel, as in Flink; the handler ignores the channel in
production because Flink only logs it, and records it solely for tests under
`test-utils`. As in Flink's `MockInputGate`, the gate does not hold back data
from blocked channels: the network layer owns blocking, and the test gate only
records the blocked set. `SubtaskCheckpointCoordinator` and
`AsyncCheckpointRunnable` remain in the subtask-checkpointing layer.
`AlignedCheckpointState` maps to the pinned
`AbstractAlignedBarrierHandlerState`/`CollectingBarriers`; no such class exists
at the pin. The two states duplicate the abstract base's barrier handling in
this reduced port. Trigger and resume I/O failures propagate as
`CheckpointException::IoException`; a trigger failure does not abort the
checkpoint, and a failed resume keeps the blocked set for a later retry.

## Operator state

`state::operator_state_backend` ports the list part of
`DefaultOperatorStateBackend`, `DefaultOperatorStateBackendSnapshotStrategy`,
`PartitionableListState`, `OperatorStateRestoreOperation` and
`SimpleVersionedListState`. A split-distributed list is registered by name on
first access, and repeated access returns a handle over the same list, as
Flink's `accessedStatesByName` does. Elements are stored as the serializer's
version-prefixed bytes and decoded lazily; `get` iterates over a snapshot
copy, so an iterator created before a later `add` does not see the new
element (Flink exposes the live list). `snapshot(stream_factory)` returns
`Ok(None)` when no name is registered; otherwise it writes the
`state::operator_backend_serialization_proxy` header through a
`CheckpointStateOutputStream` from the given `CheckpointStreamFactory`, then
each state's elements, recording every element's byte offset right before
writing it (Flink's `PartitionableListState.write`), and returns an
`OperatorSubtaskState` over the resulting `OperatorStreamStateHandle`.
`restore` reopens that handle's delegate stream, reads the header back, and
seeks to each recorded offset to pull out each element's exact byte range
(adjacent offsets across every state, in header order, bound one element
from the next); it rejects an unknown proxy version, a header state with no
matching partition offsets, and an out-of-order or out-of-bounds offset. An
element shorter than the versioned-serializer header is accepted, and `get`
panics on it, as Flink's argument check does. Registered states are
kept, and written, in registration order, not sorted by name, for the same
reason `OperatorStatePartitions` is (see docs/flink-port.md): Flink's own
registered-states map is a plain `HashMap` with no order guarantee, and this
port needs one deterministic order for reproducible snapshots.

`checkpoint::operator_state` ports `OperatorSubtaskState` and `OperatorState`
down to the single in-scope state kind: `OperatorSubtaskState` holds at most
one `OperatorStreamStateHandle` (`None` is Flink's empty
`StateObjectCollection`, distinct from the `finished` flag standing in for
`FinishedOperatorSubtaskState`), and `OperatorState`'s coordinator state is
an `Option<Arc<ByteStreamStateHandle>>`, matching Flink's own
`@Nullable ByteStreamStateHandle coordinatorState` field. Neither type
derives `PartialEq`/`Eq`: the handle types have no `equals` port yet (see
docs/flink-port.md), and nothing in this port compares two of these for
equality.

`state::checkpoint_hooks` ports `StateInitializationContextImpl`,
`FunctionSnapshotContext`, `CheckpointedFunction` and `CheckpointListener`.
`StateInitializationContext::from_task_restore` takes the task restore's
checkpoint id and this operator's `OperatorSubtaskState`; `is_restored` follows
the task restore, so an operator with no state in a restored task still reports
restored. The hooks return `CheckpointFunctionError`; a caller maps that into the
task's checkpoint failure. `notify_checkpoint_aborted` defaults to a no-op, as
upstream. Keyed state, broadcast/union state, raw state streams, state migration
and asynchronous snapshots are not ported. The backend, list state and context
are `!Send` (`Rc`/`RefCell`, matching the caller-task model); the
`CheckpointFunctionError` box is `Send + Sync`.

`checkpoint::metadata` ports `Checkpoints.storeCheckpointMetadata`/
`loadCheckpointMetadata` and the header/body layout `MetadataV2V3SerializerBase`
and `MetadataV3Serializer` write: checkpoint id, master state count (always
zero; a nonzero count is rejected, a negative one with Flink's "invalid number of master states"), operator states (operator id as its
lower/upper 64-bit halves, parallelism, coordinator state, and either a `-1`
fully-finished marker or every subtask state, each as a signed index -
negative means finished, matching Flink's own encoding - followed by its
managed operator state handle; raw operator/keyed state and channel state
are always written empty and rejected if not), then (a Koral addition,
since the pinned `MetadataV3Serializer` never serializes them at all) an
explicit, presence-flagged encoding of `CheckpointProperties`.
`serialize_stream_state_handle`/`deserialize_stream_state_handle` cover the
handle kinds this port has: `ByteStreamStateHandle`, `FileStateHandle` and
`RelativeFileStateHandle` (kept relative only when its file actually lives
in the given exclusive directory, otherwise written as an absolute
`FileStateHandle`, exactly as Flink's `canKeepRelativeEncoding` decides).
`resolve_checkpoint_exclusive_dir` resolves the pointer with the same resolver
as `resolve_checkpoint` (a checkpoint directory, its `_metadata` file, a bare
path or a `file:` path) and wraps a failure in Flink's "Could not parse
external pointer as state base path". The header is Flink's magic number and
version 3; strings are Java's modified UTF-8; a presence flag is read as
nonzero-means-present.
Every count, length and offset read from the file is bounded before use: a
byte blob is read through `Read::take`, bounded by bytes actually
available rather than preallocated from its declared length, and every
arithmetic combination (the signed subtask index, the parallelism check) is
checked, since this decodes a file that may be corrupt or hostile.

`load_and_validate_checkpoint` ports `Checkpoints.loadAndValidateCheckpoint`:
it loads `_metadata` from a `CompletedCheckpointStorageLocation` (an `Err`
here is a genuine I/O or decode failure from `load_checkpoint_metadata`,
never a panic), builds an operator-to-vertex map from
`tasks: &[Arc<dyn CheckpointJobVertex>]` (a later vertex's claim on an
operator id overwrites an earlier one's, matching `HashMap.put`), and for
each decoded operator state either keeps it (its vertex's max parallelism
matches, or the vertex's `can_rescale_max_parallelism` accepts the recorded one), panics with Flink's exact "Max parallelism mismatch" message
(a mismatch), skips it (`allow_non_restored_state` and no matching
vertex), or panics with Flink's exact `--allowNonRestoredState` message
(no matching vertex, `allow_non_restored_state` is `false`, and the state
has a coordinator state or any subtask with state). Both panics fire only
on a structural mismatch between an already-valid file and the job it is
restored into, matching Flink's own uncaught `IllegalStateException` for
both and the identical judgment call `restore::assign_states`/its
`check_parallelism_preconditions` helper already make. A vertex with no
deployed task attempts is left unvalidated, since there is no
vertex-level max parallelism to compare against. The exclusive directory
a relative handle needs is resolved from the location's external pointer
lazily in effect: resolution failure is only surfaced if the metadata
actually turns out to need it.

## Subtask checkpointing

`checkpointing::subtask` ports `SubtaskCheckpointCoordinator` and
`SubtaskCheckpointCoordinatorImpl` (one struct) for the in-scope operator list
state. Its methods take the real `RegularOperatorChain`, resolve the checkpoint's
storage location for the operators' snapshots and return failures with their
cause. `checkpoint_state` ignores an out-of-order or
already-aborted checkpoint, broadcasts a cancel marker for a checkpoint aborted
before the async phase, runs the chain's pre-barrier hook, broadcasts the
checkpoint barrier, snapshots every operator into per-operator futures and
registers one `AsyncCheckpointRunnable` on the injected executor, carrying the
operator chain's `is_task_deployed_as_finished()` (always `false` for a regular chain) and the caller's
`is_task_finished` argument through to it. `abort_checkpoint_on_barrier`
updates the last checkpoint, prunes the leading older aborted ids, declines through the task
state manager, aborts the chain and broadcasts the cancel marker, in Flink's
order. Completion and abort notifications call the chain only while the task is
running and the task state manager in every case. An abort notification cancels
and removes the matching async runnable; otherwise an id above the last
checkpoint is recorded in a bounded insertion-ordered set (the eldest insertion
is evicted, and old ids expire as the window moves). A non-running task takes
Flink's early branch: no cancel or record, only the task state manager
notification. Registration after close closes the runnable quietly and returns
normally; a duplicate id is closed and rejected with Flink's message.

`checkpointing::async_checkpoint` finalizes the per-operator
`OperatorSnapshotFutures`, reports a `TaskStateSnapshot` (or `None` when every
operator state is empty), and completes its finished future. When the task was
deployed as finished, it skips the per-operator loop entirely and reports
`TaskStateSnapshot::finished_on_restore()`; otherwise the snapshot carries the
`is_task_finished` constructor argument as its own finished flag. A
materialization failure discards the futures and declines with the
checkpoint-async reason, preserving an original checkpoint reason; a report
failure declines with `CheckpointAsyncException` (report error in the message)
without discarding the already-materialized state, as upstream. `run` catches
a panic so the runnable unregisters and its finished future completes before
the panic resumes. `close` moves a running runnable to discarded and cancels
its futures.

Channel state, alignment timers and priority events, the synchronous-phase
watchdog, file-merging snapshots, local recovery, statistics/metrics and the
FLIP-147 wait are deferred. Writer/committer list-state update failures and the
writer snapshot-before-update ordering are known untested paths because their
internal serializers have no failure-injection seam; the source update failure
is tested. `wait_for_pending_checkpoints` waits for the finished future of every
registered runnable (tested with an executor that runs them late). The abort-time close runs
synchronously rather than on the async pool; close only cancels futures, so the
observable state is the same.

## Local recoverable writes

This section describes the local recoverable writer, which lives in `koral-connector-api`'s
`fs` module (with `RecoverableWriter`, `RecoverableFsDataOutputStream` and the file operations
trait) and is re-exported by `core::recoverable` and `core::fs`; its tests moved to
`koral-connector-api`. The runtime's checkpoint code calls it with `std::path` paths.

`core::recoverable` ports `LocalRecoverableWriter`, `LocalRecoverableFsDataOutputStream`
and `LocalRecoverableSerializer`. `LocalRecoverableWriter::open` creates a hidden
staging file (`.{name}.inprogress.{uuid}`, matching Flink's naming) next to the
target via `LocalFileSystem::create(..., WriteMode::NoOverwrite)`.
`LocalRecoverableFsDataOutputStream::persist` flushes and syncs the staging
file and snapshots a `LocalRecoverable` (target path, staging path, byte
offset) that `LocalRecoverableWriter::recover` can later reopen for append
and truncate back to that offset, even from a different process given the
same staging file and a deserialized `LocalRecoverable`.
`close_for_commit` does the same and returns a `LocalCommitter`, whose
`commit` moves the staging file onto the target through
`LocalFileSystem::rename_no_replace`, which never replaces an existing
target and does so atomically (`StdFileSystem` links the new name, which
fails with `AlreadyExists` if the target exists, then unlinks the staging
file; it needs one file system with hard-link support and fails rather than
falling back to a check and a rename; moving a file onto itself, or between
two hard links of one file, succeeds and changes nothing, as `rename(2)`
does) -- a deliberately stricter-than-Flink
choice (see `LocalFileSystem::rename_no_replace`'s own doc comment and
docs/flink-port.md: on Linux Flink's own rename there silently replaces an
existing target instead of refusing it) -- and whose `commit_after_recovery` tolerates a
commit that already happened, retrying safely after a process restart. When
an earlier move linked the target but could not remove the staging name, both
commit paths remove their own staging name (a second link of the target), so
no leftover file remains beside it. A plain
`close` (never persisted or committed) releases only the open file handle;
the staging file itself is left on disk, matching Flink's own
`requiresCleanupOfRecoverableState`/`cleanupRecoverableState`, both
always `false`/a no-op for the local writer, so an abandoned write is
reclaimed only by whatever deletes the checkpoint directory it lives in.
`LocalRecoverable`'s own serialized form matches Flink's exactly: little
endian (Flink's own choice here, unlike the big-endian convention this
port otherwise uses), a magic number, the offset, then each path's UTF-8
byte length and bytes; every length is read bounded by bytes actually
available and never used to preallocate, and a non-UTF-8 path is rejected
at `serialize` time rather than written lossily, since this is recoverable
state that may be corrupt or hostile once persisted and read back.
`LocalFileSystem` grew `rename_no_replace`/`file_size`/`truncate`/`open_for_append`
for this: every fallible filesystem step a write, persist, commit or
recovery takes goes through the injected trait, so a test can inject a
failure at any one of them. The one exception is
`generate_staging_temp_file_path`'s own `target_file.is_dir()`
precondition check, a direct `std::fs` stat matching Flink's own
`checkArgument` on a raw `java.io.File`, not something either port routes
through its `FileSystem` abstraction.

## The checkpoint metadata output stream

`core::metadata_output_stream` ports `FsCheckpointMetadataOutputStream`.
`FsCheckpointMetadataOutputStream::new` rejects an already-existing target
up front (Flink's own `fileSystem.exists` precondition), then opens a
staging write through `LocalRecoverableWriter`, the same hidden-staging-file
mechanism `core::recoverable` already provides; Flink's own
`MetadataOutputStreamWrapper`/`RecoverableStreamWrapper`/
`FSDataOutputStreamWrapper` abstract over two backends (recoverable and
non-recoverable, direct-to-target), used when either
`fileSystem.createRecoverableWriter()` or the recoverable writer's own
`open` throws. The first case never happens here (this port's recoverable
writer is an infallible construction), so the wrapper layer collapses
away and this type holds a `LocalRecoverableFsDataOutputStream` directly;
the second case can happen (a staging-file create can fail), and there
Koral deliberately does not fall back the way Flink does -- `new` returns
that `open` error rather than silently retrying as a direct, non-atomic
write to the target. Writing goes straight through `std::io::Write`;
nothing here builds the `_metadata` payload itself -- `checkpoint::metadata`'s
`store_checkpoint_metadata` takes any `W: Write` and is the caller, using
`exclusive_checkpoint_dir` to keep relative file references
self-consistent, the same role Flink's own `getExclusiveCheckpointDir`
plays. `close_and_finalize_checkpoint` persists, closes and commits the
staging file in one step (Flink's own `closeForCommit().commit()`, with a
single error path around both) and returns a `FinalizedCheckpointMetadataFile`
-- the metadata handle and exclusive checkpoint directory, nothing more.
The generic `CheckpointMetadataOutputStream` trait implementation wraps
that into an `FsCompletedCheckpointStorageLocation` for boxed callers;
`FileStateHandle::file_system` is the accessor that adapter (and the
location's own disposal) needs to get back from a handle to the file
system it was built with. The trait also grew its own
`exclusive_checkpoint_dir`, matching Flink's `getExclusiveCheckpointDir`
on the abstract `CheckpointMetadataOutputStream` base class: a default
method returning `None`, which is correct for storage with no
exclusive-directory layout (the in-memory backend), overridden here to
return the real directory, exactly like the inherent method above --
`PendingCheckpoint::finalize_checkpoint` (`checkpoint::pending`) holds
only the boxed trait object, so it reaches the directory through this
override, not the inherent method, when it asks `checkpoint::metadata`'s
`store_checkpoint_metadata` to serialize the real `_metadata` bytes.
The wrapped finalize error keeps Flink's own
message text, original `io::ErrorKind` and the original error as its
`source()` -- matching what `new IOException(message, e)` preserves (a
message with no cause text of its own, chained to `e`) -- rather than
flattening the failure to a generic kind or losing the cause; `Display`
renders the message alone (`source()` is where the cause lives), so an
error reporter that walks both does not see the cause twice. Dropping
the stream without finalizing is Flink's plain `close()`: it releases
only the open staging-file handle, leaving the staging file itself on
disk, exactly like an abandoned `LocalRecoverableFsDataOutputStream`.
This type also has no `getPos`/`sync`/`isClosed`: no ported or pinned
caller reads them (`Checkpoints.storeCheckpointMetadata` wraps the
stream in a plain `DataOutputStream` and never calls `getPos`, and
`isClosed` is moot once `close_and_finalize_checkpoint` takes `self` by
value), so they are dropped rather than ported unused.
`close_and_finalize_checkpoint` takes `self` by value, so a second call
-- Flink's own defensive "already closed and discarded" `IOException`
-- is a compile-time error instead, the same stronger guarantee
`close_for_commit` already gets.

## File-system checkpoint storage

`state::filesystem_checkpoint_storage` ports `FsCheckpointStorageAccess`,
`FsCheckpointStorageLocation` and `FileSystemCheckpointStorage`: the
durable, directory-based checkpoint storage every earlier piece in this
file builds toward. `FsCheckpointStorageAccess::new` lays out
`<checkpoint_path>/<job-id>/{shared,taskowned}`;
`initialize_base_locations_for_checkpoint` creates those two directories,
and `initialize_location_for_checkpoint` creates and returns a
`FsCheckpointStorageLocation` for `<job-dir>/chk-<id>/`, composed from
(not Java-subclassing, since Rust has no inheritance) an
`FsCheckpointStreamFactory` plus its own metadata-file path, task-owned
directory and `dispose_on_failure` (a recursive delete of the whole
checkpoint directory). `FsCompletedCheckpointStorageLocation` and the
free function `resolve_checkpoint_pointer` (Flink's own `static
resolveCheckpointPointer`, shared by every caller here exactly as Flink
shares it) turn a pointer string -- the metadata file itself, its parent
directory, or that directory with a trailing slash -- back into a
`CompletedCheckpointStorageLocation`; a pointer naming any scheme other
than Koral's own `file:` convention (or a bare path) is rejected, since
this port resolves no other file system. `FsCheckpointStreamFactory` and
`FsCheckpointMetadataOutputStream` both implement their generic traits
(`CheckpointStreamFactory`/`CheckpointMetadataOutputStream`) by
delegating to their own concrete methods -- the adapters those two
types' own sections above already said this module would build.
`core::fs::LocalFileSystem` grew `mkdirs`/`is_dir`/`delete_directory` to
support all of this: creating directories, telling a file from a
directory while resolving a pointer, and deleting a directory either
recursively (`dispose_on_failure`) or only if already empty
(`FsCompletedCheckpointStorageLocation::dispose_storage_location`,
failing loudly rather than deleting state a retention/discard sequence
has not already removed first). `PendingCheckpoint::finalize_checkpoint`
builds its `CompletedCheckpoint` from exactly this real location (not a
stub), so `CompletedCheckpoint`'s own discard path already calls
`dispose_storage_location` polymorphically through the
`CompletedCheckpointStorageLocation` trait, with no location-specific
code in `checkpoint::completed`. Retention -- deciding whether a
completed checkpoint should be discarded on subsume or on job shutdown
(`CompletedCheckpoint::should_be_discarded_on_subsume`/`should_be_discarded_on_shutdown`,
driven by `CheckpointProperties`'s retention-policy flags) and actually
emptying the real checkpoint directory first (`OperatorState::discard_state`
discarding every subtask's and the coordinator's handle, so the
location's own non-recursive dispose above finds nothing left) -- is
fully wired, not deferred; only the shared-state registry, master-hook
state, statistics and externalized checkpoint metadata remain deferred
with those features. Deleting a directory that is already gone is a
silent no-op either way, matching Flink's own `delete` returning
`false` with no exception for a missing path, which both disposal
callers ignore.
`FileSystemCheckpointStorage` is the top-level, user-facing policy:
`create_checkpoint_storage(job_id)` builds an `FsCheckpointStorageAccess`
for that job. Its file-state and write-buffer thresholds stay unset until
`configure`/`create_from_config` fills them from configuration, or the
accessors return Flink's defaults (a 20 KiB threshold and a 4 KiB write buffer;
a checkpoint stream buffers the larger of the write buffer and the threshold,
20 KiB by default).
`execution.checkpointing.create-subdir` (Flink's `CREATE_CHECKPOINT_SUB_DIR`,
default `true`) decides whether the job-id sub-directory is created; the
storages read it in `configure` and pass it to the access object as
`createCheckpointSubDirs`. Savepoints, `CheckpointStorageLocationReference`
and the file-merging/duplication toolset are all deferred with their own
features, so none of `FsCheckpointStorageAccess`'s Flink methods for
them (`initializeLocationForSavepoint`, `resolveCheckpointStorageLocation`,
`createTaskOwnedCheckpointStateToolset`) exist on this port's trait at
all.

## Source coordination

`source::coordinator` ports `SourceCoordinator` and `SourceCoordinatorContext`.
The context implements `SplitEnumeratorContext` for the enumerator, registers
reader attempts and their gateways, records split assignments for checkpoint
recovery, and sends `AddSplitEvent`/`NoMoreSplitsEvent`/wrapped source events.
The coordinator implements `OperatorCoordinator`: it creates or restores the
enumerator, dispatches operator events, checkpoints the enumerator and its serde
version, notifies completion/abort, resets subtasks and returns uncheckpointed
splits to the enumerator.

The provider builds the coordinator's executors through
`CoordinatorExecutorFactory`/`ScheduledExecutorFactory`, creates the context and
coordinator, and returns it inside `RecreateOnResetOperatorCoordinator`. A reset
swaps in a new deferrable coordinator, closes the old one on the injected closing
executor, then recreates and restarts the inner coordinator and replays queued
calls. A close timeout fails the job and the replacement still proceeds unless
the whole wrapper is closed.

Rust-forced boundaries:

- The coordinator executor is injected as `coordination::CoordinatorExecutor`
  (`is_current_thread`, `name`). `assign_splits`, `signal_no_more_splits` and the
  two `send_event_to_source_reader*` calls rendezvous through a
  `CompletableFuture` when called off the coordinator thread; calls on it run
  inline. The coordinator's event loop always queues, as upstream does.
- The context keeps readers, gateways, the assignment tracker and no-more-splits
  flags behind a mutex so executor callbacks can be `'static`. The coordinator's
  enumerator and started flag do the same.
- `Source::split_serializer` and `Source::enumerator_checkpoint_serializer`
  return `Arc<dyn … + Send + Sync>` so the coordinator and operator can share one
  serializer across executors.
- `SourceCoordinator::close` marks the coordinator closed and closes the
  enumerator; an in-flight event-loop action closes it when it returns. It does
  not shut the injected executors down: the factory that created them owns
  shutdown, and the provider holds its generation's handles only through the
  coordinator/context. Replacing a generation drops those handles. Upstream's
  blocking `shutdownExecutorForcefully` wait is not ported; the provider test
  asserts that the old generation's executor handles are released after reset.
- Failure causes are strings at `coordination::Context::fail_job`, so panic
  payloads are rendered into the job-failure cause.
- Executor creation and naming come from injected factories; the closing executor
  and close-timeout timer are injected too. Rust creates no threads, so the
  provider has no `CoordinatorExecutorThreadFactory` and the provider thread-name
  test is replaced by factory-name assertions.
- The source is shared as `Arc` between provider-created coordinators.
- `checkpoint::value` keeps only the `SAVEPOINT` marker constant; savepoint
  factories/execution, unaligned-checkpoint fields and the backlog interval are
  deferred. The
  configuration keeps Flink's defaults and validation for the in-scope fields.
- `AbstractId` uses `getrandom` for its random constructor; `JobId` and
  `OperatorId` remain the previously recorded `u128` newtypes rather than
  `AbstractId` subclasses.
- `state::storage` combines Flink's coordinator and worker storage views into
  one `CheckpointStorageAccess` trait, asks for streams by checkpoint id instead
  of a serialized location reference, and omits file merging, savepoint
  locations, task-owned toolsets and stream sync/flush. `JobManagerCheckpointStorage`'s
  no-path construction (`new`/`with_max_state_size`) keeps the purely
  in-memory behaviour: its metadata stream produces Flink's constant pointer
  `<checkpoint-not-externally-addressable>` and accumulates whatever bytes `finalize_checkpoint` writes into
  it, same as the file-system stream. `resolve_checkpoint` goes through the
  real resolver, as Flink's does even for this non-durable case, where the
  pointer is never resolvable (its pinned `testNonPersistentCheckpointLocation`
  asserts `FileNotFoundException`): the sentinel
  `<checkpoint-not-externally-addressable>` fails with `NotFound`, and through
  `restore_savepoint` that is the error, before any metadata is read, and the pointer
  Koral's own stream returns is that same sentinel.
  `with_checkpoint_path`/`with_checkpoint_path_and_max_state_size` (Flink's
  `JobManagerCheckpointStorage(String)`/`(Path, int)`) instead persist
  `_metadata` durably through the same `FsCheckpointMetadataOutputStream`
  the file-system storage uses (state itself still stays inline), and both
  `resolve_checkpoint` and the per-job access object's own `resolve_checkpoint`
  go through the real `resolve_checkpoint_pointer`, matching Flink's own
  `MemoryBackendCheckpointStorageAccess`/`AbstractFsCheckpointStorageAccess`,
  which always resolve through the real file-based pointer regardless of
  whether metadata is durable. `StreamStateHandle` carries the full handle
  identity: `open_input_stream`, `as_bytes_if_in_memory` and
  `stream_state_handle_id` (`PhysicalStateHandleID`). `ByteStreamStateHandle`
  names itself with a random UUID on every close, as Flink's
  `MemoryCheckpointOutputStream`/`NonPersistentMetadataCheckpointStorageLocation`
  do. `OperatorStreamStateHandle` wraps a delegate handle with a named,
  registration-ordered partition-offset map (`OperatorStatePartitions`) and
  delegates every `StreamStateHandle` method to it. `OperatorStateHandle::Mode`'s
  three ordinals are fixed for serialization, but only `SplitDistribute` is ever
  produced; `equals`/`hashCode` and `collect_size_stats` (and the
  stats-collector/location toolset it feeds) are deferred.
- `core::fs` is a small injected `LocalFileSystem` trait (`create`/`open`/
  `delete`/`exists`) over `std::fs`, in place of Flink's pluggable,
  scheme-keyed `FileSystem.get(URI)` registry; Koral supports only the local
  file system. `state::filesystem` ports `FileStateHandle`/
  `RelativeFileStateHandle` (constructed with an injected file system rather
  than resolving one from a URI scheme) and `FsCheckpointStreamFactory`'s
  stream, buffering writes up to a threshold and inlining anything smaller as
  a `ByteStreamStateHandle`, exactly as Flink's class does. Entropy injection,
  the fast-duplicate/duplicate toolset and `CloseableRegistry` are deferred;
  the factory always behaves as Flink's own "disabled entropy" case does
  (exclusive-scope state is a `RelativeFileStateHandle`, shared-scope state is
  an absolute `FileStateHandle`). `create_stream` retries up to ten times
  with a fresh random name on each attempt, matching Flink exactly. The
  stream has no explicit `close()`; `Drop` deletes the
  created file if `close_and_get_handle` never ran, the same simplification
  the in-memory stream already uses, so there is no "write after close" error
  path to port. `FsCheckpointStreamFactory` implements the `CheckpointStreamFactory`
  trait; `resolve_checkpoint` delegates to `resolve_checkpoint_pointer`
  (see "File-system checkpoint storage" below).
  `CheckpointStateOutputStream` now also has `pos` (Flink's `getPos`),
  implemented for both the memory and file streams, since the operator
  state backend's real snapshot write (reporting partition byte offsets,
  like Flink's `PartitionableListState.write`) needs it.
- `state::operator_backend_serialization_proxy` writes and reads the header
  Flink's `OperatorBackendSerializationProxy` puts ahead of an operator
  state stream's partition data: every registered state's name and
  distribution mode. It is a new Koral version 1 format, not a byte-compatible
  port of Flink's version 6: there are no Java `TypeSerializerSnapshot`s (a
  Koral decision), so a state is just its name and
  `OperatorStateDistributionMode`. Compression and broadcast state are
  deferred; their slots are always written empty, and reading anything else
  is an error, the same "write the empty forms, reject anything else on
  read" rule the rest of this scope follows. `read_operator_backend_serialization_proxy`
  reads a bounded buffer and rejects trailing bytes, for the module's own
  tests and any future standalone use; `read_operator_backend_serialization_proxy_header`
  is the same parse directly off a stream, stopping exactly where the
  header ends so the state partition bytes immediately following it in
  `DefaultOperatorStateBackend::restore` are untouched.
- `checkpoint::store` keeps Flink's bounded retention, subsumption and shutdown
  rules. The shared-state registry, externalized checkpoint metadata and
  recovery from a durable store are deferred with durable/incremental storage;
  `new(max)` uses the direct executor, while `with_executor` accepts an injected
  one.
- `checkpoint::cleaner` runs discard work on the injected executor and tracks
  pending cleanups for `close_async`. The parallel/serial modes both run one
  task per checkpoint in this in-memory port; `close_async` waits only for
  started discards, as upstream.
- `checkpoint::completed` keeps the checkpoint id/timestamps, properties,
  completed storage location, metadata handle, the checkpointed operator-state
  map and a Koral-only list of state handles (no Flink counterpart; always
  empty from the one production caller, `finalize_checkpoint`). Master-hook
  state and completed-checkpoint statistics are deferred; the shared-state
  registry is deferred with durable and incremental storage. `state_size` sums
  the operator states (wrapping, as Flink's `long` addition does) and
  the state handles, as Flink's `getStateSize` does. Discard marks the
  checkpoint, then releases the metadata handle, the state-handle list, every
  operator state's own handles, and the location, in that order: each operator
  state's discard (`OperatorState::discard_state`) attempts every subtask's
  handle best-effort, swallowing a failing one so it cannot stop the rest or
  the coordinator handle from being attempted, matching Flink's
  `OperatorSubtaskState.discardState`, which already swallows that failure
  before it would ever reach `OperatorState.discardState`'s caller. Discard
  returns the first error after all steps, and serializes concurrent callers
  so exactly one release runs. A failed release is retryable; a successful one
  is final. `discard_async` runs the whole sequence as one executor task
  (Flink schedules each handle separately). A failed release takes (not
  clones) both the state-handle list and the operator-state map before
  retrying, so a retry repeats only metadata and location, never re-discarding
  a handle the failed attempt already reached, matching Flink's `finally`.
- `checkpoint::subsume` keeps the latest checkpoint and the latest non-savepoint;
  the synchronous-savepoint branch is retained but unreachable while savepoint
  execution is deferred.
- `checkpoint::failure_manager` ports the job-level path and counter. The
  task-level path, `handleCheckpointException`, statistics, master hooks and
  savepoint branches need `PendingCheckpoint`, the stats tracker, master hooks
  and savepoints; they arrive or remain deferred with those features.
- Deliberately not ported in the value slice: `CheckpointException` cause
  constructors (Rust errors have no cause chain)
  (arrives with the scheduler), `JobVertexID.writeTo`/`fromByteBuf` (no Netty),
  the savepoint checkpoint-type/property factories (savepoints deferred) and
  Java serialization of `AbstractID`.

Not ported with this slice: watermark alignment and reported watermarks, the
coordinator store and coordinator-listening events, dynamic filtering and
parallelism inference, batch snapshots and the versioned assignment-tracker
payload, class-loader and MDC handling, backlog reporting, intermediate
no-more-splits (FLIP-147), concurrent execution attempts, and the JVM thread
factory/thread-name mechanics. Split-assignment
error messages name the affected split ids instead of Java's whole-assignment
`toString`; custom source events have no `Debug` requirement, so their failure
message names only the target subtask.

## Dependencies

`koral-runtime` depends on `koral-types`, `koral-connector-api`, `getrandom`
exactly `0.3.4`, `parking_lot` `0.12.5`, and `uuid` exactly `1.29.0` with no
default features and no other features: the random handle names
`ByteStreamStateHandle` generates on close are built with
`uuid::Builder::from_random_bytes` over bytes from the already-pinned
`getrandom`, so `uuid`'s own `v4`/`rng` feature and its separate `getrandom`
major version are not pulled in. Its dev-dependencies are the workspace's
`arrow-array`, `arrow-schema`, and `tempfile` exactly `3.27.0` (real temporary
directories for the file checkpoint stream's tests; approved as a dev-only
external dependency, listed in `scripts/architecture-policy.json`'s new
`dev_external` key, which `scripts/architecture.py` only honours for
`dev-dependencies` edges). It takes no other external crate.
The branch's `Cargo.lock` also changes outside this crate (for example `tokio`
through `koral-connector-base` and `parking_lot`'s transitive crates); those are
not `koral-runtime` dependencies.

## Deliberately not ported

- Savepoint requests are deferred, though the decider comparator keeps their
  priority rule. Queue-time logging and the deprecated test-only priority-queue
  view are absent.
- The operator-coordinator hooks are wired; `hasSwitchedToRunning` readiness
  futures and event-loss task failover remain deferred. The scheduler's first
  delay is zero because the configuration has no initial-delay option yet.
  Shutdown matches the pinned Flink: it does not shut down the store, id counter
  or cleaner.
- The FLIP-147 after-tasks-finish plan is calculated
  (`DefaultCheckpointPlanCalculator`/`DefaultCheckpointPlan`: only running
  tasks with no running precedent trigger, finished tasks and fully finished
  job vertices are tracked, and `fulfill_finished_task_status` fills in
  `FullyFinishedOperatorState`/`FinishedOperatorSubtaskState` equivalents).
  `PendingCheckpoint::acknowledge_task` reports a deployed-as-finished or
  task-finished snapshot to the plan, and `finalize_checkpoint` calls
  `fulfill_finished_task_status` before writing the metadata.
  `CheckpointCoordinatorConfiguration::enable_checkpoints_after_tasks_finish`
  is the already-resolved flag the plan calculator takes; the composition root
  supplies it, and still has to build that calculator with the flag and inject it, since the
  coordinator and `CheckpointPlanCalculator` are already calculator-agnostic.
  `checkpoint::restore::assign_states` deploys a fully finished vertex as
  finished on restore (`TaskStateSnapshot::finished_on_restore`) and skips its
  parallelism checks. `SubtaskCheckpointCoordinator::checkpoint_state`
  takes the task side's `is_task_finished` flag and the operator chain's
  `is_task_deployed_as_finished()`, and threads both into the
  `AsyncCheckpointRunnable` it registers, which reports the resulting
  deployed-as-finished or task-finished snapshot. The stream task passes
  `is_task_finished` (its operators finished) from `perform_checkpoint`; no
  operator chain returns `true` from `is_task_deployed_as_finished()` (no
  `FinishedOperatorChain` equivalent exists, deferred with a task deployed
  finished). The aligned barrier handler's `enable_checkpoints_after_tasks_finish`
  constructor parameter is not set by the job: the barrier handler serves the
  network input, which the one-task job does not have.
  Union list state's partial-finishing checks are deferred with union list
  state itself. A vertex with no current attempt is represented by omitting
  that task; Flink's null-attempt check is deferred. `OperatorState`'s
  `getDiscardables`, `copyWithNewIDs` and `copyAndDiscardInFlightData` are not
  ported; the second is where preserving the `fully_finished` flag across a
  copy would matter.
- Pending-checkpoint master-hook state (including the separate master-trigger
  completion promise) and statistics. `finalize_checkpoint` holds the
  checkpoint lock while the storage opens and finalizes the metadata stream,
  so a storage callback must not re-enter the same pending checkpoint; the
  cleaner and canceller run unlocked afterwards.
- Flink's state-handle collections for operator state: a subtask state holds
  at most one `OperatorStreamStateHandle` (`SPLIT_DISTRIBUTE` only) and
  coordinator state is a `ByteStreamStateHandle`. Keyed, channel, broadcast
  and union state remain deferred.
- Operator list state is the only managed state. State migration and
  type-serializer compatibility, raw operator/keyed state partitions, keyed
  state stores, class-loader use and asynchronous/file-merging snapshots are
  deferred.
- `PendingCheckpoint`'s cancellation handle is a callback rather than a
  `ScheduledFuture`, and the completion future carries
  `Arc<CompletedCheckpoint>`; the runtime owns no scheduler and the future
  clones its value.
- Post-commit emission (`CommittableSummary` with failed counts,
  `CommittableWithLineage` to a downstream operator) and the post-commit topology.
- Subtask-count rescaling beyond the implemented collector merge; Koral has no
  rescaling execution in scope.
- Legacy SinkV1 committables and the global committer.
- `hasGloballyReceivedAll` (the summary carries no subtask count; the committer path does not use it).
- Metrics and the `UserCodeClassLoader` contexts.
- A production processing-time service. The contract (`koral_connector_api`'s core service
  and this crate's extension of it) and the deterministic test service are ported;
  `ProcessingTimeCallback` and `TimerHandle` carry no `Send` bound, so a future driver must
  run on the caller's task loop rather than on an injected executor thread. A sink writer
  that registers timers is therefore not `Send` either.
- `SourceOperator` metrics, watermark alignment and reported watermarks,
  back-pressure input-activity clocks, latency markers, backlog attributes and
  concurrent execution attempts.
- `SourceOperator`'s pause-until-checkpoint, final-savepoint and remaining
  task-loop plumbing. `initialize_operator_state`/`snapshot_operator_state`
  use the `SourceReaderState` list.
- Subtask-checkpoint channel state, alignment timers and priority events, the
  synchronous-phase watchdog, file-merging snapshots, local recovery and
  statistics. Async report failures decline without discarding; materialization
  failures cancel futures.
- Blocking on the reader's `close` future: `SourceOperator::close` hands it to the injected
  `ReaderCloser`, because this crate has no executor and must not block (`close_reader` returns
  the future for a caller that drives it itself).
- `StopMode` beyond a drained/no-drain source stop; savepoint semantics belong to
  the task-side checkpoint integration.
- `DataOutput`'s latency-marker, record-attribute and datastream-watermark
  methods; those carriers belong to deferred features.
- `StreamRecord`'s `replace`, `copyTo` and `setValue` in-place reuse helpers.
  Koral's ownership model constructs or copies a record instead. The source
  output allocates one `StreamRecord` per record where Java reuses one; this is
  the recorded Rust ownership difference.

`CommitRequest` transitions used by the driver (`select_for_attempt`,
`commit_if_no_error`) are `#[doc(hidden)]` on the connector-api type. Connectors
must not call them.

The drivers depend only on `koral-connector-api` and `koral-types`. They do not
depend on checkpoint, connector or conformance crates.

`DataOutput` is the record/watermark/status sink. It is shared through
`Rc<RefCell<...>>` because Flink passes one reused output instance to every
`emitNext` call and `SourceOutputWithWatermarks` retains it. Record emission
borrows the `StreamRecord` so the watermark generator can see the value after it
has been emitted. A failure while emitting a watermark or status is fatal: Flink
rethrows it as an unchecked `ExceptionInChainedOperatorException`, and
`WatermarkOutput` has no error channel; record emission still returns
`io::Result`.

## Test support

The `test-utils` feature exposes `test_utils` recording collaborators used by
`tests/source_output.rs` and by the cross-crate source-operator conformance test
in `koral-connector-conformance`. The crate also dev-depends on itself with that
feature so its tests see the same module; the architecture checker allows a self
edge only as a dev-dependency that names at least one feature, and it rejects
activating any crate's `test-utils` feature outside dev-dependencies or through
`default`.
