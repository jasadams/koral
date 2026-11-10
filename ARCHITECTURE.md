# Koral architecture

This is the approved target architecture. Shared connector contracts and initial
connector-infrastructure slices have an executable workspace; complete production
engine topology below remains a target.
Implementation status is tracked only
in [the support matrix](docs/support-matrix.md); this document does not claim
that the described components already exist.

[Interface contracts](CONTRACTS.md) defines the obligations and required evidence
at these boundaries. This document owns topology, module placement and allowed
dependencies; `CONTRACTS.md` owns boundary behavior, not duplicate SQL semantics.

## Product boundary

Koral is a headless Rust streaming SQL engine, exposed as an engine library and
a thin CLI. Production state is RocksDB; data connectors are files and Kafka.
The initial deployment is one process per job with fixed ownership and exactly
one subtask per graph node (parallelism one). Operators may execute concurrently;
this does not require all work to be single-threaded.

Native aggregates, windows, sessions, joins, state tables, MERGE, SQL/JSON and
bounded local queries implement the [SQL contract](SQL.md). State larger than
RAM, bounded backend resources and correct checkpoint recovery are requirements.

There is no web UI, management HTTP platform, embedded compiler service,
unrelated connector catalogue, application-specific operator or distributed
scheduler/rescaling framework. Metrics and diagnostic endpoints are operational
interfaces, not a management platform.

Applications own their schemas, enrichment policy and business rules. Koral must
not depend on an application repository or infer meaning from application names.

## Module model

Use Rust workspace crates statically linked into one program. Split crates by
cohesive responsibility, dependency isolation or genuinely independent evolution,
not by SQL function name. Connectors, operator families and state adapters own
their implementation boundaries. Do not create crates for trivial helpers or
empty future capabilities.

```text
                    koral library + thin CLI
                     composition and ownership
                    /          |           \
              SQL planner    runtime     selected features
                    \          |           /
                       component contracts
                               |
                       Arrow/common types
```

Dependencies point inward. Planner, runtime and contracts do not import concrete
feature implementations. Only the composition root knows the selected aggregate,
operator, connector and backend implementations.

Registration is explicit, validated and frozen before execution. Resolve function
and component bindings at planning/construction/restore, not by name lookup per
row. No dynamic library ABI, discovery daemon or universal service locator is
needed for engine extensions.

## Responsibilities and dependency policy

Names identify intended packages; create them when real implementations land. Responsibility text describes the target; `docs/support-matrix.md` states what exists.
The table lists allowed direct internal dependencies. Transitive dependencies,
build/dev edges, target-specific dependencies and optional features also require
validation. No production dependency closure may include test support.

| Package or role | Responsibility | Allowed internal dependencies |
|---|---|---|
| `koral-types` | IDs, schemas, batch/change/time/control vocabulary | None |
| `koral-plan` | Typed logical/physical plan, bindings, change modes, clock/order provenance, native expression/rowset registration ports, shared physical codecs/readers | types, connector-api, table-factory |
| `koral-connector-api` | Connector contracts: Flink sink2 and source traits, event time, clock, processing time and file-system contracts | types |
| `koral-table-factory` | Flink table factory, source/sink declaration and format interfaces, with an explicit factory registry | types, connector-api |
| `koral-aggregate-api` | Function definitions, eligibility, kernel contracts | types, plan |
| `koral-sql` | SQL parsing, name/type/correlation binding, lowering, changelog-mode inference and capability validation; translation of the operator graph into the runtime's executable graph through injected operator translators | types, plan, connector-api, table-factory, runtime, aggregate-api (once it exists) |
| `koral-runtime` | Flink's stream runtime: operator contracts, stream task and mailbox, executable job graph and operator factories, state SPI and operator state backend, timers, processing time, checkpoint coordinator and storage, source/sink operator drivers | types, connector-api |
| `koral-table-runtime` | Flink's `flink-table-runtime` for the stateless SQL operators: the native Calc operator, the native expression evaluator that replaces generated code, and (planned) the watermark assigner operator, on the runtime's operator contract | types, connector-api, plan, runtime |
| `koral-connector-base` | Ported shared reader/fetcher handover and connector execution machinery | connector-api; never runtime or concrete connectors |
| `koral-aggregate-execution` | Shared scalar/indexed/bounded-replay aggregation machinery | types, plan, aggregate-api, runtime |
| `koral-local-query` | Bounded finite execution over explicit event/stored-value bindings | types, plan |
| Standard aggregates or justified specialist aggregate crate | Its functions, eligibility, kernels and durable member layout | aggregate-api, types, plan, runtime |
| Operator family | Group/window/session/join/state-table operators on the runtime's operator contract | types, plan, runtime, aggregate-api, aggregate-execution, local-query |
| Native expression/rowset feature | SQL/JSON, regex, arrays or typed rowsets | types, plan |
| `koral-connector-files` | File connector: Flink's file source and sink, without compaction and metrics | connector-base, connector-api and types |
| `koral-connector-kafka` | Kafka connector: Flink's Kafka source and sink, and the Kafka table integration | connector-base, connector-api, types and table-factory |
| `koral-format-csv` and other reusable formats (role `format`) | Encoding/decoding without transport or delivery ownership, over the connector-neutral row codec and the file connector's stream-format and bulk-writer interfaces | types, connector-api, connector-files, table-factory |
| State backend adapter | Physical state layout and capture/restore behind the runtime's state SPI (RocksDB, reference) | runtime, types |
| `koral` | Composition-root library, CLI and job bootstrap | Selected contracts, core libraries and implementations |
| `koral-connector-conformance` | Reusable tests and reference expectations (test support) | Explicit test dependencies only; never a production dependency |

External Arrow/DataFusion/parser dependencies belong where genuinely used.
Cross-feature reuse requires a specifically reviewed narrow support interface;
it is not permission to import a peer's private implementation or create cycles.
No IDs/errors/registries/factories/CLI-helper crates by default.

Source/sink execution interfaces live below connector discovery/binding. Shared
physical codecs/readers live below planner and runtime, avoiding worker-to-planner
implementation dependencies. Concrete native clients stay in their adapters.

## Flink layer map

Koral is Apache Flink's architecture specialised as a native SQL engine. The
specialisation, its three permitted kinds of deviation and the port rules are in
[the Flink port guide](docs/flink-port.md). Each row names Flink's classes at the pin
`c48b1f1746dfd8d38858fd35468f5ab90797513d` (paths under `flink-runtime`, `flink-core`,
`flink-table/flink-table-common`, `flink-table/flink-table-planner`,
`flink-table/flink-table-runtime`, `flink-connectors`, `flink-formats` and
`flink-state-backends`) and the Koral home. A row without a deviation is the Flink design.
Koral homes are targets: a home marked *planned* is not in the tree at this commit, and
[the support matrix](docs/support-matrix.md) states what exists. A difference from Flink is kept only where Rust forces it or the feature is
deferred; the reasons are in [Runtime decisions](#runtime-decisions).

| Layer | Flink classes | Koral home | Deviation and reason |
|---|---|---|---|
| SQL parsing, validation and binding | `ParserImpl`, `PlannerBase` (`flink-table-planner`) | `koral-sql` | Planner specialisation: `sqlparser` and the native binder replace Calcite validation |
| Logical and physical planning | `StreamExecCalc` and the other exec nodes (`flink-table-planner`) | `koral-plan` (typed plan), `koral-sql` (lowering) | Planner specialisation: Calcite optimisation is replaced by native lowering |
| Code generation | `CodeGenOperatorFactory`, `WatermarkAssignerOperator` (`flink-table-runtime`), `CalcCodeGenerator`, `ExprCodeGenerator`, `ScalarOperatorGens` (`flink-table-planner`), `ProcessOperator` (`flink-runtime`) | `koral-table-runtime` (the Calc operator and the expression evaluator; the watermark assigner is planned); further operator families planned | Planner specialisation: generated Java is replaced by native operators and a native evaluator of the plan's typed expressions |
| Changelog-mode inference | `FlinkChangelogModeInferenceProgram` (`flink-table-planner`), `ScanTableSource.getChangelogMode()`, `DynamicTableSink.getChangelogMode(requestedMode)` (`flink-table-common`) | `koral-sql` (`infer_changelog_modes`); `koral-table-factory` carries the declarations | None. See [changelog-mode inference](#runtime-decisions) |
| Table factories, options, connector declarations | `FactoryUtil`, `DynamicTableSourceFactory`, `DynamicTableSinkFactory` (`flink-table-common`), `ConfigOption` (`flink-core`) | `koral-table-factory`, `koral-connector-api` (configuration) | Java-only: an explicit `FactoryRegistry` replaces `ServiceLoader` and the class loader |
| Table rows and logical types | `RowData`, `GenericRowData`, `DecimalData`, `LogicalType` (`flink-table-common`), `RowKind` (`flink-core`) | `koral-types` (`Change`), `koral-table-factory` (row data, logical types) | Type specialisation: SQL-typed rows with before/after images and accepted clocks replace `RowData` with `RowKind` |
| Row codecs | `DecodingFormat`, `EncodingFormat` (`flink-table-common`), `DeserializationSchema`, `SerializationSchema` (`flink-core`) | `koral-table-factory` (row codec interfaces) | Byte-level, one row per message; `TypeInformation` and `Row` are Java-only and not ported |
| Stream formats and bulk writers | `CsvReaderFormat`, `CsvBulkWriter` (`flink-formats/flink-csv`), `StreamFormat` (`flink-connector-files`), `BulkWriter` (`flink-core`) | `koral-format-csv` (role `format`), `koral-connector-files` | None: the format uses the file connector's interfaces, as `flink-csv` does |
| Source API and event time | `Source`, `SplitEnumerator`, `SourceReader`, `WatermarkStrategy`, `WatermarkOutput`, `TimestampAssigner` (`flink-core`) | `koral-connector-api` (source, eventtime, clock); `koral-connector-base` (reader machinery) | Rust ownership: shared `Arc` values and injected executors (`docs/flink-port.md`) |
| Sink API | `Sink`, `SinkWriter`, `Committer` (`flink-core`, `api/connector/sink2`) | `koral-connector-api` (sink) | Synchronous calls, `SinkError`, committables and writer states as connector bytes (`docs/flink-port.md`) |
| File connector | `FileSource`, `FileSink` (`flink-connector-files`) | `koral-connector-files` | Compaction and metrics are deferred |
| Kafka connector | Kafka source and sink (external `flink-connector-kafka` v5.0.0, not in the pinned tree) | `koral-connector-kafka` | `rdkafka` instead of `kafka-clients` (Rust-forced); the transaction coordinator client is documented in `docs/support-matrix.md` |
| Source and sink operator drivers | `SourceOperator`, `SourceOperatorFactory`, `SinkWriterOperator`, `CommitterOperator` (`flink-runtime`) | `koral-runtime` (`source`, `sink_writer`, `committer`) | Rust ownership: the output is shared as `Rc<RefCell<…>>` |
| Source coordination | `SourceCoordinator`, `SourceCoordinatorProvider` (`flink-runtime`, `source/coordinator`) | `koral-runtime` (`source::coordinator`, `source::provider`) | Injected executors; the crate creates no threads |
| Operator contracts | `StreamOperator`, `OneInputStreamOperator`, `TwoInputStreamOperator`, `Input`, `Output`, `BoundedOneInput`, `AbstractStreamOperator`, `StreamOperatorStateHandler`, `StreamTaskStateInitializer`, `StreamOperatorFactory` (`flink-runtime`, `streaming/api/operators`) | `koral-runtime` (`operators`; the two-input contract and the factory are planned) | Rust-forced: `Result` for exceptions, trait defaults over a fields struct for the base class, borrowed records, no `OUT` parameter on the lifecycle (`docs/flink-port.md`). See [operator and task contracts](#runtime-decisions) |
| Operator chain and data path | `OperatorChain`, `RegularOperatorChain`, `StreamOperatorWrapper`, `ChainingOutput`, `BroadcastingOutputCollector`, `CountingOutput`, `OperatorEventDispatcherImpl` (`flink-runtime`, `streaming/runtime/tasks`), `CopyingChainingOutput` | `koral-runtime` (`chain`) | The abstract `OperatorChain` is one struct with `RegularOperatorChain`; the composition root assembles the chain until the executable job graph exists; `FinishedOperatorChain` is deferred and `CopyingChainingOutput` is Java-only (`docs/flink-port.md`) |
| Stream task and mailbox | `StreamTask`, `SourceOperatorStreamTask`, `OneInputStreamTask`, `MailboxProcessor`, `MailboxDefaultAction`, `TaskMailboxImpl` (`flink-runtime`), `MailboxExecutor` (`flink-core`) | `koral-runtime` (`tasks`: stream task, source task, `Task`, mailbox) | None. One task per job at parallelism one; the composition root owns the threads |
| Input processing and barrier alignment | `StreamOneInputProcessor`, `StreamTaskNetworkInput`, `CheckpointBarrierHandler`, `SingleCheckpointBarrierHandler`, `CheckpointedInputGate` (`flink-runtime`, `streaming/runtime/io`) | `koral-runtime` (barrier handler; stream input planned) | None. Unaligned checkpoints are deferred, not excluded |
| Stream elements, watermarks, watermark status | `StreamRecord`, `Watermark` (`flink-core`), `WatermarkStatus`, `StatusWatermarkValve` (`flink-runtime`) | `koral-types` (control vocabulary); `koral-runtime` (stream records and elements, watermark status) | Type specialisation (typed value); the element is one change (Runtime decisions) |
| Timers and processing time | `InternalTimerService`, `InternalTimerServiceImpl`, `ProcessingTimeService`, `ProcessingTimeServiceImpl` (`flink-runtime`) | `koral-runtime` (`tasks`: the timer service and the processing-time service impl; the timer thread is the composition root's); keyed timers planned | None |
| State SPI and operator state | `StateBackend`, `KeyedStateBackend`, `OperatorStateBackend`, `DefaultOperatorStateBackend`, `StreamOperatorStateHandler`, `StreamTaskStateInitializerImpl`, `KeyGroupRangeAssignment` (`flink-runtime`, `runtime/state`) | `koral-runtime` (`state`; keyed state planned) | Type and serialisation specialisation (versioned codecs); none otherwise |
| State backend implementations | `HeapKeyedStateBackend`, `RocksDBKeyedStateBackend`, `RocksDBKeyedStateBackendBuilder`, `RocksDBSharedResources` (`flink-state-backends`) | State backend adapter crates (planned: RocksDB and a reference adapter) | Only the RocksDB adapter imports RocksDB; one shared backend resource owner, as Flink's `RocksDBSharedResources`; no database per aggregate |
| Checkpoint coordinator and plan | `CheckpointCoordinator`, `CheckpointFailureManager`, `CompletedCheckpointStore`, `DefaultCheckpointPlanCalculator`, `OperatorCoordinatorHolder` (`flink-runtime`) | `koral-runtime` (`checkpoint`) | No RPC: one process; typed in-process messages (`docs/flink-port.md`) |
| Subtask checkpointing and storage | `SubtaskCheckpointCoordinatorImpl`, `AsyncCheckpointRunnable`, `TaskStateManagerImpl`, `CheckpointResponder`, `RpcCheckpointResponder`, `FsCheckpointStorageAccess`, `FileSystemCheckpointStorage`, `JobManagerCheckpointStorage` | `koral-runtime` (`checkpointing`, `state::task_state_manager`, `checkpoint::messages`, `state::storage`) | No RPC: the responder is in-process |
| Job graph and operator identity | `Transformation` (`flink-core`, `api/dag`), `StreamGraph`, `StreamGraphGenerator`, `StreamGraphHasherV2`, `StreamConfig`, `StreamNode`, `JobGraph`, `JobVertex`, `OperatorID`, `OperatorIDPair`, `SavepointRestoreSettings` (`flink-runtime`) | `koral-runtime` (executable graph, operator identity, restore settings); `koral-sql` translates into it | The typed `koral-plan` is a separate layer that the translation reads; it is not the graph. The planner-to-runtime edge (`koral-sql` to `koral-runtime`) exists for the translation |
| Plan-time connector identity | `ObjectIdentifier` and the factory validation in `FactoryUtil` (`flink-table-common`) | `koral-plan` (versions, `ConfigurationFingerprint`, `SchemaFingerprint`) | Koral-only early-failure check, owner-approved (Runtime decisions) |
| Job lifecycle (one local attempt) | None at parallelism one | `koral` runner: durable job identity, exclusive ownership, one attempt | Single process at parallelism one, from the product boundary above. Restore-point selection follows Flink with the durable store deferred (see [runtime decisions](#runtime-decisions)) |
| Configuration options | `CheckpointingOptions` (`flink-core`), `CheckpointConfig` (`flink-runtime`, `streaming/api/environment`), `ConfigOption` (`flink-core`) | `koral-connector-api` (configuration), `koral-runtime` (options) | String-backed configuration (`docs/flink-port.md`) |
| SQL operators | `GroupAggFunction`, `WindowOperator`, `StreamingJoinOperator` (`flink-table-runtime`); the Calc operator is generated code run by `ProcessOperator` | Operator families implementing the runtime operator contract (planned); `koral-aggregate-api`, `koral-aggregate-execution` | Native kernels and retained-input bounds (SQL specialisation). The operator contract is Flink's |
| Excluded surface | Classloading and `ServiceLoader`, UDF plumbing, Java serialization of user types, the DataStream API, the distributed lifecycle (`MiniCluster`, `JobMaster`, `DefaultScheduler`, `ExecutionGraph`, `ExecutionVertex`), RPC and deployment, rescaling, SinkV1, the global committer, savepoint `LEGACY` claim mode | Not present | Java-only, distributed or legacy; listed in `docs/flink-port.md` under "Not ported, on purpose". Metrics, the post-commit topology and file merging are deferred, not excluded |

### Runtime decisions

Each decision states the target and the Flink behaviour it copies. A difference from Flink is kept only where Rust forces it or the feature is deferred, and the
reason is stated. Deviations are limited to the typed value, the SQL state requirements and the plan-time identity check.

- **Operator and task contracts (operator contract and chain exist; the task is the target).** Flink: the `StreamOperator` family,
  `ChainingOutput` inside `OperatorChain`, and a `StreamTask` driven by `MailboxProcessor`.
  Koral: `koral-runtime` ports the operator contract and the chain; the stream task and mailbox
  are the next step. The source, sink writer, committer and every SQL operator implement the
  operator contract; operators do not drive the task or the barrier.
- **Executable job graph.** Flink: `StreamGraph`, `StreamConfig` and `JobGraph`, with
  operator factories and identities, live in `flink-runtime`, and the table planner generates
  them. Koral: `koral-runtime` owns the executable graph (`Transformation`, `StreamGraph`,
  `StreamGraphGenerator`, `StreamGraphHasherV2`, `StreamingJobGraphGenerator`, `JobGraph`,
  `StreamConfig`, operator factories). `koral-sql` translates the `koral-plan` operator graph into it
  through operator translators (the connector translators live in `koral-sql`; the composition root
  injects the translators of the operators it owns), and the task builds its chain from the head's
  `StreamConfig`. `koral-runtime` never depends on `koral-plan`; `koral-sql` depends on
  `koral-runtime` for the translation. The runtime runs one task: a graph whose operators do not
  all chain is refused, because the edge between tasks is the network, which is not ported.
- **Operator identity and restore.** Flink: `StreamGraphHasherV2` generates each
  operator's hash, and a user `uid` (`OperatorIDPair`) is used when the checkpoint holds state under it, and the generated hash otherwise. State is
  matched by identity; state with no matching operator fails the restore unless
  `allowNonRestoredState` is set, and that flag is job-wide (`StateAssignmentOperation`). Koral:
  the same identity rule and the same job-wide flag, off by default. Each state records its name
  and distribution mode, and its codec carries a version in place of `TypeSerializerSnapshot`. Flink's
  `StateSerializerProvider` has four outcomes: compatible as is, compatible with a reconfigured
  serializer, compatible after migration, and incompatible. Connector-owned codecs already read older
  versions as Flink's versioned serializers do (the Kafka enumerator state reads versions 0 to 3).
  The source-coordinator serde already reads versions 0 and 1. For the other Koral-owned codecs (operator
  list state, committable collector, checkpoint metadata) Koral
  implements compatible as is and incompatible; migration and reconfiguration are deferred because each
  has one version today, and are added with the first second version. An added operator does
  not invalidate other operators' state. There is no plan fingerprint and no fixed operator id
  (`crates/koral/README.md`, "Identity and restore").
- **Plan-time connector identity (approved).** Koral: `koral-plan` records each connector binding's
  versions, a configuration fingerprint without secrets, and a schema and mapping fingerprint, and
  checks them before any job runs, so a stale or mismatched binding fails early. Flink resolves
  connectors through catalog identifiers and factory validation (`FactoryUtil`) and keeps no plan-level
  fingerprint. It is an early-failure check only; restore uses the operator identity rule above.
- **Stream element and event time (target).** Flink: each element is one record with its own
  timestamp (`StreamRecord`); a `TimestampAssigner` stamps each record and the watermark generator emits
  in-band watermarks. Koral: the same. Source, sink, committer and every operator exchange one change
  per element, and event time is that change's accepted clock. The typed value (before and after row
  images, accepted clock, logical order, exact decimals) replaces `RowData` with `RowKind`; that
  specialisation is justified for the type only: `RowKind` tags one image, so a before and after pair
  cannot be one `RowData` value, and decimal and nullability checks must be SQL-exact
  (`docs/flink-port.md`). A batch is not a stream element.
- **Changelog-mode inference.** Flink: `ScanTableSource.getChangelogMode()` comes from
  the format; `FlinkChangelogModeInferenceProgram` propagates modes through the plan; the sink is
  asked `getChangelogMode(requestedMode)`. Koral: the same, in `koral-sql`, for the operators
  there are (a pass-through operator keeps the mode). The composition root declares no mode per
  connector, and the sink must accept the planned mode or planning fails.
- **State SPI placement (target).** Flink: `KeyedStateBackend`, `OperatorStateBackend` and
  `InternalTimerService` live in the runtime, and the RocksDB backend depends on them. Koral: the
  same; the state SPI lives in `koral-runtime`, with no separate state-API crate. An exception in an
  operator fails the task, which recovers from the last checkpoint, as in Flink. Two requirements
  of the SQL contract are recorded as such, not as Flink deviations: state scans in SQL value order
  (RocksDB map state orders by serialized key bytes), and an atomic write scope for related
  accepted writes (`SQL.md`, state owner). The owner approved them as SQL contract requirements.
- **Backpressure (target).** Flink: bounded buffers per edge (memory segments of a fixed size) and
  availability futures. A producer that cannot emit suspends the mailbox default action and resumes
  on availability (`StreamTask`). Koral: the same, bounded by buffer memory.
- **Key groups (target).** Flink: the default lower bound of the max parallelism is 128
  (`KeyGroupRangeAssignment.DEFAULT_LOWER_BOUND_MAX_PARALLELISM`), a computed default is clamped
  to [128, 32768], and key groups are assigned by hash. Koral: the same constants. Parallelism is
  one, so one task owns every key group.

## Aggregate extensions

Standard aggregates such as COUNT, SUM, AVG and MIN/MAX share `koral-aggregates`,
organized into focused internal modules with shared type handling, accumulator
helpers, serialization and conformance infrastructure. Share arithmetic only
where exact SQL types, overflow and NULL semantics permit it.

Keep `koral-aggregate-api` and `koral-aggregate-execution` separate from concrete
implementations. A specialist aggregate crate is justified by substantial
independent state machinery, dependencies or evolution, not its SQL spelling.
Distinct sliding, retraction, indexed-member or retained-input requirements remain
explicit capabilities even when implementations share a crate. Do not turn the
standard crate into an unrelated-feature dumping ground.

Each feature owns its SQL/DataFusion definitions, accepted types/modifiers,
actual-expression eligibility checks, state-layout validation, resource bounds,
kernel binding and conformance cases. Reuse pinned numerical kernels where they
express the required semantics; do not implement another SQL engine.

Capabilities distinguish ordinary partial merge, verified sliding/retraction,
indexed members, and bounded retained-input evaluation. Mergeability does not
imply retraction; a scalar result does not prove fixed-size state. Bind using the
coerced physical expression and actual lifecycle/change mode, not just its name.

Generic execution owns grouping, TRUE-only FILTER evaluation, state application
and CDC publication. NULL treatment remains feature-specific. Kernels do not
open databases, commit partial work independently, publish output or own job
checkpoint protocols. One execution owner controls related namespaces.

Window/session operators consume shared feature bindings subject to their own
partial/final/merge eligibility and closure lifecycle. Keep the whole-owner
choice between verified incremental and retained-row SESSION execution explicit.
Do not introduce a hybrid strategy to disguise an eligibility restriction.

Top-k can bound materialized output without bounding retained membership to K;
retraction may promote a previously nonwinning member. Native calendar FILTER
maintenance has explicit SQL/index/watermark ownership within aggregate lifecycle,
not a standalone general timer/history API.

Normal extension work changes the owning module or justified new crate,
registration and tests. A genuinely new semantic capability needs a reviewed
contract change, not a new central function-name switch or backend-specific SQL
branch.

## Expression and local-query boundaries

Scalar/table-function registration and physical reconstruction use shared plan
ports. Preserve SQL AST information for typed JSON, expression keys, RETURNING,
FORMAT JSON, arrays and subqueries. Concrete expression features are injected;
planner/runtime must not import their implementations.

Local ARRAY/EXISTS/scalar queries, UNNEST, VALUES, local WITH, sets, sorts and
finite FULL OUTER JOIN operate over explicit event/stored-value bindings. Reuse
DataFusion under existing operation/input/output bounds. They do not instantiate
persistent streaming operators or imply unrestricted global ORDER BY support.

Generic externally supplied typed scalar functions remain possible, with declared
volatility, evaluation/materialization and replay constraints. Application policy
stays external. Such functions cannot replace native stateful SQL capabilities.

## Connectors and delivery

The connector and stream-runtime layers are Rust ports of Apache Flink's
implementations, pinned at `c48b1f1746dfd8d38858fd35468f5ab90797513d`.
Use the upstream implementations, required collaborators and lifecycle tests as
the reference. Preserve responsibilities, ownership and ordering in idiomatic
Rust; document concrete integration-driven deviations and retain attribution.
The strategy, rules and status are in [the Flink port guide](docs/flink-port.md).

Runtime owns the source/coordinator, sink-writer and committer operator drivers.
Connector-base owns reusable reader/fetcher handover, availability, native-task
integration mechanics. Concrete connectors own discovery logic,
external operations, formats and private recovery state. Runtime-owned execution
services are supplied through narrow construction-time contexts; connector-base
must not import the concrete runtime. Do not replicate these mechanisms inside
each connector or extract a connector's bespoke runtime as the reference design.

Koral's values, SQL semantics and clocks govern integration; every other layer follows Flink. The excluded surface is listed in the layer map and in the port guide.
Flink's checkpoint-completion notification drives sink commits: the committer commits
a checkpoint's committables once that checkpoint is durably published, and a commit
never selects a recovery frontier. Shared-interface changes still require explicit
owner approval and conformance. The sink contract follows Flink sink2; any extra
check needs its own justification.
Initial concrete implementation crates are `koral-connector-files` and
`koral-connector-kafka`. Each implements Flink's source and sink interfaces.

Sources own bounded acquisition, replay position, record/time metadata, consistent
offset/barrier ordering, pause/stop responsiveness and restore. Sinks own bounded
external writes, the change kinds they accept, writer state, prepared committables
at each checkpoint, and the committer's commit of those committables. A restored
committer commits everything up to the restored checkpoint before it takes input.

Sources negotiate replay assumptions and change support. Sinks negotiate the change
kinds they accept. Delivery guarantees belong to each connector and its tests; there
is no universal exactly-once flag.

Kafka recovery uses source offsets in authoritative checkpoint state. A Kafka sink's
pending transactions are its own mechanism and are qualified by its own tests. A
prepared transaction must not be aborted merely because its writer was dropped; the
committer resolves it after restore.

Select required file modes explicitly. Flush/length/truncate recovery alone is
not transactional external visibility or host-loss durability. Replay requires
suitable input stability. Do not introduce mutation-handling policies implicitly.

SQL data connectors and checkpoint object storage are separate responsibilities.
Required checkpoint storage retains its bounded transfer and conditional-write
guarantees without bringing unrelated data connectors into the build.

## State, resources and recovery

Only the RocksDB adapter imports RocksDB. Reference/memory conformance uses the
same operator semantics. Never silently fall back to RAM or create a database
per aggregate function.

Inject immutable configuration, component bindings, metric handles and one shared
backend resource owner. Do not use mutable global query configuration. Target: bounded
buffers apply backpressure through the mailbox default action (see the runtime decisions); no
extra global execution-admission pool.

Point/batch reads, writes, scans, snapshots and native
work retain their exact visibility and resource ownership. Keep backend request
cost calculations at the state boundary rather than duplicate native buffer
arithmetic in SQL operators. Operators own their overlay/output requirements.
Backend budgets do not imply a whole-process RSS limit.

Native tasks retain permits through completion even if callers cancel. No
untracked task may write after its operation is considered finished. Preserve
release-before-blocked-output boundaries to prevent resource deadlock.

Checkpoint protocol and publication are specified in CONTRACTS.md section 9.

The runner owns durable job identity and generation, exclusive job ownership,
selected published-frontier resolution, fresh attempts, restore checks (target: operator
identity, state name and mode, serializer version), readiness, supervision,
publication, sink checkpoint completion notifications, retention and shutdown.
Barrier alignment and snapshot capture belong to the stream task.
Committables restored from a checkpoint are committed before new sink work is accepted.

Local job ownership needs an exclusive lock and minimal durable metadata. Specify
and test the crash-safe persistence sequence before implementing bootstrap. A
local lock is not a distributed lease or a substitute for protocol fencing.
Local WAL/scratch state is not an alternate authority for selecting recovery.
Reclaim scratch only with proven inactive ownership; preserve referenced SSTs.

Coherent accepted-event identity/clock and complete-change context travel through
the common type/plan/operator contracts. Serial owners apply related state changes
and evaluate declared old/new relations consistently. Ordinary differential CDC
or periodic flushing cannot substitute for coherent accepted-event composition.
This is not a new global transaction protocol.

## Enforcement and completion

`scripts/architecture-policy.json` and `scripts/architecture.py` enforce the
populated contract workspace using locked, offline, all-feature Cargo metadata.
The checker and its negative fixtures check classified roles, allowed direct and
transitive edges, build/dev/feature/target edges, test-only closures, no external
donor path dependencies, and no concrete implementation leakage into core.
Negative fixtures prove forbidden graphs fail. Exceptions require review
and a policy update, not an inline bypass. The module table above and the policy
must name the same allowed edges for every crate that has its own row;
`scripts/tests/test_architecture.py` enforces that.

Contract/pure-kernel surfaces forbid unsafe code. Native FFI is narrowly owned
and reviewed. Dependencies and required patches are pinned; avoid duplicate
Arrow/DataFusion type universes. Component ownership, aliases, versions and
factories are validated before processing.

Required CI executes formatting, affected compilation/Clippy, architecture checks
and nonzero declared contract tests. Standalone feature/core tests must not gain
RocksDB/Kafka/UI dependencies through their production graph. The one exception is
`koral-connector-kafka`: its policy entry names `rdkafka` and `rdkafka-sys` (and itself)
as the native packages it may have in its closure, and `koral-connector-conformance`
may take it as a dev-dependency only, with the same three names; the composition root (`koral`)
links it as an ordinary dependency and carries the same three names, because it selects the
implementation; no other package may, and the connector may not import the runtime. The connector takes `koral-table-factory`
(its table factory and the connector-neutral row schemas) and `arrow-array`/`arrow-schema`
(the Change bridge) as ordinary dependencies, and a record format (`koral-format-csv`) only as a
dev-dependency, through the policy's `dev_allows` key; production code finds formats through the
factory registry. Native and actual
broker/resource/recovery checks remain separate required gates where applicable.

Prove extensibility with independent test components using only the public
contracts. Exact typed/NULL/order/overflow/CDC semantics, resource refusal and
cancellation, snapshot/restore continuation and relevant real process/broker
failures are required before corresponding delivery claims. Real state beyond
RAM must be demonstrated, not inferred from configuration.

## Current documentation

`ARCHITECTURE.md`, `CONTRACTS.md`, `SQL.md`, the support matrix and
`CONTRIBUTING.md` each own one current subject. `AGENTS.md` points to them without
duplicating the contracts.
Update canonical text/tests together and delete superseded text. History belongs
in Git/PR discussions, not dated plans, audits, amendment chains, archived specs
or milestone diaries at HEAD. Required licenses/attribution are retained when
copying implementation code. Keep validation archives outside the active tree.
