# Interface contracts

This document defines the required boundaries of the production engine.
It is a semantic authority, not a production delivery claim. Shared connector
contracts and independent test models are executable; production engine boundaries
still require their real implementations and fault qualification.
[Architecture](ARCHITECTURE.md) owns module placement and
dependencies; [SQL](SQL.md) owns observable language semantics;
[the support matrix](docs/support-matrix.md) owns implementation status.

A boundary is not established by introducing a trait. It is established when its
types, lifecycle, failure handling, recovery and resource ownership do not require
either side to understand the other's concrete implementation.

## 1. Placement and dependency rules

Contracts belong below their consumers and implementations. Neither side imports
the other to obtain its interface. A contract module need not be a separate crate;
the names below are planned responsibilities, not instructions to scaffold crates.

| Boundary | Contract home | Implementation/coordination owners |
|---|---|---|
| Shared values, changes, identity, clocks and control vocabulary | `koral-types` | Producers and consumers preserve the same meanings |
| Sink traits (Flink sink2) | `koral-connector-api` | Connectors implement; `koral-runtime` drives |
| Source, split-enumerator, reader and event-time contracts (Flink flink-core) | `koral-connector-api` | Connectors implement; `koral-runtime` drives; `koral-connector-base` supplies reader machinery |
| Source reader/fetcher mechanics (Flink source base) | `koral-connector-base` | Connectors implement; runtime drives |
| Operators and state backend (keyed and operator state, timers) | `koral-runtime` (state SPI) | Operators own logical mutations; state backends own physical access |
| Aggregate definitions and kernels | `koral-aggregate-api` | Aggregate implementations; shared aggregate execution |
| Planner/runtime and feature binding | `koral-plan`, with definition ports in the relevant APIs | SQL binds; composition supplies implementations; runtime executes |
| Native expressions and finite local queries | Expression/rowset binding and reconstruction ports in `koral-plan` | Expression features and `koral-local-query` |
| Checkpoint coordinator and storage | `koral-runtime` (Flink's coordinator and file-system storage) | Runtime drives; the composition root supplies the job's components and storage configuration |
| Application/CLI and engine | Public `koral` job/bootstrap API over shared contracts | Application supplies policy; composition selects components |

Only composition imports selected concrete implementations. Runtime must not
import connector discovery or a connector implementation just to run a source.
Native clients remain in their adapters. Shared codecs/readers do not depend on
the SQL compiler to reconstruct a physical binding.

Adding a connector within these contracts changes its implementation, explicit
composition registration, dependencies, configuration documentation and tests.
It does not require connector-specific edits to SQL planning, runtime scheduling,
operators, state access or checkpoint coordination. The equivalent rule applies
to aggregate, expression, state and checkpoint-storage implementations.

A genuinely new capability requires an explicit reviewed contract change and
regression coverage for existing implementations. It is not permission to add
`if file`, `if kafka`, backend-name or function-name branches in engine code.

## 2. Required contents of every contract

Before implementing a boundary, specify:

1. **Owner and direction:** who defines, calls and implements it; allowed imports.
2. **Values:** exact types, identity, ordering, clock and change semantics.
3. **Capabilities:** supported combinations and how unsupported requests fail.
4. **Lifecycle:** initialization, readiness, execution, quiescence, recovery and close.
5. **Ownership and bounds:** who retains buffers, native work, leases and artifacts;
   where input, output, work and retained-state bounds are checked.
6. **Failure:** refusal, retry, cancellation, partial effects and fatal-attempt rules.
7. **Persistence:** captured state, codec/version identity and compatibility.
8. **Conformance:** independent expectations, substitution and relevant real faults.

These obligations apply from the first implementation, including when only one
production implementation is linked. A file-shaped interface is not an acceptable
temporary production contract. Rust signatures and layouts must realize these
obligations; this document does not prescribe an unimplemented ABI.

## 3. Shared values and execution control

The data boundary carries typed schemas and changes, one change per stream element, and declared change semantics,
not transport bytes with application-defined interpretation. Preserve SQL NULL,
exact numeric representation, array/record structure and field identity. Key and
state codecs must be typed, unambiguous and versioned, never display strings.

Changes preserve logical row/change identity, original trigger time and the
complete accepted old/new context required by SQL. Attempt generation and native
resource handles are not logical event identities. Connector replay metadata is
not the engine's universal row identity or event clock.

Control vocabulary must distinguish data availability, event-time progress,
checkpoint barriers, bounded end-of-input, failure and cancellation. An empty poll
or idle unbounded source is not end-of-input. Watermark progress is not raw event
time; silence does not manufacture progress. Scheduling ticks and wall clocks
must not replace the SQL event/progress bindings.

Runtime owns scheduling, mailbox execution, buffer-bounded backpressure and barrier alignment (target);
the runner supervises attempts. Operators own SQL lifecycle and mutation semantics. Narrow execution
contexts expose only the needed state, output, clock/control, resource and metric
ports, not concrete workers, connectors or a universal service locator.

An accepted mutation, its output and progress must be associated consistently.
Deterministic refusal must not leave a partially accepted logical change. A
failure after effects may have occurred must stop/poison the attempt; callers
cannot retry against dirty state or publish a checkpoint of an uncertain cut.
Replay resumes through the recovery protocol, not a catch-and-continue loop.

## 4. Connectors and the engine

### Binding and capabilities

Connector bindings, schema mapping and capability binding are defined in
`koral-plan` ([README](crates/plan/README.md)), following Flink's factory and
`ConfigOption` model; options are in `koral-connector-api` and factories in `koral-table-factory`. The composition root (`koral`) declares each connector's factory identifier and its component, capability and layout versions, and freezes the declarations against the factory registry. Change modes are not declared there: `koral-sql` infers them from what the created source and sink answer (ARCHITECTURE.md, runtime decisions).
a table then resolves once to a source or sink node carrying its binding identity.
A missing, ambiguous or duplicate declaration fails when the registry is frozen. A
connector whose recorded identity is stale fails when the table is resolved, before any job runs.
A sink accepts typed `Change`s and the planned change mode is checked against the
source's before any job runs.

There is no universal `exactly_once` flag. Source replay, consistent operator state
and sink commit are separate obligations, and each connector documents its own
guarantees. An incompatible job fails rather than silently downgrading delivery.

### Source execution and recovery

The source owns external acquisition, partition/work discovery, record framing,
replay positions and validation of the external input object or log. Its reader
must remain responsive to checkpoint/stop control while data is unavailable or
downstream output is blocked. Acquisition and outstanding native work are bounded.

Source state represents the complete assigned input cut, including any partition
or discovery state needed for deterministic continuation. It is connector-owned,
versioned and size-bounded. The engine captures and routes it through the common
checkpoint protocol without interpreting a file cursor or a Kafka offset map.
A shared `seek(u64)` is not a general source recovery contract.

Capture orders reader state with emitted data and the checkpoint barrier so that
recovery neither skips accepted input nor counts speculative input as accepted.
Connector-local prefetch, decoder buffers and externally acknowledged offsets
must obey that cut. External offset acknowledgements do not replace authoritative
checkpoint state. Restore validates input identity, availability, retention and
codec/configuration compatibility before resuming output.

The initial one-subtask execution model does not require distributed split
assignment or rescaling. It does require recovery state capable of representing
multiple external partitions without changing engine contracts.

### Sink execution and commit

The sink is the Flink sink2 shape (`koral-connector-api`: `Sink`, `SinkWriter`,
`Committer`, `CommitRequest`). Calls are synchronous on the sink's task. The writer
receives one borrowed, typed change per call and owns external encoding, bounded writes,
writer state and delivery mechanics. The planned change mode is validated before
the writer runs, so unsupported retractions or updates cannot become extra appends.

At each checkpoint barrier the runtime flushes the writer and calls `prepare_commit`,
which returns the checkpoint's committables as connector-owned bytes. These are
sent downstream with a per-subtask summary. The committer buffers them by
checkpoint and commits a checkpoint once that checkpoint is durably published. A
checkpoint commits only after every subtask has reported. Retries and
already-committed outcomes make replay idempotent. An `Err` from the committer fails
the attempt. Writer states from `snapshot_state` are handed to a new writer before it
accepts input.

On restore, the committer commits all committables up to the restored checkpoint
before it accepts input. Bounded input commits everything at end of input. Dropping
a writer does not abort a prepared committable: the committer resolves it.

File identities, committed lengths, paths and truncation rules belong to the file
connector's recovery state. Kafka partition offsets, producer identity, transaction
markers and fencing belong to the Kafka connector. None of these belongs in generic
job identity, operator records or runtime drivers.

Connector modes must state their actual guarantees. File flush/truncate replay does
not establish transactional external visibility or host-loss durability. A Kafka
sink's guarantee depends on its actual client, broker and transaction configuration,
which the connector qualifies with its own tests. The support matrix records the
current feasibility limit under
[Kafka client feasibility](docs/support-matrix.md#kafka-client-feasibility).

## 5. Record formats and connector transport

Format codecs are separate from transport, and one external message is not assumed to be
one SQL row. The row-level codec contract is in `koral-table-factory` (Flink's
`DeserializationSchema<RowData>` and `SerializationSchema<RowData>`, byte level):
`RowDataDeserializationSchema` reads one message (`None` for a message with no payload) as at
most one `GenericRowData`, and `RowDataSerializationSchema` writes one row as one message.
A connector registers and discovers format factories for the decoder type `RowDeserializer` and the
encoder type `RowSerializer` (`Arc<dyn …>`), so it names no concrete format. The schemas do not look at
a row's `RowKind`: the connector reads the format's `ChangelogMode`, and the sink's planned change
mode is checked against the source's as in section 4, before any job runs. A format that needs several
rows per message or per-row identity needs a reviewed extension of this contract.

A runtime that must drive a source takes it through `ErasedSource::erased`, which presents the
source as a `Source<Record = Change>` whose split is an `ErasedSplit` and whose enumerator checkpoint is an
`ErasedEnumCheckpoint` (`koral-connector-api::erased_source`). The adapter converts to the connector's own
split and checkpoint types at the boundary (a value that is not the connector's own is a programming error and
panics) and passes everything else through, so the source operator factory and the source coordinator run any
connector's source without a registration. The concrete source remains reachable with the typed provider accessor
(`<dyn ErasedSource>::downcast` and `<dyn SourceProvider>::typed_source`). A source needs `Clone + PartialEq`
splits and a `Send + Sync` enumerator checkpoint to be provided as a `SourceProvider`. `SinkV2Provider` needs no
erasure, because `Sink` is not generic; a sink says it has a committer with `Sink::as_supports_committer`
(Flink's `instanceof SupportsCommitter`), which is `Some` exactly when `create_committer` returns `Some`, so
a planner expands a sink into a writer and a committer before any committer exists. These additions are
additive: a connector implements `Source` with its own types, and a sink with a committer implements the
marker `SupportsCommitter`.

**Change record bridge.** A connector that maps external records to typed changes owns the
mapping from the external position to the change's identity: a `LogicalRowId`, `LogicalChangeId` and
`LogicalOrder` that are pure functions of the record's position (so a replay after recovery gives a record the
identity it had), different for different records, without an invented event clock. The Kafka
connector's mapping is documented in its README and `docs/flink-port.md`; a key-based identity would replace
it inside that connector.

## 6. Operators and state backends

The state SPI in `koral-runtime` follows Flink's keyed and operator state contract: state per key group and namespace, operator list state, timers, and snapshot and restore participation. An operator exception fails the task, which recovers from the last checkpoint, as in Flink. The SQL contract adds scans in SQL value order, snapshot visibility and an atomic write scope across related namespaces; these are SQL contract requirements, not Flink behaviour (ARCHITECTURE.md, runtime decisions).
Operators own keys, namespaces, overlays, indexes and accepted logical mutations.
Backends own physical layout/access, native request costs, admission/refusal and
resource leases. The same operator implementation runs against each adapter.

Specify read-your-writes behavior, snapshot lifetime, scan ordering and continuation,
atomicity across related namespaces, and refusal/cancellation outcomes. State or
output overflow must not silently truncate SQL results, discard members or switch
to RAM. Durable key/value/layout codecs are validated against the bound schema and
feature identity before mutation or restore.

RocksDB handles, column-family choices, native iterators, SST management and tuning
options stay inside the RocksDB adapter. Its configuration is supplied at
composition; operators receive neither those options nor alternate backend SQL.
There is no database per aggregate function. A reference adapter is a conformance
implementation, not an automatic production fallback.

Buffers, snapshots and native tasks retain their leases until actual completion,
even if a caller cancels. Backend request-cost arithmetic belongs at the state
boundary; operators reserve their own overlay/output requirements. Release the
required backend resources before waiting on blocked downstream output. Share one
backend resource owner; do not add a second global execution-admission pool.
Backend budgets are not a whole-process RSS guarantee.

## 7. Aggregate kernels and execution

`koral-aggregate-api` owns definitions, argument/modifier eligibility, result types,
kernel binding, capabilities and durable state-layout requirements. Implementations
own exact NULL, overflow, ordering and empty-input behavior required by SQL.
Standard aggregates share `koral-aggregates`; shared code must preserve those rules.

The contract distinguishes partial merge, verified retract/sliding support,
indexed retained membership and bounded retained-input evaluation. Mergeability
does not imply retraction; a scalar output does not imply fixed-size state.
Eligibility is checked against the actual coerced expression and lifecycle.

Shared aggregate execution owns grouping, TRUE-only FILTER handling, state
application and change publication. Group/window/session operators own their
respective closure/retention lifecycles. Kernels must not schedule jobs, open a
backend, acquire independent commit ownership or publish checkpoints/output.
Common execution must not branch on concrete aggregate names.

An independently registered aggregate must work through the same planner and
execution paths. A new capability is reviewed at the common contract, not hidden
in a function-specific switch or a backend-specific operator copy.

## 8. Planning, feature binding and runtime

SQL parsing/binding owns AST interpretation, scopes, coercions, SQL time lineage
and capability rejection. Feature definitions are supplied through the relevant
contract ports. The planner must not import concrete aggregate, connector or
expression implementations to perform those tasks.

`koral-plan` owns the typed logical/physical plan: schemas, operator bindings, change modes, relevant clock/order provenance and reconstruction codecs. `koral-sql` translates the plan into the executable job graph owned by `koral-runtime` (planned). Bindings identify connector and operator components with their configuration, capability and serializer versions. Restore identity (target): operator state is matched by operator identity (a generated hash, or the user `uid` when set) and by state name and mode. State with no matching operator fails the restore unless `allowNonRestoredState` is set for the job, and a state's serializer version must equal the recorded version; Koral does not migrate state (ARCHITECTURE.md, runtime decisions).
Construction and restore resolve them once against the frozen registry. Runtime
must not reparse SQL, depend on parser AST internals, perform per-row name lookup
or recover a physical plan by importing compiler-private implementation objects.

Expression/rowset reconstruction preserves SQL/JSON AST information, typed arrays,
keys, RETURNING and local correlations. Finite ARRAY/EXISTS/UNNEST/VALUES/set/join
execution uses explicit outer bindings and the serial owner's bounds; it cannot
start a persistent streaming job or invent an event clock. Reuse suitable pinned
DataFusion capabilities rather than implement another local SQL engine.

Capabilities, not component names, determine legal plan combinations. Unknown
bindings, duplicate definitions, inconsistent schema/layout versions and unsupported
physical expressions fail before execution. Unsupported restore is an error, not
permission to reinterpret state under the current implementation.

## 9. Checkpoint coordinator

`koral-runtime` holds the checkpoint coordinator, the subtask checkpoint coordinator and the file-system checkpoint storage, ported from Flink. Target: the coordinator triggers the sources; barriers flow in-band through the operator chain; each operator snapshots at its barrier; the storage publishes the completed checkpoint; and completion is notified to the operators. The committer commits a checkpoint's committables only on `notify_checkpoint_complete`, and a restore commits the restored checkpoint before the writer or reader exists. A linear job at parallelism one will be one stream task (source, operators, writer, committer) inside `koral-runtime`, driven by its mailbox. Today the composition root runs that chain as one task over this coordinator (`crates/koral/src/runner.rs`); moving the task into `koral-runtime` is the target. The coordinator restores from its completed-checkpoint store or from an explicit checkpoint pointer, as Flink does; the durable store is deferred, so today the runner resolves the pointer and the coordinator alone publishes checkpoints. State is discarded only when the publication outcome is known to have failed. There is no worker-leader protocol.

Tasks cannot advance the recovery frontier independently. Source position,
operator state and sink committables must represent the same cut. Bounded-input
completion passes through the final checkpoint and commit, not merely flush and exit.

## 10. Applications, composition and cross-cutting services

The application supplies SQL, schemas, configuration and business policy through
the public engine API. Composition selects validated component factories,
checkpoint storage, resource configuration and operational handles. The CLI is a
thin caller of the same API. Neither application nor CLI owns SQL execution or a
parallel recovery protocol.

Application-specific entity names, enrichment policies and schemas stay outside
the engine. Typed scalar extensions declare volatility and evaluation/replay
constraints; they cannot replace native aggregates, retained relations or MERGE
with opaque application state machines.

Configuration is immutable during a bound attempt. Metrics/logging expose stable
component identities and failures without selecting algorithms, determining
correctness or leaking credentials/recovery secrets. Operational handles are
injected through narrow contexts; they do not justify new global registries,
service-locator APIs or a crate per helper.

Failures carry a cause, and runtime reacts to typed classes, never message parsing.
Sink errors are plain `SinkError` values and fail the attempt. Error text must not
contain credentials.

## 11. Required proof of the boundaries

The following are implementation acceptance requirements, not existing tests:

| Boundary | Required conformance evidence |
|---|---|
| Connectors | Sink conformance (`crates/connector-conformance`) and ported Flink operator tests (`crates/runtime/tests`); a second, materially different connector is added with the first real ones |
| State | Same operator and independent expected results across reference/RocksDB; atomicity, ordered scan/snapshot behavior, refusal and cancellation ownership |
| Aggregates | Independently registered aggregate with a different state/lifecycle requirement; exact types/NULL/order/overflow and restore, no core name switch |
| Plans/expressions | Bind/encode/reconstruct and restore through shared ports without importing compiler/feature implementations; unsupported capabilities fail before processing |
| Application/CLI | Same public job API; caller-supplied schemas/policy remain external and no SQL/recovery logic is duplicated in the CLI |

Independent test implementations prove interface isolation; they do not qualify
production delivery. File, actual Kafka/broker transactions, RocksDB/native resource
behavior and storage durability each need real implementation/fault evidence before
their guarantees are claimed. Shared-implementation comparisons alone are not an
independent oracle for SQL values or changes. State larger than RAM needs actual
qualification, not a configured cache limit.

Structural checks must enforce allowed local roles/declarations and the actual
resolved dependency graph across workspace features and targets, including native
and test-only leakage. Do not recursively audit hypothetical unused external
feature combinations as a substitute for checking the build being shipped.
Reaudit when dependency/feature selection changes. Standalone contract/kernel tests
must not acquire RocksDB/Kafka/UI through their production closure, except for the
named Kafka connector allowance in `scripts/architecture-policy.json`.

No production boundary is accepted merely because the first connector or backend
works. Its documented obligations and substitution evidence must exist before
relying on it for the engine's architecture. Common-contract changes require owner
approval and matching documentation/conformance updates in the same change.

## 12. Reference interfaces

### Executable connector surface

The Rust reference is the public code and Rustdoc in:

- `crates/types/src/lib.rs`: checked schemas and changes, logical identity, clock and
  order vocabulary, and owned row leases.
- `crates/connector-api/src/sink.rs`: the sink port in Flink sink2 shape (`Sink`,
  `SinkWriter`, `Committer`, `CommitRequest`). It is synchronous, takes borrowed
  `Change`s, and uses connector-owned bytes for committables and writer states.
  Errors are `SinkError` and fail the attempt.
- `crates/connector-api`: the source contracts in `source.rs`, input status in
  `io.rs`, event-time contracts in `eventtime.rs`, the clock contract in
  `util.rs`, and the sink port above. Their upstream mapping is in each file
  header.
- `crates/connector-base`: ports of Flink's bounded handover, split fetcher and
  source reader base.
- `crates/runtime`: ports of Flink's sink writer operator, committer operator,
  committable collector, reader-side source output and executor notifier. See its
  README for what is not ported.
- `crates/table-factory`: the table factory, source/sink declaration and format interfaces, the connector-neutral
  row schemas (`connector/format.rs`) and the typed source accessor (`connector/source.rs`).
- `crates/connector-kafka` `table`: the Kafka table factory and the Change record bridge.
- `crates/connector-conformance`: an in-memory transactional sink exercised through
  the public sink traits. It qualifies the interface, not production delivery.

### Primary-source comparisons

The Flink source/sink infrastructure is now the reference for a focused Rust port
as specified in `ARCHITECTURE.md`, not a Java dependency or a port of its core
engine. Preserve upstream responsibilities and test scenarios while adapting at
Koral's typed-value, resource and checkpoint-authority boundaries. The links below
also record earlier primary-source comparisons; neither source inspection nor
ported unit tests prove Koral's external delivery guarantees. Koral's SQL and
architecture remain authoritative.

- **Flink 2.1.0 Source API:** [Source](https://github.com/apache/flink/blob/release-2.1.0/flink-core/src/main/java/org/apache/flink/api/connector/source/Source.java)
  separates reader/enumerator construction, boundedness and versioned state
  serializers. [SourceReader](https://github.com/apache/flink/blob/release-2.1.0/flink-core/src/main/java/org/apache/flink/api/connector/source/SourceReader.java)
  separates availability from bounded completion and exposes snapshot/close/control
  obligations. The lesson is connector-owned partition/recovery state and explicit
  runtime participation, not a requirement to copy Flink's distributed topology.
- **Flink 2.1.0 Sink API:** [Sink](https://github.com/apache/flink/blob/release-2.1.0/flink-core/src/main/java/org/apache/flink/api/connector/sink2/Sink.java),
  [SupportsWriterState](https://github.com/apache/flink/blob/release-2.1.0/flink-core/src/main/java/org/apache/flink/api/connector/sink2/SupportsWriterState.java)
  and [SupportsCommitter](https://github.com/apache/flink/blob/release-2.1.0/flink-core/src/main/java/org/apache/flink/api/connector/sink2/SupportsCommitter.java)
  distinguish writing, recoverable writer state and serialized committables.
  [Committer](https://github.com/apache/flink/blob/release-2.1.0/flink-core/src/main/java/org/apache/flink/api/connector/sink2/Committer.java)
  explicitly requires retry-safe commit and already-committed handling.
- **Arroyo connector/operator interfaces**, revision
  `d85f70e2453d1dd5a1ef9c4f793ef3774a3fcd76`:
  [Connector](https://github.com/ArroyoSystems/arroyo/blob/d85f70e2453d1dd5a1ef9c4f793ef3774a3fcd76/crates/arroyo-operator/src/connector.rs)
  separates configuration/schema binding and operator construction;
  [SourceOperator / ArrowOperator](https://github.com/ArroyoSystems/arroyo/blob/d85f70e2453d1dd5a1ef9c4f793ef3774a3fcd76/crates/arroyo-operator/src/operator.rs)
  expose execution, checkpoint and commit hooks. Its
  [Kafka source](https://github.com/ArroyoSystems/arroyo/blob/d85f70e2453d1dd5a1ef9c4f793ef3774a3fcd76/crates/arroyo-connectors/src/kafka/source/mod.rs)
  owns partition/offset recovery state. Koral retains these responsibility
  separations without copying the management platform or broad concrete context
  dependencies. Hooks or consistency labels alone do not establish crash-safe
  external commit recovery.
