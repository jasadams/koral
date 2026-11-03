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
| Connector discovery, configuration, schema and capabilities | `koral-connector-api` | Each connector owns its definition; composition registers it |
| Source/sink execution and operator lifecycle | `koral-operator-api` | Connectors/operators implement; runtime drives |
| Record format binding and codecs | Modules in `koral-connector-api`, using shared types | Format implementations; composed into connectors |
| Operators and working-state backend | `koral-state-api` | Operators own logical mutations; backend owns physical access |
| Aggregate definitions and kernels | `koral-aggregate-api` | Aggregate implementations; shared aggregate execution |
| Planner/runtime and feature binding | `koral-plan`, with definition ports in the relevant APIs | SQL binds; composition supplies implementations; runtime executes |
| Native expressions and finite local queries | Expression/rowset binding and reconstruction ports in `koral-plan` | Expression features and `koral-local-query` |
| Checkpoint coordinator and participants | Protocol/envelopes in `koral-checkpoint`; lifecycle ports in operator/state APIs | Runtime coordinator, source, sink, operator and backend participants |
| Checkpoint publication and artifact storage | Storage ports in `koral-checkpoint` | Storage adapters implement; coordinator authorizes publication |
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
7. **Persistence:** captured state, codec/version identity, compatibility and fencing.
8. **Conformance:** independent expectations, substitution and relevant real faults.

These obligations apply from the first implementation, including when only one
production implementation is linked. A file-shaped interface is not an acceptable
temporary production contract. Rust signatures and layouts must realize these
obligations; this document does not prescribe an unimplemented ABI.

## 3. Shared values and execution control

The data boundary carries typed schemas/batches and declared change semantics,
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

Runtime owns scheduling, row-based backpressure, barrier alignment and attempt
supervision. Operators own SQL lifecycle and mutation semantics. Narrow execution
contexts expose only the needed state, output, clock/control, resource and metric
ports, not concrete workers, connectors or a universal service locator.

An accepted mutation, its output and progress must be associated consistently.
Deterministic refusal must not leave a partially accepted logical change. A
failure after effects may have occurred must stop/poison the attempt; callers
cannot retry against dirty state or publish a checkpoint of an uncertain cut.
Replay resumes through the recovery protocol, not a catch-and-continue loop.

## 4. Connectors and the engine

### Binding and capabilities

Each connector definition owns configuration parsing/validation, external schema
mapping, declared metadata fields and source/sink construction. Binding returns
validated neutral descriptors and factories, not native clients or a file-only
job structure. Composition resolves stable component identities and freezes
bindings before execution. Planning rejects incompatible capabilities before
processing or producing externally visible data.

Capabilities must distinguish at least:

- Bounded/unbounded input, replay support and external retention assumptions.
- Append, keyed upsert and retract/replace change support, including key requirements.
- Event-time/progress metadata and preservation of change/trigger identity.
- Checkpoint participation, recoverable writer state and recoverable external commit.
- External visibility, durability scope, fencing and required external configuration.

There is no universal `exactly_once` flag. Source replay, consistent operator state,
sink visibility and recovery after an ambiguous external commit are separate
obligations. Runtime may branch on a validated protocol capability, never on a
connector name. An incompatible job fails rather than silently downgrading delivery.

Definitions describe deterministic, bounded complete offered profiles for the
validated configuration and relevant schema before acquisition or client creation.
Generic job requirements select among those combinations using explicit semantics,
not numeric enum order or independent-flag cross-products. Public selections are
immutable and identify their definition, exact config, schema and complete profile;
binding rechecks fresh offerings and explicitly supplied external prerequisites.
Describing or selecting a profile never asserts those prerequisites are satisfied.

The definition owns its configuration schema and recovery projection. Configuration
provenance includes the connector identity and projection policy; a caller cannot
declare additional ignored fields and pass that configuration to the definition.
All fields affect durable compatibility unless the connector explicitly declares
them operational. Exact attempt configuration and binding fingerprints remain
distinct, frozen construction identities. Recovery compatibility includes semantic
configuration, input identity, schema/metadata, format, layout/version, changes,
delivery profile and prerequisite semantics. Declared-compatible credential/tuning
rotation may restore the same captured state and resolve historical committables,
but must not allow an old exact attempt fingerprint into a new factory. Selected
non-cloneable permits, live authority/leases, actor claims and fencing still apply.
The coordinator neither parses configuration keys nor interprets physical positions.

Identity codec **v2** is an explicit preproduction reset of the former Debug-based
config/schema/profile fingerprints, not a production recovery migration promise.
No Debug/Display representation is a transitive identity input. Domain-tagged
policy, exact config, recovery config, exact binding, recovery binding and Arrow
schema encodings use explicit discriminants, little-endian fixed-width numbers,
u128 component/field IDs, raw 32-byte digests, u64 counts/UTF-8 byte lengths, and
distinct optional-presence tags. Config fields, config values, metadata maps and
prerequisites are named sets encoded in name order; duplicate names reject.
Schema fields, struct children and composite-key IDs retain meaningful sequence
order. Every source/sink profile field and prerequisite value participates.
The supported Arrow vocabulary has exhaustive typed tags/parameters/child fields
in `crates/types/src/schema_identity.rs`; unsupported physical encodings still
refuse. Independent byte/digest vectors pin this codec separately from diagnostic
formatting. New meaning requires a new identity codec version/domain, not reusing v2.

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

### Sink execution, preparation and commit

The sink accepts the planned typed change mode and owns external encoding,
bounded writes, writer state and delivery mechanics. Unsupported retractions or
updates cannot become extra appends. A successful write, flush, checkpoint prepare,
durable publication and externally visible commit are distinct events.

Writer capture and external commit material are separate concepts. A commit-capable
sink prepares bounded, versioned material sufficient for a new process to resolve
the external effect. Only the coordinator's durable authorization permits commit.
Retries of an authorized commit must distinguish already committed, retryable and
fatal/unknown outcomes without creating duplicate logical effects. Completion is
acknowledged; a lost acknowledgement must be recoverable.

Restore resolves published pending commits before admitting new sink work as the
protocol requires. Unpublished preparations are aborted/reclaimed only when their
lack of authorization is established. Dropping a process-local writer must not
abort a published pending transaction. Close is not implicit commit authorization.

File identities, committed lengths, prefix digests, paths and truncation rules
belong to the file connector's recovery state. Kafka partition offsets, producer
identity, transaction markers, native prepare/resume calls and fencing belong to
the Kafka connector. Neither representation belongs in generic job identity,
checkpoint-frontier fields, operator records or coordinator algorithms.

Connector modes must state their actual guarantees. File flush/truncate replay
does not establish transactional external visibility or host-loss durability.
Kafka guarantees depend on actual broker/client configuration and recoverable
transaction support, not a successful producer flush.

A Kafka implementation may advertise recoverable commitment only when a pinned
client/broker combination can preserve and resolve an authorized pending
transaction from bounded connector-owned material in a new process without row
replay. Same-process retry and broker protocol availability do not establish that
capability. Preparation completeness, stale-owner exclusion, transaction lifetime
and retained terminal evidence require their own qualification. Reusing an old
producer ID/epoch alone does not exclude another holder of that same session.
Published pending output cannot be abandoned to accommodate an unsupported client.
Private client APIs or patches require owner approval, maintenance ownership and
version-specific fault tests. The current client feasibility limit is recorded in
[the support matrix](docs/support-matrix.md#kafka-client-feasibility).

## 5. Record formats and connector transport

Byte decoding/encoding is separate from external acquisition and delivery where
reuse is meaningful. A JSON/CSV/Arrow codec must not need a Kafka client; a Kafka
reader must not dictate SQL NULL/type semantics. Format bindings describe schema,
field/metadata mapping, framing compatibility and bounded incremental processing.
Missing fields, explicit NULL, malformed records and numeric conversion have
explicit mappings consistent with SQL, not hidden connector defaults.

The connector retains ownership of transport positions and checkpointing. It must
capture or drain in-flight framing/decoder state consistently; one external
message must not be assumed to equal one SQL row. A codec cannot independently
acknowledge input, advance the source checkpoint or commit sink output.

SQL/JSON expressions remain native expression features, not transport decoders.
Format abstraction does not require a crate for every encoding or a generic
serialization framework. Use focused modules until a separate boundary is justified.

## 6. Operators and state backends

`koral-state-api` defines bounded point/batch access, atomic write scopes,
ordered scans/cursors, snapshot visibility and capture/restore participation.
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

`koral-plan` owns the typed logical/physical boundary: schemas, graph and operator
bindings, change modes, relevant clock/order provenance and reconstruction codecs.
Bindings identify component, configuration, capability and state-layout versions.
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

## 9. Checkpoint coordinator and participants

`koral-checkpoint` owns shared checkpoint identities, participant envelopes,
publication/fencing rules and commit decisions. Operator/state APIs carry the
participant lifecycle ports. Runtime owns one coordinator driving this protocol;
participants own the meaning of their captured state and implementation-specific
recovery material.

A participant envelope identifies job, checkpoint, component instance/type,
codec/layout version and bounded integrity-checked state or artifact references.
The engine validates the envelope and compatibility fingerprint. The registered
participant validates and interprets its payload. Opaque-to-the-coordinator does
not mean unbounded, unversioned, unchecked or executable arbitrary application state.
Live handles, transactions and leases are not serialized as recovery descriptors.

The required lifecycle is:

1. Establish durable job identity, exclusive ownership/fencing and a fresh attempt;
   resolve only an authoritative published frontier and validate all bindings.
2. Restore state and participant recovery material from that frontier. Resolve
   authorized pending external commits before readiness/new work as required.
3. At the barrier, align the graph and establish a consistent accepted-input cut.
   Quiesce or capture in-flight work according to each participant's declared protocol.
4. Complete operator/backend captures, source recovery state and sink preparation.
   Finish required artifact durability before reporting readiness for publication.
5. Durably publish the frontier and commit authorization through the storage port.
   Publication uncertainty stops the attempt; it must not guess rollback or continue.
6. Resolve authorized sink commits and acknowledgements. Retain all recovery data
   needed for retries; reclaim only after publication/reference/commit rules permit.

Participants cannot advance the job's recovery frontier independently. Source
position, operator state, scheduled progress work and sink recovery must represent
the same cut. Capture success alone is not publication; publication is not proof
that all external commits have acknowledged completion.

Repeated notifications, cancellation, lost acknowledgement, crash between every
phase and stale-attempt callbacks must have defined outcomes. There is no implicit
abort of a published preparation and no fallback to an abandoned local WAL or an
unpublished snapshot. Bounded-input completion and orderly shutdown must pass
through the required checkpoint/commit completion path, not merely flush and exit.

This protocol supports the approved single-process/fixed-owner deployment. It does
not add distributed scheduling/rescaling or a second recovery authority. The local
bootstrap persistence sequence still needs its own crash-safe design and tests.

## 10. Checkpoint protocol and artifact storage

Checkpoint storage is not a SQL source/sink connector or the working-state API.
Its `koral-checkpoint` ports cover bounded artifact transfer/read, integrity,
publication with conditional/fenced updates, authoritative selection and safe
reference-based retention. The implementation maps logical job/checkpoint/artifact
identities to filesystem objects or object-store keys.

Specify what an acknowledgement makes durable, overwrite/conditional-write
semantics, incomplete upload handling, reference ownership and ambiguous outcomes.
Do not assume atomic filesystem rename, directory sync, shared SST hardlinks or
local paths in generic publication code. A filesystem adapter owns those mechanics;
an object-store adapter owns its actual conditional-update/durability mechanisms.
An adapter unable to satisfy the protocol must reject the requested deployment.

Captured working state and stored checkpoint artifacts have separate lifetimes.
Live resource leases must survive capture/upload as needed; serialized descriptors
must not retain a live database. Garbage collection cannot delete an artifact still
needed by a selected/potentially published frontier, a live capture or an unresolved
authorized sink commit. An uncertain publication is not proof that either version
is unreferenced.

## 11. Applications, composition and cross-cutting services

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

Diagnostic context is separate from machine classification: refusal remains
no-effect, possible effects still poison the attempt, and cancellation, retryable,
fatal and commit-resolution outcomes remain explicit. Runtime uses typed class/code
accessors, never message parsing. A diagnostic identifies component, operation and
cause with at most 256 bytes of reviewed static connector-authored detail; oversize
or control-containing detail refuses deterministically. Raw native error objects,
dynamic client strings and source-error chains do not cross the boundary. Connector
authors must keep even static detail free of secrets: this is not automatic secret
recognition. `Invalid` can carry optional context on synchronous binding/discovery/
factory ports without allocating ordinary low-level validation errors. Asynchronous
attempt/refusal/resolution ports preserve the same safe context and typed classes.
Retryable attempt diagnostics describe known no-effect operational failures, not
permission to resubmit accepted mutation input after uncertain or partial effects.

## 12. Required proof of the boundaries

The following are implementation acceptance requirements, not existing tests:

| Boundary | Required conformance evidence |
|---|---|
| Connectors | A file reader and a materially different multi-partition source use the same execution/recovery ports without engine edits; a transactional sink proves prepare/commit/restore is not file flush/truncate |
| Formats | Same format behavior over different transports; fragmented and multi-row messages, exact field/NULL mappings, bounded buffers and consistent capture |
| State | Same operator and independent expected results across reference/RocksDB; atomicity, ordered scan/snapshot behavior, refusal and cancellation ownership |
| Aggregates | Independently registered aggregate with a different state/lifecycle requirement; exact types/NULL/order/overflow and restore, no core name switch |
| Plans/expressions | Bind/encode/reconstruct and restore through shared ports without importing compiler/feature implementations; unsupported capabilities fail before processing |
| Checkpoints | Same coordinator with different source/writer recovery payloads; crash at every publication/commit boundary, repeated commit, lost acknowledgement, stale fencing and fresh-process restore |
| Artifact storage | Same protocol expectations across storage adapters with different physical publication mechanisms; incomplete writes, conditional conflicts, ambiguous publication and retention |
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
must not acquire RocksDB/Kafka/UI through their production closure.

No production boundary is accepted merely because the first connector or backend
works. Its documented obligations and substitution evidence must exist before
relying on it for the engine's architecture. Common-contract changes require owner
approval and matching documentation/conformance updates in the same change.

## 13. Reference interfaces

### Executable connector surface

The concrete Rust reference is the public code and Rustdoc in:

- `crates/types/src/lib.rs`: immutable checked schemas/changes, distinct logical
  identity/clock/order vocabulary, bounded validation and owned row leases. Each
  old/new `RowImage` preserves its own contribution clock/order separately from
  the accepted change's trigger clock/order. Schema construction validates Arrow
  time-unit and map-entry metadata. Change validation checks visible Decimal128/256
  precision, including nested values, without treating masked child bytes as SQL values.
- `crates/checkpoint/src/lib.rs`: type-distinct source/writer/committer-material
  envelopes, bounded wire validation, fenced storage/decision ports and private
  publication/commit/abandonment/epoch-release evidence. `ParticipantRecord` contains
  actual typed recovery envelopes; `Publication` contains complete committables,
  not only their digests. Its bounded encode/decode round-trip is the durable manifest.
- `crates/operator-api/src/lib.rs`: source reader, sink writer and committer ports.
  Submission transfers owned input once; Busy/refusal returns unchanged input.
  Polling never retains a Rust borrow. Pending output consumes no borrowed row
  credit; returned data carries its lease. Controls/cancellation remain independent
  of data credit. A captured source barrier is sequenced after accepted output,
  not delivered ahead of blocked rows by its out-of-band notice. Capture failure
  poisons the cut. Prepared writers require explicit validated epoch release.
  Accepted operations remain accounted for through bounded completion delivery;
  a fatal outcome latches before further admission, not only when a notice is read.
  Wakers are scoped to the particular participant/operation. Control queues and
   retired-ticket tracking are bounded; admission refuses/backpressures rather than
   growing with stream lifetime. Outstanding tickets are tracked separately from
   completed retirement. Pending work, completions and close accounting use the
   exact actor identity (owner, component, role and instance), not a shared owner
   slot. Failure and close latch independently; late failure cannot undo close.
   Cancellation remains unrefusable.
   Source output has its own actor-local notification registration, separate from
   notices and transport availability. Resume and capture release wake an output
   task blocked by control even if input was already available. Pending polls do
   not self-wake repeatedly while awaiting transport or row credit.
- `crates/connector-api/src/lib.rs`: deterministic immutable config/schema/profile
  binding, explicit frozen connector registration, factories and incremental format
  ports. Config provenance and fingerprints cannot be replaced through public fields.
  Profiles declare inline-only versus artifact-capable restore; unsupported legal
  envelope forms return errors, never panic. Format admission/chunk bounds apply
  before allocation or external effects; accepted writes retain ownership through
   physical encoding continuation and actual completion.

The serialized driver in `crates/runtime/src/committer.rs` consumes complete
authorized publication/recovery material through these existing ports. It orders
checkpoint obligations, bounds retained inventory and retries, and transfers
successful material to the coordinator's durable-acknowledgement owner. It does
not provide a task supervisor, physical checkpoint store, bootstrap or job
coordinator, and a successful local result cannot grant writer epoch release.
Its two independent fake committers qualify driver behavior, not native delivery.

Committers reconstruct from committables rather than live writers. Store adapters
are trusted to attest durable conditional/fenced publication; private Rust tokens
do not prove storage durability. `Decisions` validates receipts against the submitted
manifest, predecessor and owner before issuing evidence. An ambiguous decision
poisons that decision client. `StoreRequest::Recover { owner, bounds }` selects the
authoritative frontier without a local checkpoint ID. `Decision::Recovered` returns
its full participant envelopes and all outstanding historical committables with
fresh fenced authorizations, durable acknowledgements and non-cloneable
`RestorePermit`s for selected participants. Bounds must cause
refusal, never omission of obligations. `Resolve` of a retained known publication
can authorize commit resolution but is not proof of the selected restore frontier.
Historical capture attempts remain distinct from current execution fences.

`WriterRecovery::prepared` seals the required commit-key set into the writer
envelope's integrity identity. Publication validates exactly that set against its
complete materials; omission/substitution cannot preserve a valid prepared capture.
`EpochRelease` requires that published capture and acknowledgements of its commit
materials. Restore consumes a participant permit against a trusted live
`RestoreAuthority`, which atomically checks the current fenced owner, selected
checkpoint, manifest and participant digest and claims one bootstrap per
owner/component/role. A cached publication proof or epoch release is not restore
authority. A retained non-cloneable `RestoreLease` is revalidated immediately
before destructive reconciliation, including deferred pending-commit recovery.
Factories also enforce one construction per owner/component/role across rebound
factory handles; restarting a dropped or closed actor requires a fresh attempt.
Restored pending
writer state cannot report readiness or accept new work before this gate and
reconciliation of its component-owned unpublished tail. Graceful close and cancellation are separate operations;
neither commits nor abandons output. Source bounded End still requires final
capture/publication/commit completion. Unpublished abandonment needs a durable
fenced decision mutually exclusive with authorization by preparation identity,
including when supplied payload digests differ.

Synchronous storage submission ambiguity/fatal failure poisons `Decisions` just
like an asynchronous result. Committers validate their private token structure,
known preparation and exact stored fingerprint before accepting Commit or Abandon;
legal artifact envelopes unsupported by a model return errors rather than panic.
Source restore checks captured decoder bytes against the bounded consumed transport
suffix; live codec failures poison and wake the notice task without output or
progress advancement. Simulated store reclamation prevalidates retained manifests
and fails closed on corruption instead of treating undecodable obligations as garbage.

Abandonment retries require the same verified external identity and private token,
not absence of an active preparation. Both models retain terminal evidence across
lost notifications and cold reconstruction. `CommitResolution::Committed` and
`AlreadyCommitted` describe success of the requested `Resolution`; for Abandon
they mean abandoned/already abandoned, never committed rows or an unknown token.
The test models cap their entire external preparation/terminal inventory at 32
entries for the storage lifetime. New preparation refuses with `Invalid::Bounds`
before acceptance or effects when full; existing authorized retries remain valid.
There is no evidence eviction or model GC for this inventory: no protocol currently
proves it safe to retire abandonment retry evidence. This finite model bound is
not a production connector retention policy or an unbounded-stream qualification.

`crates/connector-conformance/tests/contracts.rs` drives independently implemented
FILEMODEL and KAFKAMODEL through those public ports. Their simulated persistent
external state outlives recreated participant and decision instances. The simulated
checkpoint store persists serialized manifests; cold-bootstrap tests discard all
coordinator-local IDs, envelopes and proofs. Historical pending manifests remain
referenced across frontier advancement until acknowledged; safe reclamation does
not erase the compact exclusive decision. FILEMODEL's
recoverable marker acknowledges nontransactional output; it is not a transaction
visibility guarantee. KAFKAMODEL models transaction preparation/resolution/fencing,
not an actual client/broker qualification. The driver is test code, not the runtime
coordinator. Artifact envelopes validate references/bounds, not physical artifact
storage durability. No SQL execution or application state machine is implemented.

The independent SNAPSHOTMODEL (`support/snapshot.rs`) additionally proves public-only
connector authoring with immutable token-addressed typed pages and a bounded
nontransactional `Commitment::None` sink. Its recovery representation is a snapshot
identity and opaque continuation token, not either existing model's position format.
`support/public_driver.rs` knows only public contracts; `support/authoring.rs` supplies
registration, caller configuration/schema/requirements, independent prerequisite
evidence, transport callbacks and expected values. All three models use identical
selection/binding/execution and authoritative nonempty-cut restore paths. The third
sink refuses committer construction and unsupported capture/preparation explicitly.
This proves interface isolation, not production I/O, snapshot durability or a runtime.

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
