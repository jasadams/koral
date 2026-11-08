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

Names identify intended packages; create them when real implementations land.
The table lists allowed direct internal dependencies. Transitive dependencies,
build/dev edges, target-specific dependencies and optional features also require
validation. No production dependency closure may include test support.

| Package or role | Responsibility | Allowed internal dependencies |
|---|---|---|
| `koral-types` | IDs, schemas, batch/change/time/control vocabulary | None |
| `koral-plan` | Typed graph, bindings, native expression/rowset registration ports, shared physical codecs/readers | types, connector-api, table-factory |
| `koral-state-api` | Owned bounded state access, snapshots, write scopes, resource/capture contracts | types |
| `koral-connector-api` | Connector contracts: Flink sink2 traits, source API, event time and clock | types |
| `koral-table-factory` | Flink table factory, source/sink declaration and format interfaces, with an explicit factory registry | types, connector-api |
| `koral-aggregate-api` | Function definitions, eligibility, kernel/state contracts | types, plan, state-api |
| `koral-sql` | SQL parsing, name/type/correlation binding, lowering and capability validation | types, plan, connector-api, table-factory, aggregate-api (once it exists) |
| `koral-runtime` | Scheduling, row queues, supervision, control and one checkpoint coordinator module | types, plan, connector-api, state-api |
| `koral-connector-base` | Ported shared reader/fetcher handover and connector execution machinery | connector-api and types; never runtime or concrete connectors |
| `koral-aggregate-execution` | Shared scalar/indexed/bounded-replay aggregation machinery | types, plan, aggregate-api, state-api |
| `koral-local-query` | Bounded finite execution over explicit event/stored-value bindings | types, plan |
| Standard aggregates or justified specialist aggregate crate | Its functions, eligibility, kernels and durable member layout | aggregate-api, types, plan, state-api |
| Operator family | Group/window/session/join/state-table lifecycle | connector-api, types, plan, state-api, aggregate-api, aggregate-execution, local-query |
| Native expression/rowset feature | SQL/JSON, regex, arrays or typed rowsets | types, plan |
| Connector implementation | Selected source/sink and external client details | connector-base, connector-api and types |
| Reusable format implementation | Encoding/decoding without transport or delivery ownership | types |
| State adapter | Physical working state and capture/restore adapter | state-api, types |
| `koral` | Composition-root library, CLI and job bootstrap | Selected contracts, core libraries and implementations |
| Conformance support | Reusable tests and reference expectations | Explicit test dependencies; never a production dependency |

External Arrow/DataFusion/parser dependencies belong where genuinely used.
Cross-feature reuse requires a specifically reviewed narrow support interface;
it is not permission to import a peer's private implementation or create cycles.
No IDs/errors/registries/factories/CLI-helper crates by default.

Source/sink execution interfaces live below connector discovery/binding. Shared
physical codecs/readers live below planner and runtime, avoiding worker-to-planner
implementation dependencies. Concrete native clients stay in their adapters.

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

The connection infrastructure is a focused Rust port of Apache Flink's source/sink
execution infrastructure, pinned at `c48b1f1746dfd8d38858fd35468f5ab90797513d`.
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

Koral's core engine remains independent: its values, SQL, graph execution and
clocks govern integration. Do not port Flink's
planner, general operators, state backends, job-wide checkpoint implementation,
distributed scheduler, RPC/deployment machinery, rescaling or legacy compatibility.
Flink's checkpoint-completion notification drives sink commits: the committer commits
a checkpoint's committables once that checkpoint is durably published, and a commit
never selects a recovery frontier. Shared-interface changes still require explicit
owner approval and conformance. The sink contract follows Flink sink2; any extra
check needs its own justification.
Initial concrete implementation crates are `koral-connector-file` and
`koral-connector-kafka`. Each implements Flink's source and sink interfaces.

Sources own bounded acquisition, replay position, batch/time metadata, consistent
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
backend resource owner. Do not use mutable global query configuration. Preserve
row-based queue backpressure; no extra global execution-admission pool.

Point/batch reads, atomic writes, ordered scans, cursors, snapshots and native
work retain their exact visibility and resource ownership. Keep backend request
cost calculations at the state boundary rather than duplicate native buffer
arithmetic in SQL operators. Operators own their overlay/output requirements.
Backend budgets do not imply a whole-process RSS limit.

Native tasks retain permits through completion even if callers cancel. No
untracked task may write after its operation is considered finished. Preserve
release-before-blocked-output boundaries to prevent resource deadlock.

Use one worker-leader publication protocol, driven locally by a runtime
coordinator. The checkpoint library contains pure shared protocol/storage
contracts, never concrete runtime, connector or backend implementations. Serialized
artifact descriptors are separate from live captures/DB references/resource leases.

The runner owns durable job identity and generation, exclusive job ownership,
selected published-frontier resolution, fresh attempts, complete namespace/restore
fingerprint checks, readiness, supervision, barrier alignment, capture completion,
publication, sink checkpoint completion notifications, retention and shutdown.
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
and a policy update, not an inline bypass.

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
links it, and the CSV format, as ordinary dependencies and carries the same three names, because it
selects the implementations; no other package may, and the connector may not import the runtime. The connector takes `koral-table-factory`
(its table factory and the connector-neutral row schemas) and `arrow-array`/`arrow-schema`
(the ChangeBatch bridge) as ordinary dependencies, and a record format (`koral-format-csv`) only as a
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
