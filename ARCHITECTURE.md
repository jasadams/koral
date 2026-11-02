# Koral architecture

This is the approved target architecture. Implementation status is tracked only
in [the support matrix](docs/support-matrix.md); this document does not claim
that the described components already exist.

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

Use Rust workspace crates statically linked into one program, with one crate per
cohesive responsibility, not per SQL function. Connectors, operator families and
state adapters own their crates. Separate specialist aggregate crates only when
independent state, dependencies or evolution justify the boundary. Use internal
modules and helpers within cohesive implementations; do not create crates for
trivial helpers or empty future capabilities.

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
| `koral-plan` | Typed graph, bindings, native expression/rowset registration ports, shared physical codecs/readers | types |
| `koral-checkpoint` | Shared DTOs, storage ports, publication/fencing/restore/commit-decision logic | types |
| `koral-state-api` | Owned bounded state access, snapshots, write scopes, resource/capture contracts | types, checkpoint |
| `koral-operator-api` | Operator/source/sink execution interfaces and narrow contexts | types, plan, checkpoint, state-api |
| `koral-aggregate-api` | Function definitions, eligibility, kernel/state contracts | types, plan, state-api |
| `koral-connector-api` | Configuration/schema binding, capabilities, factories | types, checkpoint, operator-api |
| `koral-sql` | SQL parsing, name/type/correlation binding, lowering and capability validation | types, plan, operator-api, aggregate-api, connector-api |
| `koral-runtime` | Scheduling, row queues, supervision, control and one checkpoint coordinator module | types, plan, checkpoint, operator-api, state-api |
| `koral-aggregate-execution` | Shared scalar/indexed/bounded-replay aggregation machinery | types, plan, aggregate-api, state-api |
| `koral-local-query` | Bounded finite execution over explicit event/stored-value bindings | types, plan |
| Aggregate implementation | Its cohesive functions, eligibility, kernels and durable member layout | aggregate-api, types, plan, state-api |
| Operator family | Group/window/session/join/state-table lifecycle | operator-api, types, plan, checkpoint, state-api, aggregate-api, aggregate-execution, local-query |
| Native expression/rowset feature | SQL/JSON, regex, arrays or typed rowsets | types, plan |
| Connector implementation | Selected source/sink and external client details | connector-api and its inward contracts |
| State adapter | Physical working state and capture/restore adapter | state-api, checkpoint, types |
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

`koral-aggregates` owns standard COUNT, SUM, AVG and MIN/MAX in internal modules
with shared helpers. Do not split these into per-function crates or create empty
count/sum packages. The shared `koral-aggregate-api` contracts and
`koral-aggregate-execution` machinery remain separate inward responsibilities.
Specialist implementations such as collections, selectors or top-k warrant their
own crates only when independent state, dependencies or evolution justify it;
a new SQL name alone does not. There are no expanding `basic`, `advanced` or
`misc` feature dumping grounds, including within `koral-aggregates`.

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

Normal extension work changes the owning crate, registration and tests. A genuinely
new semantic capability needs a reviewed contract change, not a new central
function-name switch or backend-specific SQL branch.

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

Initial implementation crates are `koral-connector-file` and
`koral-connector-kafka`. Each supplies definition/schema/config binding and
factories producing the common source/sink interfaces.

Sources own bounded acquisition, replay position, batch/time metadata, consistent
offset/barrier ordering, pause/stop responsiveness and restore. Sinks own bounded
external writes, supported changelog input, epoch preparation, opaque bounded
recovery data, authorized commit, abort/recovery and completion acknowledgement.

Negotiate source replay assumptions, append/upsert/retract support, checkpoint
participation, external transactional visibility, recoverable commitment and
durability prerequisites separately. There is no universal exactly-once flag.

Kafka recovery uses source offsets in authoritative checkpoint state. Sink
recovery preserves compact producer identity, markers, fencing and required
native prepare/resume support. A published pending transaction must not be
aborted merely because its process-local handle is dropped.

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
publication, authorized sink commit/acknowledgement, retention and shutdown.
Restored pending commits gate new sink work and ticks as required.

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

The executable policy below enforces classified roles, direct/production
transitive edges, build/dev/feature/target declarations, test-only closures,
no external donor path dependencies and no implementation/native leakage into
core. Negative fixtures must prove forbidden graphs fail. Exceptions require
review and a policy update, not an inline bypass.

Contract/pure-kernel surfaces forbid unsafe code. Native FFI is narrowly owned
and reviewed. Dependencies and required patches are pinned; avoid duplicate
Arrow/DataFusion type universes. Component ownership, aliases, versions and
factories are validated before processing.

Required CI executes formatting, affected compilation/Clippy, architecture checks
and nonzero declared contract tests. Standalone feature/core tests must not gain
RocksDB/Kafka/UI dependencies through their production graph. Native and actual
broker/resource/recovery checks remain separate required gates where applicable.

Prove extensibility with independent test components using only the public
contracts. Exact typed/NULL/order/overflow/CDC semantics, resource refusal and
cancellation, snapshot/restore continuation and relevant real process/broker
failures are required before corresponding delivery claims. Real state beyond
RAM must be demonstrated, not inferred from configuration.

### Executable policy

`architecture.toml` is the machine-readable policy: schema version, allowed
direct role edges, core/implementation/nonproduction categories and forbidden
native package identities. Run `cargo xtask architecture` at the workspace root
(or pass `--manifest-path /path/to/Cargo.toml`). `scripts/dev` runs it as part of
the supported check. The only current member is `xtask`, classified as tooling;
future engine crates are not empty placeholders.

Every local package must be a workspace member beneath the workspace root and
declare its role in its own manifest:

```toml
[package.metadata.koral]
role = "aggregate"
components = ["aggregate:count", "aggregate:sum", "aggregate:avg", "aggregate:min", "aggregate:max"]
```

Role names are the table's names without `koral-` (for example `state-api`,
`sql`, `aggregate-execution`); implementation roles are `aggregate`, `operator`,
`expression`, `connector`, `backend`, and the root role is `composition`.
`conformance` and `tooling` are nonproduction. At most one package may own the
composition role. Each implementation declares
nonempty globally unique component IDs; other roles declare none. One cohesive
aggregate crate may own several IDs, including the standard aggregate set above.
Each ID still has exactly one owner; grouping functions does not permit cross-crate
peer implementation dependencies.
The manifest and Cargo's returned classification must agree.

The guard uses locked/offline Cargo metadata, the resolved graph and dependency
declarations with all workspace features and no target filter. Package identity,
not an import alias, controls edges and native-client checks. Import names match
Cargo's library targets (including custom `[lib].name`) or explicit aliases;
each resolved edge must match exactly one declaration. Inactive local
optional/target paths are checked from declarations even if absent from resolve.
All local normal/build/dev declarations obey the direct policy; a dev dependency
on `conformance` is the explicit test-only exception. Production closures follow
normal and build edges, never unrelated dev edges. Core cannot transitively reach
native Kafka/RocksDB/SASL packages, even through an external wrapper. Only
composition may reach implementation packages through a production closure;
this applies to all other production roles, not just core. Production cannot
reach conformance or tooling. Production cycles,
unknown roles, malformed policy/metadata and failed Cargo resolution fail closed.

`--all-features` enables workspace features, not every optional feature of external
packages. An unresolved external normal/build declaration in any production
closure is therefore uninspectable and fails closed, including optional and
inactive-target declarations. Select dependency features that make the full
declaration closure inspectable or choose a narrower dependency; the guard does
not recursively fetch registry packages or pretend an absent graph is safe.
External dev declarations and optional declarations reachable only from tooling
or conformance do not enter production closure checks.

Reviewed narrow support exceptions use a `[[support]]` entry with exact package
`from`, `to` and a nonempty `reason`. The target must be an inward core/contract
role, not a peer implementation or test/tooling package. Exceptions do not bypass
production-closure rules. Adding a new support contract or changing policy still
requires architectural review. No inline bypass or dynamic plugin framework is
provided.

## Current documentation

`ARCHITECTURE.md`, `SQL.md`, the support matrix and `CONTRIBUTING.md` each own
one current subject. `AGENTS.md` points to them without duplicating the contracts.
Update canonical text/tests together and delete superseded text. History belongs
in Git/PR discussions, not dated plans, audits, amendment chains, archived specs
or milestone diaries at HEAD. Required licenses/attribution are retained when
copying implementation code. Keep validation archives outside the active tree.
