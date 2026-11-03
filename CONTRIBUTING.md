# Contributing

## Read the contracts

Read [architecture](ARCHITECTURE.md), [interface contracts](CONTRACTS.md), [SQL](SQL.md) and the
[support matrix](docs/support-matrix.md). The workspace contains shared connector
contracts, independent test-only models and initial connector-infrastructure
slices. There is no compiler, job executor, CLI, native connector or state adapter
yet; the runtime crate currently contains only a serialized committer driver.

Do not create dozens of empty crates. Land real capabilities in independently
reviewed, tested increments. Establish the dependency checker and supported build
path. Before accepting an engine boundary, satisfy the obligations and materially
different implementation proofs in `CONTRACTS.md`; a single working connector is
not sufficient. Runtime qualification also requires real file/SQL/RocksDB recovery,
independent aggregate extension and actual Kafka broker/transaction recovery for
their respective support claims. Test implementations prove isolation, not native
or external-system delivery guarantees.

## Extending the engine

- Use one crate per cohesive responsibility with a classified role and allowed
  inward dependencies. Standard aggregates share `koral-aggregates` and focused
  internal modules; specialist aggregate crates require a substantive independent
  boundary. Each connector owns its implementation crate.
- Supply its definition, capabilities, state/protocol identity where relevant,
  construction-time registration and conformance cases.
- Keep concrete recovery representations in their owning implementations. Use
  common versioned, bounded envelopes and lifecycle ports, not file cursors,
  filesystem identities or broker transactions in generic engine contracts.
- Reuse generic operators, state interfaces and checkpoint machinery. Do not add
  concrete-function/connector switches in core or copy SQL behavior per backend.
- For connection infrastructure, port the Flink components pinned in
  `ARCHITECTURE.md`, including required collaborators and relevant upstream tests.
  Record component/test mappings and justified Rust/Koral deviations beside the
  implementation. Preserve source provenance and applicable license notices.
  Keep core-engine adaptation narrow; do not import Flink's surrounding engine or
  recreate a separate scheduler and lifecycle protocol for every connector.
  Bring required behavioral, architectural or interface deviations to the owner
  before implementing them; code/design review is not owner approval.
- A new aggregate must own actual-expression eligibility and state-layout bounds,
  not only an arithmetic function. A connector must state exact delivery assumptions.
- Expose bounded complete profiles through the public definition; select with generic
  requirements and verify external prerequisites independently. Never infer them from
  the offered profile itself. Recompute offerings when binding a selection.
- Declare recovery-semantic versus operational configuration in the connector-owned
  schema (`ConfigSchema::for_connector`); default all fields to semantic. Retain exact
  attempt identity in factories and durable compatibility identity in recovery state.
  Credential rotation must not bypass selected permits, current authority or fencing.
- Use reviewed static diagnostic detail, typed causes and component/operation context.
  Do not forward raw client error strings, secrets or error chains. Runtime decisions
  use `class()`/`code()`, not diagnostic text or only undecorated enum variants.
- Durable identity inputs use the versioned typed binary codecs, never Debug or
  Display. Preserve named-set versus sequence ordering and full-width u128 IDs;
  extend independent golden vectors for new admitted types/profile fields. This
  preproduction v2 reset does not promise recovery of older Debug-derived IDs.
- Keep application schemas, enrichment policies and external fixtures outside
  Koral. The shared harness accepts caller-supplied input and expected output.

### Connector authoring proof

`crates/connector-conformance/tests/support/snapshot.rs` is an independent test-only
example authored solely against public contract crates. It accepts an immutable,
bounded caller-supplied schema and token-addressed typed pages. Its source preserves
external changes and captures snapshot identity/next-page token in its own envelope;
its synchronous bounded sink explicitly offers `Commitment::None`, not simulated
transactional guarantees. Unsupported discovery and writer recovery/preparation are
errors, not placeholder successes.
Its single completion slot remains readable after Closed: immediate operations
retain no live row/native leases in completion DTOs, so close releases the actor
without discarding accepted Written/capture/control notices. Callers drain those
notices explicitly; a latched failure remains reportable independently of cleanup.

Keep registration and transport setup in composition (`support/authoring.rs`),
separate from the public-only `support/public_driver.rs`. Supply configuration,
schemas, semantic requirements, independently verified prerequisites, input and
expected results from the caller. Transport signal/completion closures may drive
test I/O outside the driver; they must not supply hidden binding/profile facts.
Adding a component means its implementation and a registration/case, not a name
branch in generic selection or recovery. Restore enters authoritative
`StoreRequest::Recover`, consumes the selected permit and retains exact-attempt
factory checks separately from durable compatibility. Keep the existing low-level
fault fixtures for their focused resource/recovery regressions.

## Changes and verification

Fetch the remote default branch and create an isolated task branch/worktree from
that fetched commit before implementation. Preserve unrelated local work. Read
the applicable instructions there. Obtain independent review before every commit.

Write a failing regression before repairing a bug. Preserve exact values, types,
change identities, time/order semantics, resource ownership and recovery. Obtain
owner approval before changing observable semantics or public contracts; a test
failure alone does not authorize another feature or policy.

Use pinned dependencies and the maintained build path. Native
checks require the supported container/native archives; reuse shared caches and
serialize heavy builds/capacity work. Do not substitute ad-hoc builders, create
per-ticket target caches or discard shared caches for convenience. Record actual
source/profile/native mode and distinguish queue/build/test time.

Required gates are architecture policy, formatting, affected compilation/Clippy
and contract tests with expected nonzero selection. Relevant state/broker/resource
changes also need their real fault/recovery gates. The shared contract gates are
executable; native qualification gates remain requirements for their respective
future implementations. Never present prepared/ignored/unrun cases as passes.

### Supported contract checks

Run `scripts/check` for formatting, workspace compilation/Clippy, the architecture
audit/negative fixtures and all contract/Rustdoc tests. For focused iteration use
`scripts/check test -p koral-connector-conformance --test contracts --locked`.
Rust 1.96.0 (minimal profile, rustfmt and Clippy) and Python 3.11+ are the host tools;
the committed lockfile pins the resolved dependency graph. No containers or native
backend archives are involved in these Rust-only checks.

The script reserves the ordinary machine `rust-build` queue when installed,
without overriding its disk guard. It also locks the repository's canonical target;
without a machine queue, that target-local flock is the only reservation.
The default target is `target/` beside the absolute Git common directory (normally
`<main-checkout>/.git`), so linked worktrees share it and CI needs no user-specific
path. Cross-repository target overrides (`KORAL_SHARED_TARGET`) are rejected.
The queue reservation is grouped by Git common directory; its guard receives no
`CARGO_TARGET_DIR` override. Only the guarded child receives the canonical Cargo
target and takes its target-local lock. The script refreshes
declared Rust inputs when checkout paths change. It requests neither cache cleanup
nor guard bypasses; disk management remains the machine queue's responsibility.
Temporary compiler files live under that shared target unless `TMPDIR` is supplied.
An inherited compiler wrapper is optional: `RUSTC_WRAPPER= scripts/check` runs
directly with rustc when that wrapper is unavailable or its own storage is full.
Checks neither install global tooling nor alter the machine's cache configuration.

## Documentation

Keep current decisions at HEAD. Update the owning canonical document and tests
in the same change; remove superseded wording. Do not add historical audits,
dated plans, decision diaries, amendment files or duplicate specifications.
Use Git/PR history for chronology and external storage for raw evidence.

Update the support matrix only with actual implementation/validation. An agreed
SQL contract or a parser test does not establish end-to-end execution support.
