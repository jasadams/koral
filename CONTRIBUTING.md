# Contributing

## Read the contracts

Read [architecture](ARCHITECTURE.md), [interface contracts](CONTRACTS.md), [SQL](SQL.md) and the
[support matrix](docs/support-matrix.md). The workspace contains shared connector
contracts, independent test-only models and initial connector-infrastructure
slices. There is a SQL front end that plans one linear job (`koral-sql`) and a composition
root with a thin CLI (`koral`) that runs it against registered connectors; the root links the
Kafka connector with the CSV format (and so a native client), and there is no state adapter; the runtime crate contains the
Flink-shaped sink writer and committer drivers, the source-coordinator executor notifier and the reader-side source output.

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
- Supply its implementation and conformance cases. Add definition and registration
  machinery only when a concrete connector needs it.
- Keep concrete recovery representations in their owning implementations, not
  file cursors, filesystem identities or broker transactions in generic contracts.
- Reuse generic operators and state interfaces. Do not add
  concrete-function/connector switches in core or copy SQL behavior per backend.
- Port the Flink layers pinned in `ARCHITECTURE.md` (its Flink layer map), including
  required collaborators and relevant upstream tests.
  Record component/test mappings and justified Rust/Koral deviations beside the
  implementation. Preserve source provenance and applicable license notices.
  Keep the excluded surface out (scheduler, RPC, deployment, DataStream API, classloading), and
  do not recreate a separate scheduler and lifecycle protocol for every connector.
  Bring required behavioral, architectural or interface deviations to the owner
  before implementing them; code/design review is not owner approval.
- A new aggregate must own actual-expression eligibility and state-layout bounds,
  not only an arithmetic function. A connector must state exact delivery assumptions.
- Use typed causes and component/operation context in failures. Do not forward
  secrets or raw client error chains. Runtime decisions use typed classes, not text.
- Keep application schemas, enrichment policies and external fixtures outside
  Koral. The shared harness accepts caller-supplied input and expected output.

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
The Kafka connector's broker tests need podman and are not part of this gate; run
`crates/connector-kafka/tests/broker-tests` for them.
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
