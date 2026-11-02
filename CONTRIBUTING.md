# Contributing

## Read the contracts

Read [architecture](ARCHITECTURE.md), [SQL](SQL.md) and the
[support matrix](docs/support-matrix.md). The workspace implements the architecture
guard and development tooling, not an SQL compiler, runtime or engine CLI.

Do not create dozens of empty crates. Land real capabilities in independently
reviewed, tested increments. The tooling increment establishes the dependency
checker and supported build path; subsequent increments must prove
file/SQL/RocksDB recovery and an independent aggregate extension.
Kafka must prove its own broker/transaction
recovery through the actual executable.

## Extending the engine

- Use one crate per cohesive responsibility with a classified role and allowed
  inward dependencies, not one crate per SQL function. Standard COUNT, SUM, AVG
  and MIN/MAX belong in `koral-aggregates` internal modules with shared helpers.
  Separate specialist aggregate crates only when independent state, dependencies
  or evolution justify it. Connectors own their crates; do not add empty packages
  or `basic`/`advanced` dumping grounds.
- Supply its definition, capabilities, state/protocol identity where relevant,
  construction-time registration and conformance cases.
- Reuse generic operators, state interfaces and checkpoint machinery. Do not add
  concrete-function/connector switches in core or copy SQL behavior per backend.
- Each aggregate must own actual-expression eligibility and state-layout bounds,
  not only an arithmetic function. A connector must state exact delivery assumptions.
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

## Supported tooling checks

Install Rust **1.96.0** with `rustfmt` and `clippy` (the pinned minimal host
toolchain), Python 3, Git, Bash and util-linux `flock`. From the checkout root:

```sh
scripts/dev
```

This single entrypoint runs script orchestration tests, formatting, locked
workspace/all-target compilation, Clippy with warnings denied, nonzero tooling
tests and `cargo xtask architecture`. The committed lockfile and exact direct
tooling pins are required. The audit uses locked, offline Cargo metadata with
all features and no platform filter; normal compilation first populates the
registry cache. It does not compile fixture workspaces.

The script uses the machine `rust-build` queue when installed, otherwise a
repository-local `flock`. All linked worktrees use the main repository's `target`
directory and lock. Do not bypass the queue, create per-ticket target caches or
discard shared caches. On a checkout-path switch, the script refreshes source
input mtimes under the lock to avoid stale sibling artifacts; it does not delete
cached outputs. Invoke standalone Cargo commands under the same machine queue;
the maintained script is the full verification gate.

This is native-free **tooling** validation. There is no supported native-backend
build/archive/container path yet, and availability of host Rust does not establish
RocksDB/Kafka/SASL support. Future native checks must establish that path and
record actual source/profile/native mode and queue/build/test time.

Required gates are architecture policy, formatting, affected compilation/Clippy
and contract tests with expected nonzero selection. Relevant state/broker/resource
changes also need their real fault/recovery gates. The GitHub `Checks` workflow
runs the same entrypoint on every push and PR; its `Tooling and architecture` job
is the required tooling gate (repository branch protection must require it).
Runtime contract/native fault gates remain unimplemented requirements. Never
present prepared/ignored/unrun cases as passes.

## Documentation

Keep current decisions at HEAD. Update the owning canonical document and tests
in the same change; remove superseded wording. Do not add historical audits,
dated plans, decision diaries, amendment files or duplicate specifications.
Use Git/PR history for chronology and external storage for raw evidence.

Update the support matrix only with actual implementation/validation. An agreed
SQL contract or a parser test does not establish end-to-end execution support.
