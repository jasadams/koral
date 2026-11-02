# Contributing

## Read the contracts

Read [architecture](ARCHITECTURE.md), [SQL](SQL.md) and the
[support matrix](docs/support-matrix.md). This repository contains foundation
documents only; no Cargo workspace, compiler, CLI or test commands exist yet.

Do not create dozens of empty crates. Land real capabilities in independently
reviewed, tested increments. The first implementation establishes the dependency
checker and supported build path, followed by file/SQL/RocksDB recovery and an
independent aggregate extension. Kafka must prove its own broker/transaction
recovery through the actual executable.

## Extending the engine

- Use one crate per cohesive responsibility with a classified role and allowed
  inward dependencies. Standard aggregates share `koral-aggregates` and focused
  internal modules; specialist aggregate crates require a substantive independent
  boundary. Each connector owns its implementation crate.
- Supply its definition, capabilities, state/protocol identity where relevant,
  construction-time registration and conformance cases.
- Reuse generic operators, state interfaces and checkpoint machinery. Do not add
  concrete-function/connector switches in core or copy SQL behavior per backend.
- A new aggregate must own actual-expression eligibility and state-layout bounds,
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

Use pinned dependencies and the maintained build path once introduced. Native
checks require the supported container/native archives; reuse shared caches and
serialize heavy builds/capacity work. Do not substitute ad-hoc builders, create
per-ticket target caches or discard shared caches for convenience. Record actual
source/profile/native mode and distinguish queue/build/test time.

Required gates are architecture policy, formatting, affected compilation/Clippy
and contract tests with expected nonzero selection. Relevant state/broker/resource
changes also need their real fault/recovery gates. These gates are requirements,
not implemented automation yet. Never present prepared/ignored/unrun cases as passes.

## Documentation

Keep current decisions at HEAD. Update the owning canonical document and tests
in the same change; remove superseded wording. Do not add historical audits,
dated plans, decision diaries, amendment files or duplicate specifications.
Use Git/PR history for chronology and external storage for raw evidence.

Update the support matrix only with actual implementation/validation. An agreed
SQL contract or a parser test does not establish end-to-end execution support.
