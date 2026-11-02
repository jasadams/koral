# Koral

A headless Rust streaming SQL engine with RocksDB state and file/Kafka I/O.

Koral is being built as a modular engine library and thin CLI, with one crate
per cohesive responsibility, not per SQL function. Standard aggregates share an
implementation crate; connectors and operator families have their own boundaries.

## Project contracts

- [Architecture](ARCHITECTURE.md): boundaries, ownership and dependency rules.
- [SQL](SQL.md): current approved language and semantic contract.
- [Support matrix](docs/support-matrix.md): actual implementation status.
- [Contributing](CONTRIBUTING.md): development and extension requirements.
- [Agent instructions](AGENTS.md): working rules.

**Status:** the Rust tooling workspace, executable architecture guard and tooling
CI are implemented. The SQL engine and all 30 runtime capabilities in the support
matrix remain **not implemented**. No UI or management platform is planned.

## Development

Install the pinned Rust 1.96.0 host toolchain with Rustfmt and Clippy, Python 3,
Git, Bash and `flock` (util-linux). Run the full supported check:

```sh
scripts/dev
```

This checks tooling only, not RocksDB/Kafka or an engine executable. See
[contributing](CONTRIBUTING.md) for queue/cache handling and
[architecture](ARCHITECTURE.md#executable-policy) for the guard.
