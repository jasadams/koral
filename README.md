# Koral

A headless Rust streaming SQL engine with RocksDB state and file/Kafka I/O.

Koral is being built as a modular engine library and thin CLI, with one crate
per independently evolving aggregate feature, connector or operator family.

## Project contracts

- [Architecture](ARCHITECTURE.md): boundaries, ownership and dependency rules.
- [SQL](SQL.md): current approved language and semantic contract.
- [Support matrix](docs/support-matrix.md): actual implementation status.
- [Contributing](CONTRIBUTING.md): development and extension requirements.
- [Agent instructions](AGENTS.md): working rules.

**Status:** foundation documents only. There is no executable, Cargo workspace,
implemented architecture checker or runtime test suite yet. Language requirements
are not claims of implemented support. No UI or management platform is planned.
