# Koral

A headless Rust streaming SQL engine with RocksDB state and file/Kafka I/O.

Koral is being built as a modular engine library and thin CLI, with one crate
per cohesive responsibility, not per SQL function. Standard aggregates share an
implementation crate; connectors and operator families have their own boundaries.

## Project contracts

- [Architecture](ARCHITECTURE.md): boundaries, ownership and dependency rules.
- [Interface contracts](CONTRACTS.md): boundary obligations, placement and required proof.
- [SQL](SQL.md): current approved language and semantic contract.
- [Support matrix](docs/support-matrix.md): actual implementation status.
- [Contributing](CONTRIBUTING.md): development and extension requirements.
- [Agent instructions](AGENTS.md): working rules.

**Status:** shared connector contracts (including the source interfaces), validated
Arrow types, test-only file/log models,
[Flink handover, split-fetcher and reader-base machinery](crates/connector-base/README.md),
the [source](crates/connector-api/src/source.rs) and
[event-time](crates/connector-api/src/eventtime.rs) contracts, and a
[serialized committer driver, reader-side source output and executor
notifier](crates/runtime/README.md) and the
[table factory and format interfaces and row data types](crates/table-factory/README.md) are implemented, as is the
[file connector](crates/connector-files/README.md) (a source reading text
lines and a file sink of rows and bulk formats without compaction, with checkpoint and restore
tested across two operating-system processes, killed between the write and the commit and
between the commit and the notification) and the
[CSV format](crates/format-csv/README.md) (reading and writing) and the
[Kafka connector](crates/connector-kafka/README.md), source and sink (over `rdkafka`, with
checkpoint, restore, a broker restart and, for the sink, crashes of real processes tested against a real
broker; exactly-once is qualified for plaintext clusters).
The [typed plan graph and connector binding](crates/plan/README.md) for a linear
source-to-sink job exist as types only.
The [SQL front end](crates/sql/README.md) parses a one-job script and binds it to that
graph; nothing is executed.
There is no engine executable, SQL runtime or RocksDB adapter, and no
bulk writer for a record format such as Parquet for the file sink
(`SimpleStringEncoder`, the `Encoder` and `BulkWriter` traits and the CSV bulk writer exist). Model tests do not qualify production I/O.
No UI or management platform is planned.

## Check the contracts

Rust 1.96.0 and Python 3.11+ are required. From this checkout:

```sh
RUSTC_WRAPPER= scripts/check
RUSTC_WRAPPER= scripts/check test -p koral-connector-conformance --test contracts --locked
```

The first command checks formatting, compilation, Clippy, the locked dependency
policy (including negative fixtures), contract tests and Rustdoc tests. The second
runs just the public-port conformance suite; it does not run an engine or contact
files/brokers. See [Contributing](CONTRIBUTING.md) for shared-target/queue behavior.
