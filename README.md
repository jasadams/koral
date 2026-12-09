# Koral

A simple, SQL-native streaming engine: a Flink you program only in SQL.

A Koral job is a SQL script. Tables describe Kafka topics; `INSERT INTO ... SELECT`
statements describe what to compute. Application logic that usually needs custom code,
such as identity resolution and sessionization, is meant to be written in SQL too, using
state tables and `MERGE ... RETURNING`. [SQL.md](SQL.md) is the language contract.

Koral uses [Apache DataFusion](https://datafusion.apache.org/) to parse, plan and
evaluate SQL over Arrow data, and adds the streaming parts: Kafka sources and sinks,
checkpoints and, as they are built, state tables, windows and aggregates.

## Status

Koral is being rebuilt from scratch (the previous engine, a port of Flink's internals,
is archived as git tag `archive/flink-port-2026-11`). It is built in milestones, each
proven by running part of [Arcstream](https://github.com/jasadams/arcstream)'s pipeline:

| Milestone | What it adds | Proven by | State |
| --- | --- | --- | --- |
| 1 | Kafka in and out, JSON, `WHERE` and projections with any DataFusion function, checkpointed offsets | Arcstream's `unified` and `merges` jobs | **Done** |
| 2 | `CREATE STATE TABLE`, key lookups, `MERGE ... RETURNING`, durable state | Arcstream's `identity` job | **Done** |
| 3 | Event time (`WATERMARK FOR`), session windows, grouped `FIRST_VALUE`/`LAST_VALUE`, `ARRAY_AGG`, `UNNEST` | Arcstream's `sessions` job | Next |
| 4 | Registered Rust functions, timer windows | Arcstream's `profiles` jobs | |
| 5 | Arcstream running on Koral instead of Flink | Data reaching FlareDB and the query API | |

**What runs today:**

- **Tables:** `CREATE [TEMPORARY] TABLE` with Flink's DDL and options:
  - `connector` = `kafka`;
  - `format` = `json`;
  - `topic`;
  - `properties.bootstrap.servers`;
  - `scan.startup.mode` (`earliest-offset` or `latest-offset`);
  - `scan.bounded.mode` (`latest-offset`, for jobs that finish);
  - `sink.partitioner` (`fixed`, Flink's default, or `round-robin`).
- **Views:** `CREATE VIEW`.
- **Queries:** any number of `INSERT INTO sink SELECT ... FROM source [WHERE ...]`. Every scalar function DataFusion provides works, the select list binds to the sink by position, and a value is cast to the sink's column type where needed.
- **State tables:** `CREATE STATE TABLE name (columns, PRIMARY KEY (...)) [PARTITION BY column]`.
  - Columns may be strings, integers, booleans, floats, dates or timestamps.
  - A stream can `LEFT` or `INNER JOIN` a state table on its whole primary key; each event reads the row for its key.
  - `CREATE VIEW v AS MERGE INTO state_table ... RETURNING source, old, new, action` updates the table once per event. It supports `WHEN MATCHED`/`WHEN NOT MATCHED` with conditions, `INSERT`, `UPDATE SET`, `DELETE` and `DO NOTHING`. `ON` must equate the whole primary key with source values.
  - The view returns one row per event: `action` is `insert`, `update`, `delete` or `none`, and `old` and `new` are the stored row before and after. With no action they are both the unchanged row, or both NULL.
  - Events pass through lookups and MERGEs one at a time, in order, so each event sees the writes of the events before it.
  - A NULL key matches no stored row, as `=` with NULL is never true. An `INSERT` of a row with a NULL key fails the job, because key columns are NOT NULL; guard the clause (for example `WHEN NOT MATCHED AND source.k IS NOT NULL`) when the input may hold NULL keys.
  - A state table's columns are recorded with its state. Declaring it differently later is refused, as the stored rows would be misread.
- **Delivery and recovery:**
  - Koral reads every compression codec Kafka uses.
  - When a partition's leader is not ready or moves, or a connection drops (for example during a broker restart), requests are retried for up to 30 seconds. A retried write may appear twice, which at-least-once allows.
  - **At-least-once delivery:** source offsets are checkpointed only after the rows they produced have been acknowledged by Kafka. A job restarted after a crash may write some rows again.
  - State-table rows and source offsets are committed together in one transaction in `state.redb`, so after a crash the state always matches the position the job resumes from.
  - After a clean stop it resumes exactly where it stopped.
- **Refused clearly rather than run wrongly:** anything not built yet, for example aggregates, windows, `WATERMARK FOR`, joins other than state-table lookups, ARRAY columns in state tables, and a state table used by more than one `INSERT`.

**Known shortcomings**, documented next to the code:

- **Throughput:** events run through lookups and MERGEs one at a time. Arcstream's identity job manages about 10,000 events a second in a release build.
- **One `INSERT` per state table:** a state table or MERGE view may be used by only one `INSERT` for now.
- **Partitions:** they are discovered only when a job starts.

**Known differences from the contract.** Koral follows DataFusion's SQL semantics where
they differ from Flink's (documented in `src/pipeline.rs`):

- Integer overflow raises an error instead of wrapping as in Flink.
- A select list may not repeat a column name; alias one of them.
- **Float keys:** in state-table keys, `-0.0` and `0.0` are different keys, and `NaN` matches `NaN`.

## Running a job

```sh
cargo run --release -- run job.sql --state-dir ./state/job
```

The job runs until its bounded sources are read or it receives Ctrl-C or SIGTERM. It then
writes a final checkpoint, and the next run with the same `--state-dir` resumes from there.
`--checkpoint-interval-ms` sets how often it checkpoints while running (default 10 s).

[examples/arcstream](examples/arcstream) holds Arcstream jobs that run on Koral today.

## How it is built

```
src/
  main.rs        command line
  sql.rs         script -> table definitions and DataFusion logical plans
  pipeline.rs    logical plan -> streaming operators (expressions compiled by DataFusion)
  merge.rs       MERGE ... RETURNING views
  state.rs       state tables and offsets in redb, committed together at checkpoints
  job.rs         the run loop and checkpoints
  connector.rs   Kafka sources and sinks, JSON format
  kafka.rs       a small pure-Rust Kafka client (metadata, offsets, fetch, produce)
```

Koral keeps source positions itself, like Flink, so it needs no Kafka consumer groups.

All Koral code is pure Rust, including Kafka compression (`lz4_flex`, `ruzstd`) and the
state store (`redb`). The one
C library in the build is zstd, which DataFusion always includes for its own spill files.

## Development

The end-to-end tests need a Kafka-compatible broker. Point them at
[Kascada](https://github.com/jasadams/kascada) or Apache Kafka:

```sh
cargo test --lib                                    # unit tests, no broker
KORAL_TEST_BROKER=localhost:9092 cargo test         # everything
```

CI runs the full suite against Apache Kafka.
