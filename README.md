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
is archived as git tag `archive/flink-port-2026-11`). It is built in milestones. What
each adds is defined by [SQL.md](SQL.md) and tested on its own terms; jobs from
[Arcstream](https://github.com/jasadams/arcstream), a demo application, serve as
realistic example workloads along the way:

| Milestone | What it adds | Example workload | State |
| --- | --- | --- | --- |
| 1 | Kafka in and out, JSON, `WHERE` and projections with any DataFusion function, checkpointed offsets | Arcstream's `unified` and `merges` jobs | **Done** |
| 2 | `CREATE STATE TABLE`, key lookups, `MERGE ... RETURNING`, durable state | Arcstream's `identity` job | **Done** |
| 3 | Event time (`WATERMARK FOR`), session windows, grouped `FIRST_VALUE`/`LAST_VALUE`, `ARRAY_AGG`, `UNNEST` | Arcstream's `sessions` job | **Done** |
| 4 | Registered Rust functions, timer windows | Arcstream's `profiles` jobs | **Done** |
| 5 | A complete multi-job application running on Koral | Arcstream end to end | |

**What runs today:**

- **Tables:** `CREATE [TEMPORARY] TABLE` with Flink's DDL and options:
  - `connector` = `kafka`;
  - `format` = `json` (one JSON object per record) or `raw` (the whole record value is the table's one STRING or BYTES column; a record without a value is NULL);
  - `topic`;
  - `properties.bootstrap.servers`;
  - `scan.startup.mode` (`earliest-offset` or `latest-offset`);
  - `scan.bounded.mode` (`latest-offset`, for jobs that finish);
  - `sink.partitioner` (`fixed`, Flink's default, or `round-robin`).
- **Source columns:** besides the columns its records hold, a table that is read may declare
  - computed columns: `name TYPE GENERATED ALWAYS AS (expression) STORED`, computed from the record's fields and metadata;
  - record metadata: `name TYPE METADATA FROM 'offset' | 'partition' | 'timestamp' [VIRTUAL]`;
  - event time: `WATERMARK FOR column AS expression`, on a `TIMESTAMP(p)` column with `p` from 0 to 3, as in Flink. The watermark is the highest value of the expression seen per partition, and the lowest of those across partitions; a bounded source moves it to the end of time when it finishes.
- **Views:** `CREATE VIEW`.
- **Queries:** any number of `INSERT INTO sink SELECT ... FROM source [WHERE ...]`. Every scalar function DataFusion provides works, the select list binds to the sink by position, and a value is cast to the sink's column type where needed. `UNION ALL` combines queries into one sink; each branch runs on its own, so a `GROUP BY` over a `UNION ALL` is refused (group each branch first).
- **SQL/JSON:** `JSON_VALUE(json, path)` and `JSON_QUERY(json, path)` with their default behaviour (NULL when the path finds nothing or the input is not JSON); numbers and key order are kept exactly as written. Paths are lax mode with member and array-element accessors (`$.a.b`, `$.items[0]`, `$['a b']`); wildcards, filters, `strict`, `RETURNING` and `ON EMPTY`/`ON ERROR` are refused. Cast the result for another type.
- **Event time in expressions:** `EVENT_TIMESTAMP()` is the triggering event's `WATERMARK FOR` column value, and `EVENT_DATE()` its UTC date. They work in any expression of a query, MERGE or window aggregate, and are refused on a source without `WATERMARK FOR`, on a window's output and in a source's own columns.
- **Application functions:** an application can add its own typed Rust scalar functions and call them from any expression, MERGEs included. It builds its own binary around Koral's command line ([examples/custom_function.rs](examples/custom_function.rs)) or calls `koral::plan_with`. Its names (and aliases) may not be ones Koral already provides. Delivery is at-least-once, so after a crash a function runs again on the rows read since the last checkpoint.
- **Windows:** `GROUP BY keys, SESSION(INTERVAL ...) AS w` or `TUMBLE(INTERVAL ...)` on a source with `WATERMARK FOR`.
  - Every DataFusion aggregate works, with `ORDER BY`, `FILTER (WHERE ...)` and `DISTINCT`, for example `FIRST_VALUE(x ORDER BY seq)`, `LAST_VALUE`, `ARRAY_AGG`, `COUNT`, `MAX`.
  - Grouped `FIRST_VALUE` and `LAST_VALUE` order by event time first (SQL.md); their own `ORDER BY` only breaks ties, and when everything ties `FIRST_VALUE` keeps the first row to arrive and `LAST_VALUE` the latest.
  - The window column is a struct: `w.start`, `w.end`. A window is emitted once the watermark reaches its end; its rows' event time is then `end - 1 ms`.
  - Sessions merge when a row falls within the gap of two of them.
  - A later `GROUP BY` that includes the window column (for example after `UNNEST`) aggregates each window's rows again, emitted when that window is.
  - Each row is judged against the watermark the rows before it set, whatever the fetch size, so a replay gives the same windows. A row behind the watermark still joins a window that is open; a row whose window has already been emitted is late, and is dropped and logged, as in Flink SQL.
- **`UNNEST`** of one list column.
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
  - State-table rows, open windows, watermarks and source offsets are committed together in one transaction in `state.redb`, so after a crash the state always matches the position the job resumes from. A window query changed since its state was stored is refused.
  - After a clean stop it resumes exactly where it stopped.
- **Refused clearly rather than run wrongly:** anything not built yet, for example `GROUP BY` without a window, windows sized in months, `JSON_TABLE`, `JSON_OBJECT`/`JSON_OBJECTAGG`, joins other than state-table lookups, ARRAY columns in state tables, and a state table used by more than one `INSERT`.

**Known shortcomings**, documented next to the code:

- **Throughput:** events run through lookups, MERGEs and windows one at a time: roughly 10,000 events a second through a chain of lookups and MERGEs, and 18,000 through session windows, in a release build on a laptop.
- **One `INSERT` per state table:** a state table or MERGE view may be used by only one `INSERT` for now.
- **Partitions:** they are discovered only when a job starts.
- **Idle partitions:** every partition holds the watermark back until it has data, and one that stops receiving data holds it where it stopped, as in Flink without an idle timeout. Marking a silent partition idle (`table.exec.source.idle-timeout`) is not supported yet.
- **Window state** is written whole at each checkpoint, so very many open windows make checkpoints slower.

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

[examples/arcstream](examples/arcstream) holds example jobs from the Arcstream demo application that run on Koral today.

## How it is built

```
src/
  main.rs        the koral binary
  cli.rs         command line, also for applications' own binaries
  sql.rs         script -> table definitions and DataFusion logical plans
  pipeline.rs    logical plan -> streaming operators (expressions compiled by DataFusion)
  merge.rs       MERGE ... RETURNING views
  window.rs      event-time windows and their aggregates
  event_time.rs  EVENT_TIMESTAMP() and EVENT_DATE()
  json.rs        JSON_VALUE and JSON_QUERY
  state.rs       state tables and offsets in redb, committed together at checkpoints
  job.rs         the run loop and checkpoints
  connector.rs   Kafka sources and sinks, JSON and raw formats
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
