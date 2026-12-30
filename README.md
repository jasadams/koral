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
| 4 | `raw` format, `JSON_VALUE`/`JSON_QUERY`, `EVENT_TIMESTAMP()`/`EVENT_DATE()`, `UNION ALL`, long windows | Arcstream's `profiles` jobs (in part) | **Done** |
| 5 | Continuously updated `GROUP BY` with upsert sinks | Per-key totals at high throughput | **Done** |
| 6 | Calendar maintenance: rolling time ranges kept current for quiet keys, time-dependent `HAVING` | Profile figures such as events in the last 7 days | **Done** |
| 7 | A complete multi-job application running on Koral | Arcstream end to end | |

**What runs today:**

- **Tables:** `CREATE [TEMPORARY] TABLE` with Flink's DDL and options:
  - `connector` = `kafka`;
  - `format` = `json` (one JSON object per record) or `raw` (the whole record value is the table's one STRING or BYTES column; a record without a value is NULL);
  - `topic`;
  - `properties.bootstrap.servers`;
  - `scan.startup.mode` (`earliest-offset` or `latest-offset`);
  - `scan.bounded.mode` (`latest-offset`, for jobs that finish);
  - `sink.partitioner`: without it, a row with no key goes to every partition of the topic in turn, as Kafka's own partitioner spreads keyless records, and Flink's `default` does (Flink's `fixed` is not its default). Koral's writer follows Kafka's rule (KIP-794): it stays on one partition until a batch there is full (`properties.batch.size`), or until it has had that many bytes there, then moves to the next, with writer `i` starting at partition `i % P`. So a job that writes less than that writes one partition. Kafka also weighs partitions by broker load, which Koral does not. `fixed` sends writer `i`'s rows to partition `i % P` (every row to partition 0 at one core), and `round-robin` spreads rows one at a time;
  - `properties.max.partition.fetch.bytes` and `properties.fetch.max.bytes`, the compressed fetch limits on a table that is read (see [Reading from Kafka](#reading-from-kafka)); on a table that is only written to they are refused;
  - `properties.batch.size`, `properties.linger.ms`, `properties.max.request.size`, `properties.buffer.memory`, `properties.delivery.timeout.ms`, `properties.request.timeout.ms` and `properties.compression.type`, on a table that is written to (see [Writing to Kafka](#writing-to-kafka)); on a table that is only read they are refused;
  - `PRIMARY KEY (columns) NOT ENFORCED`, as Flink's upsert sinks declare it: each record's key is those columns as JSON, and Kafka's default partitioner (murmur2 of the key) chooses its partition, so a key's updates stay in order.
- **Source columns:** besides the columns its records hold, a table that is read may declare
  - computed columns: `name TYPE GENERATED ALWAYS AS (expression) STORED`, computed from the record's fields and metadata;
  - record metadata: `name TYPE METADATA FROM 'offset' | 'partition' | 'timestamp' [VIRTUAL]`;
  - event time: `WATERMARK FOR column AS expression`, on a `TIMESTAMP(p)` column with `p` from 0 to 3, as in Flink. The watermark is the highest value of the expression seen per partition, and the lowest of those across partitions; a bounded source moves it to the end of time when it finishes.
- **Views:** `CREATE VIEW`.
- **Queries:** any number of `INSERT INTO sink SELECT ... FROM source [WHERE ...]`. Every scalar function DataFusion provides works, the select list binds to the sink by position, and a value is cast to the sink's column type where needed. `UNION ALL` combines queries into one sink; each branch runs on its own, so a `GROUP BY` over a `UNION ALL` is refused (group each branch first).
- **SQL/JSON:** `JSON_VALUE(json, path)` and `JSON_QUERY(json, path)` with their default behaviour (NULL when the path finds nothing or the input is not JSON); numbers and key order are kept exactly as written. Paths are lax mode with member and array-element accessors (`$.a.b`, `$.items[0]`, `$['a b']`); wildcards, filters, `strict`, `RETURNING` and `ON EMPTY`/`ON ERROR` are refused. Cast the result for another type.
- **Event time in expressions:** `EVENT_TIMESTAMP()` is the triggering event's `WATERMARK FOR` column value, and `EVENT_DATE()` its UTC date. They work in any expression of a query, MERGE or window aggregate, and are refused on a source without `WATERMARK FOR`, on a window's output and in a source's own columns.
- **Continuously updated `GROUP BY`:** `INSERT INTO sink SELECT keys, aggregates FROM source GROUP BY keys` keeps each key's aggregates current, on every core, by key group. Every DataFusion aggregate works, with `FILTER`, `DISTINCT` and `ORDER BY`; grouped `FIRST_VALUE`/`LAST_VALUE` order by event time when the source declares it, and otherwise need an `ORDER BY`. `DISTINCT` is refused for the aggregates that cannot compute a distinct result (the standard deviations, covariances, correlations, regressions, `APPROX_MEDIAN`, the approximate percentiles, `NTH_VALUE`, and `FIRST_VALUE`/`LAST_VALUE`, whose deduplicated row can differ), as under windows below.
  - The sink must declare `PRIMARY KEY (...) NOT ENFORCED` over exactly the GROUP BY's keys; it receives each changed key's current row.
  - By default the result is worked out after each row, as though the rows had come one at a time: every row that changes a key's result writes one. Each row reaching the `GROUP BY` counts, so a record an `UNNEST` turns into several rows, or a closed window's rows, can write several. A `MERGE` of the result is applied once for each, so an action that counts, such as `SET n = t.n + 1`, counts every one of them. With `--mini-batch-enabled` (off by default, the whole job), as in Flink's mini-batch mode, each input batch is aggregated as a whole and each key it changed is written once: the final result is the same, but a result that changes and changes back within a batch is not seen, and `t.n + 1` counts batches' results, which depend on where batches end. A batch is at most 10,000 rows of one decoded piece. **With it off (the default), some queries run far slower:**
    - a join, which takes one record at a time: 53,000 events a second against 1,100,000 with it on;
    - a `GROUP BY` over a changing result (below), which takes one change at a time: a crash-recovery test of two per-user rankings takes 85 seconds, against 4 before changes were taken singly;
    - a query whose results change with the clock (`EVENT_DATE()`/`EVENT_TIMESTAMP()` conditions): a calendar `GROUP BY` (10,000,000 events, 100,000 keys, 90 days) ran at 43,000 events a second against 923,000, writing 27 million rows against 11 million.

    A `MERGE` of a changing result also takes its rows one at a time: 380,000 events a second against 950,000. A single `GROUP BY` writes more rows and ran at about 80% of the speed with it on. The join, `MERGE` and `GROUP BY` figures are one run each of 1,000,000 events over 10,000 keys on a busy 10-core Mac.

    Every aggregate that is not batch-safe — a float `SUM` or `AVG` without `DISTINCT`, an approximate percentile, variances, covariances, approximate distinct counts and so on — is added one row at a time, so its values are the same whatever the batching, including across restarts; a `DISTINCT` float `SUM`, `AVG` or variance, and a `DISTINCT` `ARRAY_AGG` or `STRING_AGG`, combine their values in the values' own order, so a restart or a cache eviction gives the same last digits and elements as an uninterrupted run. In a rolling range, a non-batch-safe aggregate and an order-sensitive one (`ARRAY_AGG`, `STRING_AGG` or `NTH_VALUE`) are rebuilt from the range's per-bucket states each time a result is worked out after rows reach a bucket in range (after each row; with `--mini-batch-enabled`, after each batch) rather than added to as rows arrive: that is what makes their values and element order independent of the batching, and it costs up to one merge per bucket in the range each time (neither throughput benchmark measures it). A rolling collection without `ORDER BY` or `DISTINCT` lists its elements in arrival order, whatever bucket each fell in; an `ORDER BY` whose keys tie leaves the ties in bucket order (day by day for date ranges), which is not overall arrival order.
  - Keys stay in memory while in use and in the state store otherwise, read back when needed; changed keys are saved at each checkpoint. Open windows are cached the same way. `--group-cache` (default 1,000,000 keys for each such operator) bounds memory, divided equally among the instances of a stage that runs on every core (at least one key each). Unchanged keys are dropped, least recently used first, to stay within the share. It also bounds the keys changed since the last checkpoint: at half of it the job checkpoints early, and at all of it (or when the rows waiting to be written come to three times it) the instance takes no more input until a checkpoint has written them. A source takes what it fetches in slices of at most 10,000 rows, and a keyed instance is sent at most 10,000 rows at a time (so more rows than were read, as `UNNEST` makes, are cut again), so an instance holds at most its share and one slice's keys. While an instance still has input to run that such a checkpoint stored, the sources read nothing new. A continuously updated `GROUP BY` runs on `--cores` instances, each owning a contiguous range of the 32,768 key groups, with `xxh3_64` of the encoded key choosing the group; rows are routed to their key's owner by a hash exchange.
  - Its stored state belongs to the job's script: changing the job's INSERTs, or adding a stateful one to a job that has already run, is refused at start rather than losing or misreading state.
  - Projections and `HAVING` may follow it; a `GROUP BY` over its result may follow (below), and it may be joined with other results on its key (below); it may be MERGEd into a state table (below); state-table lookups, windows and `UNNEST` after it are refused for now. A key that stops satisfying `HAVING` is deleted from the sink (a record with its key and no value), and returns if it satisfies it again.
  - **A `GROUP BY` over a changing result:** a `GROUP BY` may read another continuously updated `GROUP BY` (directly or through a view, with projections and a `WHERE` between), for example each user's top five pages: count each page per user, then `ARRAY_SLICE(ARRAY_AGG(page ORDER BY uses DESC, page), 1, 5)` over those counts per user. It runs on `--cores` instances by its own key: chained in the same instance as the `GROUP BY` before it when the keys are equal, and fed through a hash exchange carrying half-changes when the keys differ (a change that moves an upstream key between two owners' groups is sent as a removal to the old owner and an addition to the new one). A change moves its key from the group of its old row to the group of its new one; a group left with no members is deleted from the sink, and nothing of it stays stored. Every aggregate is exact, including `ORDER BY` and `FIRST_VALUE`/`LAST_VALUE`. A `WHERE` between the two judges each image of an update on its own, so an update can become a delete. How a group is kept, and what a change costs, depend on the `GROUP BY`'s aggregates:
    - **Only `COUNT`, and `SUM` and `AVG` of integers, floats and decimals:** a group keeps totals and no member, and a change subtracts the key's old row and adds its new one. A float `SUM` or `AVG`, and `AVG` of integers, keep an exact sum, so no rounding error stays behind a value taken away, and NaN and the infinities leave as they came; the result can differ in its last digit from adding the values one at a time.
    - **Those and `MIN`/`MAX`** (of anything but a list, struct, map or interval): also one stored row per distinct value of the group with its count, ordered so the current extreme is read without reading the others.
    - **Any other aggregate** (`ARRAY_AGG`, `STRING_AGG`, `FIRST_VALUE`/`LAST_VALUE`, `DISTINCT` forms, variances, percentiles and so on, or a volatile argument or `FILTER`): the group keeps its members, one row per upstream key, and is evaluated again from them when a change touches it. Once a group's members pass 8 KiB in all, each is stored in a row of its own (and stays so until the group empties) and they are read 10,000 at a time, so the group is not held whole, though the cost of each change still grows with its size, and so does the memory of an aggregate that gathers its values (`ARRAY_AGG`, `STRING_AGG`, `DISTINCT`, exact percentiles and `MEDIAN`).

     Its rows have no arrival order, so exact ties in `FIRST_VALUE`/`LAST_VALUE`'s `ORDER BY`, and the order of `ARRAY_AGG`/`STRING_AGG` without `ORDER BY`, follow the upstream `GROUP BY`'s keys (the same whatever the batching, cache or recovery); an `ARRAY_AGG`/`STRING_AGG(DISTINCT ...)` without `ORDER BY` keeps the order described above. Refused: `EVENT_TIMESTAMP()`/`EVENT_DATE()` inside it or compared with after it, and `FIRST_VALUE`/`LAST_VALUE` without an `ORDER BY` (its rows have no event time or arrival order).
  - **A join of changing results:** continuously updated results that share a key can be joined into one row per key, for example a profile of core counts, top pages and average session length, all read from one source: `SELECT c.*, p.top_pages, s.avg_session FROM core c LEFT JOIN top_pages p ON p.k = c.k LEFT JOIN session_avg s ON s.k = c.k`. Each side is a continuously updated `GROUP BY` (or a `GROUP BY` over changes, or over closed sessions), with projections and `HAVING` after it, reading the same source table, and the condition equates each side's whole `GROUP BY` key with the first side's, by plain columns of the same type; further sides join the first side's key (`a JOIN b ... JOIN c ON c.k = a.k`). `LEFT` and `INNER` are supported. The sink's `PRIMARY KEY` must be the first side's key, selected as it is. Whenever a side changes a key, or works its result out for the first time in a run, the key's combined row is written again unless it equals the one this run last sent for the key. A key the first side lacks (or leaves, for example through its `HAVING`) is deleted from the sink; a side that lacks the key gives NULLs (`LEFT`) or deletes the key (`INNER`). A NULL key matches nothing on the other sides, as in SQL. **A `LEFT` joined side can be missing at any time** (it may arrive after the others, so a key's row is written with NULLs for it and written again when it arrives), so a job whose sink has a `NOT NULL` column that would be NULL while such a side is missing is refused before it starts, with a message naming the column and the side. Use `INNER JOIN` (a key is then left out until every side has it), give a default (`COALESCE(s.total, 0)`), or drop `NOT NULL` from the column. The check is made when the job is planned, from the expression alone: each combination of the sides the column reads is taken to be missing, and a column that could then be NULL is refused even where the data would never make it so (`CASE WHEN c.n > 0 THEN s.total ELSE 0 END`). Common functions that give NULL only for a NULL argument (`abs`, `round`, `upper` and the like) pass a NULL on and `concat`, `concat_ws`, `greatest`, `least` and `nullif` have rules of their own, while any other function, or a `TRY_CAST`, that reads such a side and does not come to a constant, or stands where the absence leads to it, is taken to be able to be NULL, so put `COALESCE` around the whole of it to say what it should be. A column of a present side is taken to hold a value, except where the absence may lead to its NULL (in an `AND`, `OR`, `IN`, `BETWEEN`, `CASE`, `COALESCE`, `greatest` or `least` that reads the missing side), where one that can hold NULL counts as NULL. Every aggregate other than `COUNT`, `APPROX_DISTINCT` and `REGR_COUNT` counts as one that can, `SUM` among them, so `COALESCE(s.total, c.total)` over two `SUM`s is refused and needs a last constant: `COALESCE(s.total, c.total, 0)`. A NULL a row holds either way is still found while the job runs, as for any sink. The join stores no state of its own beyond whether this run has sent a combined row for each key, known only in memory (a flag in the first side's capacity-bounded groups): each side's current row is the one last in its `GROUP BY`'s result, so the combined rows are the same whatever the batching, cache or recovery, and are written in key order per instance. At `--cores N`, the sides' last `GROUP BY`s and the join run together in a join stage of N instances, each owning a range of the join key's key groups. An interior `GROUP BY` whose key contains the join key also runs in the join stage, routed by the join key as a coarser key (each of its groups still belongs to one instance because the join key determines it), so the side's changes from a source batch reach the join together with the directly fed sides'. Other earlier stages, such as a window or a `GROUP BY` whose key does not contain the join key, run in stages of their own and feed the join through a hash exchange by the join key, with half-changes where a side changes on another key. Calendar maintenance in a side flows through (the combined row follows when the day rolls over). Refused: sides on different sources, a side that is not such a result (a stream is joined with a state table instead), `RIGHT`/`FULL` joins, other conditions in `ON`, a `WHERE` on the combined row, `GROUP BY` over the join, and `EVENT_TIMESTAMP()`/`EVENT_DATE()` after the join (use them inside a side).
  - A continuously updated `GROUP BY` over a session window's closed sessions, not grouped by the window, also works: windows only append.
  - Every run starts by assuming it has sent nothing: the first time a key's result is worked out in a run, its row is sent (or a delete if it is not in the result); later in the same run a result equal to the one this run last sent for that key is skipped. What was sent is known only in memory, so a key read back from the state store after it left the cache counts as not sent and repeats once.
- **Calendar maintenance:** results that depend on the event time stay current as time passes, also for keys with no new events, with no timers and nothing to configure (SQL.md "Calendar maintenance, expiry and retention").
  - In an aggregate's `FILTER`, a comparison of the row's own date or time with `EVENT_DATE()` or `EVENT_TIMESTAMP()` plus or minus a constant (`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, joined by `AND`) makes a rolling range, for example `COUNT(*) FILTER (WHERE CAST(ts AS DATE) BETWEEN EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE())`. Comparisons with the event time in the select list and `HAVING` (`MAX(ts) > EVENT_TIMESTAMP() - INTERVAL '30' MINUTE`) are kept current too. Other uses of the event time in a `FILTER` are refused.
  - A key is evaluated as of its triggering event's time; an event behind the watermark counts in its own day, but is evaluated as of the watermark. When the watermark passes the point where a key's result changes, the key is evaluated again as of that point and the change is written.
  - Contributions no range can count any more are discarded; a key left with nothing (and no lifetime aggregates) is forgotten. Expiry of whole keys is written in the query, for example `HAVING MAX(ts) > EVENT_TIMESTAMP() - INTERVAL '365' DAY`.
- **Windows:** `GROUP BY keys, SESSION(INTERVAL ...) AS w` or `TUMBLE(INTERVAL ...)` on a source with `WATERMARK FOR`.
  - Every DataFusion aggregate works, with `ORDER BY`, `FILTER (WHERE ...)` and `DISTINCT`, for example `FIRST_VALUE(x ORDER BY seq)`, `LAST_VALUE`, `ARRAY_AGG`, `COUNT`, `MAX`. `DISTINCT` is refused before the job runs for the aggregates that cannot compute a distinct result: the standard deviations, covariances, correlations and regressions, `APPROX_MEDIAN`, `APPROX_PERCENTILE_CONT`, `APPROX_PERCENTILE_CONT_WITH_WEIGHT`, `NTH_VALUE`, `FIRST_VALUE` and `LAST_VALUE`. Their accumulators would ignore `DISTINCT`, returning the non-distinct answer or failing at the first row; the first and last values could pick a row that deduplication would have dropped.
  - Grouped `FIRST_VALUE` and `LAST_VALUE` order by event time first (SQL.md); their own `ORDER BY` only breaks ties, and when everything ties `FIRST_VALUE` keeps the first row to arrive and `LAST_VALUE` the latest.
  - The window column is a struct: `w.start`, `w.end`. A window is emitted once the watermark reaches its end; its rows' event time is then `end - 1 ms`. Its rows reach the operators after it before that watermark, so a window after a window judges them at the earlier watermark, as in Flink.
  - Sessions merge when a row falls within the gap of two of them.
  - A later `GROUP BY` that includes the window column (for example after `UNNEST`) aggregates each window's rows again, emitted when that window is.
  - Each row is judged against the watermark the rows before it set, whatever the fetch size, so a replay gives the same windows. A row behind the watermark still joins a window that is open; a row whose window has already been emitted is late, and is dropped and logged, as in Flink SQL.
  - Windows run at one instance per core, by the window keys (the `GROUP BY` columns other than the window). A window with no key, a window followed by a `MERGE` on its own key, and a window sharing a stage with a state table used on both sides of a keyed operator run at one instance, and the start-up log says why.
  - Each instance writes the results that close together in (window end, key group, key) order; results made by different instances may be written in any order. All windows of one window key are made by one instance, so a window's own results for one key still come in order of their end. A later `GROUP BY` that includes the window column is different: it is spread by all its keys, the window among them, so its results for the windows of one key may be written in any order. What can differ from run to run is therefore what depends on the order between instances:
    - a sink `PRIMARY KEY`, or a later `MERGE`, coarser than the window key (for example one row per user from windows keyed by user and page), or one that leaves out the window of a later `GROUP BY` that includes it: the row written last need not be the latest window;
    - a later `GROUP BY` coarser than the window key, or one that leaves out the window of an earlier `GROUP BY` that includes it: `ARRAY_AGG` and `STRING_AGG` without `ORDER BY`, and `FIRST_VALUE` or `LAST_VALUE` where event time and `ORDER BY` tie, see the rows in the order they arrive.

    Where that matters, use an aggregate that does not depend on order (such as `MAX`), or an `ORDER BY` whose values are unique.
- **`UNNEST`** of one list column.
- **State tables:** `CREATE STATE TABLE name (columns, PRIMARY KEY (...)) [PARTITION BY column]`.
  - Columns may be strings, integers, booleans, floats, dates or timestamps.
  - A stream can `LEFT` or `INNER JOIN` a state table on its whole primary key; each event reads the row for its key.
  - `CREATE VIEW v AS MERGE INTO state_table ... RETURNING source, old, new, action` updates the table once per event. It supports `WHEN MATCHED`/`WHEN NOT MATCHED` with conditions, `INSERT`, `UPDATE SET`, `DELETE` and `DO NOTHING`. `ON` must equate the whole primary key with source values.
  - The view returns one row per event: `action` is `insert`, `update`, `delete` or `none`, and `old` and `new` are the stored row before and after. With no action they are both the unchanged row, or both NULL.
  - **MERGE from a continuously updated result:** `USING` may name a view that is a continuously updated `GROUP BY`, a `GROUP BY` over changes or a join of changing results (above), for example `CREATE VIEW applied AS MERGE INTO profile_snapshot AS previous USING profile_current AS next_profile ON previous.u = next_profile.u WHEN MATCHED THEN UPDATE SET ... WHEN NOT MATCHED THEN INSERT ... RETURNING source AS source, old AS old, new AS new, action AS action`, then `INSERT INTO updates SELECT ..., CASE r.action WHEN 'insert' THEN 'create' ELSE 'update' END FROM applied r` to tell a new profile from a changed one. MERGE from a continuously updated result applies each changed row; a key leaving the result does not delete the target row.
    - Each step, the result is settled for the MERGE: each key whose result changed is one source row, applied in key order per instance (the order of the result's `GROUP BY` keys), whatever the order the events came in. A result equal to the key's last result in fjall is not a row, so a repeat never changes Koral's table twice. The MERGE runs in the result's stage on every core when the target key is determined by the stage's routing key (checked from the plan); otherwise that stage runs at one instance with its reason in the log. The MERGE applies them one at a time and returns one row each; what it returns is a stream, so its sink needs no `PRIMARY KEY`, and only projections and conditions may follow it (no `GROUP BY`, `UNNEST`, lookup or second MERGE).
    - `ON` must equate the target's whole primary key with the result's whole `GROUP BY` key, as plain columns of a type that keeps keys distinct, so each key has its own target row; anything else is refused.
    - The target and the result are checkpointed in one transaction, so after a crash the replay merges again from the checkpointed table, and a replayed change gives the action it gave the first time (at-least-once, as for any sink).
    - A key that several events changed in one step (or, with `--mini-batch-enabled`, in one batch) is one row, so the rows returned for it depend on where steps (and batches) end, as a plain `GROUP BY`'s intermediate rows do. The target rows of keys still in the result do not; the target row of a key that has left is the last row merged for it, which may be of a partial total (a `MERGE` removes nothing), so it depends on where steps and `UNNEST` rows are cut and, with `--mini-batch-enabled`, on the batching.
    - `EVENT_TIMESTAMP()` and `EVENT_DATE()` are refused in such a MERGE and after it: its rows are changes of earlier rows, not events.
    - A MERGE changed since its state was stored is refused at start, like a changed `GROUP BY`.
    - **A `LEFT` joined side can be missing at any time** (above), so a `MERGE` of a join of changing results that would write NULL to a `NOT NULL` column of its state table while such a side is missing is refused before the job starts, for `UPDATE SET` and for `INSERT`, with a message naming the column, the table, the clause and the side. The ways out: `INNER JOIN`; a default (`COALESCE(s.total, 0)`, or in an `UPDATE` `COALESCE(s.total, t.total)` to keep the stored value); a condition on the clause that rules the NULL out (`WHEN MATCHED AND s.total IS NOT NULL THEN UPDATE ...`); or dropping `NOT NULL` from the column. Each value is judged as for a sink, over the conditions of the clauses tried before it and its own, so a clause that writes nothing while the side is missing is accepted. Reading a state table's own column in an `UPDATE` is safe as a default where the column is `NOT NULL`, and not where it allows NULL. A column an `INSERT` leaves out is not part of this check: the running job still finds it. **The rows a `MERGE` returns are not covered:** a `NOT NULL` sink column fed from its `source`, `old` or `new` columns can still stop the job while it runs.
  - Events pass through MERGEs, and through lookups of a table a MERGE of the same INSERT writes, in order, so each event sees the writes of the events before it. A lookup of a table no MERGE of the INSERT writes (for example enrichment from a table another job run filled) runs on whole batches with the same result.
  - **Chains whose keys come from the event run in waves.** A chain of such lookups and MERGEs (with the filters and projections between them) batches when every key it reads or writes is a function of the columns that enter the chain, with no volatile function (`uuid()`, `random()`): each lookup's join key and each MERGE's `ON` key, whether it names a column directly, computes from columns in the `ON` or the join itself (`ON target.k = UPPER(source.k)`), or reads a field of the `source` row an earlier MERGE returned (`r.source.tenant_id`). Koral then finds, for each event of a batch, the (table, key) pairs it will read or write, and cuts the batch in order into waves: a new wave starts at the first event that would touch a pair an event of the current wave touches. Each wave runs through the chain as one batch, which gives the result of running its events one at a time, because no two of them touch the same key; the waves run in order, so each event still sees the writes of the events before it, and the output keeps the input order. Arcstream's identity job runs this way.
  - **Chains that run one event at a time:** a chain with a key that is not a function of the columns that enter it: a value the chain itself produced, such as a looked-up or stored column (`ON target.k = source.prior`, where `prior` came from a lookup, or a key taken from `r.new` or `r.old` of an earlier MERGE of the chain); a value a projection between the chain's operators computed (`SELECT UPPER(r.source.k) AS uk ...`, then `ON target.k = source.uk`: write `UPPER(source.k)` in the `ON` itself, which batches); and a volatile key (`uuid()`). A chain with an `UNNEST` between its stateful operators also runs one event at a time.
  - **Errors are the same as one event at a time:** DataFusion evaluates an expression on every row of a batch, where one event at a time evaluates it only on the rows that reach it (the right side of an `AND` whose left side rejects the row, a `CASE` branch, an operator after a filter). So where a wave of several events fails, Koral takes back what the wave wrote and runs its events one at a time, which gives their results up to the failing event and then its error, or no error at all.
  - A NULL key matches no stored row, as `=` with NULL is never true. An `INSERT` of a row with a NULL key fails the job, because key columns are NOT NULL; guard the clause (for example `WHEN NOT MATCHED AND source.k IS NOT NULL`) when the input may hold NULL keys.
  - A state table's columns are recorded with its state. Declaring it differently later is refused, as the stored rows would be misread.
- **Delivery and recovery:**
  - Koral reads every compression codec Kafka uses.
  - **A job whose broker is gone waits, and warns.** While a source cannot read a partition (its broker does not answer, the connection drops, the leader is moving or unknown, or the topic has gone) it keeps trying, as Kafka's consumer does, with no time limit. It logs a warning naming the broker, topic and partition when this starts and about once a minute while it lasts, and another line when it reads again. The job can still be stopped. An error that trying again cannot put right, such as an offset that is no longer there or a refused authorisation, stops it. **Writes that are waiting still stop the job** after `properties.delivery.timeout.ms` (see [Writing to Kafka](#writing-to-kafka)), so a job that is writing when its broker goes stops after about that long. Koral waits 10 seconds for a connection and 30 seconds for the answer to a request, as Kafka's clients do by default. The offsets a job starts from are asked for for up to 30 seconds, so a wrong broker address stops the job at start-up. A sink resends only the batches that were not written, sends nothing newer for their partitions until they are, and carries on with the other partitions. A retried write may appear twice, which at-least-once allows.
  - **At-least-once delivery:** source offsets are checkpointed only after the rows they produced have been acknowledged by Kafka. A job restarted after a crash may write some rows again.
  - **Known gap until transactions, with a `GROUP BY` over changes:** after a crash, a group that the replay never visits keeps the last row sent before the crash, so its row in the sink can stay out of date until the group next changes; that includes groups with a random key, such as `uuid()`. With `--mini-batch-enabled` and a `GROUP BY` over another's changes, a row that moves to another group and back can leave that other group's row out of date the same way.
  - **Known gap until transactions, with a `MERGE` and `--mini-batch-enabled`:** if a key's result changed and changed back since the checkpoint and the replay reads both changes in one batch, the `MERGE` returns no row, so the last row it sent before the crash stays the latest in Kafka. The table in fjall is right.
  - **A step's rows move in bounded chunks.** A watermark that makes many keys due at once — calendar maintenance over every key, the windows it closes, or a close made by a row in the middle of a batch that takes the windows the batch closes past a chunk's worth, or that comes after the batch's `UNNEST`s have made 10,000 rows where an `UNNEST` follows the window in its stage, or whose own `UNNEST` rows are cut into pieces, whose remaining rows run when the step ends — is worked through in chunks of at most 10,000 due timers (`pipeline::STEP_CHUNK_KEYS`), read from the timers a chunk at a time: each chunk is evaluated, run through the operators after it, the join and the `MERGE`, and written to the sink before the next chunk is computed, so no batch of a step holds more than one chunk's work. Where the result's key can be read from the rows that make a step due, a chunk takes whole result keys, each key's rows the ones one unbounded batch writes for it, in the same order, and ends at the end of a key; only a key with more than 10,000 due timers is split, 10,000 at a time. Where it cannot (a `GROUP BY` key computed from another `GROUP BY`'s aggregate, a `HAVING` between `GROUP BY`s, a lookup over aggregates, or, for a key evaluated from the operator's rows, a filter between them), a chunk is the next 10,000 timers in due order. A stream sink's rows keep the order one batch writes them in where no key is split. `UNNEST` hands on at most 10,000 rows at a time, a longer list being split between two of them, and in a keyed stage a batch or a step can stop and checkpoint between two such pieces (the rows and the part of the list not yet handed on are stored with the checkpoint; a step runs them before it takes more work). Where a `MERGE` or lookup of the same state table comes both before and after an `UNNEST` in one chain, the elements of one list run together up to 10,000 at a time, so a lookup for a later piece sees what a `MERGE` after it wrote for an earlier piece of the same list, while elements of one piece do not see each other's writes. **Rows due at the same time are written in (due time, key group, key) order**: windows close in end-time, key group, key order and a `GROUP BY`'s calendar changes in due-time, key group, key order, the same on every run and after any restart. When the chunks are cut by another key than the one that is due (a window or a `GROUP BY` feeding a result keyed differently), the step sorts more than 10,000 due keys through the store rather than in memory, so within a chunk a result key's rows stay in that order. **A result can be written before all the work behind it is in.** The last row written for each key is the right one, except through a `MERGE` whose source key has left the result (below), but a step or a long list cut into pieces can write a key several times: a key with more than 10,000 due timers in one step once for each 10,000; a key of a step whose result key is not known from the due rows once for each chunk that touches it; a `GROUP BY` after `UNNEST` once for each row (with `--mini-batch-enabled`, once for each 10,000 rows). So which intermediate rows a `GROUP BY` writes depends on where steps are cut and, with `--mini-batch-enabled`, on batching, and **a query has to be valid for every intermediate total**: `100 / SUM(n)` fails the job if the sum of the work seen so far is zero, even if the final sum is not. A join can briefly combine one side from before the step with another from after it (a side whose first rows have not arrived gives NULLs), a `HAVING` can delete a key and bring it back, and a `MERGE` applies each partial row. **A `MERGE` never removes a target row when its key leaves the result**, so a `HAVING` before a `MERGE` that can turn false as a total grows (`SUM(n) < 20000`, say) can leave the row of a partial total in the state table, and as the last row the `MERGE` returned for that key, even where the final total never satisfied the `HAVING`. That happens where a key's work arrives in more than one batch or step, and also where one step or one `UNNEST`'s rows are cut into pieces. A batch is run through every `INSERT` on its source before any of their watermark steps, so when two `INSERT`s write the same sink a batch's rows from different `INSERT`s interleave differently, and if both write the same key of a keyed sink that key's final row can be the other `INSERT`'s; each `INSERT`'s own rows keep their order (a `UNION ALL` branch is its own pipeline, so the same holds between two branches). Between chunks the job checkpoints when one is due (the interval has passed, or a chunk took an operator past its share of the cache): the work not yet run is still in the operators' timers (and, for what an `UNNEST` had left, with the stored input), which the checkpoint stores, and a restart first finishes the step before it reads input. A join's step sorts all its sides' due keys by the join key the same way (through the store above 10,000), so it holds one chunk at a time too, splitting a join key only if it has more than 10,000. Open windows are stored under their key group and key hash in a ranged keyspace, with the full encoded key at the front of the value, so a checkpoint writes only the windows opened, changed or closed since the last checkpoint, not every open window; a step that closes windows and checkpoints mid-way rewrites only the keys it touched.
  - **A key leaving a joined result can keep a row that depends on arrival order.** When a key leaves a joined result at the same event time as another change for it arrives from a different stage, the saved row can depend on which arrives first, at any `--cores`, including 1. Rows of keys that stay in the result are exact. Two known cases are the session average at the day rollover, and a join of totals first grouped by a key that does not contain the join key, which can save a mix of values from just before and just after one batch (with mini-batch off, one record). This is Flink's behaviour for ties between upstream instances.
  - **A continuously updated result is right after a crash.** Koral relies only on its own state in fjall, never on what the destination topic holds. A crash takes fjall back to the last checkpoint but not Kafka, so a stored last result says nothing about Kafka. Koral therefore assumes at every start that it has sent nothing: the first time a key's result is worked out in a run, it sends that row, or a delete if the key is not in the result, even when it equals the last result stored at the checkpoint. Later in the same run a result equal to the one this run last sent for the key is skipped. What was sent is known only in memory, in the capacity-bounded operator caches, so a key read back from the state store after it left the cache counts as not sent and repeats once. The last result stays in fjall for the job's own steps (the old row a later `GROUP BY` takes away, and the side row a join builds its combined row from); a `GROUP BY` over changes gets each key's old and new row, with both equal to its last result when the key's first result in the run is a repeat for the sink, so a repeat is counted net zero downstream, not twice. A checkpoint waits for Kafka to acknowledge everything sent before it records offsets, and a restart goes back to the state and offsets of that checkpoint and reads the input again.
  - **All state lives in fjall; process memory holds fjall's caches, capacity-bounded operator caches, changes since the last checkpoint and the current step/chunk.** A structure sized by total keys, windows or members is a defect. **One path does not meet this yet:** an aggregate over changes that gathers its values (`ARRAY_AGG`, `STRING_AGG`, `DISTINCT`, exact percentiles and `MEDIAN`) holds as much as its group. When each key next has work (a window's end, a calendar change) is kept in a timer table per operator, in blocks of key groups and due-time order, and memory holds only the earliest 10,000 of them for each such operator; a restart reads just those and loads no key or window.
  - State-table rows, open windows, watermarks and source offsets are written together in one atomic batch to the state store, a [fjall](https://github.com/fjall-rs/fjall) database in the state directory's `store/` folder (its `*.jnl` journals, `keyspaces/`, `version` and `lock`), and synced to disk before the checkpoint completes, so after a crash the state always matches the position the job resumes from. Each state-table row and grouped aggregate is stored under the 128-bit XXH3 hash of its key, with the key itself kept once in a second table while the row exists, so keys of any length are stored; rows are listed in key order by sorting in memory. Two different keys with the same hash would share a row; with *n* keys the chance is about n²/2^129 (about 1 in 10²¹ for a billion keys), so Koral does not check for it. Open windows instead live in a ranged keyspace, each stored under its 2-byte big-endian key group (`keygroup::key_group`) and the 16-byte XXH3 hash of its encoded key, with the full encoded key at the front of the value; so keys of any length are stored, an instance restores only its own key-group range, and a checkpoint writes only the windows that changed. Each checkpoint rotates the memtable of a keyspace once the writes it has taken since its last rotation reach about `--state-max-memtable-size` (16 MiB by default), so every keyspace keeps a bounded amount of unflushed data; fjall's default (a 64 MiB memtable per keyspace with no total cap) otherwise lets a job with many state tables hold a gigabyte or more. A window query changed since its state was stored is refused. A state directory written by an older Koral (one holding `state.redb`) is refused and needs a new `--state-dir`.
  - After a clean stop it resumes exactly where it stopped.
  - **A source table's declaration is not stored with the state.** An edit that leaves the plan of the stateful operators as it was, such as a computed column's expression, is not checked when a restart resumes from stored state, as in Flink, whose savepoints restore each operator's state by ID and not the query's expressions. Stored state keeps the values the old expression gave while new rows carry the new one's, so open windows and grouped aggregates can hold both; start from a fresh state directory after such an edit when they must not mix. An edit that changes the stored plan (for example a referenced column's type) is refused like any changed window or `GROUP BY` query, and a state table declared with different columns is refused too.
- **Refused clearly rather than run wrongly:** anything not built yet, for example state-table joins, windows sized in months, `JSON_TABLE`, `JSON_OBJECT`/`JSON_OBJECTAGG`, joins other than state-table lookups and joins of changing results, ARRAY columns in state tables, and a state table used by more than one `INSERT`.

**Known shortcomings**, documented next to the code:

- **Throughput:** events run through a MERGE chain whose keys do not all come from the event (above) one at a time; windows take a batch's rows in runs, split only where the watermark may close a window (`Pipeline::buffer`).

  **KOR-84 comparison, old and new builds under the same load**: old is main
  `4eed8a9c1027e982a61a5941f6c4ad28d34f1662`, new is the readers-and-writers change
  (KOR-84); release build, Apple M1 Max, Kafka 4.1 in Docker on the same machine. Two
  rounds, each round running every benchmark on the old build and then on the new one, with
  the 1-minute load average under 10 at the start of every run (each run's load is listed in
  the PR; other sessions used the machine throughout). Each
  benchmark is run with `KORAL_TEST_BROKER=localhost:9092 cargo test --release --test it
  <filter> -- --ignored --nocapture --exact`, with `<filter>` the command filter below.
  Each run except the calendar benchmark checks its output against an independent model.
  Each figure is events per second with the timed section's CPU/wall beside it: the
  process's user and system CPU time divided by that section's wall time. Linux's
  `getrusage` counts every thread, macOS's counts one, so the test helper sums every
  live thread's time from Mach there (validated with two one-second busy threads: 2.05 s).

  | Benchmark | Command filter | Old `4eed8a9` run 1 | Old run 2 | New run 1 | New run 2 |
  | --- | --- | --- | --- | --- | --- |
  | GROUP BY, all keys in memory (1,000,000 events, 100,000 keys) | `group_by::broker::throughput` | 544,047 (0.33) | 405,556 (0.28) | 887,829 (0.72) | 903,489 (0.89) |
  | GROUP BY, 10,000-key cache | (same run) | 491,897 (0.59) | 228,149 (0.30) | 484,032 (0.67) | 546,038 (0.79) |
  | Calendar GROUP BY (1,000,000 events, 100,000 keys, 90 days) | `calendar::broker::calendar_throughput` | 271,294 (0.67) | 278,849 (0.67) | 371,509 (0.97) | 373,878 (1.03) |
  | Identity job (200,000 events) | `identity::broker::identity_throughput` | 71,812 (0.54) | 75,778 (0.57) | 92,432 (0.74) | 90,179 (0.73) |
  | Session windows (500,000 events, 27,131 sessions) | `sessions::broker::session_throughput` | 77,362 (0.86) | 81,152 (0.87) | 72,528 (0.90) | 86,679 (1.00) |
  | Enrichment (500,000 events, 50,000-row table) | `enrichment::enrichment_throughput` | 469,453 (0.61) | 483,792 (0.63) | 475,786 (0.72) | 505,467 (0.76) |

  The timed section includes planning, opening the state store and topics and the checkpoint
  flush waits. Over the steady-state phase alone (first batch taken to last batch taken) the
  new build's CPU/wall is 0.71 for the identity job and 0.89 for enrichment; the rest of
  each job's timed section is its one-threaded pipeline, which KOR-85 spreads over cores,
  waiting on fetches and produce acknowledgements. KOR-84's reader and writer tasks do run
  in parallel (the old build's steady-state phases are 0.65 and 0.78), but these two
  small-event jobs do not average more than one core over the whole timed section; the
  calendar and session benchmarks reach about one core (0.90-1.03). Sessions was mixed:
  slower than the old build in round 1 and faster in round 2. The absolute figures are
  lower than the earlier baseline's because other sessions kept the machine at a load
  average of 3.5-10 throughout these runs; the old and new runs alternate within each
  round, so they share it.

  **KOR-92 comparison, main and the instances build under the same load**: main is
  `dbd9ee9` (KOR-85), new is the parallel-instances change (KOR-92); release build, Apple M1
  Max (10 cores), Kafka 4.1 in Docker on the same machine, `--cores` at its default (every
  core), and once at 1 core. Two rounds, each running every benchmark on main and then on
  the new build; the 1-minute load average at each run's start was 8 to 18 (other sessions
  used the machine throughout, so the absolute figures are low and the pairs, which
  alternate, are what compare). The enrichment 8-partition row reads 5,000,000 events from an
  8-partition topic and checks the output's count and checksum against the join computed in the
  test. Each cell is events per second; the line below the table is the new build's CPU/wall
  over the **steady-state phase** (first batch taken to last batch taken, every thread of the
  process), which is the figure the instances change is about; main has no such measure, and
  its whole-section CPU/wall was 0.7 to 1.0 in every run.

  | Benchmark | Main run 1 | Main run 2 | New run 1 | New run 2 | New at 1 core | New steady-state CPU/wall (run 1, run 2, at 1 core) |
  | --- | --- | --- | --- | --- | --- | --- |
  | GROUP BY, all keys in memory (1,000,000 events, 100,000 keys) | 919,417 | 974,371 | 914,842 | 1,011,785 | 1,000,273 | 3.31, 3.37, 1.96 |
  | GROUP BY, 10,000-key cache | 533,912 | 547,209 | 871,758 | 858,554 | 888,243 | 3.70, 2.82, 1.76 |
  | Calendar GROUP BY (1,000,000 events, 100,000 keys, 90 days) | 328,993 / 342,599 | 346,874 / 361,894 | 300,450 / 345,846 | 303,233 / 351,139 | 306,705 | 1.40, 1.34, 1.31 |
  | Identity job (200,000 events) | 86,565 | 98,063 | 109,648 | 115,704 | 111,756 | 1.47, 1.46, 0.90 |
  | Session windows (500,000 events, 27,131 sessions) | 84,244 | 86,855 | 89,929 | 107,376 | 112,743 | 1.48, 1.63, 1.71 |
  | Enrichment (500,000 events, 50,000-row table, 1 partition) | 492,572 | 524,586 | 612,941 | 606,638 | 603,334 | 1.38, 1.37, 1.25 |
  | **Enrichment (5,000,000 events, 8 partitions)** | 780,104 / 843,745 | 838,996 / 844,701 | 1,514,133 / 1,372,424 | 1,344,786 / 1,437,486 | 1,061,419 | **6.89, 6.36** / 7.64, 7.36, 7.64 (third round), 1.34 |

  Where a cell holds two figures, the first is the run in the table's first measurement and the
  second the run after the audit's fixes (below). The enrichment line the ticket sets,
  steady-state CPU/wall of at least `min(--cores, 8) / 2` (here 4): 6.36 to 7.64 on 10 cores,
  with all 8 source instances that own a partition taking 625,000 rows each and the other two
  taking none. **The calendar benchmark** was 9 to 13 percent slower than main in the first
  measurement. The cause was not the thread between the source stage and the GROUP BY: when the
  sources ended, the last checkpoint was triggered while the GROUP BY was still in the step the
  end made due, so the step parked at the end of time, was snapshotted, and was re-planned, and a
  second last checkpoint followed. The last checkpoint of a job whose sources ended now waits for
  the step instead (a stopped job's may still park it). Measured alternately over three rounds,
  at a load average of 11 to 28: main 342,599, 361,894 and 349,024 events/s; new 345,846, 351,139
  and 342,877. The single-partition benchmarks have nothing to spread over cores, so their
  steady-state CPU/wall is 1.3 to 1.7 (3 to 3.7 for the GROUP BY).

  **KOR-86 comparison, keyed stages on every core, alternating main and the new build**:
  main is `bd70c24` (KOR-92), new is KOR-86; release build, Apple M1 Max (10 cores), Kafka 4.1
  in Docker on the same machine, `--cores` at its default (10), and 8-partition input topics
  with 10,000,000 events over 100,000 keys (the calendar query also spans 90 days, with all
  keys aged to the end of time). Two rounds, alternating the benchmark on main and the new
  build; the 1-minute load average at each timed job's start was 12.0-14.8 (other sessions and
  system processes used the machine throughout). Each cell is events per second with the
  **steady-state CPU/wall** (first source batch taken to last, every thread of the process) in
  parentheses and the load average at that run's start after `@`. The ticket's line is
  `min(--cores, 8) / 2` = 4 on 10 cores.

  | Benchmark | Main run 1 | Main run 2 | New run 1 | New run 2 |
  | --- | --- | --- | --- | --- |
  | GROUP BY, all keys in memory (10,000,000 events) | 6,139,477 (4.29) @12.0 | 6,391,928 (4.86) @14.8 | 6,511,192 (5.67) @12.2 | 6,594,433 (5.83) @14.4 |
  | GROUP BY, 10,000-key cache (shared across instances) | 6,183,548 (3.20) @12.0 | 6,646,067 (4.04) @14.1 | 6,644,890 (4.07) @14.0 | 7,144,522 (4.28) @14.4 |
  | Calendar GROUP BY (90 days, 10,000,000 events) | 443,381 (1.24) @14.3 | 436,117 (1.32) @13.0 | 1,485,532 (4.93) @12.7 | 1,399,656 (4.74) @12.5 |

  Every new run had all 10 of 10 keyed instances taking rows. The key-group hashing cost
  (encoding and hashing the routing keys in exchanges, excluding evaluating key
  expressions) was measured once during these benchmark runs, separately from the CPU
  line, and is not timed in production: 594.2 and 574.5 ms (15.4% and 15.2% of steady CPU)
  for the in-memory GROUP BY; 854.2 and 608.7 ms (24.9% and 17.7%) for the cached GROUP BY;
  and 591.9 and 589.9 ms (2.1% and 2.1%) for the calendar benchmark. The calendar benchmark also reports the start-up scan time of a
  populated calendar schedule: on a restart from a checkpoint holding 100,000 scheduled
  changes (8 partitions, 10 instances) the instances' restore scans (restored one after
  another while the run is built, summed in `JobReport::schedule_scan_nanos`) took 409.48 and
  403.22 ms in the two rounds, about 41 and 40 ms per instance (measured when a restart loaded the whole schedule; it now reads only the earliest 10,000, into the timer buffer). Main's calendar job kept the keyed GROUP BY on one thread
  (whole-section CPU/wall 1.22-1.23); the new build spread it over 10 instances and wrote
  about 5.1 million changed rows per run.

  The load average of the shared machine touched 19.8 and 34.9 during two earlier GROUP BY
  attempts; under that contention the new build measured 5.11 / 3.21 and 4.68 / 3.32
  steady-state CPU/wall (in-memory / cached) on those attempts. Neither attempt was used for
  the paired rounds above, where the loads were 12.0-14.8 and the line was met. Main was not
  run at those high-load starts, so those attempts are disclosed rather than compared; the
  load is recorded with every accepted run so the CPU figures are read against it.

  The figures below record how each change moved them, measured on the builds named there. Baseline, release build on an Apple M1 Max with other light work, Kafka 4.1 in Docker on the same machine, a checkpoint every 200 ms, the two benchmarks run alternately twice (`cargo test --release --test it identity_throughput -- --ignored --nocapture`, then the same with `session_throughput`): Arcstream's identity job (two state tables, two lookups and two MERGEs per event) over 200,000 events ran at about 24,700 and 25,000 events a second, and its session job over 500,000 events (27,131 sessions) at about 63,100 and 65,000, where the build before KOR-64, which added the rows to windows one at a time, ran at about 25,300 and 26,500 and this build at about 80,900 and 82,600 (the three builds run alternately, on a machine that other sessions were also using, load average 10 to 54). The session job closes a session about every 18 events, which ends a run; open windows are kept indexed by the end they close at, so an advance touches only the windows it closes, and the windows one input batch closes are held until its rows are added and then evaluated and run through the operators after the window as one batch. That gives the same rows in the same order because closes at different watermarks close windows at different ends, and it is done only when every grouped operator after the window keys on the window column; a second window, a MERGE, a lookup of a table the pipeline writes, or a continuously updated GROUP BY after the window keeps closes one at a time. In a profile of the new build the batch's closes and the rows they emit take about a quarter of the job (533 of 2,368 samples, 22.5%), down from about half (1,263 of 2,691, 47%); what remains of them is evaluating each closed window's aggregates and running them through the downstream GROUP BYs, and the rest is mostly adding rows to windows, decoding JSON and checkpoints. Aggregates whose result depends on how rows are split into update calls (a float sum, an approximate percentile) are still fed one row at a time, and where a variance, covariance or similar aggregate would change its state when an empty one is merged in, rows are still batched in runs; what is kept is the per-row merge of an empty accumulator that Koral did before batching, for aggregates that are not batch-safe. Each checks its output against an independent model, so a broken run cannot report a number. A lookup of a table nothing in the INSERT writes runs on whole batches: enriching 500,000 events from a 50,000-row state table (`LEFT JOIN`, one in ten events without a match, same setup as above, the earlier row-by-row lookup and the batch lookup run alternately twice, `cargo test --release --test it enrichment_throughput -- --ignored --nocapture`) ran at about 289,000 and 298,000 events a second before and 557,000 and 565,000 after; each run checks every output row against the join computed in the test. On fjall (KOR-81) it ran at 489,575 and 495,559 events a second, against redb main's 555,211 and 559,242 run alternately (1-minute load average 7, 5, 7 and 9 when the four runs started). The timed job creates no keyspaces — the fill job does, outside the timing — so the gap is the journal replay when the store is reopened (116 ms against 5 ms on redb) and the point lookups (263 ms against 133 ms over 500,000 lookups before the hash-order probe). Sorting each lookup's hashes before probing (KOR-81) raised this figure from 407,086 and 436,877 at comparable load; the earlier cached GROUP BY figures (444,815 and 459,223) were measured under much heavier load (1-minute load average 46 and 14), and this build's cached results range from 304,454 to 511,535 between runs, so they are not compared here. The identity job's chain takes every key from the event, so it runs in waves (above): measured the same way, the build before waves and the waves build run alternately twice (`identity_throughput`, 200,000 events, a checkpoint every 200 ms, a Kafka 4.1 container on the same machine), it ran at about 28,900 and 29,400 events a second before and 95,300 and 93,500 after (3.2 times), with identical output (each run is checked against the oracle). On fjall (KOR-81) the same benchmark ran at 61,879 and 73,822 events a second, against redb main's 83,311 and 88,238 run alternately (1-minute load average 9 and 10 when the fjall runs started, 8 and 9 for redb): 16-26% behind from the same one-time keyspace creation and point lookups, while on a RAM disk it runs at 92,300 against redb's 88,700. The machine was loaded by other builds (load average 46 at the first run's start, 29 at the last), and the alternation puts that on both sides. The wave run's time is no longer mostly the chain: in a profile of an earlier build of it (before a failed wave was made to run one event at a time, which the numbers above include), for the 200,000 events, 1,103 waves (about 180 events each) took 0.19 s to find and 0.61 s to run (the second MERGE 0.32 s, the lookup 0.15 s, the first MERGE 0.12 s) out of 2.06 s, and the rest, about 1.2 s, is reading, decoding and encoding JSON, Kafka and checkpoints, which the earlier run spent as well (6.8 s in all, so about 5.6 s in the chain); the job cannot run more than about 5 times faster than before by batching the chain alone. A continuously updated `GROUP BY` takes whole batches (the figures here were measured working each result out once for a batch, which is `--mini-batch-enabled` today), and keeps `COUNT`, `SUM`, `MIN`, `MAX` and `AVG` in its own compact state (other aggregates use DataFusion's accumulators). Run alternately twice with the build before KOR-72 (2fcc678) on a machine other sessions were using (1-minute load average 15 to 47 when the runs started), its 1,000,000-event benchmark over 100,000 keys ran at 745,000 and 887,000 events a second with every key in memory, and 557,000 and 549,000 with a 10,000-key cache, so most keys are read back from the state store; the build before it ran at 863,000 and 950,000 and at 536,000 and 539,000. On fjall (KOR-81), run alternately with redb main the same day (1-minute load average 3 to 7 when the four runs started), the same benchmark ran at 727,124 and 777,510 events a second with every key in memory and 507,474 and 511,535 with a 10,000-key cache, against redb main's 919,345 and 925,353 and 556,781 and 575,002: redb won both pairs, by 16-21% in memory and 9-11% cached. Most of that is fjall's one-time durable keyspace creation — about 12-17 full syncs per new keyspace on macOS, paid when a job first checkpoints a table — and the point lookups the capped cache makes; on a RAM disk, with the syncs removed, fjall still ran at 972,000 and 983,000 events a second in memory against redb's 1,043,000 and 1,053,000 (about 7% behind, which the syncs do not explain), while with the 10,000-key cache it ran at 585,000 against redb's 614,000 before the hash-order probe and 605,000-618,000 after, level with redb. Those two earlier builds' runs differ by up to 19%, and later runs under heavier load were slower for both, so no difference between the build before KOR-72 and it is resolved (release build, Apache Kafka 4.1 in Docker on the same machine; `cargo test --release --test it group_by::broker::throughput -- --ignored --nocapture`). With calendar maintenance, a profile-style query (a lifetime count, 1-, 7-, 30- and 90-day counts, last seen and an "active in the last 30 minutes" flag) ran at 287,000 and 295,000 events a second over 100,000 keys and 90 days of events, including every key's daily changes as time passes, and the build before KOR-72 at 286,000 and 292,000 (`cargo test --release --test it calendar_throughput -- --ignored --nocapture`). On fjall (KOR-81) it ran at 265,560 and 269,387 events a second, against redb main's 303,198 and 298,763 run alternately (1-minute load average 10 and 8 when the fjall runs started, 10 and 8 for redb): the one-time keyspace creation and about 80 ms more open time leave it 10-12% behind, and its lookups are negligible; on a RAM disk it runs at 330,000 against redb's 333,000. The five throughput tests run on tokio's multi-threaded test runtime, as the `koral` binary does (KOR-84); every other test keeps tokio's default single-threaded test runtime. Rolling counts over the same days share one state per day. The same runs measured before Koral kept its own aggregates: 600,000, 335,000 and 97,000.
- **One `INSERT` per state table:** a state table or MERGE view may be used by only one `INSERT` for now.
- **Partitions:** they are discovered only when a job starts.
- **Idle partitions:** every partition holds the watermark back until it has data, and one that stops receiving data holds it where it stopped, as in Flink without an idle timeout. Marking a silent partition idle (`table.exec.source.idle-timeout`) is not supported yet.

**Known differences from the contract.** Koral follows DataFusion's SQL semantics where
they differ from Flink's (documented in `src/pipeline.rs`):

- Integer overflow raises an error instead of wrapping as in Flink.
- A select list may not repeat a column name; alias one of them.
- **Float keys:** in state-table keys, `-0.0` and `0.0` are different keys, and `NaN` matches `NaN`.

## Reading from Kafka

A source reads a topic as Kafka's consumer does. Each source partition has a reader task that
keeps its fetch compressed and unpacks one record batch at a time into a piece, up to the room
left in `--read-buffer-size` (or the end of the fetch), decodes that piece in parallel chunks
on up to `--cores` threads, waits for the whole piece, and delivers its rows in offset order
(see [Running a job](#running-a-job)). The fetch limits are in compressed bytes, under Kafka's
names:

| Option | Default | What it is |
| --- | --- | --- |
| `connector` | required | `kafka`. |
| `topic` | required | The topic to read. |
| `format` | required | `json` (one JSON object per record) or `raw` (the whole record value is the table's one STRING or BYTES column; a record without a value is NULL). |
| `properties.bootstrap.servers` | required | The broker addresses to connect to. |
| `scan.startup.mode` | earliest-offset | `earliest-offset` or `latest-offset`: where a job without a checkpoint starts. |
| `scan.bounded.mode` | unbounded | `latest-offset` reads to the end of the topic when the job starts and the job finishes; `unbounded` keeps reading. |
| `properties.max.partition.fetch.bytes` | 1048576 | The most compressed bytes the broker may return for one partition in one fetch. As in Kafka, a first record batch larger than this is still returned. |
| `properties.fetch.max.bytes` | 52428800 | The most compressed bytes the broker may return for one fetch request. As in Kafka, a first record batch larger than this is still returned. |

The two fetch options are refused on a table that is only written to. An invalid value (not a
whole number, 0, negative, or above 2147483647) is refused when the job starts.

## Writing to Kafka

Koral writes as Flink's Kafka sink does, through a producer in the shape of Kafka's. Each
instance that writes a sink has one of its own, with its own connections:

- each partition has a batch that rows are added to;
- a batch is sent when it is full, when it is `linger.ms` old, when the buffer is full, or when a
  checkpoint waits for it;
- one request to a broker carries a batch for each of its partitions that has one, up to
  `max.request.size`, the partitions taking turns;
- each connection has one request in flight, so a partition's rows stay in order when a batch is
  resent;
- a record batch is compressed when it is closed, unless its codec is `none`: only the records
  after the batch header are compressed, as Kafka's record batch format requires, so the codec in
  the batch attributes lets any Kafka consumer read it, and the length and CRC cover the
  compressed bytes.

The settings are Kafka's, given per table as `'properties.<name>'`:

| Option | Koral's default | Kafka's default | What it is |
|---|---|---|---|
| `properties.batch.size` | 524288 | 16384 | Bytes a partition's batch is filled to. 0 sends one record in each batch. |
| `properties.linger.ms` | 5 | 5 | Milliseconds a batch that is not full waits for more rows. 0 sends at once. |
| `properties.max.request.size` | 8388608 | 1048576 | Bytes of batches one request takes. A larger batch goes in a request of its own. |
| `properties.buffer.memory` | 33554432 | 33554432 | Bytes of batches queued and in flight at which a writer takes no more rows. |
| `properties.delivery.timeout.ms` | 120000 | 120000 | Milliseconds after a batch is started by which it must be acknowledged, or the job stops. If not set, it is raised to `linger.ms` plus `request.timeout.ms` when that is larger. |
| `properties.request.timeout.ms` | 30000 | 30000 | Milliseconds a write waits for the broker's answer before it is tried again. |
| `properties.compression.type` | zstd | none | The codec for each record batch: `none`, `lz4`, `snappy`, `gzip` or `zstd`. Compression shrinks the topic and the network bytes written, at the cost of CPU on the writing job; records, keys and deletes are unchanged and any Kafka consumer reads them. |

Koral's batches are larger than Kafka's by default, so that a request costs less per row where a
round trip costs something. Each value is a whole number. A `batch.size` above `buffer.memory`, a
`delivery.timeout.ms` that is set below `linger.ms` plus `request.timeout.ms`, a
`properties.compression.type` other than the five names above, and any other `properties.*`
option, is refused when the job starts.

- **Compression:** `properties.compression.type` defaults to `zstd` because on the measured
  four-core jobs it made the topic about six times smaller; `none` writes the same bytes as
  before and does no compression work. `zstd` needs Kafka 2.1 or later; on older brokers set
  `properties.compression.type` to `lz4`, `snappy`, `gzip` or `none`. On the measured four-core
  jobs, a job reading one partition wrote about 250,000 events/s with zstd
  against 460,000 with none, because one writer compresses for one partition, and the gap is
  small with four partitions; the heavy identity job took the same time with 6% more CPU.
  The codecs are pure Rust: `lz4_flex` writes the LZ4 frame format with independent 64 KiB
  blocks, no block or content checksums and the mandatory frame header checksum, as Kafka's
  producer does; snappy uses the xerial block framing (32 KiB blocks) Kafka uses; gzip uses
  `flate2` through `kafka-protocol`; and zstd uses `zrip` at Kafka's default level 3, with one
  reusable encoder per writer (about 2 MiB of tables and workspace after batches of 512 KiB)
  and no long-distance matching or adaptive level. Reading a zstd topic uses `ruzstd`;
  reading lz4, snappy and gzip uses `lz4_flex` and `kafka-protocol`. `batch.size` is still
  the uncompressed size the batch is filled to before it is compressed, and `max.request.size`
  and `buffer.memory` still check a row's uncompressed size, as Kafka's producer does.
  `buffer.memory` counts a queued or in-flight batch by its uncompressed size, as Kafka's
  buffer pool charges the batch buffer rather than its compressed output, so compression does
  not let a writer take more rows before its backlog is full. Once a batch is closed only its
  compressed bytes are kept. A request packs closed batches by their compressed wire bytes up to
  `max.request.size`; a batch still being filled counts at its uncompressed size until it is
  closed. A batch whose compressed payload is larger than its records (as for random data) is
  still sent with that codec, as Kafka's producer does; it is not sent uncompressed. The
  compression level options (`compression.gzip.level`, `compression.lz4.level`,
  `compression.zstd.level`) are not supported.
- A row whose record is larger than `max.request.size` or `buffer.memory` stops the job with an
  error naming the option.
- The broker has its own limit on a batch (`message.max.bytes`, about 1 MiB by default, which a
  topic may change). A batch above it stops the job with the broker's error: Koral does not split
  a batch and resend it, as Kafka's producer does, so keep `batch.size` below the topic's limit.
- **A broker that stops answering does not leave a job hanging.** A write that has no answer in
  `request.timeout.ms` is tried again, on a new connection, at the partition's leader as it then
  is (asked of another broker first), so a leader that is replaced costs one such wait. `delivery.timeout.ms` counts from when a
  batch is started, as in Kafka: linger and the time it waits behind other batches are part of it.
  When it runs out the job stops, naming the partition and the broker, whether or not the batch
  was ever sent; through a long broker stall, the batches waiting in the buffer expire too. The
  job's input is read again from the last checkpoint when it restarts.
- **Rows can appear twice without a restart.** A write that is tried again, after no answer or
  after the broker says it no longer leads, may already be stored. Koral sends nothing newer for
  that partition until the write is acknowledged, so a repeat that follows the first copy leaves
  a key's final value unchanged.
- A writer's memory is bounded by `buffer.memory`, plus the one hand-over of rows (at most 10,000)
  that crossed it, plus the requests being sent, plus compression's working space. Compressing a
  batch holds temporary space: its compressed bytes and, for gzip and snappy, a copy of the
  records, up to about two more copies of that batch (a batch may exceed `batch.size` for a
  single large record, up to `min(buffer.memory, max.request.size)`), and LZ4's frame encoder
  keeps about 128 KiB of buffers while it runs. With zstd, the default, each writer keeps one
  reusable encoder; it held about 2 MiB of tables and workspace after 512 KiB batches, and grows
  with the largest batch it compresses. A writer set to `none` holds only the batch buffers and
  the hand-over. The buffer fills only while the broker is slower than the job. With N sinks on
  C cores each writer is bounded by `buffer.memory` plus the hand-over and requests, and, unless
  its codec is `none`, the temporary batch space and per-writer encoder state described above.

## Running a job

```sh
cargo run --release -- run job.sql --state-dir ./state/job
```

The job runs until its bounded sources are read or it receives Ctrl-C or SIGTERM. It then
writes a final checkpoint, and the next run with the same `--state-dir` resumes from there.
Each job setting is a flag with an environment variable (the flag name upper-cased, dashes as
underscores, for example `--read-buffer-size` / `KORAL_READ_BUFFER_SIZE`):

| Flag | Default | What it does |
| --- | --- | --- |
| `--state-dir DIR` | required | Directory for the job's checkpoints. A job resumes from the checkpoint found here. |
| `--checkpoint-interval-ms MS` | 10000 | How often to checkpoint while running. |
| `--group-cache N` | 1000000 | How many keys of each continuously updated `GROUP BY` and each window stay in memory, and how many may change between checkpoints, across the stage's instances divided equally among them (at least one key each). |
| `--read-buffer-size BYTES` | 8 MiB (8388608) | The unpacked bytes each source partition's reader holds: the batch being unpacked, the records and rows being decoded, and the slices waiting for its source instance. The reader stops unpacking when it holds this many unpacked bytes, so it can go over by one record batch. At the limit it waits until the instance has taken enough. Rows handed to the instance are not counted. Plain bytes; 0 is refused. |
| `--mini-batch-enabled` (`KORAL_MINI_BATCH_ENABLED`) | off | Work each continuously updated result out once for an input batch instead of after each row, as in Flink's mini-batch mode. Faster for calendar queries; a result that changes and changes back within a batch is missed, also in the replay after a crash. Applies on every start. |
| `--cores N` | every core available | How many cores the job may use. 0 is refused. |

A job runs its keyed operators as `--cores` parallel instances by key group (source partition
`p` is read by source instance `p % --cores`; row-wise state-table chains and windows with no key
run at one instance, with the reason logged), and a job may restart with a different `--cores`.
A restart from a checkpoint holding a parked step, or input read ahead and not yet run, first
recovers at the stored parallelism, checkpoints, then switches to the requested `--cores`. Each
source partition is read and each sink writer runs as its own task. A source reader keeps its
fetch compressed, unpacks one record batch at a time into a piece up to the room left in
`--read-buffer-size` (or the end of the fetch), decodes the piece in parallel chunks on the
blocking pool (at most `--cores` chunks at once in the job), waits for the whole piece, and then
delivers its rows in offset order in slices of at most 10,000 rows, so reading and writing do
not compete with the operators for one core.

An unbounded source whose topic does not exist yet is waited for, so a job may start before
whatever writes its input; a bounded source's topic must exist when the job starts.

As a container, one job per container: its SQL at `/job/job.sql` and its checkpoints on the
`/state` volume.

```sh
docker build -t koral .
docker run -v $PWD/job.sql:/job/job.sql:ro -v koral-state:/state koral
```

### Tuning the state store

The state store is a fjall database. Every setting below is a `--state-*` flag with a `KORAL_STATE_*`
environment variable (the flag name upper-cased, dashes as underscores), and none is needed:
a setting that is not given leaves fjall's own default, except filter and index partitioning,
which Koral turns on at every level (below), and the memtable rotation threshold, which Koral's
own bound defaults to 16 MiB (below). Sizes are plain bytes. Per-level settings are comma-separated lists from level 0 (the
newest, smallest tables) down, and the last value repeats for deeper levels (a store has 7 levels), so
`4096` is every level and `4096,16384` is L0 at 4 KiB and L1 and deeper at 16 KiB. Invalid values (such as 0
worker threads, a block size outside 1 KiB to 1 MiB, or a malformed list) are refused at start-up, and
the startup log prints every setting, `default` where it was not given.

**Settings applied on every start** (the database-wide settings and the memtable rotation
threshold) can change between runs of one `--state-dir`.

| Flag | Default | What it does |
| --- | --- | --- |
| `--state-cache-size BYTES` | 32 MiB | The block cache for table data, index and filter blocks. Memory use grows to this size and no further. Raise it when the state is larger than the cache and lookups read from disk. |
| `--state-worker-threads N` | cores, at most 4 | Threads that flush memtables and compact tables in the background. At least 1. Raise it when compaction falls behind a heavy write rate; each thread can use a core. |
| `--state-max-cached-files N` | 150 on macOS, 900 on Linux | Table files kept open. At least 10. Raise it when the state spans more files than that, and lookups reopen them; the process's open-file limit must allow it. |
| `--state-max-journal-size BYTES` | 512 MiB | The most journal data kept. At least 64 MiB. Disk use grows to this size; past it fjall flushes the memtables the oldest journal holds. Lower it to bound disk use and the replay after a crash, raise it to flush less often. |
| `--state-journal-compression none\|lz4` | lz4 | Compression of large values in the journal. Each journal entry records its own, so a journal written under another setting still replays. lz4 writes less to disk for some CPU; choose `none` when the values do not compress. |
| `--state-max-memtable-size BYTES` | 16 MiB (16777216) | About how many bytes a keyspace takes between memtable rotations, at least 1. Each keyspace's active memtable is rotated once the writes since its last rotation reach this bound, so it holds a bounded amount of unflushed data; sealed memtables flush asynchronously. Lower it for smaller memtables at more flushes, raise it for fewer flushes at more memory. Applies on every start. |

**Sizing the cache.** The cache does not accept every block: the largest one it keeps is about
0.8 x cache size / shards, where shards is 4 x cores rounded up to a power of two (a very high core count, above 64, uses
fewer shards). The default 32 MiB cache on 10 cores has 64 shards of 512 KiB, so it accepts blocks up to
about 410 KiB. A larger filter or index block that is not pinned is read from disk again on every lookup
that needs it (upstream: lsm-tree issues [326](https://github.com/fjall-rs/lsm-tree/issues/326),
[327](https://github.com/fjall-rs/lsm-tree/issues/327) and
[343](https://github.com/fjall-rs/lsm-tree/issues/343)). Koral partitions filters and indexes by default
(below) so each block stays small. For a keyspace that is not partitioned, raise `--state-cache-size` or pin them.

**Per-keyspace settings** apply to every state, key and ranged keyspace Koral creates. They are
fixed when a keyspace is created: fjall ignores them for a keyspace that exists and uses the configuration
stored with it. They therefore take effect
for a new `--state-dir`. At start-up Koral compares every one of these flags that was given with each existing keyspace,
and refuses to start when one differs, naming the keyspace, the stored value and the flag value; a flag that was not
given is never compared. Use a new `--state-dir` to change one.
Pass the same flags on every run: a keyspace first created by a run without a flag gets the default, and a
later run with the flag is then refused for that keyspace.

**Partitioned filters and indexes are the default** for every newly created state, key and ranged keyspace. Existing ones
keep the layout they were created with and open with no flags. A keyspace first created in an older store gets
the new default, so that store then holds both layouts, which also opens with no flags (a partitioning flag
would be refused for the keyspaces that differ from it). The old layout is fjall's own,
`--state-filter-partitioning false,false,false,true --state-index-partitioning false,false,false,true`;
pass both on every run to create a store that way, or to keep an older store's new keyspaces in it.
Measured on a 4-core Linux machine with the default cache, against the old layout: on a state of about 8.5 GB,
43% less CPU per event and about 60% more events per second; on a state of about 1 GB, about 3% more CPU.

| Flag | Default | What it does |
| --- | --- | --- |
| `--state-data-block-size LIST` | 4096 | Bytes of a data block, 1024 to 1048576. Larger blocks compress better and need less index memory, but read more bytes per lookup. |
| `--state-filter-policy LIST` | fpr:0.0001,bits:10 | The Bloom filter per level: `none`, `bits:N` (whole bits per key, 1 to 100) or `fpr:P` (false-positive rate, at least 0.0000001). More bits per key means fewer wasted reads and more filter memory and disk. |
| `--state-filter-pinning LIST` | true,false | `true` keeps a level's filter blocks in memory outside the cache, never evicted; costs memory proportional to the filters. Acts only on a level whose filters are not partitioned, so turn partitioning off for the levels to pin: with the default partitioning it does nothing. A warning is logged at start-up when it asks to pin a partitioned level. |
| `--state-index-pinning LIST` | true,true,false | The same for index blocks: acts only on a level whose indexes are not partitioned, and a warning is logged at start-up when it asks to pin a partitioned one. |
| `--state-filter-partitioning LIST` | true | `true` splits a level's filters into partitions, so a lookup loads one small block instead of the whole filter. |
| `--state-index-partitioning LIST` | true | The same for index blocks. |
| `--state-data-block-compression LIST` | none,none,lz4 | `none` or `lz4` per level. lz4 shrinks the disk use of a level for some CPU. Use it on more levels when disk space is short, on fewer when reads are CPU-bound. |
| `--state-index-block-compression LIST` | none | The same for index blocks. |
| `--state-expect-point-read-hits true\|false` | false | `true` builds no filter for the last level, cutting filter size by about 90%; a lookup of a missing key then reads that level. Use it only when lookups nearly always find their key. |
| `--state-data-block-hash-ratio LIST` | 0 | A hash index inside data blocks, about that many bytes per entry, from 0 to 8; 0 builds none. Speeds lookups inside a block for more space. |
| `--state-data-block-restart-interval LIST` | 10,16 | Entries between full keys in a data block, at least 1. A higher value saves space and slows lookups inside a block. |
| `--state-leveled-l0-threshold N` | 4 | Level-0 tables that trigger a compaction into level 1, 1 to 20 (fjall throttles writes from 20 level-0 runs and halts them at 30). Higher compacts less often and reads more tables per lookup. |
| `--state-leveled-target-size BYTES` | 64 MiB | The target size of a table on disk, 16 MiB to 1 TiB (see the limits below); level sizes scale from it, so a larger one keeps more data in the upper levels, rewrites in larger pieces and needs more spare disk while compacting. Raise it for a very large state with too many table files. |
| `--state-leveled-level-ratio LIST` | 10 | The growth ratio between levels, 2 to 25 (see the limits below). A lower ratio keeps more levels, so less spare disk and more reads per lookup. Lower it when disk space matters more than lookup speed. |

**What the leveled limits are for.** fjall compacts only the level that is most over its size, and merges at most
50 times the target size at once. When that level has no merge that fits, nothing is compacted, level 0 included,
and writes stop for good once level 0 holds 30 runs. A table can be merged down only when what it overlaps in
the next level, about ratio times its size, is within that 50 times the target size. A flushed table can be 64 MiB,
so the target size has a 16 MiB floor (enough at the default ratio). The ratio stops at 25, half of the roughly 50
at which even a table of the target size no longer fits. The L0 threshold stops at 20, where fjall starts throttling
writes while level 0 waits to be compacted.

They do **not** rule it out, because the last level is never compacted and takes all the remaining data. Keep each
keyspace's last level under about 50 x the level-5 target, where the level-5 target is target size x L0 threshold x
the first four level ratios multiplied together (a shorter ratio list repeats its last value):

- defaults (64 MiB, 4, ratio 10): 64 MiB x 4 x 10^4 x 50, about 122 TiB per keyspace;
- smallest accepted values (16 MiB, 1, ratio 2): 16 MiB x 1 x 2^4 x 50, only about 12.5 GiB per keyspace.

This assumes keys spread evenly (Koral stores rows under hashes); stay well below it. The limit on the last level is
derived from fjall's source and has not been observed. The stall from a high ratio has: with ratio 100 (now refused),
a 4 MiB target and an L0 threshold of 1, writes stopped for good after about 1.7 GiB.

Koral always uses leveled compaction and has no flag to change it: fjall's FIFO compaction deletes the oldest tables
once a size or age limit is reached, which would delete state. fjall 3.1.13 has a setting for the total size of all
memtables, but it is deprecated and unimplemented (its builder setter is marked `deprecated = "todo"` and its value is
read nowhere, `builder.rs` lines 125-146), so Koral has no flag for it. The bound on unflushed data is Koral's own memtable rotation
described above, together with `--state-max-journal-size`.

[examples/arcstream](examples/arcstream) holds example jobs from the Arcstream demo application that run on Koral today.

## Released images

Each release is a multi-platform image for `linux/amd64` and `linux/arm64`, named by
its version, `ghcr.io/jasadams/koral:<version>`.
There is no `latest` tag: a deployment names the version it runs, and goes back by naming an
earlier one.

```sh
docker pull ghcr.io/jasadams/koral:0.2.1
docker run -v $PWD/job.sql:/job/job.sql:ro -v koral-state:/state ghcr.io/jasadams/koral:0.2.1
```

The brokers named in the job's `properties.bootstrap.servers` must be reachable from inside
the container. **Keep the state directory, `/state`, on a named volume** (or a mounted host
directory), one for each job. It holds the job's checkpoints, and a new container resumes
only if it is given the same one; without `-v`, Docker makes a new anonymous volume for each
new container.

**To make a release**, set the version in `Cargo.toml` (and in `Cargo.lock`, which
`cargo update --workspace` does), merge that to `main`, wait for CI to pass there, then tag
that commit and push the tag:

```sh
git fetch origin
git tag v0.2.1 <commit>
git push origin v0.2.1
```

The [publish workflow](.github/workflows/publish-image.yml) builds and pushes the image. It
publishes nothing unless the tag is `v` followed by the version in `Cargo.toml`, the commit is
on `main`, and the CI run for that commit's push to `main` succeeded. If that run was still
going, re-run the publish workflow once it passes. If it was cancelled by a later push,
re-run CI first, when no newer CI run on `main` is in progress (the re-run would cancel it).

## How it is built

```
src/
  main.rs          command line
  sql.rs           script -> table definitions and DataFusion logical plans
  pipeline.rs      logical plan -> streaming operators (expressions compiled by DataFusion)
  merge.rs         MERGE ... RETURNING views
  window.rs        event-time windows and their aggregates
  group.rs         continuously updated GROUP BY and calendar maintenance
  join.rs          joins of continuously updated results on their shared key
  clock.rs         conditions on the event time, as exact ranges of trigger times
  event_time.rs    EVENT_TIMESTAMP() and EVENT_DATE()
  distinct.rs      DISTINCT sums, averages, variances and collections kept in one order
  json.rs          JSON_VALUE and JSON_QUERY
  state.rs         the state store: in-memory writes and checkpoints
  state/engine.rs  rows in fjall under hashed keys, committed and synced as one batch
  job.rs           planning a job's instances and starting them
  runtime/         the instances: threads, channels, watermark valve, barriers, the coordinator
  connector.rs     Kafka sources and sinks, JSON and raw formats
  kafka.rs         a small pure-Rust Kafka client (metadata, offsets, fetch, produce)
  kafka/batch.rs   the record batch format, written one record at a time and compressed when closed
  kafka/producer.rs  the sinks' producer: batches by partition, requests by broker
```

A job runs as parallel **instances** on threads of their own (`src/runtime/`), started by
[src/job.rs](src/job.rs). One reader task per source partition fetches compressed batches,
unpacks record batches into a piece up to the room left in the read buffer (or the end of the
fetch), decodes the piece in parallel chunks (at most `--cores` chunks at once), waits for the
whole piece, and puts its rows in offset order in the inbox of its **source instance**: instance `i` of `--cores` owns the partitions `p % --cores == i`, stamps each row with
the watermark the rows before it set, keeps its partitions' offsets and runs the first stage of
every `INSERT` on the table; an instance with no partition is idle and holds nobody back. Each later stage runs as one instance
per core (or one instance, with its reason in the log): each instance is a thread that reads a
bounded channel (two messages) from each instance before it, judges rows and watermarks by
Flink's rule (the lowest watermark of the channels that are not idle; a row at the lower of its
stamp and the other channels' watermarks) and sends what its operators make to the next stage or
to a sink. A keyed stage's instances own contiguous ranges of the 32,768 key groups; a hash
exchange sends each keyed row to the owner of its key group, and a `GROUP BY` over changes on
another key may send one change as two halves. A join's side stages run as stages and threads of
their own, except that an interior `GROUP BY` whose key contains the join key runs in the
join stage, routed by that coarser join key; the join stage holds each side's last `GROUP BY`
and the join, keyed by the join key, and its instances receive each side's messages tagged with
its side. A side whose leading
stateless operators run on the source sends rows straight to each join instance, sharing one
channel from each source instance with the other directly fed sides so their messages for a
source batch arrive together; a side with an earlier keyed stage feeds the join through that
stage's own hash exchange, and the join combines the sides after each such message item. Each instance that hands rows to a sink has a writer task of its own
(`--cores` writers per sink), which encodes rows into its producer's batches and sends those
that are ready (see [Writing to Kafka](#writing-to-kafka)).

**A checkpoint does not stop the job.** The coordinator (an async task) triggers one when the
interval has passed and the job has taken input or written rows. Each source instance cuts its
input at its next batch boundary, records its partitions' offsets and watermarks and sends a
barrier on every channel; an instance that has every channel's barrier flushes its sinks,
snapshots its operators' state, sets its writes aside as the checkpoint's epoch, passes the
barrier on and acknowledges; instances meanwhile go on with the rows after the barrier. With
every acknowledgement in, one commit writes every instance's rows, the offsets and the state
in one atomic, synced batch, and then each instance drops its frozen rows of that epoch.
A checkpoint never records input whose output was not acknowledged: the offsets are the
sources' positions at the barrier, every row made from earlier input reached a writer before
its instance's barrier, and every instance flushed before it acknowledged. **A step that
cannot reach the barrier** (a watermark that makes many keys due runs for a long time, and an
instance reads no input while it runs) is parked between its chunks: the instance reads
every channel up to its barrier, without running anything, into a queue of the messages it will
run (each stored with the watermark its rows are judged against), stores the queue in the same
commit, then finishes the step and runs the queue. After a crash the instance restores the
queue, finishes the step to the stored watermark, and runs the queue before it reads anything
new. A failed commit, or an error or panic in any instance, ends the job: no later checkpoint
is committed, the writers and instances are stopped and joined, and the first error is
returned.

Each `INSERT` is planned into **stages** (`src/pipeline/physical.rs`), as Flink plans a job, and the start-up log prints the plan: a source stage; stateless operators and lookups of tables nothing writes chained onto the stage before them; a hash exchange before every keyed operator by that operator's own key (and before one whose rows an `UNNEST` has multiplied, even on the key they are already hashed by, so it is fed a bounded number at a time) (a coarser key only for a chain of state-table reads and writes, a MERGE with the lookups of the tables it writes, whose keys must share a column); a GROUP BY over another GROUP BY's changes on the same key chained in the same stage, and on a different key fed through an exchange that may send a change as two halves, one for the group it leaves and one for the group it joins; a join stage with each side's last GROUP BY and any interior GROUP BY whose key contains the join key, fed by hash exchanges by the join key (the coarsened key for the fused interior GROUP BYs) from the source or each side's earlier stages; and the sink hand-off chained. A stage that has no usable key, whose operators share a state table across a keyed operator, that runs a window with no key, or that runs a row-wise state-table chain (until a later milestone) runs at parallelism 1, and the log says why; every other stage runs on every core. A window stage is fed by a hash exchange of its keys without the window, so all windows of one key are at one instance; a `GROUP BY` that includes a window column, by all of its keys. Every stage is built as an instance (`Stage`) that runs its own range of the operator list, and an executor (`Pipeline`) per INSERT delivers what a stage sends the next (its rows, the watermark it holds, the advance of the watermark, a GROUP BY's changes) in order; no stage reads another's state, and a stage that has time-driven stages after it sends every rise of the watermark. The source stage runs at every source instance; each later stage runs on every core by key group, so a job at one core behaves as it did before it was planned into stages; stored state keeps the names of the whole operator list. Key groups (`src/keygroup.rs`) place keyed state: `xxh3_64` of the encoded key modulo 32,768, handed to instances by Flink's formulas, so a job can restart with another number of instances. Keyed state is kept in one store part per instance (`insert-<insert>-<stage>@<instance>`); each instance reads the earliest timers of its own key groups at start-up, into its timer buffer, and the arrival counter is stored as the highest across instances. A restart from a checkpoint holding a parked step, or input read ahead and not yet run, recovers at the stored parallelism, checkpoints, then rebuilds at the requested parallelism (`--cores`).

Koral keeps source positions itself, like Flink, so it needs no Kafka consumer groups.

All Koral code is pure Rust, including Kafka compression and the state store (`fjall`,
which compresses with `lz4_flex`, and `xxhash-rust` for its keys). Writing compressed
batches uses `lz4_flex` for LZ4 framing, `kafka-protocol`'s gzip and snappy, and `zrip` for
zstd. Reading them uses `lz4_flex` for LZ4, `kafka-protocol`'s gzip and snappy, and
`ruzstd` for zstd, which is used only for reading zstd batches.
The C libraries in the build are zstd, which DataFusion always includes for its own spill
files, and jemalloc (`tikv-jemallocator`), the memory allocator of the `koral` binary. On one
workload with a large state (6.5 GB), jemalloc lowered peak memory by about 30% against the
system allocator, on macOS and on Linux arm64.

## Upgrading

- **A 0.2.0 state directory carries on.** The stored state format did not change, so a state directory written by 0.2.0 opens as it is, also after a crash; the new version assumes it has sent nothing and replays as described above. A leftover `written/` folder from 0.2.0's log of keys about to be sent is ignored and can be removed.
- **Sinks compress with zstd by default.** Set `'properties.compression.type' = 'none'` on a
  table to write uncompressed batches as before, or choose `lz4`, `snappy` or `gzip`; zstd needs
  Kafka 2.1 or later. A job's own Kafka clients read any codec.
- **Sinks write as Kafka's producer does** (see [Writing to Kafka](#writing-to-kafka)); stored
  state is not affected.
  - A row whose record is larger than `properties.max.request.size` (8 MiB by default) now stops
    the job. Earlier versions sent a record of any size and left the broker to decide.
  - Rows with no key change partition after `properties.batch.size` bytes, not after each send, so
    a job that writes little writes to fewer partitions.
  - A row is sent up to `properties.linger.ms` (5 ms) later when little else is being written.
  - A write is retried for `properties.delivery.timeout.ms` (2 minutes) after its batch is started.
    Earlier versions retried for 30 seconds and waited for a broker's answer without limit.
  - A source now waits 30 seconds for a broker's answer and then asks again, with no limit,
    warning while it cannot read. Earlier versions gave up after 30 seconds of errors.
- **Windows run on every core.** Earlier versions ran every window at one instance, whatever
  `--cores` said. A state directory of a job with keyed windows, or a `GROUP BY` of windows, that
  was written with `--cores` above 1 is refused at start-up, with a message saying so, and nothing in it is changed. To
  keep its state:
  1. Stop the job and start the **old** version on the same state directory with `--cores 1`.
  2. Leave it running until it has read at least one new record and checkpointed, then stop it.
  3. Start the new version with any `--cores`.

  Or start the new version with a new `--state-dir`. A directory written with `--cores 1`
  opens at any number of cores, and nothing is converted. Jobs whose windows, and `GROUP BY`s of
  windows, still run at one instance are not affected. The order in which window results are written has changed; see
  **Windows** above.
- **`GROUP BY` keys that call `random()`, `uuid()`, `EVENT_DATE()` or `EVENT_TIMESTAMP()`.** Each row's key is now worked out once, by the instance that sends the row, and the receiving instance uses that value.
  - **Wrong totals before, on more than one core:** a continuously updated `GROUP BY`, or a join of such results, keyed by `random()` or `uuid()`. Rows were counted by instances that did not own their group, which overwrote each other's results, so rows were silently lost. A state directory of such a job **is not refused** and keeps its wrong totals: it **needs a new `--state-dir`** to get right ones. The exception is one stopped with input read but not yet counted, which fails with a message saying it needs a new state directory.
  - **Wrong totals before, at any number of cores:** a `GROUP BY` over changes keyed by `random()` or `uuid()`. A row that changed was taken out of another group than the one it was counted into. The `GROUP BY` below now keeps the value with its row and draws a new one when it evaluates the row again, as for the same call in a view between the two. Its state directory **is refused** at start-up and needs a new `--state-dir`.
  - **Failed before, on more than one core:** a key using `EVENT_DATE()` or `EVENT_TIMESTAMP()`. It now runs, and its state directory continues.
  - A job with a computed key that stops with input read but not yet counted stores the key values with it, which an earlier version cannot read back.
- **`LEFT JOIN` of changing results into a `NOT NULL` column.** A job whose sink has a `NOT NULL` column that would be NULL while a `LEFT` joined side is missing is now refused when it is planned. Such a job used to start and could fail while running, depending on which side's rows arrived first. See the join paragraph above for the ways out. For such a job that has already run, dropping `NOT NULL` continues from its stored state; `INNER JOIN` or `COALESCE` change its query, which needs a new `--state-dir`.
- **`MERGE` of a `LEFT JOIN` of changing results into a `NOT NULL` column.** A `MERGE` that would write a missing side's NULL to a `NOT NULL` column of its state table is now refused when the job is planned. Such a job used to start and could fail while running. See the `MERGE` of a changing result above for the ways out. For such a job that has already run, each of them needs a new `--state-dir`: a changed `MERGE` and a changed state table column are both refused.
- **Sinks without a key and without `sink.partitioner`.** They used to write every row to
  partition 0, so the output topic held one ordered sequence. They now write to every
  partition. A reader of that topic sees rows in order only within each partition, so rows of
  one key, such as one user's events, may arrive through different partitions. A reader that
  needs each key's rows in order should give the sink a `PRIMARY KEY`, which partitions by
  key. `'sink.partitioner' = 'fixed'` does **not** bring back the old output at more than one
  core when the sink is fed by the source stage: writer `i` writes partition `i % P`, so such a
  sink (a query of filters, projections and lookups) writes up to `min(--cores, P)` partitions.
  A sink fed by a keyed stage (a `GROUP BY`, a `MERGE`, a join) has one writer per instance
  that feeds it, so at more than one core `'fixed'` there also writes up to `min(--cores, P)`
  partitions (writer `i` writes partition `i % P`); the old single-partition output is kept at
  `--cores 1`, or when the feeding stage runs at one instance (a window with no key, a row-wise
  segment, or a one-partition source). The gain is that no output partition is left empty, so a job
  reading the topic no longer stalls on a partition that never receives data. Offsets, state
  and keyed sinks are unaffected, and the change takes effect at the next start.
- **State of a `GROUP BY` over changes.** It is now stored as totals, value counts or members (above). A state directory of a job that has a `GROUP BY` over changes, written before, is refused at start-up and needs a new `--state-dir`; nothing is converted. Other jobs' state directories are read as before.
- **State layout of due work.** The times at which keys have work are now stored in timer tables, and the window and `GROUP BY` state formats changed with it. A state directory written before is refused at start-up and needs a new `--state-dir`; nothing is converted.
- **Window state.** Open windows are now stored by key under their key group and key hash
  in a ranged keyspace, so a checkpoint writes only the windows that changed instead of
  every open window. A state directory holding window state in the old whole-snapshot
  format is refused at start-up with a message that says so and needs a new `--state-dir`;
  nothing is converted.
- **State stored by an earlier build** is refused: a state directory written before keyed
  stages ran on several cores has no `koral/key-groups` marker (and lacks the
  `koral/parallelism` and `koral/unfinished` checkpoint markers and the per-instance keyed
  state layout). Starting it fails with a message saying it **needs a new state directory**;
  start it with a new `--state-dir`.
  A marked state directory with a damaged marker or an incomplete per-instance watermark set
  is refused with the same message (a window stage an earlier version ran as one instance has
  its own message, above).

## Development

The end-to-end tests need a Kafka-compatible broker. Point them at
[Kascada](https://github.com/jasadams/kascada) or Apache Kafka:

```sh
cargo test --lib                                    # unit tests, no broker
KORAL_TEST_BROKER=localhost:9092 cargo test         # everything
```

CI runs the full suite against Apache Kafka.
