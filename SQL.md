# Koral SQL contract

This is the approved language and semantic target, not an implementation claim.
Koral currently implements shared contracts and test-only connector models, not
SQL execution. Actual executable support
and acceptance evidence belong in `docs/support-matrix.md`.

## Language scope

Koral is an opinionated streaming SQL engine for common relational workloads.
ANSI/ISO SQL supplies the baseline syntax and meaning within the declared scope;
this is not a claim of complete ANSI conformance. Unsupported features and
combinations must fail clearly rather than silently approximate the result.

Prefer standard expressions and native relational operators. A planner or
runtime limitation is not evidence that SQL needs a new spelling. New syntax
or observable semantics require owner approval. If another database extension
is needed, select one reference dialect explicitly rather than mix dialects.

The deliberate nonstandard boundaries in this contract are:

- `CREATE STATE TABLE` and its ownership declaration.
- Named `CREATE VIEW ... AS MERGE ... RETURNING` results and change capture.
- Grouped `FIRST_VALUE` / `LAST_VALUE`, including implicit event-time ordering.
- `WATERMARK FOR ... AS ...`, `EVENT_TIMESTAMP()` and `EVENT_DATE()`.
- Updating-aggregate retention configuration, including `SET updating_ttl = NULL`.

Standard `FILTER`, null modifiers, analytic `OVER`, arrays and SQL/JSON retain
their meanings; composing them with a Koral extension does not redefine them.
Examples below illustrate contracts, not runnable or qualified Koral programs.

## Scalar values and predicates

Native expressions include `CASE`, Boolean and comparison predicates, `IN`,
`IS DISTINCT FROM`, `COALESCE`, `NULLIF`, arithmetic and scalar casts.
Stock string expressions include `LOWER`, `TRIM`, `LIKE` and the standard
`LIKE_REGEX` predicate. Preserve their type, NULL and evaluation semantics
both in ordinary projections and inside bounded state-update expressions.

Missing JSON fields, SQL NULL, JSON null, false, zero and empty strings are
different values or conditions. Do not collapse them into a generic falsy value.
An application can explicitly normalize values, for example with `NULLIF(x, '')`.

An aggregate's `FILTER (WHERE predicate)` admits only rows for which the predicate
is TRUE. FALSE and UNKNOWN do not qualify. This is not universal null skipping:
the aggregate's own argument and NULL rules apply after filtering. `COUNT(*)`
counts qualifying rows; `COUNT(x)` excludes NULL arguments. `SUM`, `MIN`, `MAX`
and ordered selectors retain their own specified NULL and empty-input behavior.

## Session tables and the job statement

A script declares sources and sinks with Flink-compatible DDL and runs as one job:

```sql
CREATE TEMPORARY TABLE events (id BIGINT NOT NULL, name STRING)
  WITH ('connector' = '...', 'path' = '...');
INSERT INTO sink_table SELECT id, name FROM events;
```

Columns have exact types and `NOT NULL`; `WITH` options are string key/value pairs
interpreted only by the named connector. A script holds exactly one `INSERT INTO ... SELECT`
over one table: its select list holds scalar expressions (aliases and quoted identifiers
allowed) and it may have a `WHERE`; the sink is bound by position and type. The expressions are
typed as Flink types them (the result types, the three-valued logic, integer arithmetic that
wraps, the decimal result types, `NULL` handling) and evaluate as Flink evaluates them; which of
them run today is in `docs/support-matrix.md`, and a job that uses one that does not yet run is
refused when it is translated, before it runs. The first expression set is: comparisons, `AND`,
`OR`, `NOT`, `IS [NOT] NULL`, `IS [NOT] TRUE/FALSE`, `+ - * / %`, `COALESCE`, `NULLIF`, `CASE`, `LOWER`, `UPPER`, `TRIM`, `||`, `LIKE`, and a
timestamp plus or minus a day-time interval. Casts, `IN`, `BETWEEN`, other functions, wildcards
and every other clause fail with a clear error until their sections of this contract are
implemented. A condition over a changelog filters each image of an update on its own, so an
update can become a delete or an insert.

## Relations, changes and native aggregation

`SELECT`, views, nonrecursive `WITH`, declared aliases and qualified field
projections form ordinary relational scopes. Every alias must name a real
binding. Names such as `previous` and `incoming` have no special meaning;
sibling SELECT aliases are not implicit stored-value bindings.

Maintained `GROUP BY` results use native aggregates, including `COUNT`, `SUM`,
`MIN` and `MAX`, with independent filters. Their grouping cardinality, values,
types and emitted changes must remain exact under accepted updates/deletes.
Native TUMBLE/HOP/SESSION windows and standard analytic expressions remain
distinct from continuously maintained grouped results and calendar filters.
Standard analytic `OVER` keeps its ordering, framing and NULL semantics.

CDC normalization must retain stable row/change identities and exact corrections
and deletions. A correction retracts the old contribution and applies its
replacement; it must not become an extra append. Changelog envelopes preserve
the original event clock and identity through downstream relations and recovery.

Maintained keyed INNER/LEFT joins revise affected current outputs when either
input changes. Persistent indexes, exact retractions/replacements and bounded
fanout are part of that behavior. An event-driven lookup is not a substitute:
it reads state for its driver but does not independently revise earlier outputs.

## Event time and progress

An explicit source event-time declaration uses this DDL fragment:

```sql
event_time TIMESTAMP(3) NOT NULL,
WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
```

`FOR` identifies the raw event-time column, a `TIMESTAMP(p)` with `p` from 0 to 3 as in
Flink (a bare `TIMESTAMP` is `TIMESTAMP(6)` and is refused). `AS` computes progress on that
timeline; it may reference another column when the source reports completeness
explicitly. Raw event time and progress are not interchangeable.

What runs today (`docs/support-matrix.md` TM2): the declaration, with an expression over the
first expression set that has the type `TIMESTAMP(p)`, `p` from 0 to 3. The assigner follows
the source in the plan, as Flink plans a source without watermark push-down
(`StreamExecWatermarkAssigner`, `WatermarkAssignerOperator`): it evaluates the expression on
every row, emits the highest value as a watermark in band once it has advanced by more than
the 200 ms watermark interval or the periodic timer finds it advanced, fails a row whose
rowtime is NULL, ignores upstream watermarks apart from the end of input, and emits the final
watermark when the input ends. A session may set `table.exec.source.idle-timeout`
(`Session::with_source_idle_timeout`) to mark a silent source idle.

`EVENT_TIMESTAMP()` returns the current triggering event's timestamp. With
an explicit `FOR`, that is the designated raw payload value, not the `AS` result.
`EVENT_DATE()` returns the UTC date of the same timestamp. For an event at
00:00:03 and five seconds of progress delay, the functions reference the new
UTC day even though calculated progress is still on the previous day.

Without an explicit `FOR`, a single unambiguous triggering source can supply
its existing internal event timestamp. This does not create a new clock or
guarantee deterministic replay of a wall-clock-based source. `CURRENT_DATE`
and `CURRENT_TIMESTAMP` retain their standard meanings.

Reject event-reference binding with zero or multiple triggering sources, lost
or overwritten event-time provenance, or an aggregate-output timestamp used as
the original trigger. Ordinary two-stream joins remain ambiguous, including
self-joins. A lookup's driving-event identity remains authoritative; retained
target-row timestamps do not become its clock.

Finite local expressions may consume immutable event-reference values explicitly
exposed by a driving projection/view. Local rowsets introduce no source clock.
The trigger clock, `AS` progress and each stored contribution's original time
must remain distinguishable through CDC, aggregation, joins and state updates.
Neither a hidden maximum-event-time clock nor wall-clock fallback may replace
these bindings. Silence alone does not advance watermarks.

## Grouped first and last values

Grouped `FIRST_VALUE` and `LAST_VALUE` are Koral extensions. With a declared
`WATERMARK FOR` column, its raw value is the implicit primary ordering key.
An `ORDER BY` inside the function supplies secondary keys only, using ordinary
ASC/DESC ordering; it cannot replace the primary clock with progress or another
column. Illustrative grouped expressions are:

```sql
FIRST_VALUE(value)
LAST_VALUE(value ORDER BY priority)
```

Without a declared `FOR`, grouped selection requires explicit ordering where
applicable. The availability of an implicit single-source event reference does
not establish a new default ordering for grouped selectors.

When every ordering key ties, FIRST retains the first arrival and LAST chooses
the later write. Preserve that distinction, including its durable ordering
identity, across batching, retractions and fresh recovery.

Selectors support `FILTER` and standard NULL modifiers. Skipping blank strings
can be expressed using `NULLIF(value, '')` with `IGNORE NULLS`. Null treatment
does not introduce a null-clear priority; any such priority is explicit SQL.

To obtain several fields from one event, select one row/record or coherent
`JSON_OBJECT` payload, then project its fields. Independent selectors with
different filters, NULL treatment or tie-breakers may select different events.
Retraction or deletion must permit the correct surviving candidate to win.

Not every aggregate sorts by time: counts and sums need no value ordering;
collections may order by value and percentiles by the measured value. Ordering
and clock-based membership are separate contracts.

## Calendar maintenance, expiry and retention

UTC date casts, date equality, `BETWEEN` and date/interval arithmetic provide
calendar expressions. Calendar-day horizons use `EVENT_DATE()`; exact trailing
durations use `EVENT_TIMESTAMP()`. N UTC days are not a trailing N × 24-hour
duration with the same boundary behavior.

For a bound input relation `events` with `contribution_date`, this expression
illustrates an inclusive seven-calendar-date horizon:

```sql
SELECT COUNT(*) FILTER (
  WHERE events.contribution_date BETWEEN
    EVENT_DATE() - INTERVAL '6' DAY AND EVENT_DATE()
)
FROM events
```

The contribution date belongs to each retained input. It must not be replaced
by the current trigger's date during reevaluation. Lifetime and calendar-relative
COUNT/SUM results can coexist in one maintained grouping.

Time-dependent filters require native maintenance, not just one-time predicate
evaluation on arrival. Watermark progress drives bounded expiry work for quiet
keys, including required zero-count changes when their contributions expire.
Do not require synthetic input or padded windows. Empty-result behavior follows
the aggregate contract, not a blanket conversion of every result to zero.

Out-of-order admission, contribution retention and safe pruning must respect
the declared progress/lateness contract. Quiet-key maintenance does not turn
silence into progress. Progress, scheduled expiry work and pending changes must
continue correctly from the selected checkpoint.

Lifetime aggregates require indefinite logical retention:

```sql
SET updating_ttl = NULL;
```

This is a nonstandard configuration statement, not unlimited resources. Lifetime
state must not disappear under a default finite aggregate TTL. State-table rows
do not inherit aggregate TTL. Resource limits still apply, including for state
larger than RAM; limits must not silently discard retained contributions.

## Typed arrays and bounded local queries

Typed arrays include `VARCHAR ARRAY`, typed empty values, `CARDINALITY` and
concatenation with `||`. Concatenation retains duplicates and is not a null-skip
operation. Normalize nullable operands explicitly when the query requires it.
Persisted string-array columns preserve element types, NULLs and empty values
through typed storage, serialization and fresh checkpoint restoration.

Finite local SQL supports outer-bound `UNNEST`, `ARRAY(query)`, correlated
`EXISTS` and scalar subqueries, `VALUES`, local nonrecursive `WITH`, set
operations, `DISTINCT`, sorting and finite FULL OUTER JOIN. Bindings come from
explicit event/stored-value relations. Preserve scalar-subquery cardinality
rules and conditional evaluation; an unchosen conditional branch must not be
evaluated merely to simplify execution.

These expressions run within the existing serial owner's bounded operation.
They do not create persistent streaming operators, an independent clock or an
unrestricted global stream sort/join. Input, work and output bounds must be
validated and enforced without changing SQL values on refusal or cancellation.

For non-null arrays `a` and `b` bound by the caller, standard SQL expresses a
sorted distinct combination:

```sql
ARRAY(
  SELECT DISTINCT item
  FROM UNNEST(a || b) AS members(item)
  ORDER BY item
)
```

`ARRAY(query)` yields an empty array when its query yields no rows. No array
union function or special state-value accessor is required.

Collection updates use ordinary declared aliases and SQL. Concatenation plus
`EXCEPT` can add members and remove supplied members, with removal winning when
both sets contain a member; `EXCEPT` also removes duplicates. `CASE` with
`CARDINALITY` can express caller-chosen admission rules. Koral imposes no business
list cap, first-admission policy or top-k replacement for that SQL.

## SQL/JSON and map composition

Native SQL/JSON includes `JSON_VALUE`, `JSON_QUERY`, `JSON_EXISTS`, `JSON_OBJECT`,
`JSON_OBJECTAGG` and typed `JSON_TABLE` expansion. Preserve path semantics,
expression keys, `VALUE`, `FORMAT JSON`, `RETURNING` and typed columns through
binding, physical reconstruction and execution. Object text and embedded JSON
must not be confused. `JSON_TABLE` includes PATH, EXISTS and FORMAT JSON columns
and finite object key/value expansion.

`JSON_OBJECTAGG` is required in finite and maintained grouped contexts, including
retractions and changing winners. A constructor or parser pass alone does not
provide that maintained behavior. JSON can be retained as ordinary text without
requiring a new native state-table JSON datatype.

Standard finite joins and object aggregation can compose map updates by key:
keep unmentioned entries, replace a mentioned value, or remove an entry when
the query explicitly chooses removal. Whole-object replacement, explicit-null
removal and clear/winner masking are caller SQL policies, not hidden recursive
merge behavior. False is not a universal removal instruction.

Applications needing per-key temporal winners or whole-map clears must express
candidate selection, clear relations, joins and regrouping explicitly. A visible
map alone is not a timestamp history. The engine supplies generic selectors,
maintained joins and object aggregation, not application-specific map rules.

## State tables, MERGE and coherent accepted changes

`CREATE STATE TABLE` declares typed retained rows with nonnull primitive single
or composite primary keys and explicit ownership. ARRAY-valued columns are part
of the target. Initial execution has one headless process per job and one subtask
per graph node, as specified in `ARCHITECTURE.md`. Operators may run concurrently;
these declarations do not promise distributed scheduling or rescaling.

PK-driven INNER/LEFT lookups and ordinary `MERGE` target/source aliases expose
stored and proposed values. Named `CREATE VIEW ... AS MERGE ... RETURNING`
is a Koral extension that captures source, old row, new row and action. Do not
infer additional syntax from these contract descriptions.

Related reads, bounded update expressions, accepted writes and dependent access
belong to the serial state owner and its atomic write scope. The same expression
semantics apply there as in projections, including native scalar/local queries.

Aggregate/join changes must reach that owner with one coherent complete-change
context and the original triggering identity/time before dependent transitions
run. Compare stored and resolved accepted values using declared aliases and
`CASE` / `IS DISTINCT FROM`; repeated values and ignored older updates must not
stamp false transitions. A periodic flush, separate retract/add emissions or
`LAG` is not a substitute for this accepted-event boundary. This requirement
does not introduce a new global transaction.

All retained SQL uses the same operator semantics across state adapters, with
exact types, changelog identity, ordering, resource ownership and recovery.
There is no silent RAM fallback or backend-specific interpretation of SQL.

## External enrichment and acceptance

Composition may supply typed external scalar enrichment functions with explicit
volatility, evaluation, materialization and replay constraints. Their business
policies and implementations remain external. They cannot replace native
aggregation, state-table ownership or temporal maintenance with opaque UDFs.

Acceptance must cover actual SQL values/types, physical round trips, bounds,
CDC and relevant fresh recovery, including composed aggregate/join-to-MERGE
cases. Independent expected results are required. Parsing, registration and
an architectural owner are not runtime evidence. Application fixtures may be
supplied externally; engine tests must not embed customer schemas or policies.
