# SQL front end

Parses a one-job script and binds it to the `koral-plan` graph. It executes nothing and
links no concrete connector: the composition root supplies a frozen `BindingRegistry`.
Dependencies: `koral-types`, `koral-plan`, `koral-table-factory` (`ObjectIdentifier`),
`sqlparser` (pinned `=0.62.0`, the parser DataFusion uses, default features off) and
`arrow-schema`.

| Module | Contents |
|---|---|
| `script` | `parse_script`: statement splitting and the typed statements `CreateTemporaryTable` and `InsertSelect` |
| `types` | SQL column type to Arrow type, exact or refused |
| `catalog` | `Catalog`: the session's temporary tables, exact names, default catalog and database |
| `session` | `Session::plan_job`: runs a script and returns the `JobPlan` (the `OperatorGraph` and the change mode of every node) |
| `changelog` | `infer_changelog_modes`, `sink_accepts`: Flink's `FlinkChangelogModeInferenceProgram` for the operators there are: the source's answer flows through pass-through operators to the sink, which is asked what it accepts for it; a sink that does not accept every kind of change fails the plan |
| `translate` | `translate`, `OperatorTranslators`, `OperatorTranslator`: the operator graph into the runtime's executable `StreamGraph` through operator factories (the table planner's `ExecNode`-to-`Transformation` translation and `SinkTransformationTranslator`). The source and sink translators are here (a sink expands into a writer and, if the sink `SupportsCommitter`, a committer); the root registers the projection's. A connector needs no registration |
| `error` | `SqlError`, typed; no variant carries an option value or parser-found text |

## Accepted

- `CREATE TEMPORARY TABLE name (col type [NOT NULL | NULL], ...) [WITH ('key' = 'value', ...)]`.
  Types: `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`/`INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`,
  `DECIMAL(p[,s])` (p 1..38; plain `DECIMAL` is (10,0)), `STRING` / `VARCHAR(2147483647)`,
  `BYTES` / `VARBINARY(2147483647)`, `DATE`, `TIMESTAMP(p)` with p in 0, 3, 6, 9 (default 6).
  Bounded `VARCHAR(n)`/`CHAR(n)`, other timestamp precisions and time zones are refused
  rather than approximated. Option values must be string literals; keys are case sensitive
  and unique.
- `INSERT INTO target SELECT [q.]col [AS alias], ... FROM source [[AS] alias]`. The select
  list is positional; aliases are parsed (and only their quoting checked) but name nothing in the plan, since
  the plan's sink binding is positional; duplicate output names are not an error.
- `WITH` keys and values are both string literals, as in Flink; a bare or backtick key is refused.
- Identifiers keep their case. Backticks (Flink) and double quotes (ANSI, the SQL.md baseline) delimit
  names, via `sqlparser`'s generic dialect; single quotes never do. A delimited name is not empty, and an
  undelimited name is not a reserved word (SQL:2016's list, plus the select modifiers of other
  dialects such as `STRAIGHT_JOIN`); quote it to use it as a name.

## Decisions

- **One job.** Exactly one `INSERT`; more than one is refused before any is bound, none is `NoInsert`. A table exists
  from its statement onwards. A script that fails changes nothing in the session, including a
  script of only `CREATE` statements (it has no job); one that plans keeps all its tables, used
  or not, and they are never dropped, so replanning the same script needs a new `Session`.
  A table is resolved against the connector registry only where an `INSERT` uses it.
- **Field ids** of a table are 1-based column positions, so a binding fingerprint does not
  depend on the rest of the script.
- **Nothing dropped.** Known unsupported constructs are named. A final check renders the
  accepted parts and compares them with the parsed statement, so a clause the parser renders
  and this module does not read is refused, never ignored. It depends on the pinned
  `sqlparser` rendering every field, which a version bump must re-check.
- **Errors** report the expectation and position of a syntax error, never the text found,
  because that can be an option value; only messages of the form `Expected: ...` are passed on. Factory refusals keep the table factory's own
  handling of sensitive keys.
- `aggregate-api` is an allowed dependency once it exists; it is not linked.
