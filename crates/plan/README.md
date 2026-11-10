# Plan

Types only: the typed boundary between the SQL binder and the executable graph for a linear job,
`source -> [watermark assigner] -> calc -> sink`. The crate parses no SQL and links no concrete
connector. It depends on `koral-types`, `koral-connector-api` (configuration) and
`koral-table-factory` (the Flink factory and `ConfigOption` model, the factory registry
and `ChangelogMode`).

| Module | Contents |
|---|---|
| `schema` | `SchemaMapping` (column to external field name, every column once) |
| `expr` | `Expr`, the typed scalar expression (`Function`, `Literal`): Flink's result types and its refusals (`SqlValidatorException`), checked when the node is built |
| `calc` | `CalcNode` (Flink `StreamExecCalc`: projected columns from expressions and an optional condition) and `WatermarkAssignerNode` (`StreamExecWatermarkAssigner`: a rowtime column, the watermark expression, the idle timeout) |
| `binding` | `ConnectorDefinition`, `BindingRegistryBuilder` and `BindingRegistry`, `TableDeclaration`, `BindingIdentity`, `SourceNode`, `SinkNode` |
| `graph` | `OperatorGraph`, `OperatorGraphBuilder`, `OperatorNode`, `OperatorBinding`, `NodeId` |
| `error` | `PlanError`, a typed error; no variant carries an option value |

## Flow

1. The composition root builds a `FactoryRegistry` and, for each connector, a
   `ConnectorDefinition`: the factory identifier, `ConnectorVersions` (component,
   capability, layout) and the roles it serves. A definition declares no change mode: the
   created source and sink answer it.
2. `BindingRegistryBuilder::define` refuses duplicates; `freeze` checks that every
   declared role has exactly one factory of that identifier.
3. `resolve_source` / `resolve_sink` take a `TableDeclaration` (schema, options, mapping),
   find the definition by the `connector` option, create the source or sink with the
   table factory (`create_dynamic_table_source`/`sink`, which validates the options). A
   source node records the change mode its created source answers.
4. `OperatorGraph::builder()` adds the nodes in data-flow order (`add_source`, `add_calc`,
   `add_watermark_assigner`, `add_sink`), checks each edge as it is added (the schema across it), and `build` checks that
   the graph has a source and a sink and that every operator but a sink is read. A graph of any
   number of operators is valid, and one node may feed several. A node may carry a `uid`
   (`set_uid`), the identity its state is stored under. After this nothing is looked up by name.
   The change modes across the edges are inferred by `koral-sql`.

## Decisions

- **Binding identity.** `BindingIdentity` = factory identifier, role, the three versions,
  a `ConfigurationFingerprint` and a `SchemaFingerprint`. The fingerprint is FNV-1a 64 over length-prefixed
  option keys and values in key order, leaving out values whose key is sensitive. It
  detects a changed configuration; it is not a security hash. Rotating a password does
  not change the identity.
- **Restore.** A declaration built with `expecting(identity)` must resolve to the same
  identity, otherwise `VersionMismatch` (naming the kind) or `IdentityMismatch`.
- **Change modes.** A connector declares none. The created source answers
  `ScanTableSource::changelog_mode`, and a sink is asked `changelog_mode(requested)` when
  `koral-sql` infers the modes of a job (`FlinkChangelogModeInferenceProgram`), which is also
  where acceptance is checked.
- **Sink columns.** Positional, same Arrow type; a nullable column cannot feed a NOT NULL
  column. Names do not need to match.
- **Calc columns.** A plain column reference keeps its `FieldId` the first time it is selected;
  a computed column, or a column selected again, gets a new one (a `FieldId` identifies a column
  within one schema).

## Expressions

An `Expr` is typed when it is built, with Flink 2.1.0's types: integers widen, `DECIMAL` results
follow `LogicalTypeMerging` (`adjustPrecisionScale` at 38 digits), `%` has the divisor's type, a
`DECIMAL` with a floating-point number is `DOUBLE`, a `TIMESTAMP` plus or minus a day-time interval
is that `TIMESTAMP`. `tests/flink_expr_types.rs` types every expression of
`tests/fixtures/expr_types.txt` (26,448 cases made by `ExprTypeDiffGen.java` against Flink's
planner) and requires the same answer, or a refusal in one of nine classes it counts (`BYTES || BYTES`, which Flink's validator accepts and its code generator rejects; an interval that is not a whole-seconds literal added to a `TIMESTAMP(0)`; a `STRING`
compared with another type, which Flink casts implicitly; timestamps of two precisions compared;
an interval compared or in arithmetic other than added to or subtracted from a timestamp; and
`COALESCE`/`CASE` merges of a `DATE` with a `TIMESTAMP`, of an integer or decimal with a `DATE` or
`TIMESTAMP`, and of an interval with a number, date or timestamp, which are `leastRestrictive`
quirks of Flink 2.1.0). The plan never accepts an expression that Flink refuses.

`COALESCE` and `CASE` merge numbers as Flink answers them: integers widen, a decimal takes the
larger integer part and scale (the scale gives way over 38 digits), and a floating-point type
follows the asymmetric answers of Calcite's `leastRestrictive` (`COALESCE(DECIMAL, FLOAT)` is
`FLOAT`, `COALESCE(FLOAT, DECIMAL)` is `DOUBLE`, `CASE` gives `DOUBLE` for both orders).
`TIMESTAMP_LTZ` is not in Koral's type vocabulary, so a watermark can only be declared on a
`TIMESTAMP(p)`; that is deferred with time-zone types.

String literals and results are `STRING`: Koral has no `CHAR(n)` or `VARCHAR(n)`.

## Not here

SQL parsing and binding, evaluating an expression, aggregates and operators, state and checkpoint
codecs, and any use of the created `DynamicTableSource` / `DynamicTableSink` at run time.
Persisting a plan is not defined yet; `BindingIdentity` is the part a persisted plan will
carry.

## Phases and trust

- **Freeze** (composition): every declared role has exactly one factory of that
  identifier; the configuration's additional sensitive keys are read. This happens before any
  job runs.
- **Versions are declared, not discovered.** The composition root states component,
  capability and layout versions. The registry compares them with a recorded identity;
  it cannot tell that a different factory registered under the same identifier and
  versions behaves differently. Raise a version when behaviour or persisted state
  changes.
- **Identity.** Besides the versions it holds a `ConfigurationFingerprint` and a
  `SchemaFingerprint` (field ids, names, nullability, Arrow types and the external field
  of each column). A changed option, column or mapping fails a restore with a
  `VersionMismatch` naming the kind. The configuration fingerprint omits sensitive keys
  by Flink's substring list plus the configuration's additional keys, and applies no
  defaults; both digests are 64-bit and detect accidents only.
- **Nodes are declarations.** `SourceNode` and `SinkNode` clone cheaply and share the
  created `DynamicTableSource` / `DynamicTableSink`; a runtime creates its own execution
  state from them. The mapping travels on the node; the table factory sees only the
  schema and options.
- A connector needing both roles is one `ConnectorDefinition` with `with_source` /
  `with_sink`; defining the identifier twice is refused.
