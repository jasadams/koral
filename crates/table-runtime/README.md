# Table runtime

Flink's `flink-table-runtime` for the stateless SQL operators: the native Calc operator, the
native evaluator of the plan's typed scalar expressions, and the watermark assigner operator. It
depends on `koral-types`, `koral-connector-api` (the `Watermark`), `koral-plan` (`Expr`, `CalcNode`)
and `koral-runtime` (the operator contract), and nothing else of the workspace. The composition
root builds the operator factories from the plan nodes (`koral-sql` translates through the
translators it injects). Stateful operator families (group aggregates, windows, joins) are other
crates.

| Module | Contents | Flink |
|---|---|---|
| `eval` | `Evaluator`: an `Expr` compiled once into a tree that runs over a `Row` of a change | `ExprCodeGenerator`, `ScalarOperatorGens`, `FilterCodeGenerator`, `ProjectionCodeGenerator` (generated Java) |
| `calc` | `Calc` (a change in, the change its filter and projection give out), `CalcOperator`, `CalcOperatorFactory` | `StreamExecCalc`, `CommonExecCalc`, `CalcCodeGenerator`, the generated `OneInputStreamOperator`, `CodeGenOperatorFactory` |
| `decimal` | `DECIMAL` comparison and conversion over the unscaled `i128` | `DecimalDataUtils` |
| `builder` | Arrow column builders for the output batch | `BoxedWrapperRowData` (the output row of the generated code) |

## How a Calc treats a change

- The condition is evaluated on each image of each transition on its own, and only TRUE passes
  (`if (condition)` in the generated code). Both images pass: the transition stays an update.
  Only the before image: a delete. Only the after image: an insert. Neither: dropped. A change
  with no transition left produces no record. Flink filters `-U` and `+U` as two rows
  (`StreamExecCalc` passes `retainHeader = true`); a change holds both images, which is the
  typed-value specialisation of the layer map.
- The projection runs only on the images that passed, in the order of the transitions, and the
  output rows are those, so no filtered row's data travels on. The change keeps its identity
  (`LogicalChangeId`), trigger, order, each transition's row id, and each image's original clock
  and order.
- The output record has no timestamp: the generated operator emits `outElement.replace(row)` on a
  `StreamRecord(null)`. The accepted clock stays in the change. Watermarks and their status pass
  through.
- When every output column is a plain input column and no image was dropped, the output arrays are
  the input's (no copy).
- The output schema is the schema of the changes the operator produces: the node's own, or the
  schema of the sink that reads it (same column types, nullability no stricter): a change carries
  its schema, and the sink binds by position. This is the typed-value specialisation too.

## Evaluation

The types are the plan's (Flink 2.1.0's); the values follow `ScalarOperatorGens`:

- three-valued `AND`, `OR`, `NOT`; `IS [NOT] NULL`, `IS [NOT] TRUE/FALSE` are never NULL;
- a comparison follows what Flink 2.1.0 does, which the differential test established case by
  case (see `eval.rs`): integers compare as `long`s; an integer with a `FLOAT` as `float`s and with
  a `DOUBLE` as `double`s; a `FLOAT` on the left of a `DOUBLE` as `float`s (Flink casts the right
  operand to the left's type, as it types `FLOAT + DOUBLE` as `FLOAT`) and a `DOUBLE` on the left
  of a `FLOAT` as `double`s; two decimals (or a decimal and an integer) are compared exactly by
  the ordering operators but, for `=` and `<>`, after both are cast to the common decimal type, so
  that `DECIMAL(38, 0) 0` equals `DECIMAL(5, 2) 0.01`; a decimal with a floating-point number is
  compared as `double`s, with Java's `==` for `=` and `<>` and with `Double.compare` (-0.0 below
  0.0, NaN above every number) for the ordering operators; strings and byte strings by their bytes;
- `AND` and `OR` stop when decided.

`tests/flink_expr_eval.rs` runs every line of `tests/fixtures/expr_eval_<group>.txt` (made by
`ExprEvalDiffGen.java` against Flink's planner and runtime, fed through a DataStream so that
nothing is folded into a constant) and requires the same value or the same error.

## Not here, on purpose

- Functions that the plan types but this crate does not evaluate yet are refused when the calc is
  compiled (`CompileError`), never run.
- `CalcCodeGenerator`'s reuse of input unboxing, local-variable reuse and the code-size splitting of
  large generated methods (Java optimisations), the operator's metrics, and `ProcessOperator`.
- `retainHeader = false` (the batch Calc), `RowKind`s as such (images), and `RexNode`-level
  optimisations (Calcite's `RexSimplify` constant folding): an expression is evaluated as written.
