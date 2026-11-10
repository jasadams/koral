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
| `arith` | `+ - * / %` and unary minus over integers, floats and decimals, as Java computes them | `ScalarOperatorGens.generateBinaryArithmeticOperator`, `generateUnaryArithmeticOperator` |
| `strings` | `LOWER`, `UPPER`, `TRIM`, `LIKE` (the quick paths and the regular-expression path) | `StringCallGen`, `BinaryStringData`, `BinaryStringDataUtil`, `LikeCallGen`, `SqlLikeChainChecker`, `SqlLikeUtils` |
| `convert` | The implicit casts of a type merge (integer widening, to float, decimal rescaling, timestamp precision) | `generateCast` for what `LogicalTypeMerging.findCommonType` produces |
| `decimal`, `decimal_ops` | `DECIMAL` comparison and conversion over the unscaled `i128`; exact `+ - * / %` with 256-bit intermediates and `fromBigDecimal`'s rounding | `DecimalDataUtils` |
| `wmassigner` | `WatermarkAssignerOperator` and its factory: the watermark of each row from the `WATERMARK FOR` expression, eager and periodic emission, idleness, the end-of-input watermark | `StreamExecWatermarkAssigner`, `WatermarkAssignerOperator`, `WatermarkAssignerOperatorFactory`, `GeneratedWatermarkGenerator` |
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

The types are the plan's (Flink 2.1.0's); the values follow `ScalarOperatorGens` and the string
classes, and every function of the first expression set is compared with Flink's generated operator
on recorded rows (`tests/flink_expr_eval.rs`, `tests/fixtures/expr_eval_<group>.txt`, made by
`ExprEvalDiffGen.java` against the real planner and runtime, the rows fed through a DataStream so
that nothing is folded into a constant). The test requires the same value or the same error. (Flink prints the generated code of an expression it cannot compile on standard output; the recordings keep only the lines of seven tab-separated fields.)

- three-valued `AND`, `OR`, `NOT`; `IS [NOT] NULL`, `IS [NOT] TRUE/FALSE` are never NULL; `AND`
  and `OR` stop when decided; the operands of every other function are all evaluated first;
- a comparison follows what Flink does, which the differential established case by case (see
  `eval.rs`): integers compare as `long`s; an integer with a `FLOAT` as `float`s and with a `DOUBLE`
  as `double`s; a `FLOAT` on the left of a `DOUBLE` as `float`s and a `DOUBLE` on the left of a
  `FLOAT` as `double`s; two decimals (or a decimal and an integer) exactly for the ordering
  operators but, for `=` and `<>`, after both are cast to the common decimal type (so
  `DECIMAL(38, 0) 0` equals `DECIMAL(5, 2) 0.01`); a decimal with a floating-point number as
  `double`s, with Java's `==` for `=` and `<>` and `Double.compare` for the ordering operators;
  strings and byte strings by their bytes;
- integer arithmetic wraps at the result type's width, `/` and `%` by zero fail, `MIN / -1` wraps,
  `%` has the divisor's type; floating point is IEEE and never fails; decimal arithmetic is exact,
  rounded half up to the result scale, NULL when it does not fit the precision, and fails on a zero
  divisor (`Division by zero`) or an impossible remainder (`Division impossible`);
- `COALESCE`, `NULLIF` and `CASE` evaluate lazily, cast each branch to the merged type, and
  compare as `=` does;
- `LOWER`, `UPPER`, `TRIM`, `||`, `LIKE` as `strings.rs` says; a timestamp plus or minus an
  interval adds the interval's milliseconds.

## Deviations and what is refused

- `LOWER` and `UPPER` use Rust's root-locale Unicode case mapping; Flink calls Java's
  `BinaryStringData.toLowerCase()` for a non-ASCII string, which depends on the JVM's default locale (Java-only:
  there is no default locale to take; the root locale is Java's `Locale.ROOT` result).
- `TRIM`'s trim string of exactly one space trims spaces only. `BinaryStringDataUtil.isSpaceString`
  tests equality with `" "` for a Java-backed string and only the first byte for a binary-backed
  one; the port takes the equality (Java-only: the two representations).
- `LIKE` with a literal pattern (and a literal or no `ESCAPE`) is decided when the plan is
  translated, as `LikeCallGen` decides it when it generates code: the escape-processing loop, then
  `equals`/`startsWith`/`endsWith`/`contains`, `SqlLikeChainChecker`, or the regular expression of
  `SqlLikeUtils`. Flink splices the chain and regular-expression patterns into Java source between
  quotes without escaping them, so a backslash there starts a Java escape and a quote, a line
  break or an unknown escape does not compile: the port refuses those patterns when the job is
  translated, as Flink fails it. Any other `LIKE` is `SqlLikeUtils.like` per row.
- The plan refuses what Flink validates but cannot run: `BYTES || BYTES` (a `CodeGenException`).
  It refuses anything but a whole-seconds interval literal added to a `TIMESTAMP(0)` (Flink's
  result can carry milliseconds its type has no room for). Casts, `IN`, `BETWEEN` and the other functions are not planned.
- Functions the plan types but this crate cannot compile (a column type it has no reader for) fail
  when the calc is compiled (`CompileError`), never when a record arrives.
- Not here: `CalcCodeGenerator`'s reuse of input unboxing, local-variable reuse and the code-size
  splitting of large generated methods (Java optimisations), the operator's metrics, `ProcessOperator`,
  `retainHeader = false` (the batch Calc), `RowKind`s as such (images), and `RexSimplify`'s constant
  folding: an expression is evaluated as written.
