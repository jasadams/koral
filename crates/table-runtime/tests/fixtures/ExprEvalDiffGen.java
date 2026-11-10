// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Prints what Flink's own generated Calc operator computes for scalar expressions over typed
// rows, one line per input row, so that the native evaluator of `koral-table-runtime`
// (`flink_expr_eval.rs`) can be compared with it value by value.
//
// How `expr_eval_<group>.txt` was made (JDK 25, outside the repository):
//
// - The classpath is Flink 2.1.0's `flink-table-planner_2.12`, `flink-table-runtime`,
//   `flink-table-api-java-bridge`, `flink-clients`, `flink-streaming-java` and
//   `flink-rpc-akka-loader` with their compile and runtime dependencies from Maven Central.
//   The pinned commit is a 2.5-SNAPSHOT that has no release; the planner's code generation
//   (`CalcCodeGenerator`, `ScalarOperatorGens`) and the runtime's data classes are the 2.1.0 ones.
// - `java -cp <classpath> ExprEvalDiffGen.java <group> > expr_eval_<group>.txt` where the group is
//   one of `compare`, `logic`, `arith`, `string`, `cond`.
//
// The rows are fed through a DataStream (`StreamExecutionEnvironment.fromData`) so that the planner
// cannot fold the expression into a constant, and the query is `SELECT <expression> FROM t`, which
// the planner turns into a Calc. All the rows of one specification run in one job; when a job
// fails (an `ArithmeticException` from a division by zero) each row is run on its own, so that
// one error does not hide the others.
//
// A line is `<expression>\t<type of a>\t<type of b>\t<value of a>\t<value of b>\t<result type>\t<result>`.
// A value is `NULL`, or the canonical text of its type:
//   booleans `true`/`false`; integers in decimal; FLOAT and DOUBLE as `NaN`, or `f:` plus the
//   8 hexadecimal digits of the float's bits, or `d:` plus the 16 digits of the double's bits;
//   DECIMAL as `BigDecimal.toPlainString()` (the scale is part of the value); STRING as `s:` plus
//   the hexadecimal UTF-8 bytes; BYTES as `x:` plus hexadecimal; DATE as `yyyy-MM-dd`; TIMESTAMP as
//   `uuuu-MM-ddTHH:mm:ss.nnnnnnnnn` (proleptic year: `0000` is 1 BC and `+10000` has a sign). An error is `ERROR <exception class>`.
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

public class ExprEvalDiffGen {
  static StreamExecutionEnvironment senv;
  static StreamTableEnvironment tenv;
  static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.nnnnnnnnn");

  // ---- types and their values -----------------------------------------------------------

  static DataType type(String name) {
    switch (name) {
      case "TINYINT": return DataTypes.TINYINT();
      case "SMALLINT": return DataTypes.SMALLINT();
      case "INT": return DataTypes.INT();
      case "BIGINT": return DataTypes.BIGINT();
      case "FLOAT": return DataTypes.FLOAT();
      case "DOUBLE": return DataTypes.DOUBLE();
      case "STRING": return DataTypes.STRING();
      case "BYTES": return DataTypes.BYTES();
      case "BOOLEAN": return DataTypes.BOOLEAN();
      case "DATE": return DataTypes.DATE();
      case "TIMESTAMP(0)": return DataTypes.TIMESTAMP(0);
      case "TIMESTAMP(3)": return DataTypes.TIMESTAMP(3);
      case "TIMESTAMP(6)": return DataTypes.TIMESTAMP(6);
      case "INTERVAL": return DataTypes.INTERVAL(DataTypes.DAY(), DataTypes.SECOND(3));
      default:
        String[] ps = name.substring(8, name.length() - 1).split(", ");
        return DataTypes.DECIMAL(Integer.parseInt(ps[0]), Integer.parseInt(ps[1]));
    }
  }

  static TypeInformation<?> info(String name) {
    switch (name) {
      case "TINYINT": return Types.BYTE;
      case "SMALLINT": return Types.SHORT;
      case "INT": return Types.INT;
      case "BIGINT": return Types.LONG;
      case "FLOAT": return Types.FLOAT;
      case "DOUBLE": return Types.DOUBLE;
      case "STRING": return Types.STRING;
      case "BYTES": return Types.PRIMITIVE_ARRAY(Types.BYTE);
      case "BOOLEAN": return Types.BOOLEAN;
      case "DATE": return Types.LOCAL_DATE;
      case "INTERVAL": return org.apache.flink.api.common.typeinfo.TypeInformation.of(java.time.Duration.class);
      case "TIMESTAMP(0)":
      case "TIMESTAMP(3)":
      case "TIMESTAMP(6)": return Types.LOCAL_DATE_TIME;
      default: return Types.BIG_DEC;
    }
  }

  /** The values a column of the type takes; null is the SQL NULL. */
  static Object[] values(String name) {
    switch (name) {
      case "TINYINT": return new Object[] {null, (byte) -128, (byte) -1, (byte) 0, (byte) 1, (byte) 2, (byte) 127};
      case "SMALLINT": return new Object[] {null, (short) -32768, (short) -1, (short) 0, (short) 1, (short) 3, (short) 32767};
      case "INT": return new Object[] {null, Integer.MIN_VALUE, -1, 0, 1, 5, 65536, Integer.MAX_VALUE};
      case "BIGINT": return new Object[] {null, Long.MIN_VALUE, -1L, 0L, 1L, 7L, 9007199254740993L, Long.MAX_VALUE};
      case "FLOAT":
        return new Object[] {null, Float.NEGATIVE_INFINITY, -1.5f, -0.0f, 0.0f, 0.1f, 1.0f, 16777217.0f, Float.MAX_VALUE, Float.NaN, Float.POSITIVE_INFINITY};
      case "DOUBLE":
        return new Object[] {null, Double.NEGATIVE_INFINITY, -1.5, -0.0, 0.0, 0.1, 1.0, 9007199254740993.0, Double.MAX_VALUE, Double.NaN, Double.POSITIVE_INFINITY};
      case "DECIMAL(5, 2)":
        return new Object[] {null, d("-999.99"), d("-1.50"), d("0.00"), d("0.01"), d("0.10"), d("1.50"), d("3.14"), d("999.99")};
      case "DECIMAL(10, 0)":
        return new Object[] {null, d("-9999999999"), d("-1"), d("0"), d("1"), d("7"), d("9999999999")};
      case "DECIMAL(20, 10)":
        return new Object[] {null, d("0E-10"), d("0.0000000001"), d("0.1000000000"), d("1.5000000000"), d("-1.5000000000"), d("3.1415926535"), d("9999999999.9999999999")};
      case "DECIMAL(38, 10)":
        return new Object[] {null, d("0E-10"), d("1.5000000000"), d("-1.5000000000"), d("9999999999999999999999999999.9999999999"), d("-9999999999999999999999999999.9999999999")};
      case "DECIMAL(38, 0)":
        return new Object[] {null, d("0"), d("1"), d("-1"), d("16777217"), d("9007199254740993"), d("99999999999999999999999999999999999999"), d("-99999999999999999999999999999999999999")};
      case "STRING":
        return new Object[] {null, "", " ", "a", "A", "abc", "aBc ", " x ", "ß", "İ", "ΑΣ", "日本", "😀", "a%", "_b", "xxaxx", "a\nb", "a\\b", "a\"b", "a!b", "a!%b", "a\\%b", "a\rb", "a\u0085b", "a\u2028b", "a\u2029b", "ab", "a_b", "a\\_b"};
      case "BYTES":
        return new Object[] {null, new byte[] {}, new byte[] {0}, new byte[] {1}, new byte[] {(byte) 0xff}, new byte[] {1, 2}, new byte[] {1, 3}};
      case "BOOLEAN": return new Object[] {null, Boolean.TRUE, Boolean.FALSE};
      case "DATE":
        return new Object[] {null, LocalDate.of(1970, 1, 1), LocalDate.of(2020, 2, 29), LocalDate.of(1, 1, 1), LocalDate.of(9999, 12, 31)};
      case "TIMESTAMP(0)":
        return new Object[] {null, LocalDateTime.of(1970, 1, 1, 0, 0, 0), LocalDateTime.of(2020, 1, 1, 0, 0, 3), LocalDateTime.of(1, 1, 1, 0, 0, 0), LocalDateTime.of(9999, 12, 31, 23, 59, 59)};
      case "TIMESTAMP(3)":
        return new Object[] {null, LocalDateTime.of(1970, 1, 1, 0, 0, 0), LocalDateTime.of(2020, 1, 1, 0, 0, 3, 123_000_000), LocalDateTime.of(1, 1, 1, 0, 0, 0), LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999_000_000)};
      case "TIMESTAMP(6)":
        return new Object[] {null, LocalDateTime.of(1970, 1, 1, 0, 0, 0), LocalDateTime.of(2020, 1, 1, 0, 0, 3, 123_456_000), LocalDateTime.of(1, 1, 1, 0, 0, 0), LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999_999_000)};
      default: throw new IllegalArgumentException(name);
    }
  }

  static BigDecimal d(String s) { return new BigDecimal(s); }

  static String hex(byte[] bytes) {
    StringBuilder b = new StringBuilder();
    for (byte x : bytes) b.append(String.format("%02x", x));
    return b.toString();
  }

  static String canon(Object v) {
    if (v == null) return "NULL";
    if (v instanceof Boolean || v instanceof Byte || v instanceof Short || v instanceof Integer || v instanceof Long) return v.toString();
    if (v instanceof Float) {
      float f = (Float) v;
      return Float.isNaN(f) ? "NaN" : String.format("f:%08x", Float.floatToRawIntBits(f));
    }
    if (v instanceof Double) {
      double f = (Double) v;
      return Double.isNaN(f) ? "NaN" : String.format("d:%016x", Double.doubleToRawLongBits(f));
    }
    if (v instanceof BigDecimal) return ((BigDecimal) v).toPlainString();
    if (v instanceof String) return "s:" + hex(((String) v).getBytes(StandardCharsets.UTF_8));
    if (v instanceof byte[]) return "x:" + hex((byte[]) v);
    if (v instanceof LocalDate) return v.toString();
    if (v instanceof LocalDateTime) return TS.format((LocalDateTime) v);
    if (v instanceof java.time.Duration) return "i:" + ((java.time.Duration) v).toMillis();
    throw new IllegalArgumentException(v.getClass().toString());
  }

  // ---- running a specification ----------------------------------------------------------

  static String resultType(String expression, String ta, String tb) throws Exception {
    return null;
  }

  static List<String> run(String expression, String ta, String tb) {
    Object[] as = values(ta);
    Object[] bs = tb.equals("-") ? new Object[] {null} : values(tb);
    List<Object[]> inputs = new ArrayList<>();
    for (Object a : as) for (Object b : bs) inputs.add(new Object[] {a, b});
    String[] results = new String[inputs.size()];
    String type = "?";
    try {
      Object[] r = runJob(expression, ta, tb, inputs, 0, inputs.size(), results);
      type = (String) r[0];
    } catch (Throwable t) {
      // The rows whose divisor is zero run one at a time (they fail the whole job), the rest
      // together, so that an error in one row does not hide the others.
      List<Integer> single = new ArrayList<>();
      List<Integer> rest = new ArrayList<>();
      for (int i = 0; i < inputs.size(); i++) {
        (isZero(inputs.get(i)[1]) ? single : rest).add(i);
      }
      List<Object[]> restInputs = new ArrayList<>();
      for (int i : rest) restInputs.add(inputs.get(i));
      try {
        String[] restResults = new String[restInputs.size()];
        Object[] r = runJob(expression, ta, tb, restInputs, 0, restInputs.size(), restResults);
        type = (String) r[0];
        for (int k = 0; k < rest.size(); k++) results[rest.get(k)] = restResults[k];
      } catch (Throwable u) {
        // Still failing: one row at a time.
        single.addAll(rest);
      }
      for (int i : single) {
        if (results[i] != null) continue;
        try {
          String[] one = new String[1];
          Object[] r = runJob(expression, ta, tb, java.util.Collections.singletonList(inputs.get(i)), 0, 1, one);
          type = (String) r[0];
          results[i] = one[0];
        } catch (Throwable u) {
          Throwable c = u;
          while (c.getCause() != null && c.getCause() != c) c = c.getCause();
          results[i] = "ERROR " + c.getClass().getSimpleName();
        }
      }
    }
    List<String> lines = new ArrayList<>();
    for (int i = 0; i < inputs.size(); i++) {
      lines.add(expression + "\t" + ta + "\t" + tb + "\t" + canon(inputs.get(i)[0]) + "\t"
          + (tb.equals("-") ? "-" : canon(inputs.get(i)[1])) + "\t" + type + "\t" + results[i]);
    }
    return lines;
  }

  static boolean isZero(Object v) {
    if (v == null) return false;
    if (v instanceof Number) {
      if (v instanceof BigDecimal) return ((BigDecimal) v).signum() == 0;
      return ((Number) v).doubleValue() == 0.0;
    }
    return false;
  }

  static int counter = 0;

  static Object[] runJob(String expression, String ta, String tb, List<Object[]> inputs, int from, int to, String[] results) throws Exception {
    List<Row> rows = new ArrayList<>();
    for (int i = from; i < to; i++) rows.add(Row.of(i, inputs.get(i)[0], inputs.get(i)[1]));
    DataStream<Row> stream = senv.fromData(rows, org.apache.flink.api.common.typeinfo.Types.ROW_NAMED(
        new String[] {"idx", "a", "b"}, Types.INT, info(ta), tb.equals("-") ? Types.INT : info(tb)));
    Schema schema = Schema.newBuilder()
        .column("idx", DataTypes.INT().notNull())
        .column("a", type(ta).nullable())
        .column("b", tb.equals("-") ? DataTypes.INT().nullable() : type(tb).nullable())
        .build();
    String view = "t" + (counter++);
    tenv.createTemporaryView(view, stream, schema);
    TableResult result = tenv.executeSql("SELECT idx, " + expression + " AS r FROM " + view);
    String type = result.getResolvedSchema().getColumn(1).get().getDataType().getLogicalType().asSummaryString();
    try (CloseableIterator<Row> it = result.collect()) {
      while (it.hasNext()) {
        Row row = it.next();
        results[(Integer) row.getField(0)] = canon(row.getField(1));
      }
    }
    return new Object[] {type};
  }

  // ---- the specifications -----------------------------------------------------------------

  static String[] NUMERIC = {"TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL(5, 2)", "DECIMAL(10, 0)", "DECIMAL(20, 10)", "DECIMAL(38, 10)", "DECIMAL(38, 0)"};
  static String[] COMPARISONS = {"a = b", "a <> b", "a < b", "a <= b", "a > b", "a >= b"};

  public static void main(String[] args) throws Exception {
    senv = StreamExecutionEnvironment.getExecutionEnvironment();
    senv.setParallelism(1);
    tenv = StreamTableEnvironment.create(senv);
    String group = args[0];
    List<String[]> specs = new ArrayList<>();
    switch (group) {
      case "compare":
        for (String a : NUMERIC) for (String b : NUMERIC) {
          // The six comparisons of numbers of one type, and three of a pair.
          for (String op : COMPARISONS) specs.add(new String[] {op, a, b});
        }
        // A literal operand: the numbers of the first expression set.
        for (String a : NUMERIC) {
          for (String lit : new String[] {"1", "100", "1.5", "0.05", "1e0", "9007199254740993", "-1"}) {
            specs.add(new String[] {"a = " + lit, a, "-"});
            specs.add(new String[] {"a < " + lit, a, "-"});
            specs.add(new String[] {"a >= " + lit, a, "-"});
          }
        }
        for (String t : new String[] {"STRING", "BOOLEAN", "DATE", "TIMESTAMP(0)", "TIMESTAMP(3)", "TIMESTAMP(6)", "BYTES"}) {
          for (String op : COMPARISONS) specs.add(new String[] {op, t, t});
        }
        break;
      case "logic":
        for (String op : new String[] {"a AND b", "a OR b", "a = b", "a <> b"}) specs.add(new String[] {op, "BOOLEAN", "BOOLEAN"});
        for (String op : new String[] {"NOT a", "a IS TRUE", "a IS NOT TRUE", "a IS FALSE", "a IS NOT FALSE"}) specs.add(new String[] {op, "BOOLEAN", "-"});
        for (String t : new String[] {"INT", "DOUBLE", "DECIMAL(5, 2)", "STRING", "BYTES", "DATE", "TIMESTAMP(3)"})
          for (String op : new String[] {"a IS NULL", "a IS NOT NULL"}) specs.add(new String[] {op, t, "-"});
        // Three-valued logic through comparisons.
        specs.add(new String[] {"(a > 1) AND (b < 5)", "INT", "INT"});
        specs.add(new String[] {"(a > 1) OR (b < 5)", "INT", "INT"});
        specs.add(new String[] {"NOT (a > 1)", "INT", "-"});
        specs.add(new String[] {"(a > 1) IS NOT TRUE", "INT", "-"});
        specs.add(new String[] {"(a > 1) IS NOT FALSE", "INT", "-"});
        specs.add(new String[] {"(a = b) IS NULL", "INT", "INT"});
        break;
      case "arith":
        for (String a : NUMERIC) for (String b : NUMERIC) {
          for (String op : new String[] {"a + b", "a - b", "a * b", "a / b"}) specs.add(new String[] {op, a, b});
          if (!a.equals("FLOAT") && !a.equals("DOUBLE") && !b.equals("FLOAT") && !b.equals("DOUBLE")) specs.add(new String[] {"a % b", a, b});
        }
        for (String a : NUMERIC) specs.add(new String[] {"-a", a, "-"});
        for (String t : new String[] {"TIMESTAMP(0)", "TIMESTAMP(3)"}) {
          specs.add(new String[] {"a - INTERVAL '5' SECOND", t, "-"});
          specs.add(new String[] {"a + INTERVAL '1' DAY", t, "-"});
          specs.add(new String[] {"INTERVAL '1.5' SECOND + a", t, "-"});
        }
        break;
      case "string":
        specs.add(new String[] {"LOWER(a)", "STRING", "-"});
        specs.add(new String[] {"UPPER(a)", "STRING", "-"});
        specs.add(new String[] {"TRIM(a)", "STRING", "-"});
        specs.add(new String[] {"TRIM(LEADING FROM a)", "STRING", "-"});
        specs.add(new String[] {"TRIM(TRAILING FROM a)", "STRING", "-"});
        specs.add(new String[] {"TRIM(BOTH 'x' FROM a)", "STRING", "-"});
        specs.add(new String[] {"TRIM(LEADING 'xa' FROM a)", "STRING", "-"});
        specs.add(new String[] {"TRIM(TRAILING 'x ' FROM a)", "STRING", "-"});
        specs.add(new String[] {"TRIM(BOTH b FROM a)", "STRING", "STRING"});
        specs.add(new String[] {"a || b", "STRING", "STRING"});
        specs.add(new String[] {"a || b", "BYTES", "BYTES"});
        specs.add(new String[] {"a LIKE b", "STRING", "STRING"});
        specs.add(new String[] {"a LIKE 'a%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE '%a'", "STRING", "-"});
        specs.add(new String[] {"a LIKE '%a%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a_c'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a_b'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a%b'", "STRING", "-"});
        specs.add(new String[] {"a LIKE '%ß%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE '_ß'", "STRING", "-"});
        specs.add(new String[] {"a LIKE '[a]%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a.c'", "STRING", "-"});
        specs.add(new String[] {"a LIKE '_'", "STRING", "-"});
        specs.add(new String[] {"a LIKE ''", "STRING", "-"});
        specs.add(new String[] {"a LIKE '%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a!%' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE '!_b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE b ESCAPE '!'", "STRING", "STRING"});
        specs.add(new String[] {"a LIKE 'a\\b_'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\b'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\\\b'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\n%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\_b'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\%b'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\\\_b'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\"b'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\"b%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\\"b%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\sb%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\0b%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\101b%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'aAb%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a%\\\\b%'", "STRING", "-"});
        specs.add(new String[] {"a LIKE '' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\\\b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\n%' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\%b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\"b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a!%b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a!_b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a!!b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a!' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a!x' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a_b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a%b' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a%b%' ESCAPE '!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\_b' ESCAPE '\\'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\%b' ESCAPE '\\'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a\\\\b' ESCAPE '\\'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a' ESCAPE 'ab'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a' ESCAPE ''", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a' ESCAPE '\\!'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a' ESCAPE '\"'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a_b' ESCAPE '\\'", "STRING", "-"});
        specs.add(new String[] {"a LIKE 'a!_b%' ESCAPE '!'", "STRING", "-"});
        break;
      case "cond":
        for (String[] pair : new String[][] {{"INT", "BIGINT"}, {"INT", "DOUBLE"}, {"INT", "INT"}, {"DOUBLE", "DOUBLE"}, {"STRING", "STRING"}, {"DECIMAL(5, 2)", "INT"}, {"TIMESTAMP(0)", "TIMESTAMP(3)"}, {"BOOLEAN", "BOOLEAN"}, {"BYTES", "BYTES"}}) {
          specs.add(new String[] {"COALESCE(a, b)", pair[0], pair[1]});
          specs.add(new String[] {"NULLIF(a, b)", pair[0], pair[1]});
          specs.add(new String[] {"CASE WHEN TRUE THEN a ELSE b END", pair[0], pair[1]});
        }
        specs.add(new String[] {"COALESCE(a, b, 7)", "INT", "INT"});
        specs.add(new String[] {"CASE WHEN a > 1 THEN 10 WHEN b > 1 THEN 20 ELSE 30 END", "INT", "INT"});
        specs.add(new String[] {"CASE WHEN a > 1 THEN 10 WHEN b > 1 THEN 20 END", "INT", "INT"});
        specs.add(new String[] {"CASE a WHEN 1 THEN 'one' WHEN b THEN 'b' ELSE 'other' END", "INT", "INT"});
        specs.add(new String[] {"CASE WHEN a IS NULL THEN b ELSE a END", "INT", "INT"});
        break;
      default: throw new IllegalArgumentException(group);
    }
    List<String> out = new ArrayList<>();
    for (String[] spec : specs) out.addAll(run(spec[0], spec[1], spec[2]));
    out.forEach(System.out::println);
    System.exit(0);
  }
}
