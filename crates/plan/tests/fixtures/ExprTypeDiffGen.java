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
// Prints the result type that Flink's planner derives for scalar expressions over typed columns,
// one line per expression, so that the typing of `koral-plan` (`flink_expr_types.rs`) can be
// compared with it.
//
// How `expr_types.txt` was made (JDK 25, outside the repository):
//
// - The classpath is Flink 2.1.0's `flink-table-planner_2.12`, `flink-table-runtime`,
//   `flink-table-api-java-bridge`, `flink-clients`, `flink-streaming-java` and
//   `flink-rpc-akka-loader` with their compile and runtime dependencies from Maven Central.
//   The pinned commit is a 2.5-SNAPSHOT that has no release; the planner's type derivation
//   (`FlinkTypeSystem`, `LogicalTypeMerging`, Calcite's `ReturnTypes` as Flink configures them)
//   is the 2.1.0 one.
// - `java -cp <classpath> ExprTypeDiffGen.java > expr_types.txt` (Java's source launcher).
//
// A line is `<expression with a and b>\t<type of a>\t<type of b>\t<result type, or `ERROR <exception class>`>`.
// Only the validated type is printed: nothing is executed.
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;

public class ExprTypeDiffGen {
  static String[] TYPES = {
    "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL(5, 2)", "DECIMAL(10, 0)",
    "DECIMAL(20, 10)", "DECIMAL(38, 10)", "DECIMAL(38, 0)", "STRING", "BYTES", "BOOLEAN", "DATE",
    "TIMESTAMP(0)", "TIMESTAMP(3)", "TIMESTAMP(6)", "INTERVAL"
  };

  static DataType type(String name, boolean nullable) {
    DataType t;
    switch (name) {
      case "TINYINT": t = DataTypes.TINYINT(); break;
      case "SMALLINT": t = DataTypes.SMALLINT(); break;
      case "INT": t = DataTypes.INT(); break;
      case "BIGINT": t = DataTypes.BIGINT(); break;
      case "FLOAT": t = DataTypes.FLOAT(); break;
      case "DOUBLE": t = DataTypes.DOUBLE(); break;
      case "STRING": t = DataTypes.STRING(); break;
      case "BYTES": t = DataTypes.BYTES(); break;
      case "BOOLEAN": t = DataTypes.BOOLEAN(); break;
      case "DATE": t = DataTypes.DATE(); break;
      case "TIMESTAMP(0)": t = DataTypes.TIMESTAMP(0); break;
      case "TIMESTAMP(3)": t = DataTypes.TIMESTAMP(3); break;
      case "TIMESTAMP(6)": t = DataTypes.TIMESTAMP(6); break;
      case "INTERVAL": t = DataTypes.INTERVAL(DataTypes.DAY(), DataTypes.SECOND(3)); break;
      default:
        String[] ps = name.substring(8, name.length() - 1).split(", ");
        t = DataTypes.DECIMAL(Integer.parseInt(ps[0]), Integer.parseInt(ps[1]));
    }
    return nullable ? t.nullable() : t.notNull();
  }

  static Object sample(String name) {
    switch (name) {
      case "TINYINT": return (byte) 1;
      case "SMALLINT": return (short) 1;
      case "INT": return 1;
      case "BIGINT": return 1L;
      case "FLOAT": return 1.0f;
      case "DOUBLE": return 1.0;
      case "STRING": return "a";
      case "BYTES": return new byte[] {1};
      case "BOOLEAN": return true;
      case "DATE": return LocalDate.of(2020, 1, 1);
      case "INTERVAL": return Duration.ofSeconds(1);
      case "TIMESTAMP(0)":
      case "TIMESTAMP(3)":
      case "TIMESTAMP(6)": return LocalDateTime.of(2020, 1, 1, 0, 0, 0);
      default: return new BigDecimal("1");
    }
  }

  static String render(String text, String ta, String tb, TableEnvironment env, boolean na, boolean nb) {
    try {
      Table values =
          env.fromValues(
              DataTypes.ROW(
                  DataTypes.FIELD("a", type(ta, na)),
                  DataTypes.FIELD("b", type(tb, nb))),
              Row.of(na ? null : sample(ta), nb ? null : sample(tb)));
      env.createTemporaryView("t", values);
      Table result = env.sqlQuery("SELECT " + text + " AS r FROM t");
      String type = result.getResolvedSchema().getColumn(0).get().getDataType().getLogicalType().asSummaryString();
      env.dropTemporaryView("t");
      return type;
    } catch (Throwable t) {
      try { env.dropTemporaryView("t"); } catch (Throwable ignored) {}
      Throwable c = t;
      while (c.getCause() != null && c.getCause() != c) c = c.getCause();
      return "ERROR " + c.getClass().getSimpleName();
    }
  }

  public static void main(String[] args) {
    TableEnvironment env = TableEnvironment.create(EnvironmentSettings.newInstance().inStreamingMode().build());
    String[] binary = {
      "a = b", "a <> b", "a < b", "a <= b", "a > b", "a >= b", "a + b", "a - b", "a * b", "a / b",
      "a % b", "a AND b", "a OR b", "a || b", "a LIKE b", "COALESCE(a, b)", "NULLIF(a, b)",
      "CASE WHEN TRUE THEN a ELSE b END", "CASE WHEN TRUE THEN a WHEN FALSE THEN b END",
      "COALESCE(a, b, a)", "COALESCE(b, a, b)", "COALESCE(a, a, b)",
      "CASE WHEN TRUE THEN a WHEN FALSE THEN b ELSE a END",
      "CASE WHEN TRUE THEN b WHEN FALSE THEN a ELSE a END"
    };
    String[] unary = {
      "NOT a", "-a", "a IS NULL", "a IS NOT NULL", "a IS TRUE", "a IS NOT TRUE", "a IS FALSE",
      "a IS NOT FALSE", "LOWER(a)", "UPPER(a)", "TRIM(a)", "TRIM(LEADING 'x' FROM a)"
    };
    List<String> out = new ArrayList<>();
    boolean[][] nulls = {{false, false}, {true, false}, {false, true}};
    for (String ta : TYPES) {
      for (boolean[] n : nulls) {
        for (String text : unary) {
          if (n[1]) continue;
          out.add(text + "\t" + ta + (n[0] ? " NULL" : "") + "\t-\t" + render(text, ta, "INT", env, n[0], false));
        }
      }
      for (String tb : TYPES) {
        for (boolean[] n : nulls) {
          for (String text : binary) {
            String r = render(text, ta, tb, env, n[0], n[1]);
            out.add(text + "\t" + ta + (n[0] ? " NULL" : "") + "\t" + tb + (n[1] ? " NULL" : "") + "\t" + r);
          }
        }
      }
    }
    out.forEach(System.out::println);
    System.exit(0);
  }
}
