// Runs the real Flink `CsvRowDataDeserializationSchema` (flink-csv 2.3.0 at the pinned commit's
// release line) over generated records. Usage:
//   java -cp <flink-csv and dependency jars>:<classes> DeserRun cases.txt out.txt
// Case line: `types|options|inputhex`. See gen_deser_cases.py for the grammar.
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.formats.csv.CsvRowDataDeserializationSchema;
import org.apache.flink.table.data.*;
import org.apache.flink.table.types.logical.*;

public class DeserRun {
    static String hex(String s) { StringBuilder b = new StringBuilder(); for (int i = 0; i < s.length(); i++) b.append(String.format("%04x", (int) s.charAt(i))); return b.toString(); }

    static LogicalType type(String t) {
        if (t.startsWith("ARR:")) return new ArrayType(type(t.substring(4)));
        if (t.startsWith("ROW:")) {
            List<RowType.RowField> fs = new ArrayList<>(); int i = 0;
            for (String s : t.substring(4).split("/")) fs.add(new RowType.RowField("f" + (i++), type(s)));
            return new RowType(fs);
        }
        if (t.startsWith("TIME(")) return new TimeType(Integer.parseInt(t.substring(5, t.length() - 1)));
        if (t.startsWith("TS(")) return new TimestampType(Integer.parseInt(t.substring(3, t.length() - 1)));
        if (t.startsWith("TSL(")) return new LocalZonedTimestampType(Integer.parseInt(t.substring(4, t.length() - 1)));
        if (t.startsWith("DEC(")) { String[] p = t.substring(4, t.length() - 1).split(";"); return new DecimalType(Integer.parseInt(p[0]), Integer.parseInt(p[1])); }
        switch (t) {
            case "BOOLEAN": return new BooleanType(); case "TINYINT": return new TinyIntType(); case "SMALLINT": return new SmallIntType();
            case "INT": return new IntType(); case "BIGINT": return new BigIntType(); case "FLOAT": return new FloatType(); case "DOUBLE": return new DoubleType();
            case "STRING": return new VarCharType(VarCharType.MAX_LENGTH); case "BYTES": return new VarBinaryType(VarBinaryType.MAX_LENGTH);
            case "DATE": return new DateType();
            default: throw new IllegalArgumentException(t);
        }
    }

    static String dump(Object o) {
        if (o == null) return "n";
        if (o instanceof Boolean) return "b" + ((Boolean) o ? 1 : 0);
        if (o instanceof Byte || o instanceof Short || o instanceof Integer || o instanceof Long) return "i" + o;
        if (o instanceof Float) return "f" + Integer.toHexString(Float.floatToRawIntBits((Float) o));
        if (o instanceof Double) return "d" + Long.toHexString(Double.doubleToRawLongBits((Double) o));
        if (o instanceof StringData) return "s" + hex(o.toString());
        if (o instanceof byte[]) { StringBuilder b = new StringBuilder("y"); for (byte x : (byte[]) o) b.append(String.format("%02x", x & 0xFF)); return b.toString(); }
        if (o instanceof DecimalData) return "D" + ((DecimalData) o).toBigDecimal().unscaledValue() + "/" + ((DecimalData) o).scale();
        if (o instanceof TimestampData) return "T" + ((TimestampData) o).getMillisecond() + "." + ((TimestampData) o).getNanoOfMillisecond();
        if (o instanceof GenericArrayData) { StringBuilder b = new StringBuilder("["); GenericArrayData a = (GenericArrayData) o; for (int i = 0; i < a.size(); i++) { if (i > 0) b.append(','); b.append(dump(a.toObjectArray()[i])); } return b.append(']').toString(); }
        if (o instanceof GenericRowData) { StringBuilder b = new StringBuilder("("); GenericRowData r = (GenericRowData) o; for (int i = 0; i < r.getArity(); i++) { if (i > 0) b.append(','); b.append(dump(r.getField(i))); } return b.append(')').toString(); }
        return "?" + o.getClass();
    }

    static String chain(Throwable t) {
        StringBuilder b = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (b.length() > 0) b.append('>');
            b.append(c.getClass().getName()).append('=').append(c.getMessage() == null ? "-" : hex(c.getMessage()));
        }
        return b.toString();
    }

    public static void main(String[] a) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
            if (line.isEmpty()) continue;
            String[] p = line.split("\\|", -1);
            String r;
            try {
                List<RowType.RowField> fs = new ArrayList<>(); int i = 0;
                for (String s : p[0].split(",")) fs.add(new RowType.RowField("c" + (i++), type(s)));
                RowType rt = new RowType(fs);
                CsvRowDataDeserializationSchema.Builder b = new CsvRowDataDeserializationSchema.Builder(rt, org.apache.flink.api.common.typeinfo.TypeInformation.of(RowData.class));
                Map<String, String> o = new HashMap<>();
                for (String kv : p[1].split(";")) { if (kv.isEmpty()) continue; int e = kv.indexOf('='); o.put(kv.substring(0, e), kv.substring(e + 1)); }
                if (o.containsKey("ign")) b.setIgnoreParseErrors(o.get("ign").equals("1"));
                if (o.containsKey("delim")) b.setFieldDelimiter((char) Integer.parseInt(o.get("delim"), 16));
                if (o.containsKey("cmt")) b.setAllowComments(o.get("cmt").equals("1"));
                if (o.containsKey("arr")) b.setArrayElementDelimiter(o.get("arr"));
                if (o.containsKey("quote")) { if (o.get("quote").equals("-")) b.disableQuoteCharacter(); else b.setQuoteCharacter((char) Integer.parseInt(o.get("quote"), 16)); }
                if (o.containsKey("esc")) b.setEscapeCharacter((char) Integer.parseInt(o.get("esc"), 16));
                if (o.containsKey("nul")) b.setNullLiteral(o.get("nul"));
                if (o.containsKey("trim")) b.setTrimSpaces(o.get("trim").equals("1"));
                if (o.containsKey("unm")) b.setIgnoreTrailingUnmappable(o.get("unm").equals("1"));
                if (o.containsKey("tc")) b.setAllowTrailingComma(o.get("tc").equals("1"));
                if (o.containsKey("fom")) b.setFailOnMissingColumns(o.get("fom").equals("1"));
                if (o.containsKey("esn")) b.setEmptyStringAsNull(o.get("esn").equals("1"));
                CsvRowDataDeserializationSchema s = b.build();
                s.open(null);
                byte[] raw = new byte[p[2].length() / 2];
                for (int k = 0; k < raw.length; k++) raw[k] = (byte) Integer.parseInt(p[2].substring(2 * k, 2 * k + 2), 16);
                RowData row = s.deserialize(raw);
                r = row == null ? "NULL" : "OK:" + dump(row);
            } catch (Throwable t) {
                r = "ERR:" + chain(t);
            }
            out.append(line).append('|').append(r).append('\n');
        }
        Files.write(Paths.get(a[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
