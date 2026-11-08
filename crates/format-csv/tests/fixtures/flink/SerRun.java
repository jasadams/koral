// Runs the real Flink `CsvRowDataSerializationSchema` (mode S) and the writer
// `CsvFileFormatFactory.createCsvBulkWriterFactory(..)` (mode B). Usage:
//   java -cp <flink-csv and dependency jars>:<classes> org.apache.flink.formats.csv.SerRun cases.txt out.txt
// Case line: `mode|types|options|rows`; see gen_ser_cases.py for the grammar. Result line:
// the case, `|`, the stream position after every step (`a` add, `f` flush, `x` finish; none in
// mode S), `#`, and `OK:` with the bytes or `ERR:` with the exception chain.
package org.apache.flink.formats.csv;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.api.common.serialization.BulkWriter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvSchema;
import org.apache.flink.table.data.*;
import org.apache.flink.table.types.logical.*;

public class SerRun {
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
            case "NULL": return new NullType();
            case "MAP": return new MapType(new IntType(false), new IntType());
            default: throw new IllegalArgumentException(t);
        }
    }

    // --- row values ---
    static int pos;
    static String src;

    static String until(String stops) {
        int s = pos;
        while (pos < src.length() && stops.indexOf(src.charAt(pos)) < 0) pos++;
        return src.substring(s, pos);
    }

    static String unhex(String h) {
        java.util.regex.Matcher m = java.util.regex.Pattern.compile("\\{(\\d+)\\*([0-9a-f]+)\\}").matcher(h);
        StringBuffer ex = new StringBuffer();
        while (m.find()) m.appendReplacement(ex, m.group(2).repeat(Integer.parseInt(m.group(1))));
        m.appendTail(ex);
        h = ex.toString();
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < h.length(); i += 4) b.append((char) Integer.parseInt(h.substring(i, i + 4), 16));
        return b.toString();
    }

    static Object value() {
        char c = src.charAt(pos);
        switch (c) {
            case 'n': pos++; return null;
            case 'b': { pos++; return src.charAt(pos++) == '1'; }
            case 'i': {
                char k = src.charAt(pos + 1); pos += 2; String n = until(",)]");
                switch (k) { case 'b': return Byte.parseByte(n); case 's': return Short.parseShort(n); case 'i': return Integer.parseInt(n); default: return Long.parseLong(n); }
            }
            case 'f': { pos++; return Float.intBitsToFloat((int) Long.parseUnsignedLong(until(",)]"), 16)); }
            case 'd': { pos++; return Double.longBitsToDouble(Long.parseUnsignedLong(until(",)]"), 16)); }
            case 's': { pos++; return StringData.fromString(unhex(until(",)]"))); }
            case 'y': {
                pos++; String h = until(",)]"); byte[] b = new byte[h.length() / 2];
                for (int i = 0; i < b.length; i++) b[i] = (byte) Integer.parseInt(h.substring(2 * i, 2 * i + 2), 16);
                return b;
            }
            case 'D': {
                pos++; String u = until("/"); pos++; int sc = Integer.parseInt(until(",)]"));
                return DecimalData.fromBigDecimal(new java.math.BigDecimal(new java.math.BigInteger(u), sc), 38, sc);
            }
            case 'T': {
                pos++; long ms = Long.parseLong(until(".")); pos++; int nano = Integer.parseInt(until(",)]"));
                return TimestampData.fromEpochMillis(ms, nano);
            }
            case '[': {
                pos++; List<Object> l = new ArrayList<>();
                while (src.charAt(pos) != ']') { l.add(value()); if (src.charAt(pos) == ',') pos++; }
                pos++; return new GenericArrayData(l.toArray());
            }
            case '(': return row();
            default: throw new IllegalArgumentException("bad token at " + pos + ": " + src);
        }
    }

    static GenericRowData row() {
        pos++; List<Object> l = new ArrayList<>();
        while (src.charAt(pos) != ')') { l.add(value()); if (src.charAt(pos) == ',') pos++; }
        pos++;
        GenericRowData r = new GenericRowData(l.size());
        for (int i = 0; i < l.size(); i++) r.setField(i, l.get(i));
        return r;
    }

    static GenericRowData parseRow(String s) { src = s; pos = 0; return row(); }

    static String chain(Throwable t) {
        StringBuilder b = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (b.length() > 0) b.append('>');
            String m = c.getMessage();
            if (c instanceof ClassCastException) m = "CCE";
            if (m != null) m = m.replaceAll("GenericArrayData@[0-9a-f]+", "GenericArrayData@0");
            b.append(c.getClass().getName()).append('=').append(m == null ? "-" : hex(m));
        }
        return b.toString();
    }

    static String bytes(byte[] raw) {
        if (raw.length <= 300) { StringBuilder b = new StringBuilder("x"); for (byte x : raw) b.append(String.format("%02x", x & 0xFF)); return b.toString(); }
        long h = 0xcbf29ce484222325L;
        for (byte x : raw) { h ^= (x & 0xFF); h *= 0x100000001b3L; }
        return "h" + raw.length + ":" + Long.toHexString(h);
    }

    static class Recorder extends FSDataOutputStream {
        java.io.ByteArrayOutputStream data = new java.io.ByteArrayOutputStream();
        public long getPos() { return data.size(); }
        public void write(int b) { data.write(b); }
        public void write(byte[] b, int off, int len) { data.write(b, off, len); }
        public void flush() {}
        public void sync() {}
        public void close() {}
    }

    public static void main(String[] a) throws Exception {
        StringBuilder out = new StringBuilder();
        for (String line : Files.readAllLines(Paths.get(a[0]), StandardCharsets.UTF_8)) {
            if (line.isEmpty()) continue;
            String[] p = line.split("\\|", -1);
            StringBuilder events = new StringBuilder();
            String r;
            try {
                List<RowType.RowField> fs = new ArrayList<>(); int i = 0;
                for (String s : p[1].split(",")) fs.add(new RowType.RowField("c" + (i++), type(s)));
                RowType rt = new RowType(fs);
                Map<String, String> o = new HashMap<>();
                for (String kv : p[2].split(";")) { if (kv.isEmpty()) continue; int e = kv.indexOf('='); o.put(kv.substring(0, e), kv.substring(e + 1)); }
                if (p[0].equals("S")) {
                    CsvRowDataSerializationSchema.Builder b = new CsvRowDataSerializationSchema.Builder(rt);
                    if (o.containsKey("delim")) b.setFieldDelimiter((char) Integer.parseInt(o.get("delim"), 16));
                    if (o.containsKey("arr")) b.setArrayElementDelimiter(o.get("arr"));
                    if (o.containsKey("quote")) { if (o.get("quote").equals("-")) b.disableQuoteCharacter(); else b.setQuoteCharacter((char) Integer.parseInt(o.get("quote"), 16)); }
                    if (o.containsKey("esc")) b.setEscapeCharacter((char) Integer.parseInt(o.get("esc"), 16));
                    if (o.containsKey("nul")) b.setNullLiteral(o.get("nul"));
                    if (o.containsKey("sci")) b.setWriteBigDecimalInScientificNotation(o.get("sci").equals("1"));
                    CsvRowDataSerializationSchema s = b.build();
                    s.open(null);
                    r = "OK:" + bytes(s.serialize(parseRow(p[3])));
                } else {
                    CsvSchema.Builder b = CsvRowSchemaConverter.convert(rt).rebuild();
                    if (o.containsKey("delim")) b.setColumnSeparator((char) Integer.parseInt(o.get("delim"), 16));
                    if (o.containsKey("arr")) b.setArrayElementSeparator(o.get("arr"));
                    if (o.containsKey("quote")) { if (o.get("quote").equals("-")) b.disableQuoteChar(); else b.setQuoteChar((char) Integer.parseInt(o.get("quote"), 16)); }
                    if (o.containsKey("esc")) b.setEscapeChar((char) Integer.parseInt(o.get("esc"), 16));
                    if (o.containsKey("nul")) b.setNullValue(o.get("nul"));
                    if (o.containsKey("ren")) {
                        // A schema whose column names are not those of the row type.
                        CsvSchema.Builder renamed = b.build().rebuild().clearColumns();
                        for (int c = 0; c < rt.getFieldCount(); c++) renamed.addColumn(o.get("ren") + c);
                        b = renamed;
                    }
                    Recorder rec = new Recorder();
                    BulkWriter<RowData> w = CsvFileFormatFactory.createCsvBulkWriterFactory(b.build(), rt).create(rec);
                    r = null;
                    try {
                        for (String step : p[3].split("~")) {
                            if (step.isEmpty()) continue;
                            if (step.equals("F")) { w.flush(); events.append('f').append(rec.getPos()).append(','); }
                            else { w.addElement(parseRow(step)); events.append('a').append(rec.getPos()).append(','); }
                        }
                        w.flush(); events.append('f').append(rec.getPos()).append(',');
                        w.finish(); events.append('x').append(rec.getPos());
                        r = "OK:" + bytes(rec.data.toByteArray());
                    } catch (Throwable t) {
                        r = "ERR:" + chain(t);
                    }
                }
            } catch (Throwable t) {
                r = "ERR:" + chain(t);
            }
            out.append(line).append('|').append(events).append('#').append(r).append('\n');
        }
        Files.write(Paths.get(a[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
