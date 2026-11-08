// Generates the expected results of the tokenizer fixtures with the real Jackson library.
//
// Usage: java -cp <jackson-core,databind,annotations,dataformat-csv jars>:<classes> Run cases.txt out.txt
//
// Every line of `cases.txt` is `config|inputhex`. For each case this reads the input through
// `CsvMapper.readerFor(JsonNode.class).with(schema).readValues(..)` exactly as Flink's
// `CsvReaderFormat` does and prints `config|inputhex|result`.
//
// Result grammar: a sequence of steps joined by ';':
//   R<node>            a value returned by next()
//   N!<error>          next() threw (and iteration continued only when `ign=1`)
//   H!<error>          hasNext() threw (always ends the iteration)
//   C!<error>          readValues(..) threw while creating the iterator
// <node> is `N` (null), `T<hex>` (text, hex of UTF-16BE code units), `[a,b]` or `{hexname:node,..}`.
// <error> is `kind:line:column:hexmessage` where kind is parse, mapping, io or other.

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvParser;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class Run {
    static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (byte x : b) sb.append(String.format("%02x", x & 0xFF));
        return sb.toString();
    }

    static byte[] unhex(String s) {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++) out[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        return out;
    }

    static String hexUnits(String s) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < s.length(); i++) sb.append(String.format("%04x", (int) s.charAt(i)));
        return sb.toString();
    }

    static String unhexString(String h) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i + 3 < h.length() + 0; i += 4) sb.append((char) Integer.parseInt(h.substring(i, i + 4), 16));
        return sb.toString();
    }

    static String dump(JsonNode n) {
        if (n.isNull()) return "N";
        if (n.isTextual()) return "T" + hexUnits(n.asText());
        StringBuilder sb = new StringBuilder();
        if (n.isArray()) {
            sb.append('[');
            for (int i = 0; i < n.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append(dump(n.get(i)));
            }
            return sb.append(']').toString();
        }
        if (n.isObject()) {
            sb.append('{');
            Iterator<java.util.Map.Entry<String, JsonNode>> it = n.fields();
            boolean first = true;
            while (it.hasNext()) {
                java.util.Map.Entry<String, JsonNode> e = it.next();
                if (!first) sb.append(',');
                first = false;
                sb.append(hexUnits(e.getKey())).append(':').append(dump(e.getValue()));
            }
            return sb.append('}').toString();
        }
        return "?" + n.getNodeType();
    }

    static String err(Throwable t) {
        Throwable c = t;
        while (c.getCause() != null && !(c instanceof JsonProcessingException) && !(c instanceof IOException)) c = c.getCause();
        if (c == t && t.getCause() != null) c = t.getCause();
        String kind = "other";
        int line = -1, col = -1;
        String msg = c.getMessage() == null ? "" : c.getMessage();
        if (c instanceof com.fasterxml.jackson.databind.JsonMappingException) {
            kind = "mapping";
            msg = ((JsonProcessingException) c).getOriginalMessage();
            if (((JsonProcessingException) c).getLocation() != null) {
                line = ((JsonProcessingException) c).getLocation().getLineNr();
                col = ((JsonProcessingException) c).getLocation().getColumnNr();
            }
        } else if (c instanceof JsonProcessingException) {
            kind = "parse";
            msg = ((JsonProcessingException) c).getOriginalMessage();
            if (((JsonProcessingException) c).getLocation() != null) {
                line = ((JsonProcessingException) c).getLocation().getLineNr();
                col = ((JsonProcessingException) c).getLocation().getColumnNr();
            }
        } else if (c instanceof IOException) {
            kind = "io";
        }
        return kind + ":" + line + ":" + col + ":" + hexUnits(msg);
    }

    /** An InputStream that hands out at most `chunk` bytes per read, to move buffer boundaries. */
    static class Chunked extends InputStream {
        final byte[] data;
        final int chunk;
        int pos;

        Chunked(byte[] data, int chunk) {
            this.data = data;
            this.chunk = chunk;
        }

        @Override
        public int read() {
            return pos < data.length ? data[pos++] & 0xFF : -1;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (len == 0) return 0;
            if (pos >= data.length) return -1;
            int n = Math.min(Math.min(len, chunk), data.length - pos);
            System.arraycopy(data, pos, b, off, n);
            pos += n;
            return n;
        }
    }

    static CsvParser.Feature feature(String name) {
        return CsvParser.Feature.valueOf(name);
    }

    static String run(String config, byte[] input) {
        java.util.Map<String, String> kv = new java.util.HashMap<>();
        for (String part : config.split(";")) {
            int i = part.indexOf('=');
            kv.put(part.substring(0, i), part.substring(i + 1));
        }
        CsvSchema.Builder b = CsvSchema.builder();
        b.setColumnSeparator((char) Integer.parseInt(kv.get("sep"), 16));
        if (kv.get("quote").equals("-")) b.disableQuoteChar();
        else b.setQuoteChar((char) Integer.parseInt(kv.get("quote"), 16));
        if (!kv.get("esc").equals("-")) b.setEscapeChar((char) Integer.parseInt(kv.get("esc"), 16));
        b.setAllowComments(kv.get("cmt").equals("1"));
        if (!kv.get("nul").equals("-")) b.setNullValue(unhexString(kv.get("nul")));
        b.setArrayElementSeparator(unhexString(kv.get("arr")));
        if (kv.containsKey("any") && !kv.get("any").equals("-")) b.setAnyPropertyName(unhexString(kv.get("any")));
        b.setUseHeader(kv.get("hdr").equals("1"));
        b.setSkipFirstDataRow(kv.get("skip").equals("1"));
        if (!kv.get("cols").isEmpty()) {
            for (String col : kv.get("cols").split(",")) {
                String[] p = col.split(":");
                CsvSchema.ColumnType t;
                switch (p[1]) {
                    case "S": t = CsvSchema.ColumnType.STRING; break;
                    case "L": t = CsvSchema.ColumnType.STRING_OR_LITERAL; break;
                    case "N": t = CsvSchema.ColumnType.NUMBER; break;
                    case "M": t = CsvSchema.ColumnType.NUMBER_OR_STRING; break;
                    case "B": t = CsvSchema.ColumnType.BOOLEAN; break;
                    default: t = CsvSchema.ColumnType.ARRAY; break;
                }
                b.addColumn(unhexString(p[0]), t);
            }
        }
        CsvSchema schema = b.build();
        if (kv.get("reorder").equals("1")) schema = schema.withColumnReordering(true);
        if (kv.get("strict").equals("1")) schema = schema.withStrictHeaders(true);
        CsvMapper mapper = new CsvMapper();
        if (!kv.get("on").isEmpty()) for (String f : kv.get("on").split(",")) mapper.enable(feature(f));
        if (!kv.get("off").isEmpty()) for (String f : kv.get("off").split(",")) mapper.disable(feature(f));
        boolean ign = kv.get("ign").equals("1");
        int chunk = Integer.parseInt(kv.get("chunk"));
        List<String> steps = new ArrayList<>();
        MappingIterator<JsonNode> it;
        try {
            ObjectReader r = mapper.readerFor(JsonNode.class).with(schema);
            it = kv.get("mode").equals("bytes") ? r.readValues(input) : r.readValues(new Chunked(input, chunk));
        } catch (Throwable t) {
            return "C!" + err(t);
        }
        for (int guard = 0; guard < 2000; guard++) {
            boolean has;
            try {
                has = it.hasNext();
            } catch (Throwable t) {
                steps.add("H!" + err(t));
                break;
            }
            if (!has) break;
            try {
                steps.add("R" + dump(it.next()));
            } catch (Throwable t) {
                steps.add("N!" + err(t));
                if (!ign) break;
            }
        }
        return String.join(";", steps);
    }

    public static void main(String[] args) throws Exception {
        List<String> lines = Files.readAllLines(Paths.get(args[0]), StandardCharsets.UTF_8);
        StringBuilder out = new StringBuilder();
        for (String line : lines) {
            if (line.isEmpty()) continue;
            int bar = line.indexOf('|');
            String config = line.substring(0, bar);
            String inputHex = line.substring(bar + 1);
            String result = run(config, unhex(inputHex));
            out.append(config).append('|').append(inputHex).append('|').append(result).append('\n');
        }
        Files.write(Paths.get(args[1]), out.toString().getBytes(StandardCharsets.UTF_8));
    }
}
