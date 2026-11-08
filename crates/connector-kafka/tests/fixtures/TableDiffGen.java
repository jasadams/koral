package org.apache.flink.streaming.connectors.kafka.table;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.connectors.kafka.table.DynamicKafkaDeserializationSchema.MetadataConverter;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.DeserializationException;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

/**
 * Prints what the unmodified Flink Kafka table-connector classes do for a fixed set of inputs, one
 * record per line, fields separated by a tab. Strings are lower-case hex of their UTF-8 bytes; "."
 * is the empty string and "-" is null/absent. The output is deterministic (fixed seed, sorted
 * maps), so re-running reproduces the file byte for byte.
 *
 * <p>Families: P parseSpecificOffsets, V option validation, K format projections, S record
 * serialization, D record deserialization.
 */
public class TableDiffGen {

    static final long SEED = 0x4B4F5232L;

    // ------------------------------------------------------------------------------ encoding

    static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b & 0xff));
        }
        return sb.toString();
    }

    /** Hex of the UTF-8 text; "." for the empty string, "-" for null. */
    static String t(String s) {
        if (s == null) {
            return "-";
        }
        return s.isEmpty() ? "." : hex(s.getBytes(StandardCharsets.UTF_8));
    }

    static String unhexToString(String h) {
        return new String(unhex(h), StandardCharsets.UTF_8);
    }

    static byte[] unhex(String h) {
        if (h.equals(".")) {
            return new byte[0];
        }
        byte[] out = new byte[h.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(h.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }

    /**
     * ERR for the listed exception types (their message is the observable), otherwise EXC with the
     * class name, so the consumer can tell a contract error from an incidental Java exception.
     */
    @SafeVarargs
    static String err(Throwable e, Class<? extends Throwable>... asErr) {
        for (Class<? extends Throwable> c : asErr) {
            if (c.isInstance(e)) {
                return "ERR:" + t(e.getMessage());
            }
        }
        return "EXC:" + e.getClass().getSimpleName() + ":" + t(e.getMessage());
    }

    static final PrintStream OUT = new PrintStream(System.out, false, StandardCharsets.UTF_8);

    /** Lines of the family being generated; a set so duplicates collapse, in insertion order. */
    static Set<String> family = new LinkedHashSet<>();

    static void add(String... fields) {
        family.add(String.join("\t", fields));
    }

    static void flush(String name) {
        for (String line : family) {
            OUT.print(line);
            OUT.print('\n');
        }
        System.err.println(name + " " + family.size());
        family = new LinkedHashSet<>();
    }

    public static void main(String[] args) {
        parseOffsets();
        flush("P");
        validation();
        flush("V");
        projections();
        flush("K");
        serialization();
        flush("S");
        deserialization();
        flush("D");
        OUT.flush();
    }

    // ------------------------------------------------------------------------------------- P

    static void parseOffsets() {
        String[] hand = {
            "partition:0,offset:42;partition:1,offset:300",
            "partition:0,offset:42",
            "partition:1,offset:300;partition:0,offset:42",
            "partition:0,offset:0",
            "partition:0,offset:-1",
            "partition:-1,offset:5",
            "partition:+1,offset:+5",
            "partition:2147483647,offset:9223372036854775807",
            "partition:2147483648,offset:1",
            "partition:-2147483648,offset:-9223372036854775808",
            "partition:-2147483649,offset:1",
            "partition:0,offset:9223372036854775808",
            "partition:0,offset:-9223372036854775809",
            "partition:0,offset:1;partition:0,offset:2",
            "partition:0,offset:1;partition:0,offset:1",
            "partition:1,offset:1;partition:0,offset:2;partition:-3,offset:3",
            "",
            ";",
            ";;",
            ";partition:0,offset:1",
            "partition:0,offset:1;",
            "partition:0,offset:1;;partition:1,offset:2",
            "partition:0,offset:1;;",
            ",",
            ",,",
            "partition:0",
            "partition:0,",
            "partition:0,offset",
            "partition:0,offset:",
            "partition:,offset:1",
            "partition:,offset:",
            "offset:1,partition:0",
            "partition:0,offset:1,",
            "partition:0,offset:1,extra:2",
            "partition:0,offset:1,offset:2",
            "partition:0,partition:1",
            "offset:0,offset:1",
            "Partition:0,Offset:1",
            "PARTITION:0,OFFSET:1",
            " partition:0,offset:1",
            "partition:0,offset:1 ",
            "partition: 0,offset: 1",
            "partition:0 ,offset:1",
            "partition:0, offset:1",
            "partition:0,offset:1; partition:1,offset:2",
            "partition:0,offset:1 ;partition:1,offset:2",
            "partition :0,offset :1",
            "partition=0,offset=1",
            "partition:0;offset:1",
            "partition:0:1,offset:2",
            "partition:0,offset:1:2",
            "partition::0,offset:1",
            "partition:0,offset::1",
            "partition:0x1,offset:1",
            "partition:1e3,offset:1",
            "partition:1.0,offset:1",
            "partition:0,offset:1.5",
            "partition:0,offset:1L",
            "partition:00,offset:007",
            "partition:+0,offset:-0",
            "partition:--1,offset:1",
            "partition:-,offset:1",
            "partition:+,offset:1",
            "partition:0,offset:-",
            "partition:0,offset:+",
            "partition:abc,offset:1",
            "partition:0,offset:abc",
            "partition:٣,offset:١٢",
            "partition:１,offset:２",
            "partition:0,offset:1é",
            "épartition:0,offset:1",
            "partition:0,offset:1;é",
            "é",
            "😀",
            "partition:0,offset:😀",
            "partition:\t0,offset:1",
            "partition:0,offset:1\n",
            "partition:0,offset:1\r\n",
            "partition:0,offset:1;partition:1,offset:2;partition:2,offset:3;partition:3,offset:4",
            "partition:3,offset:4;partition:2,offset:3;partition:1,offset:2;partition:0,offset:1",
            "partition:10,offset:1;partition:9,offset:1;partition:-10,offset:1",
            "partition:0,offset:1;partition:1",
            "partition:0,offset:1;garbage",
            "garbage;partition:0,offset:1",
            "garbage",
            "partition",
            "offset",
            "partition,offset",
            "partition:0,offset:1,;",
            ",partition:0,offset:1",
            "partition:0,offset:1;,",
            " ",
            "  ;  ",
        };
        for (String s : hand) {
            parseCase(s);
        }

        // seeded sweep: structurally valid pairs with random mutations
        Random rnd = new Random(SEED);
        String[] numbers = {
            "0", "1", "7", "42", "300", "-1", "-0", "+3", "2147483647", "2147483648",
            "-2147483648", "-2147483649", "9223372036854775807", "9223372036854775808",
            "-9223372036854775808", "-9223372036854775809", "007", "1_0", "0x10", "",
            " 1", "1 ", "٣", "99999999999999999999",
        };
        String[] seps = {";", ";", ";", ";;", " ;", "; ", ";\n"};
        for (int i = 0; i < 700; i++) {
            int pairs = rnd.nextInt(5);
            StringBuilder sb = new StringBuilder();
            for (int p = 0; p < pairs; p++) {
                if (p > 0) {
                    sb.append(seps[rnd.nextInt(rnd.nextInt(5) == 0 ? seps.length : 1)]);
                }
                String pk = rnd.nextInt(12) == 0 ? "Partition" : "partition";
                String ok = rnd.nextInt(12) == 0 ? "offsets" : "offset";
                String comma = rnd.nextInt(15) == 0 ? ", " : ",";
                String pn = numbers[rnd.nextInt(rnd.nextInt(3) == 0 ? numbers.length : 10)];
                String on = numbers[rnd.nextInt(rnd.nextInt(3) == 0 ? numbers.length : 10)];
                String pair = pk + ":" + pn + comma + ok + ":" + on;
                switch (rnd.nextInt(14)) {
                    case 0:
                        pair = pair.substring(0, rnd.nextInt(pair.length() + 1));
                        break;
                    case 1:
                        pair = pair.replace(',', ';');
                        break;
                    case 2:
                        pair = pair + ",";
                        break;
                    case 3:
                        pair = "offset:" + on + ",partition:" + pn;
                        break;
                    default:
                        break;
                }
                sb.append(pair);
            }
            switch (rnd.nextInt(10)) {
                case 0:
                    sb.insert(0, ";");
                    break;
                case 1:
                    sb.append(";");
                    break;
                case 2:
                    sb.insert(0, " ");
                    break;
                default:
                    break;
            }
            parseCase(sb.toString());
        }
    }

    static void parseCase(String input) {
        String result;
        try {
            Map<Integer, Long> m =
                    KafkaConnectorOptionsUtil.parseSpecificOffsets(
                            input, "scan.startup.specific-offsets");
            StringBuilder sb = new StringBuilder("OK:");
            boolean first = true;
            for (Map.Entry<Integer, Long> e : new TreeMap<>(m).entrySet()) {
                if (!first) {
                    sb.append(';');
                }
                first = false;
                sb.append(e.getKey()).append(':').append(e.getValue());
            }
            result = sb.toString();
        } catch (Throwable e) {
            result = err(e, ValidationException.class);
        }
        add("P", t(input), result);
    }

    // ------------------------------------------------------------------------------------- V

    static String optsString(Map<String, String> opts) {
        if (opts.isEmpty()) {
            return "-";
        }
        List<String> parts = new ArrayList<>();
        for (Map.Entry<String, String> e : opts.entrySet()) {
            parts.add(t(e.getKey()) + ":" + t(e.getValue()));
        }
        return String.join(",", parts);
    }

    static Configuration config(Map<String, String> opts) {
        return Configuration.fromMap(opts);
    }

    static final String VALID_OFFSETS = "partition:0,offset:1";

    static void validateCase(String fn, Map<String, String> opts) {
        String result;
        try {
            Configuration c = config(opts);
            switch (fn) {
                case "source":
                    KafkaConnectorOptionsUtil.validateTableSourceOptions(c);
                    break;
                case "sink":
                    KafkaConnectorOptionsUtil.validateTableSinkOptions(c);
                    break;
                case "delivery":
                    KafkaConnectorOptionsUtil.validateDeliveryGuarantee(c);
                    break;
                default:
                    throw new IllegalStateException(fn);
            }
            result = "OK";
        } catch (Throwable e) {
            result = err(e, ValidationException.class);
        }
        // a topic-pattern without topic is refused differently by the Rust side: tag it "x"
        String tag = fn;
        if (!fn.equals("delivery")
                && opts.containsKey("topic-pattern")
                && !opts.containsKey("topic")) {
            tag = "x" + fn;
        }
        add("V", tag, optsString(opts), result);
    }

    /** One entry per dimension value; null means the option is absent. */
    static Map<String, String> pick(String[] keys, String[][] values, int[] idx) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 0; i < keys.length; i++) {
            String v = values[i][idx[i]];
            if (v != null) {
                m.put(keys[i], v);
            }
        }
        return m;
    }

    static void validation() {
        // ---- hand-written source cases
        String[][] source = {
            {"topic", "a"},
            {"topic", "a;b"},
            {"topic", "a", "scan.startup.mode", "earliest-offset"},
            {"topic", "a", "scan.startup.mode", "latest-offset"},
            {"topic", "a", "scan.startup.mode", "group-offsets"},
            {"topic", "a", "scan.startup.mode", "timestamp"},
            {"topic", "a", "scan.startup.mode", "timestamp", "scan.startup.timestamp-millis", "5"},
            {"topic", "a", "scan.startup.mode", "specific-offsets"},
            {"topic", "a", "scan.startup.mode", "specific-offsets",
                "scan.startup.specific-offsets", VALID_OFFSETS},
            {"topic", "a;b", "scan.startup.mode", "specific-offsets",
                "scan.startup.specific-offsets", VALID_OFFSETS},
            {"topic", "a", "scan.startup.mode", "specific-offsets",
                "scan.startup.specific-offsets", "bad"},
            {"topic", "a", "scan.startup.mode", "bogus"},
            {"topic", "a", "scan.bounded.mode", "bogus"},
            {"topic", "a", "scan.bounded.mode", "timestamp"},
            {"topic", "a", "scan.bounded.mode", "specific-offsets"},
            {"topic", "a", "scan.bounded.mode", "specific-offsets",
                "scan.bounded.specific-offsets", VALID_OFFSETS},
            {"topic", "a", "scan.bounded.mode", "specific-offsets",
                "scan.bounded.specific-offsets", "partition:0"},
            {"topic", "a;b", "scan.bounded.mode", "specific-offsets",
                "scan.bounded.specific-offsets", VALID_OFFSETS},
            {"topic", "a", "topic-pattern", "a.*"},
            {"topic-pattern", "a.*"},
            {"topic-pattern", "["},
            {"topic-pattern", "a.*", "scan.startup.mode", "specific-offsets",
                "scan.startup.specific-offsets", VALID_OFFSETS},
            {},
            {"scan.startup.mode", "earliest-offset"},
            {"topic", ""},
            {"topic", ";"},
            {"topic", "a;"},
            {"topic", "a", "scan.startup.timestamp-millis", "abc"},
            {"topic", "a", "scan.startup.mode", "timestamp", "scan.startup.timestamp-millis", "x"},
            {"topic", "a", "scan.bounded.timestamp-millis", "-1"},
        };
        for (String[] kv : source) {
            Map<String, String> m = new LinkedHashMap<>();
            for (int i = 0; i < kv.length; i += 2) {
                m.put(kv[i], kv[i + 1]);
            }
            validateCase("source", m);
        }

        // ---- seeded sample of the full source cartesian product
        String[] sk = {
            "topic", "topic-pattern", "scan.startup.mode", "scan.startup.specific-offsets",
            "scan.startup.timestamp-millis", "scan.bounded.mode", "scan.bounded.specific-offsets",
            "scan.bounded.timestamp-millis",
        };
        String[][] sv = {
            {null, "a", "a;b"},
            {null, "a.*", "["},
            {
                null, "earliest-offset", "latest-offset", "group-offsets", "timestamp",
                "specific-offsets", "bogus",
            },
            {null, VALID_OFFSETS, "x"},
            {null, "100", "abc"},
            {
                null, "unbounded", "latest-offset", "group-offsets", "timestamp",
                "specific-offsets",
            },
            {null, VALID_OFFSETS, "x"},
            {null, "100"},
        };
        List<int[]> all = new ArrayList<>();
        int[] idx = new int[sk.length];
        cartesian(sv, 0, idx, all);
        Collections.shuffle(all, new Random(SEED + 1));
        for (int i = 0; i < 520; i++) {
            validateCase("source", pick(sk, sv, all.get(i)));
        }

        // ---- sink: hand-written and full product
        String[][] sink = {
            {"topic", "a"},
            {"topic", "a", "sink.partitioner", "default"},
            {"topic", "a", "sink.partitioner", "fixed"},
            {"topic", "a", "sink.partitioner", "round-robin"},
            {"topic", "a", "sink.partitioner", "round-robin", "key.fields", "k"},
            {"topic", "a", "sink.partitioner", "fixed", "key.fields", "k"},
            {"topic", "a", "sink.partitioner", ""},
            {"topic", "a", "sink.partitioner", "com.example.Custom"},
            {"topic", "a", "key.fields", ""},
            {"topic", "a", "sink.partitioner", "round-robin", "key.fields", ""},
            {"topic-pattern", "a.*", "sink.partitioner", "fixed"},
            {"topic", "a", "topic-pattern", "a.*"},
            {},
        };
        for (String[] kv : sink) {
            Map<String, String> m = new LinkedHashMap<>();
            for (int i = 0; i < kv.length; i += 2) {
                m.put(kv[i], kv[i + 1]);
            }
            validateCase("sink", m);
        }
        String[] kk = {"topic", "topic-pattern", "sink.partitioner", "key.fields"};
        String[][] kvv = {
            {null, "a", "a;b", ""},
            {null, "a.*", "["},
            {null, "default", "fixed", "round-robin", "", "com.example.Custom"},
            {null, "k", "a;b", ""},
        };
        all = new ArrayList<>();
        cartesian(kvv, 0, new int[kk.length], all);
        for (int[] i : all) {
            validateCase("sink", pick(kk, kvv, i));
        }

        // ---- delivery guarantee: full product plus a few extras
        String[] dk = {"sink.delivery-guarantee", "sink.transactional-id-prefix"};
        String[][] dv = {
            {null, "none", "at-least-once", "exactly-once", "bogus", "EXACTLY_ONCE"},
            {null, "p", "", " "},
        };
        all = new ArrayList<>();
        cartesian(dv, 0, new int[dk.length], all);
        for (int[] i : all) {
            validateCase("delivery", pick(dk, dv, i));
        }
        validateCase("delivery", new LinkedHashMap<>(Map.of("topic", "a")));
    }

    static void cartesian(String[][] values, int dim, int[] idx, List<int[]> out) {
        if (dim == values.length) {
            out.add(idx.clone());
            return;
        }
        for (int i = 0; i < values[dim].length; i++) {
            idx[dim] = i;
            cartesian(values, dim + 1, idx, out);
        }
    }

    // ------------------------------------------------------------------------------------- K

    static void projections() {
        String[][] fieldSets = {
            {"a", "b", "c"},
            {"k_a", "k_b", "v"},
            {"a", "b", "c", "d"},
            {"a"},
            {"é", "b", "k_é"},
        };
        String[] ok = {"key.format", "key.fields", "key.fields-prefix", "value.fields-include"};
        String[][] ov = {
            {null, "raw", ""},
            {null, "a", "a;b", "c;a", "b;a;c", "k_a;k_b", "k_a", "x", "", "a;a", "é;b", "a;x"},
            {null, "k_", "", "k", "x_"},
            {null, "ALL", "EXCEPT_KEY", "BOGUS", "all"},
        };
        List<int[]> all = new ArrayList<>();
        cartesian(ov, 0, new int[ok.length], all);
        Collections.shuffle(all, new Random(SEED + 2));
        // every field set sees a slice of the shuffled product, for both kinds
        int perSet = 70;
        for (int s = 0; s < fieldSets.length; s++) {
            for (int i = 0; i < perSet; i++) {
                int[] pickIdx = all.get((s * perSet + i) % all.size());
                Map<String, String> m = pick(ok, ov, pickIdx);
                projectionCase("key", fieldSets[s], m);
                projectionCase("value", fieldSets[s], m);
            }
        }
        // hand-written
        String[][] hand = {
            {"key.format", "raw", "key.fields", "a"},
            {"key.format", "raw", "key.fields", "c;a", "value.fields-include", "EXCEPT_KEY"},
            {"key.format", "raw", "key.fields", "a;b;c", "value.fields-include", "EXCEPT_KEY"},
            {"key.format", "raw", "key.fields", "k_a;k_b", "key.fields-prefix", "k_",
                "value.fields-include", "EXCEPT_KEY"},
            {"key.format", "raw", "key.fields", "k_a;k_b", "key.fields-prefix", "k_"},
            {"key.fields", "a"},
            {"key.format", "raw"},
            {"value.fields-include", "EXCEPT_KEY"},
            {"value.fields-include", "ALL"},
            {"value.fields-include", "BOGUS"},
            {},
        };
        for (String[] kv : hand) {
            Map<String, String> m = new LinkedHashMap<>();
            for (int i = 0; i < kv.length; i += 2) {
                m.put(kv[i], kv[i + 1]);
            }
            for (String[] fs : fieldSets) {
                projectionCase("key", fs, m);
                projectionCase("value", fs, m);
            }
        }
    }

    static void projectionCase(String kind, String[] fields, Map<String, String> opts) {
        List<DataTypes.Field> fs = new ArrayList<>();
        List<String> hexNames = new ArrayList<>();
        for (String f : fields) {
            fs.add(DataTypes.FIELD(f, DataTypes.INT()));
            hexNames.add(t(f));
        }
        DataType row = DataTypes.ROW(fs.toArray(new DataTypes.Field[0]));
        String result;
        try {
            Configuration c = config(opts);
            int[] p =
                    kind.equals("key")
                            ? KafkaConnectorOptionsUtil.createKeyFormatProjection(c, row)
                            : KafkaConnectorOptionsUtil.createValueFormatProjection(c, row);
            StringBuilder sb = new StringBuilder("OK:");
            for (int i = 0; i < p.length; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append(p[i]);
            }
            result = sb.toString();
        } catch (Throwable e) {
            result = err(e, ValidationException.class);
        }
        add("K", kind, String.join(",", hexNames), optsString(opts), result);
    }

    // ------------------------------------------------------------------------------------- S

    /** Stub: `<kind>|<f0>|<f1>|...` as UTF-8, a null field is `\N`. */
    static class RowSerStub implements SerializationSchema<RowData> {
        @Override
        public byte[] serialize(RowData row) {
            StringBuilder sb = new StringBuilder(row.getRowKind().shortString());
            for (int i = 0; i < row.getArity(); i++) {
                sb.append('|');
                sb.append(row.isNullAt(i) ? "\\N" : row.getString(i).toString());
            }
            return sb.toString().getBytes(StandardCharsets.UTF_8);
        }
    }

    static final KafkaRecordSerializationSchema.KafkaSinkContext SINK_CONTEXT =
            new KafkaRecordSerializationSchema.KafkaSinkContext() {
                @Override
                public int getParallelInstanceId() {
                    return 0;
                }

                @Override
                public int getNumberOfParallelInstances() {
                    return 1;
                }

                @Override
                public int[] getPartitionsForTopic(String topic) {
                    return new int[] {0, 1, 2};
                }
            };

    static int[] parseProj(String s) {
        if (s.equals("-")) {
            return new int[0];
        }
        return Arrays.stream(s.split(",")).mapToInt(Integer::parseInt).toArray();
    }

    static String projString(int[] p) {
        if (p.length == 0) {
            return "-";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < p.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(p[i]);
        }
        return sb.toString();
    }

    static RowData.FieldGetter[] getters(int[] proj) {
        RowData.FieldGetter[] g = new RowData.FieldGetter[proj.length];
        for (int i = 0; i < proj.length; i++) {
            g[i] = RowData.createFieldGetter(DataTypes.STRING().getLogicalType(), proj[i]);
        }
        return g;
    }

    static final RowKind[] KINDS = RowKind.values();

    /** All sequences of distinct positions below arity, plus a few with repeats. */
    static List<int[]> projections(int arity, boolean repeats) {
        List<int[]> out = new ArrayList<>();
        out.add(new int[0]);
        permute(arity, new ArrayList<>(), out);
        if (repeats && arity >= 2) {
            out.add(new int[] {0, 0});
            out.add(new int[] {arity - 1, 0, arity - 1});
        }
        return out;
    }

    static void permute(int arity, List<Integer> cur, List<int[]> out) {
        for (int p = 0; p < arity; p++) {
            if (cur.contains(p)) {
                continue;
            }
            cur.add(p);
            out.add(cur.stream().mapToInt(Integer::intValue).toArray());
            permute(arity, cur, out);
            cur.remove(cur.size() - 1);
        }
    }

    static final String[] TOKENS = {"61", "62", "63", "64", "7a7a", "c3a9", "e282ac", ".", "-"};

    static void serializeCase(
            boolean upsert, int arity, int[] keyProj, int[] valueProj, boolean hasKey,
            RowKind kind, String[] hexFields) {
        String result;
        try {
            SerializationSchema<RowData> stub = new RowSerStub();
            int[] metadataPositions = new int[KafkaDynamicSink.WritableMetadata.values().length];
            Arrays.fill(metadataPositions, -1);
            DynamicKafkaRecordSerializationSchema schema =
                    new DynamicKafkaRecordSerializationSchema(
                            Arrays.asList("t"),
                            null,
                            null,
                            hasKey ? stub : null,
                            stub,
                            getters(keyProj),
                            getters(valueProj),
                            false,
                            metadataPositions,
                            upsert);
            GenericRowData row = new GenericRowData(kind, arity);
            for (int i = 0; i < arity; i++) {
                row.setField(
                        i,
                        hexFields[i].equals("-")
                                ? null
                                : StringData.fromString(unhexToString(hexFields[i])));
            }
            ProducerRecord<byte[], byte[]> r = schema.serialize(row, SINK_CONTEXT, null);
            result =
                    "topic=" + t(r.topic())
                            + ";key=" + (r.key() == null ? "-" : t(new String(r.key(), StandardCharsets.UTF_8)))
                            + ";value=" + (r.value() == null ? "-" : t(new String(r.value(), StandardCharsets.UTF_8)))
                            + ";partition=" + (r.partition() == null ? "-" : r.partition())
                            + ";timestamp=" + (r.timestamp() == null ? "-" : r.timestamp());
        } catch (Throwable e) {
            result = err(e, IllegalArgumentException.class, ValidationException.class);
        }
        add(
                "S",
                upsert ? "1" : "0",
                Integer.toString(arity),
                projString(keyProj),
                projString(valueProj),
                hasKey ? "1" : "0",
                kind.name(),
                String.join(",", hexFields),
                result);
    }

    static void serialization() {
        Random rnd = new Random(SEED + 3);
        // systematic: arity 2 and arity 3 over all projections, both modes, with/without key,
        // every kind; the field values rotate through the token pool
        int tok = 0;
        for (int arity = 1; arity <= 3; arity++) {
            List<int[]> projs = projections(arity, true);
            for (int[] kp : projs) {
                for (int[] vp : projs) {
                    for (int mode = 0; mode < 4; mode++) {
                        boolean upsert = (mode & 1) != 0;
                        boolean hasKey = (mode & 2) != 0;
                        // only a sample of the (kind, fields) combinations per projection pair
                        if (arity == 3 && rnd.nextInt(4) != 0) {
                            continue;
                        }
                        RowKind kind = KINDS[rnd.nextInt(4)];
                        String[] f = new String[arity];
                        for (int i = 0; i < arity; i++) {
                            f[i] = TOKENS[tok++ % TOKENS.length];
                        }
                        serializeCase(upsert, arity, kp, vp, hasKey, kind, f);
                    }
                }
            }
        }
        // every kind for representative shapes
        int[][][] shapes = {
            {{0}, {0, 1, 2}}, {{0}, {1, 2}}, {{2, 0}, {1}}, {{0, 1}, {0, 1, 2}}, {{}, {0, 1, 2}},
            {{0}, {}},
        };
        for (int[][] sh : shapes) {
            for (RowKind kind : KINDS) {
                for (int mode = 0; mode < 4; mode++) {
                    boolean upsert = (mode & 1) != 0;
                    boolean hasKey = (mode & 2) != 0;
                    serializeCase(upsert, 3, sh[0], sh[1], hasKey, kind, new String[] {"61", "-", "c3a9"});
                    serializeCase(upsert, 3, sh[0], sh[1], hasKey, kind, new String[] {".", "62", "-"});
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------- D

    static final Map<String, RowKind> BY_SHORT = new LinkedHashMap<>();

    static {
        for (RowKind k : RowKind.values()) {
            BY_SHORT.put(k.shortString(), k);
        }
    }

    /**
     * Decodes `<kind>|<f0>|<f1>...` (rows separated by `~`) into GenericRowData; a null payload
     * yields no row, or, for the variant, a collected null.
     */
    static class RowDeStub implements DeserializationSchema<RowData> {
        final boolean collectNullOnNull;

        RowDeStub(boolean collectNullOnNull) {
            this.collectNullOnNull = collectNullOnNull;
        }

        static GenericRowData decode(String s) {
            String[] parts = s.split("\\|", -1);
            GenericRowData row = new GenericRowData(BY_SHORT.get(parts[0]), parts.length - 1);
            for (int i = 1; i < parts.length; i++) {
                row.setField(
                        i - 1,
                        parts[i].equals("\\N") ? null : StringData.fromString(parts[i]));
            }
            return row;
        }

        @Override
        public RowData deserialize(byte[] message) {
            if (message == null) {
                return null;
            }
            return decode(new String(message, StandardCharsets.UTF_8).split("~", -1)[0]);
        }

        @Override
        public void deserialize(byte[] message, Collector<RowData> out) throws IOException {
            if (message == null) {
                if (collectNullOnNull) {
                    out.collect(null);
                }
                return;
            }
            for (String r : new String(message, StandardCharsets.UTF_8).split("~", -1)) {
                out.collect(decode(r));
            }
        }

        @Override
        public boolean isEndOfStream(RowData nextElement) {
            return false;
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return null;
        }
    }

    static String rowString(RowData r) {
        if (r == null) {
            return "NULLROW";
        }
        StringBuilder sb = new StringBuilder(r.getRowKind().shortString());
        for (int i = 0; i < r.getArity(); i++) {
            sb.append('|');
            sb.append(r.isNullAt(i) ? "\\N" : r.getString(i).toString());
        }
        return sb.toString();
    }

    static void deserializeCase(
            boolean variant, boolean upsert, int physicalArity, int[] keyProj, int[] valueProj,
            boolean hasKey, String keyPayload, String valuePayload) {
        // payloads are plain text here; the case line carries them as hex ("-" for null)
        String result;
        try {
            DynamicKafkaDeserializationSchema schema =
                    new DynamicKafkaDeserializationSchema(
                            physicalArity,
                            hasKey ? new RowDeStub(false) : null,
                            keyProj,
                            new RowDeStub(variant),
                            valueProj,
                            false,
                            new MetadataConverter[0],
                            null,
                            upsert);
            List<RowData> out = new ArrayList<>();
            Collector<RowData> collector =
                    new Collector<RowData>() {
                        @Override
                        public void collect(RowData record) {
                            out.add(record);
                        }

                        @Override
                        public void close() {}
                    };
            schema.deserialize(
                    new ConsumerRecord<byte[], byte[]>(
                            "t",
                            0,
                            0L,
                            keyPayload == null ? null : keyPayload.getBytes(StandardCharsets.UTF_8),
                            valuePayload == null
                                    ? null
                                    : valuePayload.getBytes(StandardCharsets.UTF_8)),
                    collector);
            if (out.isEmpty()) {
                result = "NONE";
            } else {
                List<String> rows = new ArrayList<>();
                for (RowData r : out) {
                    rows.add(rowString(r));
                }
                result = String.join(";", rows);
            }
        } catch (Throwable e) {
            result = err(e, IllegalArgumentException.class, DeserializationException.class);
        }
        add(
                variant ? "D2" : "D",
                upsert ? "1" : "0",
                Integer.toString(physicalArity),
                projString(keyProj),
                projString(valueProj),
                hasKey ? "1" : "0",
                keyPayload == null ? "-" : t(keyPayload),
                valuePayload == null ? "-" : t(valuePayload),
                result);
    }

    static final String[] DATA = {"a", "b", "c", "d", "zz", "é", "€", "\\N", "\\N"};
    static final String[] SHORT_KINDS = {"+I", "-U", "+U", "-D"};

    static String payload(Random rnd, int fields, boolean multi, boolean insertOnly) {
        int rows = multi ? 1 + rnd.nextInt(3) : 1;
        List<String> rs = new ArrayList<>();
        for (int r = 0; r < rows; r++) {
            StringBuilder sb =
                    new StringBuilder(
                            insertOnly ? "+I" : SHORT_KINDS[rnd.nextInt(SHORT_KINDS.length)]);
            for (int i = 0; i < fields; i++) {
                sb.append('|').append(DATA[rnd.nextInt(DATA.length)]);
            }
            rs.add(sb.toString());
        }
        return String.join("~", rs);
    }

    static void deserialization() {
        Random rnd = new Random(SEED + 4);
        // hand-written shapes
        String[][] hand = {
            // arity, keyProj, valueProj, hasKey, key, value
            {"3", "0", "1,2", "1", "+I|a", "+I|b|c"},
            {"3", "0", "0,1,2", "1", "+I|a", "+I|x|b|c"},
            {"3", "-", "0,1,2", "0", "+I|a", "+I|x|b|c"},
            {"3", "-", "0,1,2", "1", "+I|a", "+I|x|b|c"},
            {"3", "2,0", "1", "1", "+I|k|j", "-U|v"},
            {"3", "0", "2", "1", "+I|k", "+U|v"},
            {"3", "0", "1,2", "1", "-", "+I|b|c"},
            {"3", "0", "1,2", "1", "+I|a", "-"},
            {"3", "0", "1,2", "1", "-", "-"},
            {"3", "0", "1,2", "1", "+I|a~+I|b", "+I|x|y"},
            {"3", "0", "1,2", "1", "+I|a~+I|b", "+I|x|y~-D|p|q"},
            {"3", "0", "1,2", "1", "+I|a", "-D|b|c"},
            {"2", "0", "1", "1", "+I|\\N", "+I|\\N"},
            {"2", "-", "0,1", "0", "-", "+I|a|b"},
            {"2", "-", "0,1", "0", "-", "-"},
            {"2", "-", "0,1", "0", "-", "-D|a|b"},
            {"4", "0", "3", "1", "+I|a", "+I|b"},
            {"4", "1,3", "0", "1", "+I|a|b", "+I|c"},
            {"1", "0", "-", "1", "+I|a", "+I"},
            {"1", "0", "0", "1", "+I|a", "+I|b"},
            {"1", "-", "0", "1", "+I|a", "+I|b"},
        };
        for (String[] h : hand) {
            int[] kp = parseProj(h[1]);
            int[] vp = parseProj(h[2]);
            boolean hasKey = h[3].equals("1");
            String key = h[4].equals("-") ? null : h[4];
            String val = h[5].equals("-") ? null : h[5];
            for (int mode = 0; mode < 2; mode++) {
                deserializeCase(false, mode == 1, Integer.parseInt(h[0]), kp, vp, hasKey, key, val);
            }
            deserializeCase(true, false, Integer.parseInt(h[0]), kp, vp, hasKey, key, val);
            deserializeCase(true, true, Integer.parseInt(h[0]), kp, vp, hasKey, key, val);
        }
        // seeded sweep
        for (int i = 0; i < 1300; i++) {
            int arity = 1 + rnd.nextInt(4);
            List<int[]> projs = projections(arity, rnd.nextInt(6) == 0);
            int[] kp = projs.get(rnd.nextInt(projs.size()));
            int[] vp = projs.get(rnd.nextInt(projs.size()));
            boolean upsert = rnd.nextBoolean();
            boolean hasKey = rnd.nextInt(4) != 0;
            boolean variant = rnd.nextInt(5) == 0;
            // the key stub emits one row per `~` part; rows carry exactly the projected width
            String key =
                    rnd.nextInt(7) == 0 ? null : payload(rnd, kp.length, rnd.nextInt(5) == 0, true);
            // without a key schema the value rows are passed through at their own width
            int valueWidth = hasKey ? vp.length : (rnd.nextBoolean() ? arity : vp.length);
            String value =
                    rnd.nextInt(5) == 0
                            ? null
                            : payload(rnd, valueWidth, rnd.nextInt(8) == 0, false);
            deserializeCase(variant, upsert, arity, kp, vp, hasKey, key, value);
        }
    }
}
