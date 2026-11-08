package org.apache.flink.connector.kafka.sink;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.internal.CheckpointTransaction;
import org.apache.flink.connector.kafka.sink.internal.TransactionAbortStrategyImpl;
import org.apache.flink.connector.kafka.sink.internal.TransactionNamingStrategyImpl;
import org.apache.flink.connector.kafka.sink.internal.TransactionOwnership;
import org.apache.flink.connector.kafka.sink.internal.TransactionalIdFactory;
import org.apache.flink.connector.kafka.sink.internal.FlinkKafkaInternalProducer;
import org.apache.flink.connector.base.DeliveryGuarantee;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.utils.Utils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Prints what the unmodified Flink Kafka sink classes do for a fixed set of inputs, one record
 * per line and tab separated, so that the Rust port can be compared with it. Strings are
 * hexadecimal UTF-8.
 */
public class SinkDiffGen {
    static String hex(byte[] b) {
        if (b == null) {
            return "-";
        }
        StringBuilder sb = new StringBuilder();
        for (byte x : b) {
            sb.append(String.format("%02x", x));
        }
        return sb.length() == 0 ? "." : sb.toString();
    }

    static String t(String s) {
        return s == null ? "-" : hex(s.getBytes(StandardCharsets.UTF_8));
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

    static String msg(Throwable e) {
        return e.getClass().getSimpleName() + ":" + t(String.valueOf(e.getMessage()));
    }

    /** The class only, for messages that Java does not specify. */
    static String cls(Throwable e) {
        return e.getClass().getSimpleName();
    }

    static void line(String... fields) {
        System.out.println(String.join("\t", fields));
    }

    public static void main(String[] args) throws Exception {
        committables();
        states();
        transactionalIds();
        ownership();
        probing();
        listing();
        naming();
        schema();
        builder();
        partitions();
    }

    // ---------------------------------------------------------------- committables

    static final short[] EPOCHS = {Short.MIN_VALUE, -1, 0, 1, 255, 256, Short.MAX_VALUE};
    static final long[] PRODUCER_IDS = {Long.MIN_VALUE, -1, 0, 1, 4_000_000_000L, Long.MAX_VALUE};
    static final String[] IDS = {
        "", "a", "prefix-0-1", "my-app-sink-3-17", "é€", "😀-0-1", "a\u0000b", "x".repeat(70),
        "\u0001\u007f\u0080߿ࠀ￿"
    };

    static void committables() throws Exception {
        KafkaCommittableSerializer serializer = new KafkaCommittableSerializer();
        for (short epoch : EPOCHS) {
            for (long pid : PRODUCER_IDS) {
                for (String id : IDS) {
                    KafkaCommittable c = new KafkaCommittable(pid, epoch, id, null);
                    byte[] bytes = serializer.serialize(c);
                    line("committable", Short.toString(epoch), Long.toString(pid), t(id), hex(bytes),
                            t(c.toString()));
                }
            }
        }
        // malformed inputs, deserialized at version 1
        List<byte[]> inputs = new ArrayList<>();
        inputs.add(new byte[0]);
        inputs.add(new byte[] {0});
        inputs.add(new byte[] {0, 1});
        inputs.add(new byte[] {0, 1, 0, 0, 0, 0, 0, 0, 0, 2});
        inputs.add(new byte[] {0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1});
        inputs.add(new byte[] {0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 'a'});
        inputs.add(new byte[] {0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 'a', 'b', 'c'});
        inputs.add(new byte[] {0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 2, 'a'});
        inputs.add(new byte[] {0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, (byte) 0xff});
        for (byte[] input : inputs) {
            try {
                KafkaCommittable c = serializer.deserialize(1, input);
                line("committable-de", hex(input), "OK", Short.toString(c.getEpoch()),
                        Long.toString(c.getProducerId()), t(c.getTransactionalId()));
            } catch (Exception e) {
                line("committable-de", hex(input), "ERR", cls(e));
            }
        }
    }

    // --------------------------------------------------------------- writer states

    static List<KafkaWriterState> stateGrid() {
        List<KafkaWriterState> all = new ArrayList<>();
        for (TransactionOwnership ownership : TransactionOwnership.values()) {
            for (int owned : new int[] {-1, 1, 3}) {
                for (int total : new int[] {-1, 2, 4}) {
                    all.add(new KafkaWriterState("p", owned, total, ownership, List.of()));
                }
            }
        }
        return all;
    }

    static void states() throws Exception {
        KafkaWriterStateSerializer serializer = new KafkaWriterStateSerializer();
        String[] prefixes = {"", "p", "idPrefix", "é€😀", "a\u0000b", "p-q-r"};
        List<List<CheckpointTransaction>> precommitted = new ArrayList<>();
        precommitted.add(List.of());
        precommitted.add(List.of(new CheckpointTransaction("id1", 5L)));
        precommitted.add(List.of(new CheckpointTransaction("id1", 5L), new CheckpointTransaction("id2", 6L)));
        precommitted.add(List.of(new CheckpointTransaction("é", Long.MIN_VALUE),
                new CheckpointTransaction("", Long.MAX_VALUE), new CheckpointTransaction("x", -1)));
        for (String prefix : prefixes) {
            for (TransactionOwnership ownership : TransactionOwnership.values()) {
                for (int[] ids : new int[][] {{0, 1}, {-1, -1}, {3, 4}, {Integer.MAX_VALUE, Integer.MIN_VALUE}}) {
                    for (List<CheckpointTransaction> pc : precommitted) {
                        KafkaWriterState s = new KafkaWriterState(prefix, ids[0], ids[1], ownership, pc);
                        line("state", t(prefix), Integer.toString(ids[0]), Integer.toString(ids[1]),
                                Integer.toString(ownership.ordinal()),
                                pc.stream().map(c -> t(c.getTransactionalId()) + ":" + c.getCheckpointId())
                                        .collect(Collectors.joining(",", "[", "]")),
                                hex(serializer.serialize(s)), t(s.toString()));
                    }
                }
            }
        }
        // inputs at every version, well formed and not
        List<byte[]> inputs = new ArrayList<>();
        for (KafkaWriterState s : List.of(
                new KafkaWriterState("p", 1, 4, TransactionOwnership.EXPLICIT_BY_WRITER_STATE,
                        List.of(new CheckpointTransaction("a", 2))))) {
            byte[] good = serializer.serialize(s);
            inputs.add(good);
            for (int cut : new int[] {0, 1, 2, 3, 5, 10, 14, good.length - 1}) {
                inputs.add(Arrays.copyOf(good, cut));
            }
        }
        inputs.add(new byte[] {0, 1, 'p'});
        // ownership ordinal out of range, negative precommitted count, extra bytes
        inputs.add(concat(new byte[] {0, 1, 'p'}, ints(0, 1, 2, 0)));
        inputs.add(concat(new byte[] {0, 1, 'p'}, ints(0, 1, -1, 0)));
        inputs.add(concat(new byte[] {0, 1, 'p'}, ints(0, 1, 1, -5)));
        inputs.add(concat(new byte[] {0, 1, 'p'}, ints(0, 1, 1, 0), new byte[] {9, 9, 9}));
        for (int version : new int[] {0, 1, 2, 3, 4}) {
            for (byte[] input : inputs) {
                try {
                    KafkaWriterState s = serializer.deserialize(version, input);
                    line("state-de", Integer.toString(version), hex(input), "OK", t(s.toString()));
                } catch (Exception e) {
                    // the message is specified for the two the class throws itself
                    boolean specified = e.getMessage() != null
                            && (e.getMessage().startsWith("Unknown version")
                                    || e.getMessage().startsWith("Index "));
                    line("state-de", Integer.toString(version), hex(input), "ERR", cls(e),
                            specified ? t(e.getMessage()) : "-");
                } 
            }
        }
    }

    static byte[] ints(int... values) {
        byte[] out = new byte[values.length * 4];
        for (int i = 0; i < values.length; i++) {
            out[4 * i] = (byte) (values[i] >>> 24);
            out[4 * i + 1] = (byte) (values[i] >>> 16);
            out[4 * i + 2] = (byte) (values[i] >>> 8);
            out[4 * i + 3] = (byte) values[i];
        }
        return out;
    }

    static byte[] concat(byte[]... parts) {
        int n = 0;
        for (byte[] p : parts) {
            n += p.length;
        }
        byte[] out = new byte[n];
        int at = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, at, p.length);
            at += p.length;
        }
        return out;
    }

    // ------------------------------------------------------------ transactional ids

    static void transactionalIds() {
        String[] prefixes = {"", "p", "é€😀", "a-b", "a\u0000b"};
        int[] subtasks = {Integer.MIN_VALUE, -1, 0, 1, 17, Integer.MAX_VALUE};
        long[] offsets = {Long.MIN_VALUE, -1, 0, 1, 42, Long.MAX_VALUE};
        for (String prefix : prefixes) {
            for (int subtask : subtasks) {
                for (long offset : offsets) {
                    line("txid-build", t(prefix), Integer.toString(subtask), Long.toString(offset),
                            t(TransactionalIdFactory.buildTransactionalId(prefix, subtask, offset)));
                }
            }
        }
        String[] names = {
            "", "-", "--", "---", "a", "ab", "a-", "-a", "a-b", "a-b-c", "a-1-2", "prefix-1-2",
            "my-app-sink-3-17", "-1-2", "--2", "p--2", "p-1-", "p-1", "p-+1-2", "p- 1-2", "p-1 -2",
            "p-0x1-2", "p-2147483647-9", "p-2147483648-9", "p--2147483648-9", "p--2147483649-9",
            "é-1-2", "😀-3-4", "😀😀-3-4", "p-٣-2", "p-01-2", "p-1-2-", "p-1-2-3", "a\u0000-1-2",
            "p-1_0-2", "p-+-2", "p---2", "p-+0-2", "p--0-2", "-----"
        };
        for (String name : names) {
            String sub;
            try {
                sub = "OK:" + TransactionalIdFactory.extractSubtaskId(name);
            } catch (Exception e) {
                sub = "ERR:" + msg(e);
            }
            String pre;
            try {
                pre = "OK:" + t(TransactionalIdFactory.extractPrefix(name));
            } catch (Exception e) {
                pre = "ERR:" + msg(e);
            }
            line("txid-extract", t(name), sub, pre);
        }
    }

    // -------------------------------------------------------------------- ownership

    static String ids(int[] ids) {
        return Arrays.stream(ids).sorted().boxed().map(Object::toString)
                .collect(Collectors.joining(",", "[", "]"));
    }

    static void ownership() {
        List<KafkaWriterState> grid = stateGrid();
        List<List<KafkaWriterState>> lists = new ArrayList<>();
        lists.add(List.of());
        for (KafkaWriterState a : grid) {
            lists.add(List.of(a));
        }
        for (KafkaWriterState a : grid) {
            for (KafkaWriterState b : grid) {
                lists.add(List.of(a, b));
            }
        }
        for (TransactionOwnership ownership : TransactionOwnership.values()) {
            for (List<KafkaWriterState> list : lists) {
                for (int subtask : new int[] {0, 3}) {
                    for (int parallelism : new int[] {2, 4}) {
                        String owned;
                        try {
                            owned = "OK:" + ids(ownership.getOwnedSubtaskIds(subtask, parallelism, list));
                        } catch (Exception e) {
                            owned = "ERR:" + msg(e);
                        }
                        String total;
                        try {
                            total = "OK:" + ownership.getTotalNumberOfOwnedSubtasks(subtask, parallelism, list);
                        } catch (Exception e) {
                            total = "ERR:" + msg(e);
                        }
                        line("ownership", Integer.toString(ownership.ordinal()), Integer.toString(subtask),
                                Integer.toString(parallelism),
                                list.stream()
                                        .map(s -> s.getOwnedSubtaskId() + ":" + s.getTotalNumberOfOwnedSubtasks()
                                                + ":" + s.getTransactionOwnership().ordinal())
                                        .collect(Collectors.joining(",", "[", "]")),
                                owned, total);
                    }
                }
            }
        }
    }

    // ----------------------------------------------------------------------- abort

    /** used ranges: prefix, subtask, from (inclusive), to (exclusive) */
    static final class Range {
        final String prefix;
        final int subtask;
        final long from;
        final long to;

        Range(String prefix, int subtask, long from, long to) {
            this.prefix = prefix;
            this.subtask = subtask;
            this.from = from;
            this.to = to;
        }

        boolean contains(String id) {
            for (long c = from; c < to; c++) {
                if (TransactionalIdFactory.buildTransactionalId(prefix, subtask, c).equals(id)) {
                    return true;
                }
            }
            return false;
        }
    }

    static final class Ctx implements TransactionAbortStrategyImpl.Context {
        int subtask;
        int parallelism;
        long start;
        Set<String> prefixes = new LinkedHashSet<>();
        Set<Integer> owned = new HashSet<>();
        int maxParallelism = 1;
        Set<String> precommitted = new HashSet<>();
        List<String> open = new ArrayList<>();
        List<Range> used = new ArrayList<>();
        List<String> aborted = new ArrayList<>();

        @Override
        public Collection<String> getOpenTransactionsForTopics() {
            return open;
        }

        @Override
        public int getCurrentSubtaskId() {
            return subtask;
        }

        @Override
        public int getCurrentParallelism() {
            return parallelism;
        }

        @Override
        public boolean ownsTransactionalId(String transactionalId) {
            return owned.contains(TransactionalIdFactory.extractSubtaskId(transactionalId) % maxParallelism);
        }

        @Override
        public Set<String> getPrefixesToAbort() {
            return prefixes;
        }

        @Override
        public Set<String> getPrecommittedTransactionalIds() {
            return precommitted;
        }

        @Override
        public long getStartCheckpointId() {
            return start;
        }

        @Override
        public TransactionAbortStrategyImpl.TransactionAborter getTransactionAborter() {
            return id -> {
                aborted.add(id);
                for (Range r : used) {
                    if (r.contains(id)) {
                        return 1;
                    }
                }
                return 0;
            };
        }
    }

    static void probing() {
        // each scenario: subtask, parallelism, start, prefixes, used ranges
        for (int subtask : new int[] {0, 1, 2}) {
            for (int parallelism : new int[] {1, 2, 3}) {
                for (long start : new long[] {1, 5, 9}) {
                    // used: subtasks 0..5, checkpoints from `start` for a subtask-dependent length
                    for (int shape = 0; shape < 5; shape++) {
                        Ctx c = new Ctx();
                        c.subtask = subtask;
                        c.parallelism = parallelism;
                        c.start = start;
                        c.prefixes.add("p");
                        List<String> used = new ArrayList<>();
                        for (int s = 0; s < 6; s++) {
                            long length = switch (shape) {
                                case 0 -> 0;
                                case 1 -> 2;
                                case 2 -> (s % 2 == 0) ? 3 : 0;
                                case 3 -> s < 3 ? 1 + s : 0;
                                default -> 4 - (s % 3);
                            };
                            long from = shape == 4 && s == 1 ? start + 1 : start;
                            if (length > 0) {
                                c.used.add(new Range("p", s, from, from + length));
                                used.add(s + ":" + from + ":" + (from + length));
                            }
                        }
                        TransactionAbortStrategyImpl.PROBING.abortTransactions(c);
                        line("probing", Integer.toString(subtask), Integer.toString(parallelism),
                                Long.toString(start), String.join(",", used),
                                c.aborted.stream().map(SinkDiffGen::t).collect(Collectors.joining(",", "[", "]")));
                    }
                }
            }
        }
        // two prefixes: the order of the prefixes is not specified, so the aborted ids are sorted
        Ctx c = new Ctx();
        c.subtask = 1;
        c.parallelism = 2;
        c.start = 3;
        c.prefixes.add("new");
        c.prefixes.add("old");
        c.used.add(new Range("old", 1, 3, 6));
        c.used.add(new Range("old", 3, 3, 4));
        c.used.add(new Range("new", 1, 3, 4));
        TransactionAbortStrategyImpl.PROBING.abortTransactions(c);
        List<String> sorted = new ArrayList<>(c.aborted);
        Collections.sort(sorted);
        line("probing-two-prefixes", sorted.stream().map(SinkDiffGen::t).collect(Collectors.joining(",", "[", "]")));
    }

    static void listing() {
        // owned subtask sets over a maximum parallelism, open transactions of several subtasks,
        // checkpoints and prefixes, some precommitted
        int[][] ownedSets = {{0}, {1}, {0, 1}, {2, 3}, {0, 3}};
        int[] maxes = {2, 4};
        String[] prefixes = {"p", "q", "pp"};
        for (int[] ownedSet : ownedSets) {
            for (int max : maxes) {
                for (int shape = 0; shape < 6; shape++) {
                    Ctx c = new Ctx();
                    c.subtask = 0;
                    c.parallelism = 2;
                    c.start = 1;
                    c.maxParallelism = max;
                    for (int o : ownedSet) {
                        c.owned.add(o);
                    }
                    c.prefixes.add("p");
                    if (shape >= 3) {
                        c.prefixes.add("q");
                    }
                    int index = 0;
                    for (String prefix : prefixes) {
                        for (int s : new int[] {0, 1, 2, 3, 5, 6}) {
                            for (long cp : new long[] {1, 2}) {
                                String id = TransactionalIdFactory.buildTransactionalId(prefix, s, cp);
                                if ((index + shape) % 3 != 2) {
                                    c.open.add(id);
                                }
                                if (shape % 2 == 1 && (index + shape) % 4 == 0) {
                                    c.precommitted.add(id);
                                }
                                index++;
                            }
                        }
                    }
                    TransactionAbortStrategyImpl.LISTING.abortTransactions(c);
                    line("listing", Arrays.toString(ownedSet), Integer.toString(max), Integer.toString(shape),
                            c.open.stream().map(SinkDiffGen::t).collect(Collectors.joining(",", "[", "]")),
                            c.precommitted.stream().sorted().map(SinkDiffGen::t).collect(Collectors.joining(",", "[", "]")),
                            c.aborted.stream().map(SinkDiffGen::t).collect(Collectors.joining(",", "[", "]")));
                }
            }
        }
        // no open transactions
        Ctx empty = new Ctx();
        empty.prefixes.add("p");
        TransactionAbortStrategyImpl.LISTING.abortTransactions(empty);
        line("listing-empty", Integer.toString(empty.aborted.size()));
    }

    // ----------------------------------------------------------------------- naming

    static final class NamingCtx implements TransactionNamingStrategyImpl.Context {
        long next;
        long last;
        Set<String> ongoing = new TreeSet<>();
        List<String> events = new ArrayList<>();
        FlinkKafkaInternalProducer<byte[], byte[]> producer;

        @Override
        public String buildTransactionalId(long offset) {
            return TransactionalIdFactory.buildTransactionalId("p", 0, offset);
        }

        @Override
        public long getNextCheckpointId() {
            return next;
        }

        @Override
        public Set<String> getOngoingTransactions() {
            return ongoing;
        }

        @Override
        public long getLastCheckpointId() {
            return last;
        }

        @Override
        public FlinkKafkaInternalProducer<byte[], byte[]> getProducer(String transactionalId) {
            events.add("get:" + transactionalId);
            return producer;
        }

        @Override
        public void recycle(FlinkKafkaInternalProducer<byte[], byte[]> producer) {
            events.add("recycle");
        }
    }

    static void naming() {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:1");
        props.put("key.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        FlinkKafkaInternalProducer<byte[], byte[]> producer = new FlinkKafkaInternalProducer<>(props);
        try {
            for (long last : new long[] {-1, 0, 1, 3, 10}) {
                for (long next : new long[] {0, 1, 2, 4, 5, 11, 13}) {
                    NamingCtx c = new NamingCtx();
                    c.producer = producer;
                    c.last = last;
                    c.next = next;
                    String result;
                    try {
                        TransactionNamingStrategyImpl.INCREMENTING.getTransactionalProducer(c);
                        result = "OK";
                    } catch (Exception e) {
                        result = "ERR:" + msg(e);
                    }
                    line("naming-incrementing", Long.toString(last), Long.toString(next), result,
                            c.events.stream().map(SinkDiffGen::t).collect(Collectors.joining(",", "[", "]")));
                }
            }
            for (int shape = 0; shape < 8; shape++) {
                NamingCtx c = new NamingCtx();
                c.producer = producer;
                for (int offset = 0; offset < 6; offset++) {
                    if (((shape >> (offset % 3)) & 1) == 1 || offset == shape) {
                        c.ongoing.add("p-0-" + offset);
                    }
                }
                TransactionNamingStrategyImpl.POOLING.getTransactionalProducer(c);
                line("naming-pooling", String.join(",", c.ongoing), c.events.stream().map(SinkDiffGen::t)
                        .collect(Collectors.joining(",", "[", "]")));
            }
            line("naming-flags", Boolean.toString(TransactionNamingStrategyImpl.INCREMENTING.requiresKnownTopics()),
                    Boolean.toString(TransactionNamingStrategyImpl.POOLING.requiresKnownTopics()),
                    TransactionNamingStrategyImpl.INCREMENTING.getOwnership().name(),
                    TransactionNamingStrategyImpl.POOLING.getOwnership().name(),
                    TransactionNamingStrategy.INCREMENTING.getAbortImpl().name(),
                    TransactionNamingStrategy.POOLING.getAbortImpl().name(),
                    TransactionNamingStrategy.DEFAULT.name());
        } finally {
            producer.close();
        }
    }

    // ----------------------------------------------------------------------- schema

    static final class Sc implements KafkaRecordSerializationSchema.KafkaSinkContext {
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
            return new int[] {0, 1, 2, 3, 4, 5, 6, 7};
        }
    }

    static void schema() throws Exception {
        SerializationSchema<String> value = new SimpleStringSchema();
        KafkaRecordSerializationSchema<String> plain =
                KafkaRecordSerializationSchema.<String>builder().setTopic("t").setValueSerializationSchema(value).build();
        KafkaRecordSerializationSchema<String> keyed =
                KafkaRecordSerializationSchema.<String>builder()
                        .setTopic("t")
                        .setValueSerializationSchema(value)
                        .setKeySerializationSchema(value)
                        .setPartitioner(new KafkaPartitioner<String>() {
                            @Override
                            public int partition(String record, byte[] key, byte[] v, String topic, int[] partitions) {
                                return partitions[(record.length() + key.length + v.length + topic.length()) % partitions.length];
                            }
                        })
                        .setHeaderProvider(e -> new RecordHeaders(List.of(new RecordHeader("h", e.getBytes(StandardCharsets.UTF_8)),
                                new RecordHeader("n", (byte[]) null))))
                        .build();
        KafkaRecordSerializationSchema<String> selected =
                KafkaRecordSerializationSchema.<String>builder()
                        .setTopicSelector((TopicSelector<String>) e -> e.isEmpty() ? "empty" : "t-" + e.length())
                        .setValueSerializationSchema(value)
                        .build();
        String[] elements = {"", "a", "hello", "é€😀"};
        Long[] timestamps = {null, -1L, 0L, 5L, Long.MAX_VALUE, Long.MIN_VALUE};
        Sc ctx = new Sc();
        plain.open(null, ctx);
        keyed.open(null, ctx);
        selected.open(null, ctx);
        String[] names = {"plain", "keyed", "selected"};
        List<KafkaRecordSerializationSchema<String>> schemas = List.of(plain, keyed, selected);
        for (int i = 0; i < schemas.size(); i++) {
            for (String element : elements) {
                for (Long timestamp : timestamps) {
                    ProducerRecord<byte[], byte[]> r = schemas.get(i).serialize(element, ctx, timestamp);
                    StringBuilder headers = new StringBuilder("[");
                    for (Header h : r.headers()) {
                        headers.append(t(h.key())).append("=").append(hex(h.value())).append(";");
                    }
                    headers.append("]");
                    line("schema", names[i], t(element), timestamp == null ? "-" : Long.toString(timestamp),
                            t(r.topic()), r.partition() == null ? "-" : Integer.toString(r.partition()),
                            r.timestamp() == null ? "-" : Long.toString(r.timestamp()), hex(r.key()),
                            hex(r.value()), headers.toString());
                }
            }
        }
        line("schema-flags", Boolean.toString(plain instanceof org.apache.flink.connector.kafka.lineage.KafkaDatasetFacetProvider));
    }

    // ---------------------------------------------------------------------- builder

    static void builder() {
        KafkaRecordSerializationSchema<String> schema = KafkaRecordSerializationSchema.<String>builder()
                .setTopic("t").setValueSerializationSchema(new SimpleStringSchema()).build();
        KafkaRecordSerializationSchema<String> opaque = (e, c, ts) -> null;
        record Case(String name, java.util.function.Supplier<KafkaSink<String>> build) {}
        List<Case> cases = new ArrayList<>();
        cases.add(new Case("basic", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema).build()));
        cases.add(new Case("no-servers", () -> KafkaSink.<String>builder().setRecordSerializer(schema).build()));
        cases.add(new Case("no-serializer", () -> KafkaSink.<String>builder().setBootstrapServers("s").build()));
        cases.add(new Case("eos-no-prefix", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).build()));
        cases.add(new Case("eos-prefix", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).setTransactionalIdPrefix("p").build()));
        cases.add(new Case("alo-prefix", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).setTransactionalIdPrefix("p").build()));
        cases.add(new Case("prefix-64000", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                .setTransactionalIdPrefix("x".repeat(64000)).build()));
        cases.add(new Case("prefix-64001", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                .setTransactionalIdPrefix("x".repeat(64001)).build()));
        cases.add(new Case("prefix-multibyte-64000", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                .setTransactionalIdPrefix("é".repeat(32000)).build()));
        cases.add(new Case("prefix-multibyte-64002", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                .setTransactionalIdPrefix("é".repeat(32001)).build()));
        cases.add(new Case("pooling-facet", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).setTransactionalIdPrefix("p")
                .setTransactionNamingStrategy(TransactionNamingStrategy.POOLING).build()));
        cases.add(new Case("pooling-opaque", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(opaque)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).setTransactionalIdPrefix("p")
                .setTransactionNamingStrategy(TransactionNamingStrategy.POOLING).build()));
        cases.add(new Case("pooling-opaque-alo", () -> KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(opaque)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).setTransactionalIdPrefix("p")
                .setTransactionNamingStrategy(TransactionNamingStrategy.POOLING).build()));
        cases.add(new Case("props-order", () -> {
            Properties conf = new Properties();
            conf.put("k1", "v1");
            conf.put("k2", "v2");
            return KafkaSink.<String>builder().setBootstrapServers("s").setRecordSerializer(schema)
                    .setProperty("k1", "incorrect").setKafkaProducerConfig(conf).setProperty("k2", "correct").build();
        }));
        cases.add(new Case("props-bootstrap-from-config", () -> {
            Properties conf = new Properties();
            conf.put("bootstrap.servers", "viaConfig");
            return KafkaSink.<String>builder().setRecordSerializer(schema).setKafkaProducerConfig(conf).build();
        }));
        for (Case c : cases) {
            try {
                KafkaSink<String> sink = c.build().get();
                TreeMap<String, String> sorted = new TreeMap<>();
                for (String name : sink.getKafkaProducerConfig().stringPropertyNames()) {
                    sorted.put(name, sink.getKafkaProducerConfig().getProperty(name));
                }
                for (Object key : sink.getKafkaProducerConfig().keySet()) {
                    sorted.putIfAbsent(String.valueOf(key), String.valueOf(sink.getKafkaProducerConfig().get(key)));
                }
                line("builder", c.name(), "OK", sorted.entrySet().stream()
                        .map(e -> t(e.getKey()) + "=" + t(e.getValue())).collect(Collectors.joining(",")));
            } catch (Exception e) {
                line("builder", c.name(), "ERR", msg(e));
            }
        }
    }

    // ------------------------------------------------------------------ partitioner

    static void partitions() {
        byte[][] keys = {
            new byte[] {0}, new byte[] {1}, new byte[] {1, 2, 3}, "key".getBytes(StandardCharsets.UTF_8),
            "p-0-1".getBytes(StandardCharsets.UTF_8), new byte[] {(byte) 0xff, (byte) 0xfe, 0, 1, 2},
            new byte[] {0, 0, 0, 0}, new byte[] {0, 0, 0, 1}, new byte[] {0, 0, 0, 2}, new byte[] {0, 0, 0, 3},
            new byte[] {0, 0, 0, 4}, new byte[] {0, 0, 0, 5}, new byte[] {0, 0, 0, 6}, new byte[] {0, 0, 0, 7},
            "a longer key that spans many four byte words".getBytes(StandardCharsets.UTF_8),
        };
        for (int n : new int[] {1, 3, 10, 16}) {
            for (byte[] key : keys) {
                line("partition", Integer.toString(n), hex(key),
                        Integer.toString(Utils.toPositive(Utils.murmur2(key)) % n));
            }
        }
    }
}
