package org.apache.flink.connector.kafka.source.enumerator;

import org.apache.flink.connector.base.source.utils.SerdeUtils;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplitSerializer;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Prints what the unmodified Flink Kafka source classes do for a fixed set of inputs, one record
 * per line, so the Rust port can be compared with it.
 */
public class DiffGen {
    static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (byte x : b) {
            sb.append(String.format("%02x", x));
        }
        return sb.toString();
    }

    static String t(String topic) {
        return hex(topic.getBytes(StandardCharsets.UTF_8));
    }

    static String tpStr(TopicPartition tp) {
        return t(tp.topic()) + ":" + tp.partition();
    }

    static String msg(Throwable e) {
        return e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()).replace("\n", "\\n");
    }

    public static void main(String[] args) throws Exception {
        splits();
        enumState();
        initializers();
        splitOwner();
        partitionChange();
    }

    // ---------------------------------------------------------------- splits
    static void splits() throws Exception {
        String[] topics = {"t", "topic-é", "😀x", "a\u0000b", "߿ࠀ"};
        int[] partitions = {0, 1, Integer.MAX_VALUE};
        long[] starts = {0, 5, -1, -2, -3, Long.MIN_VALUE, 1L << 62, -4, -9};
        long[] stops = {Long.MIN_VALUE, -1, -3, 0, 7, -2, -4, -5, Long.MAX_VALUE};
        KafkaPartitionSplitSerializer ser = new KafkaPartitionSplitSerializer();
        for (String topic : topics) {
            for (int p : partitions) {
                for (long start : starts) {
                    for (long stop : stops) {
                        String head = "split\t" + t(topic) + "\t" + p + "\t" + start + "\t" + stop;
                        try {
                            KafkaPartitionSplit s =
                                    new KafkaPartitionSplit(new TopicPartition(topic, p), start, stop);
                            byte[] b = ser.serialize(s);
                            System.out.println(
                                    head
                                            + "\tok\t"
                                            + hex(b)
                                            + "\t"
                                            + hex(s.toString().getBytes(StandardCharsets.UTF_8))
                                            + "\t"
                                            + s.getStoppingOffset().map(String::valueOf).orElse("none")
                                            + "\t"
                                            + s.isMigrated()
                                            + "\t"
                                            + hex(s.splitId().getBytes(StandardCharsets.UTF_8)));
                        } catch (Throwable e) {
                            System.out.println(head + "\terr\t" + hex(msg(e).getBytes(StandardCharsets.UTF_8)));
                        }
                    }
                }
            }
        }
        // two-argument constructor
        KafkaPartitionSplit two = new KafkaPartitionSplit(new TopicPartition("t", 3), 9);
        System.out.println("split2\t" + hex(ser.serialize(two)));
        // deserialization of bytes with trailing data and of a truncated record
        byte[] ok = ser.serialize(new KafkaPartitionSplit(new TopicPartition("t", 1), 3, 8));
        byte[] trailing = Arrays.copyOf(ok, ok.length + 3);
        System.out.println("split-trailing\t" + ser.deserialize(0, trailing));
        try {
            ser.deserialize(0, Arrays.copyOf(ok, ok.length - 1));
            System.out.println("split-truncated\tok");
        } catch (Throwable e) {
            System.out.println("split-truncated\terr\t" + e.getClass().getSimpleName());
        }
        // the version argument is ignored
        System.out.println("split-version\t" + ser.deserialize(99, ok));
    }

    // ----------------------------------------------------------------- enum state
    static List<KafkaPartitionSplit> sample() {
        List<KafkaPartitionSplit> splits = new ArrayList<>();
        splits.add(new KafkaPartitionSplit(new TopicPartition("topic-0", 0), 5, 100));
        splits.add(new KafkaPartitionSplit(new TopicPartition("topic-0", 1), KafkaPartitionSplit.MIGRATED));
        splits.add(new KafkaPartitionSplit(new TopicPartition("té", 2), KafkaPartitionSplit.EARLIEST_OFFSET));
        splits.add(new KafkaPartitionSplit(new TopicPartition("topic-1", 7), 0, KafkaPartitionSplit.COMMITTED_OFFSET));
        return splits;
    }

    static void enumState() throws Exception {
        KafkaSourceEnumStateSerializer ser = new KafkaSourceEnumStateSerializer();
        List<KafkaPartitionSplit> s = sample();
        List<KafkaPartitionSplit> assigned = s.subList(0, 2);
        List<KafkaPartitionSplit> unassigned = s.subList(2, 4);
        for (boolean done : new boolean[] {true, false}) {
            KafkaSourceEnumState st = new KafkaSourceEnumState(assigned, unassigned, done);
            byte[] b3 = ser.serialize(st);
            System.out.println("enum-v3\t" + done + "\t" + hex(b3));
            KafkaSourceEnumState back = ser.deserialize(3, b3);
            System.out.println("enum-v3-back\t" + done + "\t" + describe(back));
        }
        System.out.println("enum-v3-empty\t" + hex(ser.serialize(new KafkaSourceEnumState(Collections.emptySet(), false))));
        byte[] v1 = KafkaSourceEnumStateSerializer.serializeV1(s);
        System.out.println("enum-v1\t" + hex(v1));
        System.out.println("enum-v1-back\t" + describe(ser.deserialize(1, v1)));
        List<SplitAndAssignmentStatus> sas = new ArrayList<>();
        sas.add(new SplitAndAssignmentStatus(s.get(0), AssignmentStatus.ASSIGNED));
        sas.add(new SplitAndAssignmentStatus(s.get(1), AssignmentStatus.UNASSIGNED));
        sas.add(new SplitAndAssignmentStatus(s.get(2), AssignmentStatus.ASSIGNED));
        for (boolean done : new boolean[] {true, false}) {
            byte[] v2 = KafkaSourceEnumStateSerializer.serializeV2(sas, done);
            System.out.println("enum-v2\t" + done + "\t" + hex(v2));
            System.out.println("enum-v2-back\t" + done + "\t" + describe(ser.deserialize(2, v2)));
        }
        Map<Integer, Collection<KafkaPartitionSplit>> assignments = new TreeMap<>();
        assignments.put(0, Arrays.asList(s.get(0), s.get(1)));
        assignments.put(3, Arrays.asList(s.get(2)));
        assignments.put(5, Arrays.asList(s.get(3), s.get(0)));
        byte[] v0 = SerdeUtils.serializeSplitAssignments(assignments, new KafkaPartitionSplitSerializer());
        System.out.println("enum-v0\t" + hex(v0));
        System.out.println("enum-v0-back\t" + describe(ser.deserialize(0, v0)));
        // single-entry states: the order of a multi-entry state is Java's identity hash order
        for (KafkaPartitionSplit one : s) {
            for (AssignmentStatus status : AssignmentStatus.values()) {
                for (boolean done : new boolean[] {true, false}) {
                    Set<SplitAndAssignmentStatus> single = new HashSet<>();
                    single.add(new SplitAndAssignmentStatus(one, status));
                    System.out.println("enum-single-v3\t" + splitStr(one) + "\t" + status + "\t" + done + "\t" + hex(ser.serialize(new KafkaSourceEnumState(single, done))));
                    System.out.println("enum-single-v2\t" + splitStr(one) + "\t" + status + "\t" + done + "\t" + hex(KafkaSourceEnumStateSerializer.serializeV2(new ArrayList<>(single), done)));
                }
            }
            System.out.println("enum-single-v1\t" + splitStr(one) + "\t" + hex(KafkaSourceEnumStateSerializer.serializeV1(Arrays.asList(one))));
            Map<Integer, Collection<KafkaPartitionSplit>> one0 = new TreeMap<>();
            one0.put(4, Arrays.asList(one));
            System.out.println("enum-single-v0\t" + splitStr(one) + "\t" + hex(SerdeUtils.serializeSplitAssignments(one0, new KafkaPartitionSplitSerializer())));
        }
        // errors
        byte[] b3 = ser.serialize(new KafkaSourceEnumState(assigned, unassigned, true));
        byte[] trailing3 = Arrays.copyOf(b3, b3.length + 1);
        err("enum-err-trailing-v3", () -> ser.deserialize(3, trailing3));
        err("enum-err-trailing-v2", () -> ser.deserialize(2, Arrays.copyOf(KafkaSourceEnumStateSerializer.serializeV2(sas, true), 1 + KafkaSourceEnumStateSerializer.serializeV2(sas, true).length)));
        err("enum-err-trailing-v1", () -> ser.deserialize(1, Arrays.copyOf(v1, v1.length + 2)));
        err("enum-err-version4", () -> ser.deserialize(4, b3));
        err("enum-err-version-1", () -> ser.deserialize(-1, b3));
        err("enum-err-v3-truncated", () -> ser.deserialize(3, Arrays.copyOf(b3, b3.length - 1)));
        // a version 0 state with a negative count of subtasks or of assigned splits
        byte[] v0negSubtasks = new byte[] {-1, -1, -1, -1, 0, 0, 0, 1};
        err("enum-err-v0-negative-subtasks", () -> ser.deserialize(0, v0negSubtasks));
        byte[] v0negSplits = new byte[] {0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 7, -1, -1, -1, -1};
        err("enum-err-v0-negative-splits", () -> ser.deserialize(0, v0negSplits));
        // a version 0 state that lists one subtask twice: the later entry replaces the earlier one
        Map<Integer, Collection<KafkaPartitionSplit>> dupA = new TreeMap<>();
        dupA.put(4, Arrays.asList(s.get(0)));
        Map<Integer, Collection<KafkaPartitionSplit>> dupB = new TreeMap<>();
        dupB.put(4, Arrays.asList(s.get(1)));
        byte[] bytesA = SerdeUtils.serializeSplitAssignments(dupA, new KafkaPartitionSplitSerializer());
        byte[] bytesB = SerdeUtils.serializeSplitAssignments(dupB, new KafkaPartitionSplitSerializer());
        byte[] dup = new byte[8 + (bytesA.length - 8) + (bytesB.length - 8)];
        System.arraycopy(bytesA, 0, dup, 0, bytesA.length);
        System.arraycopy(bytesB, 8, dup, bytesA.length, bytesB.length - 8);
        dup[3] = 2;
        System.out.println("enum-v0-duplicate-subtask\t" + hex(dup));
        System.out.println("enum-v0-duplicate-subtask-back\t" + describe(ser.deserialize(0, dup)));
        // an invalid status code in a version 2 state
        byte[] v2bad = KafkaSourceEnumStateSerializer.serializeV2(sas.subList(0, 1), true).clone();
        v2bad[v2bad.length - 2] = 9; // low byte of the status code int
        err("enum-err-status-v2", () -> ser.deserialize(2, v2bad));
        // a state whose split carries an invalid starting offset
        byte[] bad3 = b3.clone();
        // starting offset of the first split lives after count(4) version(4) len(4) utf(2+7) partition(4)
        int off = 4 + 4 + 4 + 2 + 7 + 4;
        for (int i = 0; i < 8; i++) {
            bad3[off + i] = (byte) 0xff;
        }
        bad3[off + 7] = (byte) 0xfb; // -5
        err("enum-err-invalid-offset", () -> ser.deserialize(3, bad3));
    }

    interface Thrower {
        Object run() throws Exception;
    }

    static void err(String name, Thrower r) {
        try {
            Object o = r.run();
            System.out.println(name + "\tok\t" + (o instanceof KafkaSourceEnumState ? describe((KafkaSourceEnumState) o) : o));
        } catch (Throwable e) {
            System.out.println(name + "\terr\t" + hex(msg(e).getBytes(StandardCharsets.UTF_8)));
        }
    }

    static String describe(KafkaSourceEnumState st) {
        List<String> a = st.assignedSplits().stream().map(DiffGen::splitStr).sorted().collect(Collectors.toList());
        List<String> u = st.unassignedSplits().stream().map(DiffGen::splitStr).sorted().collect(Collectors.toList());
        return "assigned=" + a + " unassigned=" + u + " done=" + st.initialDiscoveryFinished();
    }

    static String splitStr(KafkaPartitionSplit s) {
        return tpStr(s.getTopicPartition()) + "@" + s.getStartingOffset() + ".." + s.getStoppingOffset().map(String::valueOf).orElse("none");
    }

    // ------------------------------------------------------------- initializers
    static class FakeRetriever implements OffsetsInitializer.PartitionOffsetsRetriever {
        final Map<TopicPartition, Long> committed;

        FakeRetriever(Map<TopicPartition, Long> committed) {
            this.committed = committed;
        }

        @Override
        public Map<TopicPartition, Long> committedOffsets(Collection<TopicPartition> partitions) {
            Map<TopicPartition, Long> m = new HashMap<>();
            for (TopicPartition tp : partitions) {
                if (committed.containsKey(tp)) {
                    m.put(tp, committed.get(tp));
                }
            }
            return m;
        }

        @Override
        public Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions) {
            Map<TopicPartition, Long> m = new HashMap<>();
            for (TopicPartition tp : partitions) {
                m.put(tp, 100L + tp.partition());
            }
            return m;
        }

        @Override
        public Map<TopicPartition, Long> beginningOffsets(Collection<TopicPartition> partitions) {
            Map<TopicPartition, Long> m = new HashMap<>();
            for (TopicPartition tp : partitions) {
                m.put(tp, 1L + tp.partition());
            }
            return m;
        }

        @Override
        public Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndTimestamp> offsetsForTimes(
                Map<TopicPartition, Long> timestampsToSearch) {
            Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndTimestamp> m = new HashMap<>();
            for (Map.Entry<TopicPartition, Long> e : timestampsToSearch.entrySet()) {
                if (e.getKey().partition() % 2 == 0) {
                    m.put(e.getKey(), new org.apache.kafka.clients.consumer.OffsetAndTimestamp(50L + e.getKey().partition(), e.getValue()));
                }
            }
            return m;
        }
    }

    static void initializers() {
        Map<TopicPartition, Long> committed = new HashMap<>();
        committed.put(new TopicPartition("a", 0), 10L);
        committed.put(new TopicPartition("a", 1), 20L);
        FakeRetriever r = new FakeRetriever(committed);
        List<TopicPartition> parts =
                Arrays.asList(
                        new TopicPartition("a", 0),
                        new TopicPartition("a", 1),
                        new TopicPartition("a", 2),
                        new TopicPartition("b", 3),
                        new TopicPartition("b", 4));
        Map<TopicPartition, Long> specified = new HashMap<>();
        specified.put(new TopicPartition("a", 1), 7L);
        specified.put(new TopicPartition("b", 3), -3L);
        run("init-earliest", OffsetsInitializer.earliest(), parts, r);
        run("init-latest", OffsetsInitializer.latest(), parts, r);
        run("init-committed", OffsetsInitializer.committedOffsets(), parts, r);
        run("init-committed-earliest", OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST), parts, r);
        run("init-timestamp", OffsetsInitializer.timestamp(2001), parts, r);
        run("init-offsets-default", OffsetsInitializer.offsets(specified), parts, r);
        run("init-offsets-latest", OffsetsInitializer.offsets(specified, OffsetResetStrategy.LATEST), parts, r);
        run("init-offsets-none", OffsetsInitializer.offsets(specified, OffsetResetStrategy.NONE), parts, r);
        run("init-offsets-none-all-resolved", OffsetsInitializer.offsets(specified, OffsetResetStrategy.NONE), parts.subList(0, 2), r);
        run("init-offsets-empty-none", OffsetsInitializer.offsets(Collections.emptyMap(), OffsetResetStrategy.NONE), parts, r);
        run("init-empty-partitions", OffsetsInitializer.latest(), Collections.emptyList(), r);
        // the no-stopping initializer
        try {
            Object o = new org.apache.flink.connector.kafka.source.enumerator.initializer.NoStoppingOffsetsInitializer().getPartitionOffsets(parts, r);
            System.out.println("init-nostop\t" + o);
        } catch (Throwable e) {
            System.out.println("init-nostop\terr");
        }
        try {
            new org.apache.flink.connector.kafka.source.enumerator.initializer.NoStoppingOffsetsInitializer().getAutoOffsetResetStrategy();
        } catch (Throwable e) {
            System.out.println("init-nostop-strategy\t" + hex(msg(e).getBytes(StandardCharsets.UTF_8)));
        }
        // validators
        Properties noGroup = new Properties();
        Properties withGroup = new Properties();
        withGroup.setProperty("group.id", "g");
        validate("validate-committed-nogroup", OffsetsInitializer.committedOffsets(), noGroup);
        validate("validate-committed-group", OffsetsInitializer.committedOffsets(), withGroup);
        validate("validate-earliest-nogroup", OffsetsInitializer.earliest(), noGroup);
        Map<TopicPartition, Long> withCommitted = new HashMap<>();
        withCommitted.put(new TopicPartition("a", 1), KafkaPartitionSplit.COMMITTED_OFFSET);
        validate("validate-specified-nogroup", OffsetsInitializer.offsets(withCommitted), noGroup);
        validate("validate-specified-group", OffsetsInitializer.offsets(withCommitted), withGroup);
        validate("validate-specified-plain", OffsetsInitializer.offsets(specified), noGroup);
    }

    static void validate(String name, OffsetsInitializer i, Properties p) {
        try {
            ((org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializerValidator) i).validate(p);
            System.out.println(name + "\tok");
        } catch (ClassCastException e) {
            System.out.println(name + "\tnot-a-validator");
        } catch (Throwable e) {
            System.out.println(name + "\terr\t" + hex(msg(e).getBytes(StandardCharsets.UTF_8)));
        }
    }

    static void run(String name, OffsetsInitializer i, List<TopicPartition> parts, FakeRetriever r) {
        String strategy;
        try {
            strategy = i.getAutoOffsetResetStrategy().name();
        } catch (Throwable e) {
            strategy = "throws";
        }
        try {
            Map<TopicPartition, Long> got = i.getPartitionOffsets(parts, r);
            Map<String, Long> sorted = new TreeMap<>();
            got.forEach((tp, o) -> sorted.put(tpStr(tp), o));
            System.out.println(name + "\t" + strategy + "\tok\t" + sorted);
        } catch (Throwable e) {
            System.out.println(name + "\t" + strategy + "\terr\t" + hex(msg(e).getBytes(StandardCharsets.UTF_8)));
        }
    }

    // ------------------------------------------------------------------- owner
    static void splitOwner() {
        String[] topics = {"a", "topic", "topic-0", "té", "😀x", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz", "", "pattern-topic", "removed", "Aa", "BB"};
        int[] readers = {1, 2, 3, 7, 10, 100};
        for (String topic : topics) {
            for (int n : readers) {
                StringBuilder sb = new StringBuilder();
                for (int p : new int[] {0, 1, 2, 5, 9, 1000}) {
                    sb.append(KafkaSourceEnumerator.getSplitOwner(new TopicPartition(topic, p), n)).append(',');
                }
                System.out.println("owner\t" + t(topic) + "\t" + n + "\t" + sb + "\t" + topic.hashCode());
            }
        }
    }

    // -------------------------------------------------------------- partition change
    static void partitionChange() {
        Properties props = new Properties();
        props.setProperty("group.id", "g");
        TopicPartition a0 = new TopicPartition("a", 0);
        TopicPartition a1 = new TopicPartition("a", 1);
        TopicPartition a2 = new TopicPartition("a", 2);
        TopicPartition b0 = new TopicPartition("b", 0);
        TopicPartition c0 = new TopicPartition("c", 0);
        List<KafkaPartitionSplit> assigned = Arrays.asList(new KafkaPartitionSplit(a0, 3), new KafkaPartitionSplit(a1, 4));
        List<KafkaPartitionSplit> unassigned = Arrays.asList(new KafkaPartitionSplit(b0, KafkaPartitionSplit.MIGRATED), new KafkaPartitionSplit(c0, 9));
        KafkaSourceEnumState st = new KafkaSourceEnumState(assigned, unassigned, false);
        for (boolean initial : new boolean[] {true, false}) {
            for (int variant = 0; variant < 5; variant++) {
                KafkaSourceEnumerator e =
                        new KafkaSourceEnumerator(
                                org.apache.flink.connector.kafka.source.enumerator.subscriber.KafkaSubscriber.getTopicListSubscriber(Arrays.asList("a")),
                                OffsetsInitializer.earliest(),
                                OffsetsInitializer.latest(),
                                props,
                                null,
                                org.apache.flink.api.connector.source.Boundedness.BOUNDED,
                                st);
                if (variant >= 3) {
                    e.getPendingPartitionSplitAssignment().put(0, new HashSet<>(Arrays.asList(new KafkaPartitionSplit(a2, 0))));
                }
                Set<TopicPartition> fetched;
                switch (variant) {
                    case 0:
                        fetched = new HashSet<>(Arrays.asList(a0, a1, a2, b0, c0));
                        break;
                    case 1:
                        fetched = new HashSet<>(Arrays.asList(a0, b0));
                        break;
                    case 2:
                        fetched = new HashSet<>();
                        break;
                    case 3:
                        fetched = new HashSet<>(Arrays.asList(a0, a1, a2));
                        break;
                    default:
                        fetched = new HashSet<>(Arrays.asList(a2, new TopicPartition("d", 5)));
                }
                KafkaSourceEnumerator.PartitionChange ch = e.getPartitionChange(fetched, initial);
                System.out.println(
                        "pchange\t"
                                + initial
                                + "\t"
                                + variant
                                + "\t"
                                + sortedTps(ch.getInitialPartitions())
                                + "\t"
                                + sortedTps(ch.getNewPartitions())
                                + "\t"
                                + sortedTps(ch.getRemovedPartitions())
                                + "\t"
                                + ch.isEmpty());
            }
        }
    }

    static String sortedTps(Set<TopicPartition> set) {
        return new TreeSet<>(set.stream().map(DiffGen::tpStr).collect(Collectors.toList())).toString();
    }
}
