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
// Prints what Flink's own RegularOperatorChain, StreamOperatorWrapper, ChainingOutput and
// BroadcastingOutputCollector do for a fixed set of scenarios, one trace line per event
// (scenario, tab, index, tab, event), so that the Rust port (`operator_chain_differential.rs`) can
// be compared with it. The class is in Flink's package because those classes are package-private.
//
// How `operator_chain_traces.txt` was made (JDK 25, outside the repository):
//
// - The classpath is `flink-runtime` 2.1.0 and `flink-core` 2.1.0 with their dependencies
//   (`mvn dependency:build-classpath`). The pinned commit is a 2.5-SNAPSHOT that has no release,
//   so `RegularOperatorChain`, `StreamOperatorWrapper` and the operator interfaces come from that
//   release.
// - `ChainingOutput`, `BroadcastingOutputCollector`, `ExceptionInChainedOperatorException`,
//   `OutputWithChainingCheck` and `WatermarkGaugeExposingOutput` are the unmodified sources of the
//   pinned commit c48b1f1746dfd8d38858fd35468f5ab90797513d, compiled with `javac -proc:none`
//   against that classpath and put in front of it. The trace is the same with and without them.
// - `javac -cp <classpath> -d out OperatorChainDiffGen.java`, then
//   `java -cp pinned-out:out:<classpath> org.apache.flink.streaming.runtime.tasks.OperatorChainDiffGen`.
package org.apache.flink.streaming.runtime.tasks;

import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.runtime.checkpoint.CheckpointMetaData;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.channel.ChannelStateWriter;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.runtime.io.network.api.StopMode;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.Input;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorStateContext;
import org.apache.flink.streaming.api.operators.StreamTaskStateInitializer;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.RecordWriterOutput;
import org.apache.flink.streaming.runtime.streamrecord.LatencyMarker;
import org.apache.flink.streaming.runtime.streamrecord.RecordAttributes;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxProcessor;
import org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailboxImpl;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.OutputTag;
import org.apache.flink.runtime.io.network.api.writer.RecordWriter;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class OperatorChainDiffGen {
    static List<String> log;
    static int scenarioNumber;

    static void note(String text) {
        log.add(text);
    }

    // ------------------------------------------------------------------------ test operator

    static class Boom extends Exception {
        Boom(String message) {
            super(message);
        }
    }

    /** An operator that passes everything on and writes every lifecycle call to the log. */
    static class Op implements OneInputStreamOperator<String, String>, BoundedOneInput {
        final String name;
        final OperatorID id = new OperatorID();
        Output<StreamRecord<String>> output;
        boolean failComplete;
        boolean failClose;
        boolean failFinish;
        boolean failElement;

        Op(String name) {
            this.name = name;
        }

        void say(String what) {
            note("[" + name + "]: " + what);
        }

        @Override
        public void processElement(StreamRecord<String> element) throws Exception {
            say("element " + element.getValue());
            if (failElement) {
                throw new Boom("boom");
            }
            output.collect(element);
        }

        @Override
        public void processWatermark(Watermark mark) {
            say("watermark " + mark.getTimestamp());
            output.emitWatermark(mark);
        }

        @Override
        public void processWatermarkStatus(WatermarkStatus status) {
            say("status " + (status.isIdle() ? "Idle" : "Active"));
            output.emitWatermarkStatus(status);
        }

        @Override
        public void processLatencyMarker(LatencyMarker marker) {}

        @Override
        public void setKeyContextElement(StreamRecord<String> record) {}

        @Override
        public void setKeyContextElement1(StreamRecord<?> record) {}

        @Override
        public void setKeyContextElement2(StreamRecord<?> record) {}

        @Override
        public void setCurrentKey(Object key) {}

        @Override
        public Object getCurrentKey() {
            return null;
        }

        @Override
        public void initializeState(StreamTaskStateInitializer initializer) {
            say("initialize state");
        }

        @Override
        public void open() {
            say("open");
        }

        @Override
        public void finish() throws Exception {
            say("finish");
            if (failFinish) {
                throw new Boom("test exception at finishing");
            }
        }

        @Override
        public void close() throws Exception {
            say("close");
            if (failClose) {
                throw new Boom("close failed");
            }
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) {
            say("prepare " + checkpointId);
        }

        @Override
        public OperatorSnapshotFutures snapshotState(
                long checkpointId,
                long timestamp,
                CheckpointOptions options,
                CheckpointStreamFactory storage) {
            say("snapshot " + checkpointId);
            return new OperatorSnapshotFutures();
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            say("complete " + checkpointId);
            if (failComplete) {
                throw new Boom("complete failed");
            }
        }

        @Override
        public void notifyCheckpointAborted(long checkpointId) {
            say("aborted " + checkpointId);
        }

        @Override
        public void endInput() {
            say("end of input");
        }

        @Override
        public org.apache.flink.metrics.groups.OperatorMetricGroup getMetricGroup() {
            return UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup();
        }

        @Override
        public OperatorID getOperatorID() {
            return id;
        }
    }

    /** An operator that is not BoundedOneInput. */
    static class UnboundedOp extends Op {
        UnboundedOp(String name) {
            super(name);
        }
    }

    // --------------------------------------------------------------------------- the tail

    /** What the last operator emits into: logs every element. */
    static class TailOutput
            implements WatermarkGaugeExposingOutput<StreamRecord<String>>,
                    OutputWithChainingCheck<StreamRecord<String>> {
        void say(String what) {
            note("tail output: " + what);
        }

        @Override
        public void collect(StreamRecord<String> record) {
            say("record " + record.getValue() + " ts " + (record.hasTimestamp() ? record.getTimestamp() : "-"));
        }

        @Override
        public <X> void collect(OutputTag<X> tag, StreamRecord<X> record) {}

        @Override
        public boolean collectAndCheckIfChained(StreamRecord<String> record) {
            collect(record);
            return false;
        }

        @Override
        public <X> boolean collectAndCheckIfChained(OutputTag<X> tag, StreamRecord<X> record) {
            return false;
        }

        @Override
        public void emitWatermark(Watermark mark) {
            say("watermark " + mark.getTimestamp());
        }

        @Override
        public void emitWatermarkStatus(WatermarkStatus status) {
            say("status " + (status.isIdle() ? "Idle" : "Active"));
        }

        @Override
        public void emitLatencyMarker(LatencyMarker marker) {}

        @Override
        public void emitRecordAttributes(RecordAttributes attributes) {}

        @Override
        public void emitWatermark(WatermarkEvent mark) {}

        @Override
        public Gauge<Long> getWatermarkGauge() {
            return null;
        }

        @Override
        public void close() {}
    }

    // -------------------------------------------------------------------------- the chain

    static MailboxExecutor mailbox() {
        MailboxProcessor processor =
                new MailboxProcessor(
                        controller -> {},
                        new TaskMailboxImpl(Thread.currentThread()),
                        StreamTaskActionExecutor.IMMEDIATE);
        return processor.getMainMailboxExecutor();
    }

    static class Built {
        RegularOperatorChain<String, Op> chain;
        List<Op> operators = new ArrayList<>();
    }

    /** Operators head first, like the names given. */
    static Built build(String[] names, java.util.function.Consumer<Op> configure) throws Exception {
        Built built = new Built();
        List<StreamOperatorWrapper<?, ?>> wrappers = new ArrayList<>();
        WatermarkGaugeExposingOutput<StreamRecord<String>> next =
                new BroadcastingOutputCollector<>(
                        new OutputWithChainingCheck[] {new TailOutput()}, new SimpleCounter());
        Op head = null;
        WatermarkGaugeExposingOutput<StreamRecord<String>> mainOutput = null;
        List<Op> reversed = new ArrayList<>();
        for (int position = names.length - 1; position >= 0; position--) {
            Op op = new Op(names[position]);
            if (configure != null) {
                configure.accept(op);
            }
            op.output = next;
            built.operators.add(0, op);
            wrappers.add(
                    new StreamOperatorWrapper<>(
                            op, Optional.empty(), mailbox(), position == 0));
            if (position == 0) {
                head = op;
                mainOutput = next;
            } else {
                next =
                        new ChainingOutput<>(
                                op, null, op.getMetricGroup(), null);
            }
        }
        StreamOperatorWrapper<String, Op> headWrapper =
                (StreamOperatorWrapper<String, Op>) wrappers.get(wrappers.size() - 1);
        built.chain =
                new RegularOperatorChain<>(
                        wrappers, new RecordWriterOutput<?>[0], mainOutput, headWrapper);
        return built;
    }

    // ------------------------------------------------------------------------- scenarios

    static void emit(String scenario) {
        for (int i = 0; i < log.size(); i++) {
            System.out.println(scenario + "\t" + i + "\t" + log.get(i));
        }
    }

    static String describe(Throwable error) {
        StringBuilder text = new StringBuilder();
        Throwable current = error;
        while (current != null) {
            if (text.length() > 0) {
                text.append(" <- ");
            }
            if (current instanceof ExceptionInChainedOperatorException) {
                text.append("Chained(").append(current.getMessage()).append(")");
            } else {
                text.append(current.getMessage());
            }
            current = current.getCause();
        }
        return text.toString();
    }

    static void scenario(String name, ThrowingRunnable body) {
        log = new ArrayList<>();
        try {
            body.run();
        } catch (Throwable error) {
            note("thrown: " + describe(error));
        }
        emit(name);
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    static final String[] THREE = {"head", "middle", "tail"};

    public static void main(String[] args) throws Exception {
        scenario(
                "lifecycle",
                () -> {
                    Built built = build(THREE, null);
                    built.chain.initializeStateAndOpenOperators(null);
                    note("-- an element, a watermark status and a watermark from the head");
                    built.operators.get(0).processElement(new StreamRecord<>("a", 7));
                    built.operators.get(0).processWatermarkStatus(WatermarkStatus.IDLE);
                    built.operators.get(0).processWatermarkStatus(WatermarkStatus.ACTIVE);
                    built.operators.get(0).processWatermark(new Watermark(9));
                    note("-- a checkpoint");
                    built.chain.prepareSnapshotPreBarrier(5);
                    Map<OperatorID, OperatorSnapshotFutures> snapshots = new LinkedHashMap<>();
                    built.chain.snapshotState(
                            snapshots,
                            new CheckpointMetaData(5, 50),
                            CheckpointOptions.forCheckpointWithDefaultLocation(),
                            () -> true,
                            ChannelStateWriter.ChannelStateWriteResult.EMPTY,
                            null);
                    StringBuilder order = new StringBuilder();
                    for (OperatorID id : snapshots.keySet()) {
                        for (Op op : built.operators) {
                            if (op.id.equals(id)) {
                                order.append(op.name).append(' ');
                            }
                        }
                    }
                    note("snapshot map order: " + order.toString().trim());
                    built.chain.notifyCheckpointComplete(5);
                    built.chain.notifyCheckpointAborted(6);
                    note("-- the end of the input");
                    built.chain.endInput(1);
                    built.chain.finishOperators(StreamTaskActionExecutor.IMMEDIATE, StopMode.DRAIN);
                    note("-- closing");
                    built.chain.closeAllOperators();
                    note("-- a closed chain skips its operators");
                    built.chain.prepareSnapshotPreBarrier(8);
                    built.chain.notifyCheckpointComplete(8);
                    built.chain.snapshotState(
                            new LinkedHashMap<>(),
                            new CheckpointMetaData(8, 80),
                            CheckpointOptions.forCheckpointWithDefaultLocation(),
                            () -> true,
                            ChannelStateWriter.ChannelStateWriteResult.EMPTY,
                            null);
                });

        scenario(
                "finish-no-drain",
                () -> {
                    Built built = build(THREE, null);
                    built.chain.finishOperators(StreamTaskActionExecutor.IMMEDIATE, StopMode.NO_DRAIN);
                });

        scenario(
                "finish-without-bounded-input",
                () -> {
                    Built built = build(THREE, null);
                    // An operator that is not BoundedOneInput is only finished: replace the middle
                    // wrapper's operator with one that is not.
                    List<StreamOperatorWrapper<?, ?>> wrappers = new ArrayList<>();
                    WatermarkGaugeExposingOutput<StreamRecord<String>> next =
                            new BroadcastingOutputCollector<>(
                                    new OutputWithChainingCheck[] {new TailOutput()},
                                    new SimpleCounter());
                    WatermarkGaugeExposingOutput<StreamRecord<String>> mainOutput = null;
                    for (int position = 2; position >= 0; position--) {
                        OneInputStreamOperator<String, String> op =
                                position == 1
                                        ? new PlainOp(THREE[position], next)
                                        : opNamed(THREE[position], next);
                        wrappers.add(
                                new StreamOperatorWrapper<>(
                                        op, Optional.empty(), mailbox(), position == 0));
                        if (position == 0) {
                            mainOutput = next;
                        } else {
                            next = new ChainingOutput<>(op, null, op.getMetricGroup(), null);
                        }
                    }
                    StreamOperatorWrapper<String, StreamOperator<String>> head =
                            (StreamOperatorWrapper<String, StreamOperator<String>>)
                                    wrappers.get(wrappers.size() - 1);
                    RegularOperatorChain<String, StreamOperator<String>> chain =
                            new RegularOperatorChain<>(
                                    wrappers, new RecordWriterOutput<?>[0], mainOutput, head);
                    chain.finishOperators(StreamTaskActionExecutor.IMMEDIATE, StopMode.DRAIN);
                });

        scenario(
                "finish-failure",
                () -> {
                    Built built = build(new String[] {"only"}, op -> op.failFinish = true);
                    built.chain.finishOperators(StreamTaskActionExecutor.IMMEDIATE, StopMode.DRAIN);
                });

        scenario(
                "complete-failures",
                () -> {
                    Built built =
                            build(
                                    THREE,
                                    op -> {
                                        if (!op.name.equals("tail")) {
                                            op.failComplete = true;
                                        }
                                    });
                    built.chain.notifyCheckpointComplete(3);
                });

        scenario(
                "close-failures",
                () -> {
                    Built built =
                            build(
                                    THREE,
                                    op -> {
                                        if (!op.name.equals("tail")) {
                                            op.failClose = true;
                                        }
                                    });
                    built.chain.closeAllOperators();
                });

        scenario(
                "element-failure-one-hop",
                () -> {
                    Built built = build(new String[] {"head", "tail"}, op -> op.failElement = op.name.equals("tail"));
                    built.operators.get(0).processElement(new StreamRecord<>("x"));
                });

        scenario(
                "element-failure-two-hops",
                () -> {
                    Built built = build(THREE, op -> op.failElement = op.name.equals("tail"));
                    built.operators.get(0).processElement(new StreamRecord<>("x"));
                });

        scenario(
                "chaining-output-statuses",
                () -> {
                    ChainingOutput<String> output = collectingOutput();
                    output.emitWatermarkStatus(WatermarkStatus.ACTIVE);
                    output.emitWatermarkStatus(WatermarkStatus.IDLE);
                    output.emitWatermarkStatus(WatermarkStatus.IDLE);
                    output.emitWatermark(new Watermark(1));
                    output.emitWatermark(Watermark.MAX_WATERMARK);
                    output.emitWatermarkStatus(WatermarkStatus.ACTIVE);
                    output.emitWatermark(Watermark.MAX_WATERMARK);
                    output.emitWatermarkStatus(WatermarkStatus.ACTIVE);
                    output.collect(new StreamRecord<>("r", 3));
                });

        scenario(
                "broadcast-order",
                () -> {
                    BroadcastingOutputCollector<String> broadcast =
                            new BroadcastingOutputCollector<>(
                                    new OutputWithChainingCheck[] {
                                        new NamedOutput("first"), new NamedOutput("second")
                                    },
                                    new SimpleCounter());
                    broadcast.collect(new StreamRecord<>("a"));
                    broadcast.emitWatermark(new Watermark(3));
                    broadcast.emitWatermarkStatus(WatermarkStatus.IDLE);
                    new BroadcastingOutputCollector<String>(
                                    new OutputWithChainingCheck[0], new SimpleCounter())
                            .collect(new StreamRecord<>("nobody"));
                    note("an empty broadcast drops");
                });
    }

    // ---------------------------------------------------------------------- scenario helpers

    static Op opNamed(String name, Output<StreamRecord<String>> output) {
        Op op = new Op(name);
        op.output = output;
        return op;
    }

    /** Not a BoundedOneInput. */
    static class PlainOp implements OneInputStreamOperator<String, String> {
        final Op delegate;

        PlainOp(String name, Output<StreamRecord<String>> output) {
            this.delegate = opNamed(name, output);
        }

        @Override
        public void processElement(StreamRecord<String> element) throws Exception {
            delegate.processElement(element);
        }

        @Override
        public void processWatermark(Watermark mark) {
            delegate.processWatermark(mark);
        }

        @Override
        public void processWatermarkStatus(WatermarkStatus status) {
            delegate.processWatermarkStatus(status);
        }

        @Override
        public void processLatencyMarker(LatencyMarker marker) {}

        @Override
        public void setKeyContextElement(StreamRecord<String> record) {}

        @Override
        public void setKeyContextElement1(StreamRecord<?> record) {}

        @Override
        public void setKeyContextElement2(StreamRecord<?> record) {}

        @Override
        public void setCurrentKey(Object key) {}

        @Override
        public Object getCurrentKey() {
            return null;
        }

        @Override
        public void initializeState(StreamTaskStateInitializer initializer) {
            delegate.initializeState(initializer);
        }

        @Override
        public void open() {
            delegate.open();
        }

        @Override
        public void finish() throws Exception {
            delegate.finish();
        }

        @Override
        public void close() throws Exception {
            delegate.close();
        }

        @Override
        public void prepareSnapshotPreBarrier(long checkpointId) {
            delegate.prepareSnapshotPreBarrier(checkpointId);
        }

        @Override
        public OperatorSnapshotFutures snapshotState(
                long checkpointId,
                long timestamp,
                CheckpointOptions options,
                CheckpointStreamFactory storage) {
            return delegate.snapshotState(checkpointId, timestamp, options, storage);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            delegate.notifyCheckpointComplete(checkpointId);
        }

        @Override
        public void notifyCheckpointAborted(long checkpointId) {
            delegate.notifyCheckpointAborted(checkpointId);
        }

        @Override
        public org.apache.flink.metrics.groups.OperatorMetricGroup getMetricGroup() {
            return delegate.getMetricGroup();
        }

        @Override
        public OperatorID getOperatorID() {
            return delegate.getOperatorID();
        }
    }

    /** Logs what an input receives. */
    static class CollectingInput implements Input<String> {
        @Override
        public void processElement(StreamRecord<String> element) {
            note("input: record " + element.getValue() + " ts " + (element.hasTimestamp() ? element.getTimestamp() : "-"));
        }

        @Override
        public void processWatermark(Watermark mark) {
            note("input: watermark " + (mark.getTimestamp() == Long.MAX_VALUE ? "MAX" : mark.getTimestamp()));
        }

        @Override
        public void processWatermarkStatus(WatermarkStatus status) {
            note("input: status " + (status.isIdle() ? "Idle" : "Active"));
        }

        @Override
        public void processLatencyMarker(LatencyMarker marker) {}

        @Override
        public void setKeyContextElement(StreamRecord<String> record) {}
    }

    static ChainingOutput<String> collectingOutput() {
        return new ChainingOutput<>(
                new CollectingInput(),
                null,
                UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup(),
                null);
    }

    static class NamedOutput extends TailOutput {
        final String name;

        NamedOutput(String name) {
            this.name = name;
        }

        @Override
        void say(String what) {
            note(name + ": " + what);
        }
    }
}
