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
// Prints what Flink's own StreamGraphGenerator, StreamGraphHasherV2 and StreamingJobGraphGenerator
// do for a fixed set of pipelines, one line per fact, so that the Rust port
// (`stream_graph_differential.rs`) can be compared with it.
//
// How `stream_graph_traces.txt` was made (JDK 25, outside the repository):
//
// - The classpath is `flink-runtime` 2.1.0 and `flink-core` 2.1.0 with their dependencies. The
//   pinned commit is a 2.5-SNAPSHOT that has no release. `StreamGraphHasherV2` ("DO NOT MODIFY
//   THIS CLASS") is unchanged since Flink 1.2; the graph generator and the job graph generator are
//   the 2.1.0 ones, and the Rust port was read against the pinned sources.
// - `java -cp <classpath> StreamGraphDiffGen.java > stream_graph_traces.txt` (Java's source
//   launcher; no javac step).
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.runtime.OperatorIDPair;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamGraphHasherV2;
import org.apache.flink.streaming.api.graph.StreamGraphUserHashHasher;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.streaming.api.graph.StreamingJobGraphGenerator;

public class StreamGraphDiffGen {
  public static class Ident implements MapFunction<Long, Long> {
    public Long map(Long v) {
      return v;
    }
  }

  static String hex(byte[] bytes) {
    StringBuilder s = new StringBuilder();
    for (byte b : bytes) {
      s.append(String.format("%02x", b));
    }
    return s.toString();
  }

  static SingleOutputStreamOperator<Long> map(DataStream<Long> input, String name) {
    return input.map(new Ident()).name(name);
  }

  static DataStream<Long> source(StreamExecutionEnvironment env) {
    return env.fromSource(
        new NumberSequenceSource(1L, 10L), WatermarkStrategy.noWatermarks(), "src");
  }

  static StreamExecutionEnvironment env() {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    return env;
  }

  /** One scenario: the stream graph's hashes and the job graph's vertices. */
  static void print(String scenario, StreamExecutionEnvironment env) throws Exception {
    StreamGraph graph = env.getStreamGraph();
    Map<Integer, byte[]> hashes = new StreamGraphHasherV2().traverseStreamGraphAndGenerateHashes(graph);
    List<Integer> ids = new ArrayList<>(hashes.keySet());
    java.util.Collections.sort(ids);
    int index = 0;
    for (int id : ids) {
      StreamNode node = graph.getStreamNode(id);
      System.out.println(
          scenario + "\thash\t" + index++ + "\t" + node.getOperatorName() + "\t" + hex(hashes.get(id)));
    }
    Map<Integer, byte[]> userHashes = new StreamGraphUserHashHasher().traverseStreamGraphAndGenerateHashes(graph);
    List<Integer> userIds = new ArrayList<>(userHashes.keySet());
    java.util.Collections.sort(userIds);
    for (int id : userIds) {
      System.out.println(
          scenario + "\tuserhash\t" + graph.getStreamNode(id).getOperatorName() + "\t" + hex(userHashes.get(id)));
    }
    JobGraph jobGraph = StreamingJobGraphGenerator.createJobGraph(graph);
    List<JobVertex> sortedVertices = jobGraph.getVerticesSortedTopologicallyFromSources();
    int vertex = 0;
    for (JobVertex v : sortedVertices) {
      System.out.println(
          scenario + "\tparallelism\t" + vertex + "\t" + v.getParallelism() + "\t" + v.getMaxParallelism());
      for (org.apache.flink.runtime.jobgraph.IntermediateDataSet ds : v.getProducedDataSets()) {
        for (org.apache.flink.runtime.jobgraph.JobEdge e : ds.getConsumers()) {
          System.out.println(scenario + "\tedge\t" + vertex + "\t" + sortedVertices.indexOf(e.getTarget()));
        }
      }
      System.out.println(scenario + "\tvertex\t" + vertex + "\t" + v.getID() + "\t" + v.getName());
      for (OperatorIDPair pair : v.getOperatorIDs()) {
        System.out.println(
            scenario
                + "\toperator\t"
                + vertex
                + "\t"
                + pair.getGeneratedOperatorID()
                + "\t"
                + pair.getUserDefinedOperatorID().map(Object::toString).orElse("-")
                + "\t"
                + (pair.getUserDefinedOperatorName() == null ? "-" : pair.getUserDefinedOperatorName())
                + "\t"
                + (pair.getUserDefinedOperatorUid() == null ? "-" : pair.getUserDefinedOperatorUid()));
      }
      vertex++;
    }
  }

  public static void main(String[] args) throws Exception {
    // generateUserSpecifiedHash over inputs that exercise Murmur3's tail (1..15 bytes), exactly
    // one block (16), a block and a tail, several blocks, multi-byte UTF-8 and the empty string.
    for (String uid :
        new String[] {
          "", "a", "uid-1", "12345678", "123456789", "123456789012345", "1234567890123456",
          "12345678901234567", "12345678901234567890123456789012",
          "123456789012345678901234567890123", "x".repeat(40), "\u00fcn\u00efcode-\u4e2d\u6587-uid",
          "\ud83d\ude00 emoji uid"
        }) {
      System.out.println("uidhash\t" + uid + "\t" + hex(StreamGraphHasherV2.generateUserSpecifiedHash(uid)));
    }
    {
      StreamExecutionEnvironment e = env();
      map(map(source(e), "m1"), "m2");
      print("linear", e);
    }
    {
      StreamExecutionEnvironment e = env();
      map(map(source(e), "m0"), "m1").map(new Ident()).name("m2");
      print("inserted", e);
    }
    {
      StreamExecutionEnvironment e = env();
      map(source(e), "m1").uid("first");
      print("uid", e);
    }
    {
      StreamExecutionEnvironment e = env();
      map(map(source(e), "m1").uid("first"), "m2");
      print("uid_first_of_two", e);
    }
    {
      StreamExecutionEnvironment e = env();
      map(map(source(e), "m1").setUidHash("00112233445566778899aabbccddeeff"), "m2");
      print("uid_hash", e);
    }
    {
      StreamExecutionEnvironment e = env();
      map(map(source(e), "m1").uid("first").setUidHash("00112233445566778899aabbccddeeff"), "m2");
      print("uid_and_hash", e);
    }
    {
      StreamExecutionEnvironment e = env();
      map(map(map(source(e), "m1"), "m2").startNewChain(), "m3");
      print("new_chain", e);
    }
    {
      StreamExecutionEnvironment e = env();
      map(map(map(source(e), "m1"), "m2").disableChaining(), "m3");
      print("no_chain", e);
    }
    {
      StreamExecutionEnvironment e = env();
      DataStream<Long> s = source(e);
      map(s, "a");
      map(map(s, "b"), "c");
      print("fan_out", e);
    }
    {
      StreamExecutionEnvironment e = env();
      DataStream<Long> s = source(e);
      map(s, "a").uid("ua");
      map(s, "b").uid("ub");
      print("fan_out_uids", e);
    }
    {
      StreamExecutionEnvironment e = env();
      map(map(map(source(e), "a"), "b").startNewChain(), "c");
      map(map(source(e), "x").disableChaining(), "y");
      print("two_sources", e);
    }
    {
      StreamExecutionEnvironment e = env();
      DataStream<Long> s1 = source(e);
      map(s1, "a").startNewChain();
      map(s1, "b").startNewChain();
      map(source(e), "c");
      print("two_sources_fan", e);
    }
    {
      StreamExecutionEnvironment e = env();
      DataStream<Long> s = source(e);
      map(map(s, "a").disableChaining(), "x");
      map(map(s, "b"), "y");
      print("fan_out_no_chain", e);
    }
  }
}
