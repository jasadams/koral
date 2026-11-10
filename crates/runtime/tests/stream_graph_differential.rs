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
// Differential checks of the Koral stream graph against Flink's.

//! The stream graph and its operator hashes against the Flink classes.
//!
//! `fixtures/stream_graph_traces.txt` is the output of `fixtures/StreamGraphDiffGen.java`: eleven
//! pipelines built with Flink's DataStream API and run through `StreamGraphGenerator` and
//! `StreamGraphHasherV2` (the header of the generator says how it was made). Each `hash` line is
//! `scenario<TAB>hash<TAB>index<TAB>operator name<TAB>hash`. This file builds the same pipelines
//! as transformations and the hashes and names must be equal line for line.

use koral_runtime::graph::ChainingStrategy;
use koral_runtime::graph::{
    ElementType, GraphConfig, StreamGraphGenerator, StreamGraphHasher, StreamGraphHasherV2,
    StreamGraphUserHashHasher, StreamOperatorFactory, StreamingJobGraphGenerator, Transformation,
};
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Arc;

/// An operator of `u64` elements: what the Java scenarios' `Long` map is.
struct Factory {
    strategy: ChainingStrategy,
    source: bool,
}

impl StreamOperatorFactory for Factory {
    fn chaining_strategy(&self) -> ChainingStrategy {
        self.strategy
    }
    fn set_chaining_strategy(&mut self, strategy: ChainingStrategy) {
        self.strategy = strategy;
    }
    fn is_stream_source(&self) -> bool {
        self.source
    }
    fn input_type(&self) -> Option<ElementType> {
        (!self.source).then(ElementType::of::<u64>)
    }
    fn output_type(&self) -> ElementType {
        ElementType::of::<u64>()
    }

    fn create_output(
        &self,
        _inputs: &[koral_runtime::tasks::ErasedInput],
        _counter: Option<std::rc::Rc<std::cell::Cell<u64>>>,
    ) -> Result<koral_runtime::tasks::ErasedOutput, koral_runtime::operators::OperatorError> {
        Err("a test factory only describes an operator".into())
    }

    fn create_stream_operator(
        &self,
        _context: &koral_runtime::tasks::OperatorFactoryContext<'_>,
        _output: koral_runtime::tasks::ErasedOutput,
    ) -> Result<koral_runtime::tasks::CreatedOperator, koral_runtime::operators::OperatorError>
    {
        Err("a test factory only describes an operator".into())
    }
}

fn source() -> Arc<Transformation> {
    Arc::new(Transformation::source(
        "src",
        Box::new(Factory {
            strategy: ChainingStrategy::Always,
            source: true,
        }),
    ))
}

fn operator(input: &Arc<Transformation>, name: &str) -> Transformation {
    Transformation::one_input(
        Arc::clone(input),
        name,
        Box::new(Factory {
            strategy: ChainingStrategy::Always,
            source: false,
        }),
    )
    .expect("the element types match")
}

fn map(input: &Arc<Transformation>, name: &str) -> Arc<Transformation> {
    Arc::new(operator(input, name))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, byte| {
        write!(text, "{byte:02x}").unwrap();
        text
    })
}

/// The `hash` lines of a scenario: every node in creation order with its operator hash.
fn hashes(scenario: &str, leaves: Vec<Arc<Transformation>>) -> Vec<String> {
    let graph = StreamGraphGenerator::new(leaves, GraphConfig::default())
        .generate()
        .expect("the graph generates");
    let hashes: BTreeMap<_, _> = StreamGraphHasherV2
        .traverse_stream_graph_and_generate_hashes(&graph)
        .expect("the hashes generate");
    let user_hashes = StreamGraphUserHashHasher
        .traverse_stream_graph_and_generate_hashes(&graph)
        .expect("the user hashes generate");
    let mut lines: Vec<String> = hashes
        .iter()
        .enumerate()
        .map(|(index, (id, hash))| {
            let node = graph.get_stream_node(*id).unwrap();
            format!(
                "{scenario}\thash\t{index}\t{}\t{}",
                node.operator_name(),
                hex(hash)
            )
        })
        .collect();
    let job_graph =
        StreamingJobGraphGenerator::create_job_graph(&graph).expect("the job graph generates");
    lines.extend(user_hashes.iter().map(|(id, hash)| {
        let node = graph.get_stream_node(*id).unwrap();
        format!(
            "{scenario}\tuserhash\t{}\t{}",
            node.operator_name(),
            hex(hash)
        )
    }));
    let sorted = job_graph
        .vertices_sorted_topologically_from_sources()
        .expect("the job graph is acyclic");
    for (index, vertex) in sorted.iter().enumerate() {
        lines.push(format!(
            "{scenario}\tparallelism\t{index}\t{}\t{}",
            vertex.parallelism(),
            vertex.max_parallelism()
        ));
        for consumer in vertex.consumers() {
            let target = sorted
                .iter()
                .position(|other| other.id() == *consumer)
                .unwrap();
            lines.push(format!("{scenario}\tedge\t{index}\t{target}"));
        }
        lines.push(format!(
            "{scenario}\tvertex\t{index}\t{}\t{}",
            vertex.id(),
            vertex.name()
        ));
        for pair in vertex.operator_ids() {
            lines.push(format!(
                "{scenario}\toperator\t{index}\t{}\t{}\t{}\t{}",
                pair.generated_operator_id(),
                pair.user_defined_operator_id()
                    .map_or("-".to_owned(), |id| id.to_string()),
                pair.user_defined_operator_name().unwrap_or("-"),
                pair.user_defined_operator_uid().unwrap_or("-"),
            ));
        }
    }
    lines
}

fn scenarios() -> Vec<String> {
    let mut lines = Vec::new();
    {
        let s = source();
        lines.extend(hashes("linear", vec![map(&map(&s, "m1"), "m2")]));
    }
    {
        let s = source();
        let m1 = map(&map(&s, "m0"), "m1");
        lines.extend(hashes("inserted", vec![map(&m1, "m2")]));
    }
    {
        let s = source();
        let m1 = Arc::new(operator(&s, "m1").with_uid("first"));
        lines.extend(hashes("uid", vec![m1]));
    }
    {
        let s = source();
        let m1 = Arc::new(operator(&s, "m1").with_uid("first"));
        lines.extend(hashes("uid_first_of_two", vec![map(&m1, "m2")]));
    }
    {
        let s = source();
        let m1 = Arc::new(
            operator(&s, "m1")
                .with_uid_hash("00112233445566778899aabbccddeeff")
                .unwrap(),
        );
        lines.extend(hashes("uid_hash", vec![map(&m1, "m2")]));
    }
    {
        let s = source();
        let m1 = Arc::new(
            operator(&s, "m1")
                .with_uid("first")
                .with_uid_hash("00112233445566778899aabbccddeeff")
                .unwrap(),
        );
        lines.extend(hashes("uid_and_hash", vec![map(&m1, "m2")]));
    }
    {
        let s = source();
        let m2 = Arc::new(operator(&map(&s, "m1"), "m2").start_new_chain());
        lines.extend(hashes("new_chain", vec![map(&m2, "m3")]));
    }
    {
        let s = source();
        let m2 = Arc::new(operator(&map(&s, "m1"), "m2").disable_chaining());
        lines.extend(hashes("no_chain", vec![map(&m2, "m3")]));
    }
    {
        let s = source();
        let a = map(&s, "a");
        let c = map(&map(&s, "b"), "c");
        lines.extend(hashes("fan_out", vec![a, c]));
    }
    {
        let s = source();
        let a = Arc::new(operator(&s, "a").with_uid("ua"));
        let b = Arc::new(operator(&s, "b").with_uid("ub"));
        lines.extend(hashes("fan_out_uids", vec![a, b]));
    }
    {
        let c = {
            let b = Arc::new(operator(&map(&source(), "a"), "b").start_new_chain());
            map(&b, "c")
        };
        let y = {
            let x = Arc::new(operator(&source(), "x").disable_chaining());
            map(&x, "y")
        };
        lines.extend(hashes("two_sources", vec![c, y]));
    }
    {
        let s = source();
        let a = Arc::new(operator(&s, "a").start_new_chain());
        let b = Arc::new(operator(&s, "b").start_new_chain());
        let c = map(&source(), "c");
        lines.extend(hashes("two_sources_fan", vec![a, b, c]));
    }
    {
        let s = source();
        let a = Arc::new(operator(&s, "a").disable_chaining());
        let x = map(&a, "x");
        let y = map(&map(&s, "b"), "y");
        lines.extend(hashes("fan_out_no_chain", vec![x, y]));
    }
    lines
}

#[test]
fn hashes_equal_flinks_line_for_line() {
    let expected: Vec<&str> = include_str!("fixtures/stream_graph_traces.txt")
        .lines()
        .filter(|line| {
            matches!(
                line.split('\t').nth(1),
                Some("hash" | "userhash" | "vertex" | "operator" | "parallelism" | "edge")
            )
        })
        .collect();
    let actual = scenarios();
    // A fixture without these lines could not fail the vertex, operator and edge comparison.
    for kind in [
        "hash",
        "userhash",
        "vertex",
        "operator",
        "parallelism",
        "edge",
    ] {
        assert!(
            expected
                .iter()
                .any(|line| line.split('\t').nth(1) == Some(kind)),
            "the fixture has no {kind} line"
        );
    }
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(&expected) {
        assert_eq!(actual, expected);
    }
}

#[test]
fn user_specified_hash_is_guavas_murmur3_of_the_utf8_bytes() {
    // `generateUserSpecifiedHash` over inputs that reach every path of Murmur3: the empty input,
    // each tail length class, one block, a block and a tail, several blocks, multi-byte UTF-8.
    let expected: Vec<(&str, &str)> = include_str!("fixtures/stream_graph_traces.txt")
        .lines()
        .filter(|line| line.starts_with("uidhash\t"))
        .map(|line| {
            let mut fields = line.splitn(3, '\t').skip(1);
            (fields.next().unwrap(), fields.next().unwrap())
        })
        .collect();
    assert!(expected.len() >= 13);
    for (uid, hash) in expected {
        assert_eq!(
            hex(&StreamGraphHasherV2::generate_user_specified_hash(uid)),
            hash,
            "uid {uid:?}"
        );
    }
}
