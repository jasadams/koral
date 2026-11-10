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
// Modified for Koral from flink-streaming-java StreamingJobGraphGeneratorNodeHashTest and
// StreamingJobGraphGeneratorTest at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The job graph generator: chains, vertices, operator ids and their stability.

use koral_runtime::graph::{
    ChainingStrategy, ElementType, GraphConfig, GraphError, JobGraph, OperatorIdPair,
    StreamGraphGenerator, StreamOperatorFactory, StreamingJobGraphGenerator, Transformation,
    compute_default_max_parallelism,
};
use koral_runtime::jobgraph::{JobVertexId, OperatorId};
use std::sync::Arc;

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

fn source(name: &str) -> Arc<Transformation> {
    Arc::new(Transformation::source(
        name,
        Box::new(Factory {
            strategy: ChainingStrategy::Always,
            source: true,
        }),
    ))
}

fn op(input: &Arc<Transformation>, name: &str) -> Transformation {
    Transformation::one_input(
        Arc::clone(input),
        name,
        Box::new(Factory {
            strategy: ChainingStrategy::Always,
            source: false,
        }),
    )
    .unwrap()
}

fn job_graph(leaves: Vec<Arc<Transformation>>, chaining_enabled: bool) -> JobGraph {
    let graph = StreamGraphGenerator::new(
        leaves,
        GraphConfig {
            chaining_enabled,
            ..GraphConfig::default()
        },
    )
    .generate()
    .unwrap();
    StreamingJobGraphGenerator::create_job_graph(&graph).unwrap()
}

fn ids(graph: &JobGraph) -> Vec<(JobVertexId, Vec<OperatorId>)> {
    graph
        .vertices_sorted_topologically_from_sources()
        .unwrap()
        .into_iter()
        .map(|vertex| {
            (
                vertex.id(),
                vertex
                    .operator_ids()
                    .iter()
                    .map(OperatorIdPair::generated_operator_id)
                    .collect(),
            )
        })
        .collect()
}

#[test]
fn a_chain_is_one_vertex_whose_id_is_its_head_operators_id() {
    let s = source("src");
    let m2 = Arc::new(op(&Arc::new(op(&s, "m1")), "m2"));
    let graph = job_graph(vec![m2], true);
    assert_eq!(graph.vertices().len(), 1);
    let vertex = &graph.vertices()[0];
    assert_eq!(vertex.name(), "Source: src -> m1 -> m2");
    // The last operator first, the head last.
    let operators = vertex.operator_ids();
    assert_eq!(operators.len(), 3);
    assert_eq!(
        operators[2].user_defined_operator_name(),
        Some("Source: src")
    );
    assert_eq!(
        vertex.id().to_string(),
        operators[2].generated_operator_id().to_string()
    );
    assert!(vertex.is_input_vertex());
}

#[test]
fn the_head_config_describes_the_chain() {
    let s = source("src");
    let m1 = Arc::new(op(&s, "m1"));
    let m2 = Arc::new(op(&m1, "m2"));
    let graph = job_graph(vec![Arc::clone(&m2)], true);
    let vertex = &graph.vertices()[0];
    let head = vertex.stream_config();
    assert!(head.is_chain_start());
    assert!(!head.is_chain_end());
    assert_eq!(head.chain_index(), 1);
    assert_eq!(head.input_type(), None);
    assert_eq!(head.chained_outputs().len(), 1);
    let chained = head.transitive_chained_task_configs();
    assert_eq!(chained.len(), 2);
    let m1_config = &chained[&m1.id()];
    assert_eq!(m1_config.chain_index(), 2);
    assert_eq!(m1_config.operator_name(), "m1");
    assert!(!m1_config.is_chain_start());
    assert!(chained[&m2.id()].is_chain_end());
    assert_eq!(chained[&m2.id()].chain_index(), 3);
    assert_eq!(
        head.operator_id(),
        vertex.operator_ids()[2].generated_operator_id()
    );
}

#[test]
fn identical_sources_do_not_collide_and_the_ids_are_deterministic() {
    let build = || {
        let first = Arc::new(op(&source("src"), "a"));
        let second = Arc::new(op(&source("src"), "a"));
        job_graph(vec![first, second], false)
    };
    let one = ids(&build());
    let two = ids(&build());
    assert_eq!(one, two);
    let mut all: Vec<_> = one
        .iter()
        .flat_map(|(_, operators)| operators.clone())
        .collect();
    let count = all.len();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), count, "no two operators share an id");
    assert_eq!(count, 4);
}

#[test]
fn a_new_chain_is_a_vertex_that_reads_the_one_before_it() {
    let s = source("src");
    let m1 = Arc::new(op(&s, "m1"));
    let m2 = Arc::new(op(&m1, "m2").start_new_chain());
    let m3 = Arc::new(op(&m2, "m3"));
    let graph = job_graph(vec![m3], true);
    let sorted = graph.vertices_sorted_topologically_from_sources().unwrap();
    assert_eq!(sorted.len(), 2);
    assert_eq!(sorted[0].name(), "Source: src -> m1");
    assert_eq!(sorted[1].name(), "m2 -> m3");
    assert_eq!(sorted[1].inputs().len(), 1);
    assert_eq!(sorted[1].inputs()[0].source_job_vertex_id(), sorted[0].id());
    assert_eq!(sorted[0].consumers(), &[sorted[1].id()]);
    assert!(!sorted[1].is_input_vertex());
    // The chain started by m2 has its own head.
    assert!(sorted[1].stream_config().is_chain_start());
    assert!(graph.find_vertex_by_id(sorted[1].id()).is_some());
}

#[test]
fn disabling_chaining_makes_a_vertex_of_every_operator() {
    let s = source("src");
    let m = Arc::new(op(&s, "m"));
    let graph = job_graph(vec![m], false);
    assert_eq!(graph.vertices().len(), 2);
}

#[test]
fn a_chain_with_a_branch_is_named_with_parentheses() {
    let s = source("src");
    let a = Arc::new(op(&s, "a"));
    let b = Arc::new(op(&s, "b"));
    let graph = job_graph(vec![a, b], true);
    assert_eq!(graph.vertices().len(), 1);
    assert_eq!(graph.vertices()[0].name(), "Source: src -> (a, b)");
}

#[test]
fn an_operator_id_pair_refuses_an_empty_name_or_uid() {
    let id = OperatorId::new(1);
    assert_eq!(
        OperatorIdPair::of(id, None, Some(String::new()), None).unwrap_err(),
        GraphError::EmptyText {
            what: "operator name"
        }
    );
    assert_eq!(
        OperatorIdPair::of(id, None, None, Some(String::new())).unwrap_err(),
        GraphError::EmptyText {
            what: "operator uid"
        }
    );
    let only = OperatorIdPair::generated_id_only(id);
    assert_eq!(only.generated_operator_id(), id);
    assert_eq!(only.user_defined_operator_id(), None);
}

#[test]
fn the_default_maximum_parallelism_is_flinks() {
    // `KeyGroupRangeAssignment.computeDefaultMaxParallelism`: 1.5 times, to a power of two,
    // between 128 and 32768; the parallelism must be within 1..=32768.
    for (parallelism, expected) in [
        (1, 128),
        (85, 128),
        (86, 256),
        (100, 256),
        (1000, 2048),
        (21845, 32768),
        (32768, 32768),
    ] {
        assert_eq!(
            compute_default_max_parallelism(parallelism).unwrap(),
            expected,
            "{parallelism}"
        );
    }
    for bad in [0, -1, 32769, i32::MAX] {
        let error = compute_default_max_parallelism(bad).unwrap_err();
        assert_eq!(
            error,
            GraphError::ParallelismNotWithinBounds { parallelism: bad }
        );
        assert_eq!(
            error.to_string(),
            format!("Operator parallelism not within bounds: {bad}")
        );
    }
}

#[test]
fn an_operator_id_is_its_hash_read_as_flink_reads_the_bytes() {
    let bytes = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ];
    let id = OperatorId::from_bytes(bytes);
    assert_eq!(id.to_string(), "00112233445566778899aabbccddeeff");
    assert_eq!(id.lower_part(), 0x0011_2233_4455_6677);
    assert_eq!(id.upper_part(), 0x8899_aabb_ccdd_eeffu64 as i64);
}
