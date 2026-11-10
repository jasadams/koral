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
// Modified for Koral from flink-streaming-java StreamGraphGeneratorTest,
// StreamingJobGraphGeneratorNodeHashTest at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The stream graph generator, the chaining decision and the hasher's refusals.

use koral_runtime::graph::{
    ChainingStrategy, ElementType, GraphConfig, GraphError, StreamGraph, StreamGraphGenerator,
    StreamGraphHasher, StreamGraphHasherV2, StreamGraphUserHashHasher, StreamOperatorFactory,
    Transformation, are_operators_chainable, is_chainable,
};
use std::sync::Arc;

struct Factory<IN: 'static, OUT: 'static> {
    strategy: ChainingStrategy,
    source: bool,
    _types: std::marker::PhantomData<fn(IN) -> OUT>,
}

impl<IN: 'static, OUT: 'static> StreamOperatorFactory for Factory<IN, OUT> {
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
        (!self.source).then(ElementType::of::<IN>)
    }
    fn output_type(&self) -> ElementType {
        ElementType::of::<OUT>()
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

fn factory<IN: 'static, OUT: 'static>(
    strategy: ChainingStrategy,
    source: bool,
) -> Box<dyn StreamOperatorFactory> {
    Box::new(Factory::<IN, OUT> {
        strategy,
        source,
        _types: std::marker::PhantomData,
    })
}

fn source() -> Arc<Transformation> {
    Arc::new(Transformation::source(
        "src",
        factory::<(), u64>(ChainingStrategy::Always, true),
    ))
}

fn map(input: &Arc<Transformation>, name: &str, strategy: ChainingStrategy) -> Arc<Transformation> {
    Arc::new(
        Transformation::one_input(
            Arc::clone(input),
            name,
            factory::<u64, u64>(strategy, false),
        )
        .unwrap(),
    )
}

fn generate(leaves: Vec<Arc<Transformation>>) -> StreamGraph {
    StreamGraphGenerator::new(leaves, GraphConfig::default())
        .generate()
        .unwrap()
}

#[test]
fn a_shared_input_is_translated_once_and_named_as_flink_names_it() {
    let s = source();
    let a = map(&s, "a", ChainingStrategy::Always);
    let b = map(&s, "b", ChainingStrategy::Always);
    let graph = generate(vec![Arc::clone(&a), Arc::clone(&b)]);
    assert_eq!(graph.stream_nodes().count(), 3);
    let node = graph.get_stream_node(s.id()).unwrap();
    assert_eq!(node.operator_name(), "Source: src");
    assert_eq!(node.out_edges().len(), 2);
    assert_eq!(graph.source_ids().collect::<Vec<_>>(), vec![s.id()]);
}

#[test]
fn the_configuration_supplies_the_parallelism_and_maximum_parallelism_a_node_lacks() {
    let s = source();
    let a = Arc::new(
        Transformation::one_input(
            Arc::clone(&s),
            "a",
            factory::<u64, u64>(ChainingStrategy::Always, false),
        )
        .unwrap()
        .with_max_parallelism(64)
        .unwrap(),
    );
    let graph = StreamGraphGenerator::new(
        vec![Arc::clone(&a)],
        GraphConfig {
            parallelism: 1,
            max_parallelism: 256,
            chaining_enabled: true,
        },
    )
    .generate()
    .unwrap();
    let source_node = graph.get_stream_node(s.id()).unwrap();
    assert_eq!(source_node.parallelism(), 1);
    assert_eq!(source_node.max_parallelism(), 256);
    assert_eq!(graph.get_stream_node(a.id()).unwrap().max_parallelism(), 64);
}

#[test]
fn an_edge_between_different_parallelisms_is_refused_as_flinks_forward_edge_is() {
    let s = source();
    let a = Arc::new(
        Transformation::one_input(
            Arc::clone(&s),
            "a",
            factory::<u64, u64>(ChainingStrategy::Always, false),
        )
        .unwrap()
        .with_parallelism(2)
        .unwrap(),
    );
    let error = StreamGraphGenerator::new(vec![a], GraphConfig::default())
        .generate()
        .err()
        .unwrap();
    assert!(matches!(error, GraphError::ParallelismMismatch { .. }));
    assert!(
        error
            .to_string()
            .starts_with("Forward partitioning does not allow change of parallelism.")
    );
}

#[test]
fn an_operator_cannot_read_elements_of_another_type() {
    let s = source();
    let error = Transformation::one_input(
        s,
        "text",
        factory::<String, String>(ChainingStrategy::Always, false),
    )
    .err()
    .unwrap();
    assert!(matches!(error, GraphError::ElementTypeMismatch { .. }));
}

#[test]
fn a_source_cannot_be_read_as_an_operator() {
    let s = source();
    let error =
        Transformation::one_input(s, "x", factory::<(), u64>(ChainingStrategy::Always, true))
            .err()
            .unwrap();
    assert!(matches!(error, GraphError::IllegalState(_)));
}

#[test]
fn a_uid_hash_must_be_32_hexadecimal_digits() {
    let s = source();
    for bad in [
        "",
        "abc",
        "0011223344556677889900aabbccddeeffff",
        "zz112233445566778899aabbccddeeff",
    ] {
        let error = Transformation::one_input(
            Arc::clone(&s),
            "m",
            factory::<u64, u64>(ChainingStrategy::Always, false),
        )
        .unwrap()
        .with_uid_hash(bad)
        .err()
        .unwrap();
        assert!(error.to_string().starts_with(
            "Node hash must be a 32 character String that describes a hex code. Found: "
        ));
    }
}

#[test]
fn two_operators_with_one_uid_collide_as_flink_says() {
    let s = source();
    let a = Arc::new(
        Transformation::one_input(
            Arc::clone(&s),
            "a",
            factory::<u64, u64>(ChainingStrategy::Always, false),
        )
        .unwrap()
        .with_uid("same"),
    );
    let b = Arc::new(
        Transformation::one_input(
            Arc::clone(&s),
            "b",
            factory::<u64, u64>(ChainingStrategy::Always, false),
        )
        .unwrap()
        .with_uid("same"),
    );
    let graph = generate(vec![a, b]);
    let error = StreamGraphHasherV2
        .traverse_stream_graph_and_generate_hashes(&graph)
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "Hash collision on user-specified ID \"same\". Most likely cause is a non-unique ID. \
         Please check that all IDs specified via `uid(String)` are unique."
    );
}

#[test]
fn an_operator_hash_depends_on_its_position_and_chained_successors_not_on_later_chains() {
    let hash_of = |graph: &StreamGraph, name: &str| {
        let hashes = StreamGraphHasherV2
            .traverse_stream_graph_and_generate_hashes(graph)
            .unwrap();
        let node = graph
            .stream_nodes()
            .find(|node| node.operator_name() == name)
            .unwrap();
        hashes[&node.id()]
    };
    let s = source();
    let m1 = map(&s, "m1", ChainingStrategy::Always);
    let before = generate(vec![Arc::clone(&m1)]);
    // An operator that starts its own chain does not change the hash of its predecessor ...
    let new_chain = generate(vec![map(&m1, "m2", ChainingStrategy::Head)]);
    assert_eq!(hash_of(&before, "m1"), hash_of(&new_chain, "m1"));
    // ... one chained to it does: the chained successors are part of the hash.
    let chained = generate(vec![map(&m1, "m2", ChainingStrategy::Always)]);
    assert_ne!(hash_of(&before, "m1"), hash_of(&chained, "m1"));

    let s = source();
    let m0 = map(&s, "m0", ChainingStrategy::Always);
    let m1 = map(&m0, "m1", ChainingStrategy::Always);
    let in_front = generate(vec![m1]);
    assert_ne!(hash_of(&before, "m1"), hash_of(&in_front, "m1"));
}

#[test]
fn a_user_hash_is_the_hash_the_user_gave() {
    let s = source();
    let m = Arc::new(
        Transformation::one_input(
            Arc::clone(&s),
            "m",
            factory::<u64, u64>(ChainingStrategy::Always, false),
        )
        .unwrap()
        .with_uid_hash("00112233445566778899AABBCCDDEEFF")
        .unwrap(),
    );
    let graph = generate(vec![Arc::clone(&m)]);
    let hashes = StreamGraphUserHashHasher
        .traverse_stream_graph_and_generate_hashes(&graph)
        .unwrap();
    assert_eq!(hashes.len(), 1);
    assert_eq!(
        hashes[&m.id()],
        [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff
        ]
    );
}

#[test]
fn chaining_follows_flinks_strategies() {
    use ChainingStrategy::{Always, Head, HeadWithSources, Never};
    // (upstream, downstream, upstream is a source, chainable): `areOperatorsChainable`.
    let cases = [
        (Always, Always, false, true),
        (Never, Always, false, false),
        (Head, Always, false, true),
        (Always, Never, false, false),
        (Always, Head, false, false),
        (HeadWithSources, Always, false, true),
        (Always, HeadWithSources, false, false),
        (Always, HeadWithSources, true, true),
    ];
    for (up, down, up_is_source, expected) in cases {
        let up_factory = factory::<u64, u64>(up, up_is_source);
        let up_t = if up_is_source {
            Arc::new(Transformation::source("up", factory::<(), u64>(up, true)))
        } else {
            let s = source();
            Arc::new(Transformation::one_input(s, "up", up_factory).unwrap())
        };
        let down_t = map(&up_t, "down", down);
        let graph = generate(vec![down_t]);
        let nodes: Vec<_> = graph.stream_nodes().collect();
        let up_node = graph.get_stream_node(up_t.id()).unwrap();
        let down_node = nodes.iter().find(|n| n.operator_name() == "down").unwrap();
        assert_eq!(
            are_operators_chainable(up_node, down_node),
            expected,
            "{up:?} -> {down:?}, source {up_is_source}"
        );
    }
}

#[test]
fn chaining_can_be_disabled_for_the_graph() {
    let s = source();
    let m = map(&s, "m", ChainingStrategy::Always);
    let graph = StreamGraphGenerator::new(
        vec![m],
        GraphConfig {
            chaining_enabled: false,
            ..GraphConfig::default()
        },
    )
    .generate()
    .unwrap();
    let edge = graph.get_stream_node(s.id()).unwrap().out_edges()[0];
    assert!(!is_chainable(&edge, &graph).unwrap());
}

#[test]
fn an_edge_into_a_node_with_two_inputs_is_not_chainable() {
    let s = source();
    let a = map(&s, "a", ChainingStrategy::Always);
    let mut graph = generate(vec![Arc::clone(&a)]);
    let other = Transformation::get_new_node_id();
    graph
        .add_source(
            other,
            factory::<(), u64>(ChainingStrategy::Always, true).into(),
            ElementType::of::<u64>(),
            "other",
        )
        .unwrap();
    graph.set_parallelism(other, 1).unwrap();
    graph.add_edge(other, a.id(), 1).unwrap();
    let edge = graph.get_stream_node(s.id()).unwrap().out_edges()[0];
    assert!(!is_chainable(&edge, &graph).unwrap());
}

#[test]
fn a_node_id_is_added_once() {
    let mut graph = StreamGraph::new(true);
    let id = Transformation::get_new_node_id();
    let f = || -> Arc<dyn StreamOperatorFactory> {
        factory::<(), u64>(ChainingStrategy::Always, true).into()
    };
    graph
        .add_source(id, f(), ElementType::of::<u64>(), "a")
        .unwrap();
    let error = graph
        .add_source(id, f(), ElementType::of::<u64>(), "b")
        .err()
        .unwrap();
    assert_eq!(error, GraphError::DuplicateVertex { id });
    assert_eq!(error.to_string(), format!("Duplicate vertexID {id}"));
}

#[test]
fn parallelism_and_maximum_parallelism_are_validated_as_flink_validates_them() {
    let new = || {
        Transformation::one_input(
            source(),
            "m",
            factory::<u64, u64>(ChainingStrategy::Always, false),
        )
        .unwrap()
    };
    for bad in [0, -2] {
        assert_eq!(
            new().with_parallelism(bad).err().unwrap(),
            GraphError::InvalidParallelism { parallelism: bad }
        );
    }
    assert!(new().with_parallelism(-1).is_ok());
    for bad in [0, -1, (1 << 15) + 1] {
        assert_eq!(
            new().with_max_parallelism(bad).err().unwrap(),
            GraphError::InvalidMaxParallelism {
                max_parallelism: bad
            }
        );
    }
    assert!(new().with_max_parallelism(1 << 15).is_ok());
}
