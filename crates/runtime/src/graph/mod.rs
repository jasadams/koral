//! Flink's `Transformation`, `StreamGraph` and their generator, the chaining decision and the
//! operator hashes: the executable graph the runtime owns.

pub mod chaining;
pub mod error;
pub mod generator;
pub mod hasher;
pub mod operator_factory;
pub mod stream_graph;
pub mod transformation;

pub use chaining::{are_operators_chainable, is_chainable};
pub use error::GraphError;
pub use generator::{GraphConfig, StreamGraphGenerator};
pub use hasher::{
    OperatorHash, StreamGraphHasher, StreamGraphHasherV2, StreamGraphUserHashHasher, murmur3_128,
};
pub use operator_factory::{ChainingStrategy, ElementType, StreamOperatorFactory};
pub use stream_graph::{StreamEdge, StreamGraph, StreamNode};
pub use transformation::{PARALLELISM_DEFAULT, Transformation, TransformationKind};
