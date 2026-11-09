//! Flink's operator contract (`streaming.api.operators`). See [`stream_operator`] for how the
//! Java maps to Rust.

pub mod abstract_stream_operator;
pub mod state_handler;
pub mod stream_operator;

pub use abstract_stream_operator::{AbstractStreamOperator, StreamOperatorParameters};
pub use state_handler::{
    StreamOperatorStateHandler, StreamTaskStateInitializer, StreamTaskStateInitializerImpl,
};
pub use stream_operator::{
    BoundedOneInput, Input, OneInputStreamOperator, OperatorError, OperatorEventGateway,
    OperatorEventHandler, Output, StopMode, StreamOperator,
};
