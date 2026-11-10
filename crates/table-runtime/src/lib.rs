//! Flink's `flink-table-runtime`, for the stateless SQL operators: the native Calc operator and the
//! expression evaluator that replaces the Java `CalcCodeGenerator` and `ExprCodeGenerator` emit,
//! and (with the watermark slice) the `WatermarkAssignerOperator`.
//!
//! The operators implement the runtime's operator contract (`koral-runtime`) and read the typed
//! plan of `koral-plan` (`Expr`, `CalcNode`); they are created by operator factories that the
//! composition root's translators build from the plan nodes. Stateful operator families (group
//! aggregates, windows, joins) are separate crates. See the crate README for the mapping to
//! Flink's classes and for what is not ported.
#![forbid(unsafe_code)]

mod arith;
mod builder;
mod calc;
mod convert;
mod decimal;
mod decimal_ops;
mod eval;
mod strings;
mod value;
mod wmassigner;

pub use calc::{Calc, CalcOperator, CalcOperatorFactory};
pub use eval::{CompileError, EvalError, Evaluator, Row};
pub use value::Value;
pub use wmassigner::{
    DEFAULT_AUTO_WATERMARK_INTERVAL_MILLIS, WatermarkAssignerOperator,
    WatermarkAssignerOperatorFactory, calculate_processing_time_timer_interval,
};
