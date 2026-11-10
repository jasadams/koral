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

mod builder;
mod calc;
mod decimal;
mod eval;
mod value;

pub use calc::{Calc, CalcOperator, CalcOperatorFactory};
pub use eval::{CompileError, EvalError, Evaluator, Row};
pub use value::Value;
