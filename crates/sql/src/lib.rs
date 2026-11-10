//! SQL front end: parses a one-job script (`CREATE TEMPORARY TABLE` statements and one
//! `INSERT INTO ... SELECT` of scalar expressions with an optional `WHERE`) and binds it to a [`koral_plan::OperatorGraph`]
//! with its inferred change modes ([`JobPlan`]), and translates that into the runtime's
//! executable graph ([`translate`]).
//! Anything else fails with a named [`SqlError`]; nothing is executed.
//!
//! See the crate README for the accepted forms and decisions.
#![forbid(unsafe_code)]

mod bind;
mod catalog;
mod changelog;
mod error;
mod job_plan;
mod script;
mod session;
mod translate;
mod types;

pub use catalog::{Catalog, CatalogTable, DEFAULT_CATALOG, DEFAULT_DATABASE};
pub use changelog::{filtered, infer_changelog_modes, sink_accepts};
pub use error::SqlError;
pub use job_plan::JobPlan;
pub use script::{
    ColumnDefinition, CreateTemporaryTable, InsertSelect, SelectItem, Statement, WatermarkClause,
    parse_script,
};
pub use session::Session;
pub use translate::{
    OperatorTranslator, OperatorTranslators, TranslateError, TranslationContext, translate,
};
