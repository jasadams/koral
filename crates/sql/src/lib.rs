//! SQL front end: parses a one-job script (`CREATE TEMPORARY TABLE` statements and one
//! `INSERT INTO ... SELECT` of column references) and binds it to a [`koral_plan::LinearPlan`].
//! Anything else fails with a named [`SqlError`]; nothing is executed.
//!
//! See the crate README for the accepted forms and decisions.
#![forbid(unsafe_code)]

mod catalog;
mod error;
mod script;
mod session;
mod types;

pub use catalog::{Catalog, CatalogTable, DEFAULT_CATALOG, DEFAULT_DATABASE};
pub use error::SqlError;
pub use script::{
    ColumnDefinition, CreateTemporaryTable, InsertSelect, SelectColumn, Statement, parse_script,
};
pub use session::Session;
