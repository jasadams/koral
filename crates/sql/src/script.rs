//! The typed statements of a script and the parser front of the crate.
//!
//! Parsing is `sqlparser`'s (the parser DataFusion uses), with its generic dialect:
//! keywords are case insensitive, backtick and double-quote delimit identifiers, and
//! identifiers keep their case. This module accepts only the shapes named below. Each
//! unsupported construct that is known is refused by name; a last check renders the
//! accepted pieces and compares them with the parsed statement, so a clause the parser
//! knows and this module does not look at cannot be dropped silently.

use crate::error::SqlError;
use crate::types::arrow_type;
use arrow_schema::DataType;
use sqlparser::ast::{
    self, ColumnOption, CreateTable, CreateTableOptions, Expr, GroupByExpr, Ident, Insert,
    ObjectName, ObjectNamePart, Query, SelectItem, SetExpr, SqlOption, TableFactor, TableObject,
    Value,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::{Parser, ParserError};
use std::collections::BTreeMap;

/// One column of a `CREATE TEMPORARY TABLE`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnDefinition {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

/// `CREATE TEMPORARY TABLE name (columns) WITH (options)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateTemporaryTable {
    pub name: String,
    pub columns: Vec<ColumnDefinition>,
    pub options: BTreeMap<String, String>,
}

/// One item of the select list: `[qualifier.]column [AS alias]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectColumn {
    pub qualifier: Option<String>,
    pub column: String,
    pub alias: Option<String>,
}

/// `INSERT INTO target SELECT columns FROM source [AS alias]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InsertSelect {
    pub target: String,
    pub columns: Vec<SelectColumn>,
    pub source: String,
    pub source_alias: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Statement {
    CreateTemporaryTable(CreateTemporaryTable),
    InsertSelect(InsertSelect),
}

/// Splits a script into statements (on semicolons outside strings, quoted names and
/// comments) and checks each against the supported shapes.
pub fn parse_script(script: &str) -> Result<Vec<Statement>, SqlError> {
    let parsed = Parser::parse_sql(&GenericDialect {}, script).map_err(|e| syntax(e, script))?;
    parsed.into_iter().map(statement).collect()
}

fn unsupported<T>(what: impl Into<String>) -> Result<T, SqlError> {
    Err(SqlError::Unsupported(what.into()))
}

/// The expectation and the position of a parser error, never the text that was found:
/// that text can be an option value.
fn syntax(error: ParserError, script: &str) -> SqlError {
    let (ParserError::ParserError(message) | ParserError::TokenizerError(message)) = &error else {
        return SqlError::Unsupported("the statement is nested too deeply".into());
    };
    let (head, line, column) = match message.rfind(" at Line: ") {
        Some(at) => {
            let (head, tail) = message.split_at(at);
            let numbers: Vec<u64> = tail
                .split(|c: char| !c.is_ascii_digit())
                .filter_map(|n| n.parse().ok())
                .collect();
            (
                head,
                *numbers.first().unwrap_or(&0),
                *numbers.get(1).unwrap_or(&0),
            )
        }
        // The parser gives no position at the end of the input: report the end.
        None => {
            let line = script.matches('\n').count() as u64 + 1;
            let last = script.rsplit('\n').next().unwrap_or("");
            (message.as_str(), line, last.chars().count() as u64 + 1)
        }
    };
    // Only the "Expected: ..." form is known not to echo the input; any other message
    // is replaced.
    let expected = match head.split(", found:").next().unwrap_or(head) {
        text if text.starts_with("Expected") => text,
        _ if matches!(error, ParserError::TokenizerError(_)) => "invalid token",
        _ => "invalid syntax",
    };
    SqlError::Syntax {
        expected: expected.to_owned(),
        line,
        column,
    }
}

fn statement(statement: ast::Statement) -> Result<Statement, SqlError> {
    match statement {
        ast::Statement::CreateTable(create) => {
            create_table(create).map(Statement::CreateTemporaryTable)
        }
        ast::Statement::Insert(insert) => insert_select(insert).map(Statement::InsertSelect),
        other => {
            let kind = other.to_string();
            let kind = kind.split_whitespace().next().unwrap_or("").to_uppercase();
            unsupported(format!(
                "{kind} statement: a script holds CREATE TEMPORARY TABLE statements and one INSERT INTO ... SELECT"
            ))
        }
    }
}

/// A table, column or alias name. A name in single quotes is a string, not a name.
fn name(ident: &Ident) -> Result<String, SqlError> {
    match ident.quote_style {
        None | Some('"') | Some('`') => Ok(ident.value.clone()),
        Some(quote) => unsupported(format!("identifier quoted with {quote}")),
    }
}

/// A table name of exactly one part.
fn table_name(object: &ObjectName) -> Result<String, SqlError> {
    match object.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => name(ident),
        [_] => unsupported("a table name that is not an identifier"),
        _ => unsupported("qualified table name: tables of the session catalog have one-part names"),
    }
}

// ---- CREATE TEMPORARY TABLE -----------------------------------------------------

fn create_table(create: CreateTable) -> Result<CreateTemporaryTable, SqlError> {
    if create.or_replace {
        return unsupported("CREATE OR REPLACE");
    }
    if !create.temporary {
        return unsupported(
            "CREATE TABLE without TEMPORARY: only CREATE TEMPORARY TABLE is planned",
        );
    }
    if create.if_not_exists {
        return unsupported("CREATE TEMPORARY TABLE IF NOT EXISTS");
    }
    let table = table_name(&create.name)?;
    if create.query.is_some() {
        return unsupported("CREATE TABLE ... AS SELECT");
    }
    if create.like.is_some() {
        return unsupported("CREATE TABLE ... LIKE");
    }
    if !create.constraints.is_empty() {
        return unsupported("table constraint (PRIMARY KEY, UNIQUE, FOREIGN KEY, CHECK)");
    }
    if create.columns.is_empty() {
        return unsupported("a table needs columns: CREATE TEMPORARY TABLE without columns");
    }
    let mut columns = Vec::with_capacity(create.columns.len());
    for column in &create.columns {
        columns.push(column_definition(column)?);
    }
    for (index, column) in columns.iter().enumerate() {
        if columns[..index].iter().any(|seen| seen.name == column.name) {
            return Err(SqlError::DuplicateColumn {
                table,
                column: column.name.clone(),
            });
        }
    }
    let (options, with) = match &create.table_options {
        CreateTableOptions::None => (BTreeMap::new(), None),
        CreateTableOptions::With(options) => (option_map(options)?, Some(options)),
        _ => return unsupported("table options other than WITH (...)"),
    };
    // Backstop: nothing the parser read may be left out of what was accepted.
    let mut expected = format!(
        "CREATE TEMPORARY TABLE {} ({})",
        create.name,
        join(&create.columns)
    );
    if let Some(with) = with {
        expected.push_str(&format!(" WITH ({})", join(with)));
    }
    if create.to_string() != expected {
        return unsupported(
            "a CREATE TEMPORARY TABLE clause: only column definitions and WITH options are planned",
        );
    }
    Ok(CreateTemporaryTable {
        name: table,
        columns,
        options,
    })
}

fn join<T: std::fmt::Display>(items: &[T]) -> String {
    items
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn column_definition(column: &ast::ColumnDef) -> Result<ColumnDefinition, SqlError> {
    let column_name = name(&column.name)?;
    let data_type = arrow_type(&column.data_type)?;
    let (mut null, mut not_null) = (false, false);
    for option in &column.options {
        if option.name.is_some() {
            return unsupported("a named column constraint");
        }
        match &option.option {
            ColumnOption::Null => null = true,
            ColumnOption::NotNull => not_null = true,
            ColumnOption::PrimaryKey(_)
            | ColumnOption::Unique(_)
            | ColumnOption::ForeignKey(_)
            | ColumnOption::Check(_) => {
                return unsupported(format!("constraint on column '{column_name}'"));
            }
            _ => return unsupported(format!("column option on column '{column_name}'")),
        }
    }
    if null && not_null {
        return unsupported(format!("column '{column_name}' is both NULL and NOT NULL"));
    }
    Ok(ColumnDefinition {
        name: column_name,
        data_type,
        nullable: !not_null,
    })
}

/// Flink's `WITH` options: `'key' = 'value'` pairs of strings.
fn option_map(options: &[SqlOption]) -> Result<BTreeMap<String, String>, SqlError> {
    let mut map = BTreeMap::new();
    for option in options {
        let SqlOption::KeyValue { key, value } = option else {
            return unsupported("a WITH option that is not 'key' = 'value'");
        };
        if key.quote_style != Some('\'') {
            return unsupported(
                "a WITH option key that is not a string literal: write 'key' = 'value'",
            );
        }
        let key = key.value.clone();
        let Expr::Value(value) = value else {
            return Err(SqlError::InvalidOption { key });
        };
        let Value::SingleQuotedString(value) = &value.value else {
            return Err(SqlError::InvalidOption { key });
        };
        if map.insert(key.clone(), value.clone()).is_some() {
            return Err(SqlError::DuplicateOption { key });
        }
    }
    Ok(map)
}

// ---- INSERT INTO ... SELECT --------------------------------------------------------

fn insert_select(insert: Insert) -> Result<InsertSelect, SqlError> {
    if insert.overwrite {
        return unsupported("INSERT OVERWRITE");
    }
    if !insert.columns.is_empty() {
        return unsupported("INSERT with a column list: the select list is positional");
    }
    if insert.partitioned.is_some() {
        return unsupported("INSERT ... PARTITION");
    }
    let TableObject::TableName(object) = &insert.table else {
        return unsupported("INSERT into a table function");
    };
    let target = table_name(object)?;
    let Some(query) = &insert.source else {
        return unsupported("INSERT without a SELECT");
    };
    let (columns, source, source_alias) = select(query)?;
    // Backstop, as for CREATE: a clause the parser read and was not looked at fails.
    if insert.to_string() != format!("INSERT INTO {object} {query}") {
        return unsupported("an INSERT clause: only INSERT INTO <table> SELECT is planned");
    }
    Ok(InsertSelect {
        target,
        columns,
        source,
        source_alias,
    })
}

type Selected = (Vec<SelectColumn>, String, Option<String>);

fn select(query: &Query) -> Result<Selected, SqlError> {
    if query.with.is_some() {
        return unsupported("WITH (common table expressions)");
    }
    if query.order_by.is_some() {
        return unsupported("ORDER BY");
    }
    if query.limit_clause.is_some() {
        return unsupported("LIMIT / OFFSET");
    }
    if query.fetch.is_some() {
        return unsupported("FETCH");
    }
    let select = match query.body.as_ref() {
        SetExpr::Select(select) => select,
        SetExpr::SetOperation { op, .. } => return unsupported(format!("{op} (set operations)")),
        SetExpr::Values(_) => return unsupported("VALUES"),
        _ => return unsupported("a query that is not a plain SELECT"),
    };
    let mut columns = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        columns.push(select_column(item)?);
    }
    if select.distinct.is_some() {
        return unsupported("DISTINCT");
    }
    if select.top.is_some() {
        return unsupported("TOP");
    }
    let [from] = select.from.as_slice() else {
        return unsupported("a SELECT must read exactly one table");
    };
    if !from.joins.is_empty() {
        return unsupported("JOIN");
    }
    let TableFactor::Table {
        name: table,
        alias,
        args,
        version,
        ..
    } = &from.relation
    else {
        return unsupported("a FROM item that is not a table (subqueries, table functions)");
    };
    if args.is_some() {
        return unsupported("a table function in FROM");
    }
    if version.is_some() {
        return unsupported("a table version (FOR SYSTEM_TIME AS OF)");
    }
    if select.selection.is_some() {
        return unsupported("WHERE");
    }
    if !matches!(&select.group_by, GroupByExpr::Expressions(expressions, modifiers) if expressions.is_empty() && modifiers.is_empty())
    {
        return unsupported("GROUP BY");
    }
    if select.having.is_some() {
        return unsupported("HAVING");
    }
    if !select.named_window.is_empty() {
        return unsupported("WINDOW");
    }
    if select.qualify.is_some() {
        return unsupported("QUALIFY");
    }
    let source = table_name(table)?;
    let source_alias = match alias {
        Some(alias) if !alias.columns.is_empty() => {
            return unsupported("a column list on the table alias");
        }
        Some(alias) => Some(name(&alias.name)?),
        None => None,
    };
    // Backstop: the query is exactly what was accepted.
    let mut expected = format!("SELECT {} FROM {table}", join(&select.projection));
    if let Some(alias) = alias {
        expected.push_str(&format!(" {alias}"));
    }
    if query.to_string() != expected {
        return unsupported("a SELECT clause: only a list of columns FROM one table is planned");
    }
    Ok((columns, source, source_alias))
}

fn select_column(item: &SelectItem) -> Result<SelectColumn, SqlError> {
    let (expression, alias) = match item {
        SelectItem::UnnamedExpr(expression) => (expression, None),
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(name(alias)?)),
        _ => return unsupported("a wildcard (*) in the select list: name the columns"),
    };
    let (qualifier, column) = match expression {
        Expr::Identifier(column) => (None, name(column)?),
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [qualifier, column] => (Some(name(qualifier)?), name(column)?),
            _ => return unsupported("a qualified column name with more than two parts"),
        },
        _ => {
            return unsupported(
                "an expression in the select list: only column references are planned",
            );
        }
    };
    Ok(SelectColumn {
        qualifier,
        column,
        alias,
    })
}
