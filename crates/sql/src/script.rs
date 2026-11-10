//! The typed statements of a script and the parser front of the crate.
//!
//! Parsing is `sqlparser`'s (the parser DataFusion uses), with its generic dialect:
//! keywords are case insensitive, backtick and double-quote delimit identifiers, and
//! identifiers keep their case. This module accepts only the shapes named below. Each
//! unsupported construct that is known is refused by name; a last check renders the
//! accepted pieces and compares them with the parsed statement, so a clause the parser
//! knows and this module does not look at cannot be dropped silently. The expressions of the
//! select list and of `WHERE` are kept as the parser's syntax tree and bound to typed plan
//! expressions by `bind`, which refuses every construct it does not plan.

use crate::error::SqlError;
use crate::types::arrow_type;
use arrow_schema::DataType;
use sqlparser::ast::{
    self, ColumnOption, CreateTable, CreateTableOptions, Expr, GroupByExpr, Ident, Insert,
    ObjectName, ObjectNamePart, Query, SetExpr, SqlOption, TableFactor, TableObject, Value,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use std::collections::{BTreeMap, HashSet};

/// One column of a `CREATE TEMPORARY TABLE`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnDefinition {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

/// `WATERMARK FOR column AS expression`: Flink's watermark declaration. The expression is kept as
/// the parser's syntax tree and bound against the table's own columns when the table is created.
#[derive(Clone, Debug, PartialEq)]
pub struct WatermarkClause {
    /// The rowtime column.
    pub column: String,
    pub expr: Expr,
    /// The line and column (1-based) of the rowtime column's name, for the message of a column
    /// that is not defined.
    pub position: (u64, u64),
}

/// `CREATE TEMPORARY TABLE name (columns [, WATERMARK FOR column AS expr]) WITH (options)`.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateTemporaryTable {
    pub name: String,
    pub columns: Vec<ColumnDefinition>,
    pub options: BTreeMap<String, String>,
    pub watermark: Option<WatermarkClause>,
}

/// One item of the select list: `expression [AS alias]`.
#[derive(Clone, Debug, PartialEq)]
pub struct SelectItem {
    pub expr: Expr,
    pub alias: Option<String>,
}

/// `INSERT INTO target SELECT items FROM source [AS alias] [WHERE condition]`.
#[derive(Clone, Debug, PartialEq)]
pub struct InsertSelect {
    pub target: String,
    pub items: Vec<SelectItem>,
    pub selection: Option<Box<Expr>>,
    pub source: String,
    pub source_alias: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Statement {
    CreateTemporaryTable(Box<CreateTemporaryTable>),
    InsertSelect(InsertSelect),
}

/// Splits a script into statements (on semicolons outside strings, quoted names and
/// comments) and checks each against the supported shapes.
pub fn parse_script(script: &str) -> Result<Vec<Statement>, SqlError> {
    let dialect = GenericDialect {};
    let tokens = Tokenizer::new(&dialect, script)
        .tokenize_with_location()
        .map_err(|e| syntax(e.into(), script))?;
    // `sqlparser` does not read Flink's `WATERMARK FOR ... AS ...` element of a column list: it is
    // taken out of the token stream here, and its expression is parsed on its own.
    let (tokens, watermarks) = extract_watermarks(tokens, script)?;
    let parsed = Parser::new(&dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|e| syntax(e, script))?;
    let mut watermarks = watermarks.into_iter();
    let mut next = watermarks.next();
    let mut statements = Vec::with_capacity(parsed.len());
    for (index, parsed) in parsed.into_iter().enumerate() {
        let mut statement = statement(parsed)?;
        if let Some((_, clause)) = next.take_if(|(at, _)| *at == index) {
            match &mut statement {
                Statement::CreateTemporaryTable(table) => table.watermark = Some(clause),
                Statement::InsertSelect(_) => {
                    return unsupported("WATERMARK outside a CREATE TEMPORARY TABLE");
                }
            }
            next = watermarks.next();
        }
        statements.push(statement);
    }
    Ok(statements)
}

fn is_significant(token: &Token) -> bool {
    !matches!(token, Token::Whitespace(_))
}

fn is_word(token: &Token, keyword: Keyword) -> bool {
    matches!(token, Token::Word(word) if word.keyword == keyword)
}

/// Takes the `WATERMARK FOR column AS expr` element out of the column list of every `CREATE ...
/// TABLE` of the token stream. Returns the remaining tokens, and for each watermark the index of
/// its statement (statements are counted as the parser counts them: empty ones are not) and the
/// clause. Anything that looks like a watermark and is not exactly one clause is refused.
type Extracted = (Vec<TokenWithSpan>, Vec<(usize, WatermarkClause)>);

fn extract_watermarks(tokens: Vec<TokenWithSpan>, script: &str) -> Result<Extracted, SqlError> {
    let mut cleaned = Vec::with_capacity(tokens.len());
    let mut found = Vec::new();
    let mut statement_index = 0usize;
    let mut start = 0usize;
    while start < tokens.len() {
        // The statement is the tokens up to the next semicolon.
        let mut end = start;
        while end < tokens.len() && tokens[end].token != Token::SemiColon {
            end += 1;
        }
        let statement = &tokens[start..end];
        let has_content = statement.iter().any(|t| is_significant(&t.token));
        match watermark_element(statement)? {
            Some((from, to)) => {
                let element = &statement[from..to];
                let clause = watermark_clause(element, script)?;
                found.push((statement_index, clause));
                // Remove the element and one neighbouring comma, so the list stays well formed.
                let (cut_from, cut_to) = comma_around(statement, from, to);
                cleaned.extend_from_slice(&statement[..cut_from]);
                cleaned.extend_from_slice(&statement[cut_to..]);
            }
            None => cleaned.extend_from_slice(statement),
        }
        if has_content {
            statement_index += 1;
        }
        if end < tokens.len() {
            cleaned.push(tokens[end].clone());
        }
        start = end + 1;
    }
    Ok((cleaned, found))
}

/// The token range of the `WATERMARK FOR ...` element of the column list of a `CREATE ... TABLE`
/// statement, if it has one. `None` for any other statement or a column list without one.
fn watermark_element(statement: &[TokenWithSpan]) -> Result<Option<(usize, usize)>, SqlError> {
    let significant: Vec<usize> = (0..statement.len())
        .filter(|&i| is_significant(&statement[i].token))
        .collect();
    let Some(&first) = significant.first() else {
        return Ok(None);
    };
    if !is_word(&statement[first].token, Keyword::CREATE) {
        return Ok(None);
    }
    // CREATE [TEMPORARY] TABLE name (
    let creates_table = significant
        .iter()
        .take(4)
        .any(|&i| is_word(&statement[i].token, Keyword::TABLE));
    if !creates_table {
        return Ok(None);
    }
    let Some(open) = (0..statement.len()).find(|&i| statement[i].token == Token::LParen) else {
        return Ok(None);
    };
    // The elements of the list: split at the commas of depth one, up to the matching `)`.
    let mut depth = 0usize;
    let mut element_start = open + 1;
    let mut element = None;
    for i in open..statement.len() {
        match &statement[i].token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    consider(statement, element_start, i, &mut element)?;
                    break;
                }
            }
            Token::Comma if depth == 1 => {
                consider(statement, element_start, i, &mut element)?;
                element_start = i + 1;
            }
            _ => {}
        }
    }
    Ok(element)
}

/// Records `statement[from..to]` as the watermark element if it is one; a second one is refused.
fn consider(
    statement: &[TokenWithSpan],
    from: usize,
    to: usize,
    element: &mut Option<(usize, usize)>,
) -> Result<(), SqlError> {
    let mut words = statement[from..to]
        .iter()
        .filter(|t| is_significant(&t.token));
    let starts_watermark = words
        .next()
        .is_some_and(|t| matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("WATERMARK")));
    if starts_watermark {
        if element.is_some() {
            return Err(SqlError::Watermark(
                "Multiple WATERMARK statements is not supported yet.".to_owned(),
            ));
        }
        *element = Some((from, to));
    }
    Ok(())
}

/// The range to cut for the element `from..to`: with the comma before it if there is one, else the
/// one after it.
fn comma_around(statement: &[TokenWithSpan], from: usize, to: usize) -> (usize, usize) {
    let before = (0..from)
        .rev()
        .find(|&i| is_significant(&statement[i].token));
    if let Some(i) = before.filter(|&i| statement[i].token == Token::Comma) {
        return (i, to);
    }
    let after = (to..statement.len()).find(|&i| is_significant(&statement[i].token));
    match after.filter(|&i| statement[i].token == Token::Comma) {
        Some(i) => (from, i + 1),
        None => (from, to),
    }
}

/// Parses `WATERMARK FOR column AS expression`.
fn watermark_clause(element: &[TokenWithSpan], script: &str) -> Result<WatermarkClause, SqlError> {
    let tokens: Vec<&TokenWithSpan> = element
        .iter()
        .filter(|t| is_significant(&t.token))
        .collect();
    let bad = || {
        SqlError::Unsupported(
            "a WATERMARK that is not WATERMARK FOR <column> AS <expression>".to_owned(),
        )
    };
    let [_, for_token, column, as_token, expression @ ..] = tokens.as_slice() else {
        return Err(bad());
    };
    if !is_word(&for_token.token, Keyword::FOR) || !is_word(&as_token.token, Keyword::AS) {
        return Err(bad());
    }
    let Token::Word(word) = &column.token else {
        return Err(bad());
    };
    let position = (column.span.start.line, column.span.start.column);
    let column = name(&Ident {
        value: word.value.clone(),
        quote_style: word.quote_style,
        span: column.span,
    })?;
    if expression.is_empty() {
        return Err(bad());
    }
    let mut parser = Parser::new(&GenericDialect {})
        .with_tokens_with_locations(expression.iter().map(|t| (*t).clone()).collect());
    let expr = parser.parse_expr().map_err(|e| syntax(e, script))?;
    if parser.peek_token().token != Token::EOF {
        return unsupported("a WATERMARK expression followed by more text");
    }
    Ok(WatermarkClause {
        column,
        expr,
        position,
    })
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
            create_table(create).map(|t| Statement::CreateTemporaryTable(Box::new(t)))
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

/// A table, column or alias name. A name in single quotes is a string, not a name, a
/// delimited name is not empty, and an undelimited name is not a reserved word (the ANSI
/// list, plus the select modifiers of other dialects the generic dialect would read as
/// column names).
pub(crate) fn name(ident: &Ident) -> Result<String, SqlError> {
    match ident.quote_style {
        None => {
            if is_reserved(&ident.value) {
                return unsupported(format!(
                    "reserved word {} used as a name: quote it with backticks",
                    ident.value
                ));
            }
        }
        Some('"') | Some('`') => {
            if ident.value.is_empty() {
                return unsupported("empty identifier");
            }
        }
        Some(quote) => return unsupported(format!("identifier quoted with {quote}")),
    }
    Ok(ident.value.clone())
}

fn is_reserved(word: &str) -> bool {
    let upper = word.to_ascii_uppercase();
    RESERVED.binary_search(&upper.as_str()).is_ok()
}

/// Reserved words of SQL:2016 (ISO/IEC 9075-2, 5.2) and the select modifiers of MySQL
/// and others, sorted for binary search.
const RESERVED: &[&str] = &[
    "ABS",
    "ALL",
    "ALLOCATE",
    "ALTER",
    "AND",
    "ANY",
    "ARE",
    "ARRAY",
    "AS",
    "ASENSITIVE",
    "ASYMMETRIC",
    "AT",
    "ATOMIC",
    "AUTHORIZATION",
    "AVG",
    "BEGIN",
    "BETWEEN",
    "BIGINT",
    "BINARY",
    "BLOB",
    "BOOLEAN",
    "BOTH",
    "BY",
    "CALL",
    "CALLED",
    "CARDINALITY",
    "CASCADED",
    "CASE",
    "CAST",
    "CEIL",
    "CEILING",
    "CHAR",
    "CHARACTER",
    "CHECK",
    "CLOB",
    "CLOSE",
    "COALESCE",
    "COLLATE",
    "COLUMN",
    "COMMIT",
    "CONDITION",
    "CONNECT",
    "CONSTRAINT",
    "CONVERT",
    "CORR",
    "CORRESPONDING",
    "COUNT",
    "COVAR_POP",
    "COVAR_SAMP",
    "CREATE",
    "CROSS",
    "CUBE",
    "CUME_DIST",
    "CURRENT",
    "CURRENT_CATALOG",
    "CURRENT_DATE",
    "CURRENT_ROW",
    "CURRENT_SCHEMA",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "CURSOR",
    "CYCLE",
    "DATE",
    "DAY",
    "DEALLOCATE",
    "DEC",
    "DECIMAL",
    "DECLARE",
    "DEFAULT",
    "DELETE",
    "DENSE_RANK",
    "DEREF",
    "DESCRIBE",
    "DETERMINISTIC",
    "DISCONNECT",
    "DISTINCT",
    "DISTINCTROW",
    "DOUBLE",
    "DROP",
    "DYNAMIC",
    "EACH",
    "ELEMENT",
    "ELSE",
    "END",
    "ESCAPE",
    "EVERY",
    "EXCEPT",
    "EXEC",
    "EXECUTE",
    "EXISTS",
    "EXP",
    "EXTERNAL",
    "EXTRACT",
    "FALSE",
    "FETCH",
    "FILTER",
    "FIRST_VALUE",
    "FLOAT",
    "FLOOR",
    "FOR",
    "FOREIGN",
    "FREE",
    "FROM",
    "FULL",
    "FUNCTION",
    "FUSION",
    "GET",
    "GLOBAL",
    "GRANT",
    "GROUP",
    "GROUPING",
    "GROUPS",
    "HAVING",
    "HIGH_PRIORITY",
    "HOLD",
    "HOUR",
    "IDENTITY",
    "IN",
    "INDICATOR",
    "INNER",
    "INOUT",
    "INSENSITIVE",
    "INSERT",
    "INT",
    "INTEGER",
    "INTERSECT",
    "INTERSECTION",
    "INTERVAL",
    "INTO",
    "IS",
    "JOIN",
    "LAG",
    "LANGUAGE",
    "LARGE",
    "LAST_VALUE",
    "LATERAL",
    "LEAD",
    "LEADING",
    "LEFT",
    "LIKE",
    "LIKE_REGEX",
    "LN",
    "LOCAL",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "LOWER",
    "MATCH",
    "MAX",
    "MEMBER",
    "MERGE",
    "METHOD",
    "MIN",
    "MINUTE",
    "MOD",
    "MODIFIES",
    "MODULE",
    "MONTH",
    "MULTISET",
    "NATIONAL",
    "NATURAL",
    "NCHAR",
    "NCLOB",
    "NEW",
    "NO",
    "NONE",
    "NORMALIZE",
    "NOT",
    "NTH_VALUE",
    "NTILE",
    "NULL",
    "NULLIF",
    "NUMERIC",
    "OCCURRENCES_REGEX",
    "OCTET_LENGTH",
    "OF",
    "OFFSET",
    "OLD",
    "ON",
    "ONLY",
    "OPEN",
    "OR",
    "ORDER",
    "OUT",
    "OUTER",
    "OVER",
    "OVERLAPS",
    "OVERLAY",
    "PARAMETER",
    "PARTITION",
    "PERCENT",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    "PERCENT_RANK",
    "PERIOD",
    "PORTION",
    "POSITION",
    "POSITION_REGEX",
    "POWER",
    "PRECISION",
    "PREPARE",
    "PRIMARY",
    "PROCEDURE",
    "RANGE",
    "RANK",
    "READS",
    "REAL",
    "RECURSIVE",
    "REF",
    "REFERENCES",
    "REFERENCING",
    "RELEASE",
    "RESULT",
    "RETURN",
    "RETURNS",
    "REVOKE",
    "RIGHT",
    "ROLLBACK",
    "ROLLUP",
    "ROW",
    "ROWS",
    "ROW_NUMBER",
    "SAVEPOINT",
    "SCOPE",
    "SCROLL",
    "SEARCH",
    "SECOND",
    "SELECT",
    "SENSITIVE",
    "SESSION_USER",
    "SET",
    "SIMILAR",
    "SMALLINT",
    "SOME",
    "SPECIFIC",
    "SPECIFICTYPE",
    "SQL",
    "SQLEXCEPTION",
    "SQLSTATE",
    "SQLWARNING",
    "SQL_BIG_RESULT",
    "SQL_BUFFER_RESULT",
    "SQL_CACHE",
    "SQL_CALC_FOUND_ROWS",
    "SQL_NO_CACHE",
    "SQL_SMALL_RESULT",
    "SQRT",
    "START",
    "STATIC",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "STRAIGHT_JOIN",
    "SUBMULTISET",
    "SUBSTRING",
    "SUBSTRING_REGEX",
    "SUCCEEDS",
    "SUM",
    "SYMMETRIC",
    "SYSTEM",
    "SYSTEM_TIME",
    "SYSTEM_USER",
    "TABLE",
    "TABLESAMPLE",
    "THEN",
    "TIME",
    "TIMESTAMP",
    "TIMEZONE_HOUR",
    "TIMEZONE_MINUTE",
    "TO",
    "TRAILING",
    "TRANSLATE",
    "TRANSLATE_REGEX",
    "TRANSLATION",
    "TREAT",
    "TRIGGER",
    "TRIM",
    "TRIM_ARRAY",
    "TRUE",
    "TRUNCATE",
    "UESCAPE",
    "UNION",
    "UNIQUE",
    "UNKNOWN",
    "UNNEST",
    "UPDATE",
    "UPPER",
    "USER",
    "USING",
    "VALUE",
    "VALUES",
    "VALUE_OF",
    "VARBINARY",
    "VARCHAR",
    "VARYING",
    "VAR_POP",
    "VAR_SAMP",
    "VERSIONING",
    "WHEN",
    "WHENEVER",
    "WHERE",
    "WIDTH_BUCKET",
    "WINDOW",
    "WITH",
    "WITHIN",
    "WITHOUT",
    "YEAR",
];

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
    let mut seen = HashSet::with_capacity(columns.len());
    for column in &columns {
        if !seen.insert(column.name.as_str()) {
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
        watermark: None,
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
    let (items, selection, source, source_alias) = select(query)?;
    // Backstop, as for CREATE: a clause the parser read and was not looked at fails.
    if insert.to_string() != format!("INSERT INTO {object} {query}") {
        return unsupported("an INSERT clause: only INSERT INTO <table> SELECT is planned");
    }
    Ok(InsertSelect {
        target,
        items,
        selection,
        source,
        source_alias,
    })
}

type Selected = (Vec<SelectItem>, Option<Box<Expr>>, String, Option<String>);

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
    let mut items = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        items.push(select_item(item)?);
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
    if let Some(selection) = &select.selection {
        expected.push_str(&format!(" WHERE {selection}"));
    }
    if query.to_string() != expected {
        return unsupported(
            "a SELECT clause: only a list of expressions FROM one table with a WHERE is planned",
        );
    }
    Ok((
        items,
        select.selection.clone().map(Box::new),
        source,
        source_alias,
    ))
}

fn select_item(item: &ast::SelectItem) -> Result<SelectItem, SqlError> {
    match item {
        ast::SelectItem::UnnamedExpr(expr) => Ok(SelectItem {
            expr: expr.clone(),
            alias: None,
        }),
        ast::SelectItem::ExprWithAlias { expr, alias } => Ok(SelectItem {
            expr: expr.clone(),
            alias: Some(name(alias)?),
        }),
        _ => unsupported("a wildcard (*) in the select list: name the columns"),
    }
}
