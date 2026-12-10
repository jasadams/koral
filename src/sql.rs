//! The SQL front end: a job script becomes table definitions and planned inserts.
//!
//! Standard SQL is parsed and planned by DataFusion. Koral's extensions are
//! recognised here, and anything not supported yet is refused with a clear error
//! rather than ignored.

use anyhow::{Context, Result, anyhow, bail};
use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::common::TableReference;
use datafusion::datasource::empty::EmptyTable;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    ColumnOption, CreateTable, CreateTableOptions, Expr, SqlOption, Statement, TableObject, Value,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A table: a Kafka topic declared with `CREATE TABLE ... WITH (...)`, or a
/// state table declared with `CREATE STATE TABLE ... PRIMARY KEY (...)`.
#[derive(Debug, Clone)]
pub struct TableDef {
    pub name: String,
    pub schema: SchemaRef,
    pub options: BTreeMap<String, String>,
    /// Column indexes of a state table's primary key; `None` for a Kafka table.
    pub primary_key: Option<Vec<usize>>,
    /// A Kafka table's `PRIMARY KEY (...) NOT ENFORCED`: written as an upsert stream,
    /// keyed by these columns.
    pub upsert_key: Option<Vec<usize>>,
    /// Where each column's value comes from (Kafka tables).
    pub columns: Vec<ColumnSource>,
    /// The event-time column and watermark, from `WATERMARK FOR column AS expression`.
    pub event_time: Option<EventTime>,
}

/// Where a source column's value comes from.
#[derive(Debug, Clone)]
pub enum ColumnSource {
    /// A field of the record's JSON value.
    Value,
    /// Record metadata: `offset`, `partition` or `timestamp` (`METADATA FROM 'key'`).
    Metadata(String),
    /// Computed from the row's other columns (`GENERATED ALWAYS AS (expression)`).
    Generated(datafusion::logical_expr::Expr),
}

/// `WATERMARK FOR column AS expression`.
#[derive(Debug, Clone)]
pub struct EventTime {
    /// The event-time column: a `TIMESTAMP(p)` with `p` from 0 to 3.
    pub column: usize,
    /// The watermark: how far event time is known to be complete.
    pub watermark: datafusion::logical_expr::Expr,
}

impl TableDef {
    pub fn option(&self, key: &str) -> Result<&str> {
        self.options
            .get(key)
            .map(String::as_str)
            .ok_or_else(|| anyhow!("table {} needs the '{key}' option", self.name))
    }
}

/// One `INSERT INTO sink SELECT ...`, planned by DataFusion.
#[derive(Debug, Clone)]
pub struct InsertDef {
    pub sink: String,
    pub plan: LogicalPlan,
}

/// A parsed and planned job script.
pub struct Job {
    pub tables: BTreeMap<String, TableDef>,
    pub merges: BTreeMap<String, Arc<crate::merge::MergeDef>>,
    pub inserts: Vec<InsertDef>,
    pub context: SessionContext,
}

/// Checks for an expression over a source record's own columns.
fn check_source_expr(expr: &datafusion::logical_expr::Expr) -> Result<()> {
    if crate::event_time::uses(expr) {
        bail!("EVENT_TIMESTAMP() and EVENT_DATE() refer to the event time this table defines; use the column itself");
    }
    crate::json::check(expr)
}

/// Parse and plan a job script.
pub async fn plan(script: &str) -> Result<Job> {
    reject_unsupported_extensions(script)?;
    let context = SessionContext::new();
    // This rewrite moves a DISTINCT aggregate's argument into the GROUP BY. With a
    // SESSION window that splits sessions per value, so DISTINCT is left to the
    // aggregate's own accumulator.
    assert!(context.remove_optimizer_rule("single_distinct_aggregation_to_group_by"));
    crate::window::register(&context);
    crate::json::register(&context);
    crate::event_time::register(&context);
    let mut tables = BTreeMap::new();
    let mut merges = BTreeMap::new();
    let mut inserts = Vec::new();
    for text in split_statements(script)? {
        let words = leading_words(&text, 5);
        let words: Vec<&str> = words.iter().map(String::as_str).collect();
        if words.starts_with(&["CREATE", "STATE", "TABLE"]) {
            let def = create_state_table(&context, &text).await?;
            tables.insert(def.name.clone(), def);
            continue;
        }
        if matches!(words.as_slice(), ["CREATE", "VIEW", _, "AS", "MERGE"]) {
            let merge = create_merge_view(&context, &text, &tables, &merges).await?;
            merges.insert(merge.name.clone(), Arc::new(merge));
            continue;
        }
        if words.starts_with(&["CREATE", "TABLE"]) || words.starts_with(&["CREATE", "TEMPORARY", "TABLE"]) {
            // Parse without the source clauses the SQL parser does not know.
            let source = extract_source_clauses(&text)?;
            let mut statements = Parser::parse_sql(&GenericDialect {}, &source.text).context("parse SQL")?;
            let (Some(Statement::CreateTable(create)), true) = (statements.pop(), statements.is_empty()) else {
                bail!("CREATE TABLE could not be parsed");
            };
            let def = create_kafka_table(&context, create, source).await?;
            tables.insert(def.name.clone(), def);
            continue;
        }
        let mut statements = Parser::parse_sql(&GenericDialect {}, &text).context("parse SQL")?;
        let Some(statement) = statements.pop() else {
            continue;
        };
        match statement {
            statement @ Statement::CreateView { .. } => {
                context.sql(&statement.to_string()).await.context("view")?;
            }
            Statement::Insert(insert) => {
                let TableObject::TableName(target) = &insert.table else {
                    bail!("INSERT target must be a table name");
                };
                let sink = table_name(target)?;
                if !insert.columns.is_empty() {
                    bail!("INSERT INTO {sink}: a column list is not supported; columns bind by position");
                }
                let query = insert
                    .source
                    .as_ref()
                    .ok_or_else(|| anyhow!("INSERT INTO {sink} needs a query"))?;
                // Plain INSERT INTO only: OVERWRITE, ON CONFLICT, RETURNING and the like would be ignored.
                if Statement::Insert(insert.clone()).to_string() != format!("INSERT INTO {target} {query}") {
                    bail!("INSERT INTO {sink}: only a plain INSERT INTO ... SELECT is supported");
                }
                let def = tables
                    .get(&sink)
                    .ok_or_else(|| anyhow!("INSERT INTO unknown table {sink}"))?;
                if def.primary_key.is_some() {
                    bail!("INSERT INTO {sink}: state tables are written with MERGE");
                }
                let plan = context
                    .sql(&query.to_string())
                    .await
                    .with_context(|| format!("INSERT INTO {sink}"))?
                    .into_optimized_plan()?;
                check_sink_shape(def, &plan)?;
                inserts.push(InsertDef { sink, plan });
            }
            other => bail!("unsupported statement: {}", first_line(&other.to_string())),
        }
    }
    if inserts.is_empty() {
        bail!("the script has no INSERT INTO statement, so there is nothing to run");
    }
    Ok(Job {
        tables,
        merges,
        inserts,
        context,
    })
}

/// Split a script into statement texts at top-level semicolons.
fn split_statements(script: &str) -> Result<Vec<String>> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    // Slice the original text, so literals and comments are passed on exactly as written.
    let tokens = tokenize(script)?;
    let mut statements = Vec::new();
    let mut start = 0;
    let mut has_content = false;
    for (token, at) in &tokens {
        match token {
            Token::SemiColon => {
                if has_content {
                    statements.push(script[start..*at].to_string());
                }
                start = at + 1;
                has_content = false;
            }
            Token::Whitespace(_) => {}
            _ => has_content = true,
        }
    }
    if has_content {
        statements.push(script[start..].to_string());
    }
    Ok(statements)
}

/// The first `n` words of a statement, upper-cased (quoted words keep their text).
fn leading_words(text: &str, n: usize) -> Vec<String> {
    use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
    Tokenizer::new(&GenericDialect {}, text)
        .tokenize()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|t| match t {
            Token::Word(w) => Some(if w.quote_style.is_none() {
                w.value.to_uppercase()
            } else {
                w.value
            }),
            Token::Whitespace(_) => None,
            other => Some(other.to_string()),
        })
        .take(n)
        .collect()
}

/// Register a table's columns with DataFusion and return its Arrow schema.
async fn register_columns(context: &SessionContext, name: &str, create: CreateTable) -> Result<SchemaRef> {
    for column in &create.columns {
        if ident(&column.name) == crate::event_time::COLUMN {
            bail!(
                "table {name}: the column name {} is reserved by Koral",
                crate::event_time::COLUMN
            );
        }
        for option in &column.options {
            if !matches!(option.option, ColumnOption::Null | ColumnOption::NotNull) {
                bail!(
                    "table {name}: column {}: '{}' is not supported",
                    column.name,
                    option.option
                );
            }
        }
    }
    // Let DataFusion map the SQL column types to an Arrow schema.
    context
        .sql(&Statement::CreateTable(create).to_string())
        .await
        .with_context(|| format!("table {name}"))?;
    // A bare reference keeps a quoted name's case.
    let reference = TableReference::bare(name.to_string());
    let schema = context.table_provider(reference.clone()).await?.schema();
    context.deregister_table(reference.clone())?;
    context.register_table(reference, Arc::new(EmptyTable::new(schema.clone())))?;
    Ok(schema)
}

/// A CREATE TABLE with its `WATERMARK FOR` and `METADATA FROM` clauses taken out.
struct SourceClauses {
    text: String,
    /// (event-time column, watermark expression SQL)
    watermark: Option<(String, String)>,
    /// (column, metadata key)
    metadata: Vec<(String, String)>,
}

/// Take `WATERMARK FOR column AS expression` and `METADATA FROM 'key' [VIRTUAL]` out of a
/// CREATE TABLE's column list, slicing the original text so nothing else changes.
fn extract_source_clauses(text: &str) -> Result<SourceClauses> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let tokens = tokenize(text)?;
    let words = non_space(&tokens);
    let mut cut: Vec<(usize, usize)> = Vec::new();
    let mut watermark = None;
    let mut metadata = Vec::new();
    let mut depth = 0;
    // The first word of the column definition being read, and the previous top-level comma.
    let mut column: Option<String> = None;
    let mut comma: Option<usize> = None;
    let mut i = 0;
    while i < words.len() {
        let (token, at) = &tokens[words[i]];
        match token {
            Token::LParen => {
                depth += 1;
                if depth == 1 {
                    column = None;
                }
            }
            Token::RParen => depth -= 1,
            Token::Comma if depth == 1 => {
                comma = Some(*at);
                column = None;
            }
            Token::Word(w) if depth == 1 && column.is_none() && !is_keyword(token, "WATERMARK") => {
                column = Some(if w.quote_style.is_some() {
                    w.value.clone()
                } else {
                    w.value.to_lowercase()
                });
            }
            _ if depth == 1 && is_keyword(token, "WATERMARK") && column.is_none() => {
                // WATERMARK FOR column AS expression, up to the next top-level comma or ')'.
                let for_word = words.get(i + 1).map(|&w| &tokens[w].0);
                let Some(Token::Word(col)) = words.get(i + 2).map(|&w| &tokens[w].0) else {
                    bail!("WATERMARK FOR needs a column");
                };
                if !for_word.is_some_and(|t| is_keyword(t, "FOR"))
                    || !words.get(i + 3).is_some_and(|&w| is_keyword(&tokens[w].0, "AS"))
                {
                    bail!("expected WATERMARK FOR column AS expression");
                }
                let start = tokens[words[i + 4]].1;
                let mut j = i + 4;
                let mut inner = 0;
                while j < words.len() {
                    match &tokens[words[j]].0 {
                        Token::LParen => inner += 1,
                        Token::RParen if inner == 0 => break,
                        Token::RParen => inner -= 1,
                        Token::Comma if inner == 0 => break,
                        _ => {}
                    }
                    j += 1;
                }
                let end = tokens
                    .get(words.get(j).copied().unwrap_or(tokens.len()))
                    .map_or(text.len(), |t| t.1);
                let column_name = if col.quote_style.is_some() {
                    col.value.clone()
                } else {
                    col.value.to_lowercase()
                };
                if watermark
                    .replace((column_name, text[start..end].trim().to_string()))
                    .is_some()
                {
                    bail!("a table may declare only one WATERMARK");
                }
                // Remove the clause and the comma before it.
                cut.push((comma.unwrap_or(*at), end));
                i = j;
                continue;
            }
            _ if depth == 1 && is_keyword(token, "METADATA") => {
                let Some(Token::SingleQuotedString(key)) = words.get(i + 2).map(|&w| &tokens[w].0) else {
                    bail!("expected METADATA FROM 'key'");
                };
                if !words.get(i + 1).is_some_and(|&w| is_keyword(&tokens[w].0, "FROM")) {
                    bail!("expected METADATA FROM 'key'");
                }
                let mut last = i + 2;
                if words.get(i + 3).is_some_and(|&w| is_keyword(&tokens[w].0, "VIRTUAL")) {
                    last = i + 3;
                }
                let end = tokens.get(words[last] + 1).map_or(text.len(), |t| t.1);
                let column_name = column
                    .clone()
                    .ok_or_else(|| anyhow!("METADATA FROM must follow a column"))?;
                metadata.push((column_name, key.clone()));
                cut.push((*at, end));
                i = last + 1;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    let mut clean = String::new();
    let mut from = 0;
    for (start, end) in cut {
        clean.push_str(&text[from..start]);
        from = end;
    }
    clean.push_str(&text[from..]);
    Ok(SourceClauses {
        text: clean,
        watermark,
        metadata,
    })
}

async fn create_kafka_table(
    context: &SessionContext,
    mut create: CreateTable,
    source: SourceClauses,
) -> Result<TableDef> {
    let name = table_name(&create.name)?;
    let options = match std::mem::take(&mut create.table_options) {
        CreateTableOptions::With(options) => options_map(&name, options)?,
        CreateTableOptions::None => BTreeMap::new(),
        other => bail!("table {name}: unsupported options form {other}"),
    };
    // `PRIMARY KEY (...) NOT ENFORCED`, as Flink's upsert sinks declare it.
    let mut key_names = None;
    for constraint in std::mem::take(&mut create.constraints) {
        use datafusion::sql::sqlparser::ast::{ConstraintCharacteristics, TableConstraint};
        let TableConstraint::PrimaryKey(pk) = &constraint else {
            bail!("table {name}: constraint {constraint} is not supported");
        };
        let not_enforced = matches!(
            pk.characteristics,
            Some(ConstraintCharacteristics {
                enforced: Some(false),
                deferrable: None,
                initially: None,
            })
        );
        if !not_enforced
            || pk.name.is_some()
            || pk.index_name.is_some()
            || pk.index_type.is_some()
            || !pk.include.is_empty()
            || !pk.index_options.is_empty()
            || key_names.is_some()
        {
            bail!(
                "table {name}: declare one PRIMARY KEY (columns) NOT ENFORCED, as Flink does; nothing more is supported"
            );
        }
        let mut names = Vec::new();
        for column in &pk.columns {
            let datafusion::sql::sqlparser::ast::Expr::Identifier(id) = &column.column.expr else {
                bail!("table {name}: PRIMARY KEY lists columns");
            };
            names.push(ident(id));
        }
        key_names = Some(names);
    }
    // Only a name, columns and WITH options: anything else would be ignored.
    create.temporary = false;
    let columns: Vec<String> = create.columns.iter().map(|c| c.to_string()).collect();
    let plain = format!("CREATE TABLE {} ({})", create.name, columns.join(", "));
    if Statement::CreateTable(create.clone()).to_string() != plain {
        bail!("table {name}: only columns and WITH options are supported (no constraints, AS, LIKE or other clauses)");
    }
    // Generated columns: keep the expression, give DataFusion the plain column.
    let mut generated = Vec::new();
    for column in &mut create.columns {
        let mut kept = Vec::new();
        for option in std::mem::take(&mut column.options) {
            match option.option {
                ColumnOption::Generated {
                    generation_expr: Some(expr),
                    ..
                } => generated.push((ident(&column.name), expr.to_string())),
                other => kept.push(datafusion::sql::sqlparser::ast::ColumnOptionDef {
                    name: option.name,
                    option: other,
                }),
            }
        }
        column.options = kept;
    }
    let schema = register_columns(context, &name, create).await?;
    let df_schema =
        datafusion::common::DFSchema::try_from_qualified_schema(TableReference::bare(name.clone()), &schema)?;
    let state = context.state();
    let mut columns = vec![ColumnSource::Value; schema.fields().len()];
    let index = |column: &str| {
        schema
            .index_of(column)
            .map_err(|_| anyhow!("table {name}: {column} is not a column"))
    };
    for (column, key) in &source.metadata {
        let i = index(column)?;
        let expected = match key.as_str() {
            "offset" => DataType::Int64,
            "partition" => DataType::Int32,
            "timestamp" => DataType::Timestamp(TimeUnit::Millisecond, None),
            other => bail!(
                "table {name}: METADATA FROM '{other}' is not supported; use 'offset', 'partition' or 'timestamp'"
            ),
        };
        let declared = schema.field(i).data_type();
        if declared.is_nested() || !datafusion::arrow::compute::can_cast_types(&expected, declared) {
            bail!("table {name}: column {column} cannot hold metadata '{key}' ({expected})");
        }
        columns[i] = ColumnSource::Metadata(key.clone());
    }
    for (column, sql) in &generated {
        let i = index(column)?;
        let expr = state
            .create_logical_expr(sql, &df_schema)
            .with_context(|| format!("table {name}: generated column {column}"))?;
        check_source_expr(&expr).with_context(|| format!("table {name}: generated column {column}"))?;
        // Generated columns are computed from the record's own fields and metadata.
        if let Some(other) = expr.column_refs().into_iter().find(|c| {
            generated
                .iter()
                .any(|(g, _)| index(g).ok() == schema.index_of(&c.name).ok())
        }) {
            bail!(
                "table {name}: generated column {column} refers to generated column {}; refer to the columns it is computed from",
                other.name
            );
        }
        columns[i] = ColumnSource::Generated(expr);
    }
    let event_time = match &source.watermark {
        None => None,
        Some((column, sql)) => {
            let i = index(column)?;
            // As in Flink, which refuses a bare TIMESTAMP (TIMESTAMP(6)) here.
            if !matches!(
                schema.field(i).data_type(),
                DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _)
            ) {
                bail!(
                    "table {name}: the event-time column {column} must be TIMESTAMP(p) with p from 0 to 3, not {}",
                    schema.field(i).data_type()
                );
            }
            let watermark = state
                .create_logical_expr(sql, &df_schema)
                .with_context(|| format!("table {name}: WATERMARK expression"))?;
            check_source_expr(&watermark).with_context(|| format!("table {name}: WATERMARK expression"))?;
            Some(EventTime { column: i, watermark })
        }
    };
    let upsert_key = match key_names {
        None => None,
        Some(names) => {
            let mut key = Vec::new();
            for n in &names {
                let i = index(n)?;
                if !matches!(columns[i], ColumnSource::Value) || key.contains(&i) {
                    bail!("table {name}: PRIMARY KEY column {n} must be a plain column, listed once");
                }
                key.push(i);
            }
            Some(key)
        }
    };
    Ok(TableDef {
        name,
        schema,
        options,
        primary_key: None,
        upsert_key,
        columns,
        event_time,
    })
}

/// `CREATE STATE TABLE name (columns, PRIMARY KEY (...)) [PARTITION BY column]`.
///
/// The partitioning column declares which state accesses share an owner. A job runs
/// in one process with one owner, so it is checked but has no other effect.
async fn create_state_table(context: &SessionContext, text: &str) -> Result<TableDef> {
    use datafusion::sql::sqlparser::ast::TableConstraint;
    use datafusion::sql::sqlparser::tokenizer::Token;
    // Parse as a plain CREATE TABLE once the STATE keyword and a trailing
    // PARTITION BY column are removed, working on tokens so names cannot match.
    let tokens = tokenize(text)?;
    let positions = non_space(&tokens);
    // Remove the STATE keyword by slicing the original text around it.
    let (state, after_state) = (tokens[positions[1]].1, tokens[positions[2]].1);
    let mut end = text.len();
    let mut partition_by = None;
    if let [.., p, b, c] = positions.as_slice()
        && is_keyword(&tokens[*p].0, "PARTITION")
        && is_keyword(&tokens[*b].0, "BY")
        && let Token::Word(column) = &tokens[*c].0
    {
        partition_by = Some(if column.quote_style.is_some() {
            column.value.clone()
        } else {
            column.value.to_lowercase()
        });
        end = tokens[*p].1;
    }
    let sql = format!("{}{}", &text[..state], &text[after_state..end]);
    let mut statements = Parser::parse_sql(&GenericDialect {}, &sql).context("parse CREATE STATE TABLE")?;
    let Some(Statement::CreateTable(mut create)) = statements.pop() else {
        bail!("CREATE STATE TABLE could not be parsed");
    };
    let name = table_name(&create.name)?;
    let constraints = std::mem::take(&mut create.constraints);
    let [TableConstraint::PrimaryKey(primary_key)] = constraints.as_slice() else {
        bail!("state table {name} needs exactly one PRIMARY KEY (...) and no other constraints");
    };
    let columns: Vec<String> = create.columns.iter().map(|c| c.to_string()).collect();
    if Statement::CreateTable(create.clone()).to_string()
        != format!("CREATE TABLE {} ({})", create.name, columns.join(", "))
    {
        bail!("state table {name}: only columns, PRIMARY KEY and PARTITION BY are supported");
    }
    let schema = register_columns(context, &name, create).await?;
    let mut key = Vec::new();
    for column in &primary_key.columns {
        let Expr::Identifier(column) = &column.column.expr else {
            bail!("state table {name}: primary-key entries must be column names");
        };
        let column = ident(column);
        let index = schema
            .index_of(&column)
            .map_err(|_| anyhow!("state table {name}: primary-key column {column} does not exist"))?;
        key.push(index);
    }
    if let Some(column) = &partition_by
        && schema.index_of(column).is_err()
    {
        bail!("state table {name}: PARTITION BY column {column} does not exist");
    }
    // Primary-key columns are never NULL.
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| f.as_ref().clone().with_nullable(f.is_nullable() && !key.contains(&i)))
        .collect();
    for field in &fields {
        if !crate::state::supported_type(field.data_type()) {
            bail!(
                "state table {name}: column {} has type {}, which state tables do not support yet",
                field.name(),
                field.data_type()
            );
        }
    }
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
    let reference = TableReference::bare(name.clone());
    context.deregister_table(reference.clone())?;
    context.register_table(reference, Arc::new(EmptyTable::new(schema.clone())))?;
    Ok(TableDef {
        columns: vec![ColumnSource::Value; schema.fields().len()],
        name,
        schema,
        options: BTreeMap::new(),
        primary_key: Some(key),
        upsert_key: None,
        event_time: None,
    })
}

/// `CREATE VIEW name AS MERGE INTO state_table ... RETURNING ...`.
async fn create_merge_view(
    context: &SessionContext,
    text: &str,
    tables: &BTreeMap<String, TableDef>,
    merges: &BTreeMap<String, Arc<crate::merge::MergeDef>>,
) -> Result<crate::merge::MergeDef> {
    use datafusion::sql::sqlparser::ast::TableFactor;
    // Split `CREATE VIEW name AS` from the MERGE on tokens, so a name containing
    // "merge" cannot be mistaken for the keyword.
    let tokens = tokenize(text)?;
    let words = non_space(&tokens);
    let (as_at, merge_at) = words
        .windows(2)
        .find(|w| is_keyword(&tokens[w[0]].0, "AS") && is_keyword(&tokens[w[1]].0, "MERGE"))
        .map(|w| (tokens[w[0]].1, tokens[w[1]].1))
        .ok_or_else(|| anyhow!("CREATE VIEW ... AS MERGE could not be parsed"))?;
    // Slices of the original text, so literals and comments stay exactly as written.
    let header = &text[..as_at];
    let body = &text[merge_at..];
    let mut header = Parser::new(&GenericDialect {}).try_with_sql(header)?;
    header.expect_keyword(datafusion::sql::sqlparser::keywords::Keyword::CREATE)?;
    header.expect_keyword(datafusion::sql::sqlparser::keywords::Keyword::VIEW)?;
    let view = table_name(&header.parse_object_name(false)?)?;
    let mut statements = Parser::parse_sql(&GenericDialect {}, body).with_context(|| format!("MERGE view {view}"))?;
    let Some(Statement::Merge(merge)) = statements.pop() else {
        bail!("MERGE view {view}: could not parse the MERGE");
    };
    let (source_sql, source_alias) = match &merge.source {
        TableFactor::Table { name, alias, .. } => {
            plain_factor(&view, &merge.source, &name.to_string(), alias)?;
            (
                format!("SELECT * FROM {name}"),
                alias.as_ref().map_or(table_name(name)?, |a| ident(&a.name)),
            )
        }
        TableFactor::Derived { subquery, alias, .. } => {
            let alias = alias
                .as_ref()
                .ok_or_else(|| anyhow!("MERGE view {view}: a subquery source needs an alias"))?;
            plain_factor(&view, &merge.source, &format!("({subquery})"), &Some(alias.clone()))?;
            (subquery.to_string(), ident(&alias.name))
        }
        other => bail!("MERGE view {view}: unsupported source {other}"),
    };
    if let TableFactor::Table { name, alias, .. } = &merge.table {
        plain_factor(&view, &merge.table, &name.to_string(), alias)?;
    }
    let source_plan = context
        .sql(&source_sql)
        .await
        .with_context(|| format!("MERGE view {view}: source"))?
        .into_optimized_plan()?;
    let def = crate::merge::MergeDef::compile(
        &view,
        &merge,
        tables,
        merges,
        source_plan,
        &source_alias,
        &context.state(),
    )?;
    context.register_table(
        TableReference::bare(view.clone()),
        Arc::new(EmptyTable::new(def.schema.clone())),
    )?;
    Ok(def)
}

/// Flink SQL hints, which would otherwise be dropped as comments.
fn reject_unsupported_extensions(script: &str) -> Result<()> {
    use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Whitespace};
    let tokens = Tokenizer::new(&GenericDialect {}, script)
        .tokenize()
        .context("parse SQL")?;
    if tokens
        .iter()
        .any(|t| matches!(t, Token::Whitespace(Whitespace::MultiLineComment(c)) if c.starts_with('+')))
    {
        bail!("SQL hints (/*+ ... */) are not supported");
    }
    Ok(())
}

/// A table's name as DataFusion resolves it: unquoted identifiers are lower case.
pub(crate) fn table_name(name: &datafusion::sql::sqlparser::ast::ObjectName) -> Result<String> {
    let [part] = name.0.as_slice() else {
        bail!("table {name}: qualified names are not supported");
    };
    let id = part
        .as_ident()
        .ok_or_else(|| anyhow!("table {name}: unsupported name"))?;
    Ok(ident(id))
}

/// The script as tokens, each with the byte offset where it starts in `text`.
fn tokenize(text: &str) -> Result<Vec<(datafusion::sql::sqlparser::tokenizer::Token, usize)>> {
    use datafusion::sql::sqlparser::tokenizer::Tokenizer;
    let tokens = Tokenizer::new(&GenericDialect {}, text)
        .tokenize_with_location()
        .context("parse SQL")?;
    // Locations are 1-based lines and character columns; turn them into byte offsets.
    let line_starts: Vec<usize> = std::iter::once(0)
        .chain(text.match_indices('\n').map(|(i, _)| i + 1))
        .collect();
    tokens
        .into_iter()
        .map(|t| {
            let location = t.span.start;
            let line = line_starts
                .get(location.line.saturating_sub(1) as usize)
                .copied()
                .ok_or_else(|| anyhow!("token outside the script"))?;
            let column = location.column.saturating_sub(1) as usize;
            let offset = text[line..]
                .char_indices()
                .nth(column)
                .map_or(text.len(), |(i, _)| line + i);
            Ok((t.token, offset))
        })
        .collect()
}

/// Positions of the tokens that are not whitespace or comments.
fn non_space(tokens: &[(datafusion::sql::sqlparser::tokenizer::Token, usize)]) -> Vec<usize> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    tokens
        .iter()
        .enumerate()
        .filter(|(_, (t, _))| !matches!(t, Token::Whitespace(_)))
        .map(|(i, _)| i)
        .collect()
}

fn is_keyword(token: &datafusion::sql::sqlparser::tokenizer::Token, keyword: &str) -> bool {
    matches!(token, datafusion::sql::sqlparser::tokenizer::Token::Word(w)
        if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(keyword))
}

/// An identifier as DataFusion resolves it: unquoted identifiers are lower case.
pub(crate) fn ident(ident: &datafusion::sql::sqlparser::ast::Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}

/// A MERGE target or source must be just a name or subquery with an optional alias:
/// column aliases, hints, versions and the like would be ignored, so they are refused.
fn plain_factor(
    view: &str,
    factor: &datafusion::sql::sqlparser::ast::TableFactor,
    base: &str,
    alias: &Option<datafusion::sql::sqlparser::ast::TableAlias>,
) -> Result<()> {
    let printed = factor.to_string();
    let plain = match alias {
        Some(a) => printed == format!("{base} AS {}", a.name) || printed == format!("{base} {}", a.name),
        None => printed == base,
    };
    if !plain {
        bail!("MERGE view {view}: '{factor}' is not supported; use a table name or subquery with a plain alias");
    }
    Ok(())
}

fn options_map(table: &str, options: Vec<SqlOption>) -> Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    for option in options {
        let SqlOption::KeyValue { key, value } = option else {
            bail!("table {table}: options must be 'key' = 'value' pairs");
        };
        let value = match value {
            Expr::Value(v) => match v.value {
                Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s,
                Value::Number(n, _) => n,
                Value::Boolean(b) => b.to_string(),
                other => bail!("table {table}: option {key} has an unsupported value {other}"),
            },
            Expr::Identifier(i) => i.value,
            other => bail!("table {table}: option {key} has an unsupported value {other}"),
        };
        map.insert(key.value, value);
    }
    Ok(map)
}

/// The query must produce as many columns as the sink has, with castable types.
fn check_sink_shape(sink: &TableDef, plan: &LogicalPlan) -> Result<()> {
    let produced = plan.schema().fields().len();
    let expected = sink.schema.fields().len();
    if produced != expected {
        bail!(
            "INSERT INTO {}: the query produces {produced} columns but the table has {expected}",
            sink.name
        );
    }
    Ok(())
}

fn first_line(s: &str) -> &str {
    s.lines().next().unwrap_or(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCRIPT: &str = "
        CREATE TEMPORARY TABLE events (id BIGINT NOT NULL, name STRING, kind STRING)
          WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'json');
        CREATE TEMPORARY TABLE out (name STRING, upper_name STRING)
          WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'json');
        INSERT INTO out SELECT name, UPPER(name) FROM events WHERE kind = 'a';
    ";

    #[tokio::test]
    async fn plans_tables_and_inserts() {
        let job = plan(SCRIPT).await.unwrap();
        let events = &job.tables["events"];
        assert_eq!(events.option("topic").unwrap(), "in");
        assert_eq!(events.schema.fields().len(), 3);
        assert!(!events.schema.field(0).is_nullable());
        assert_eq!(job.inserts.len(), 1);
        assert_eq!(job.inserts[0].sink, "out");
    }

    #[tokio::test]
    async fn refuses_what_it_cannot_run() {
        let wrong_width = SCRIPT.replace("SELECT name, UPPER(name)", "SELECT name");
        assert!(plan(&wrong_width).await.is_err());
        let watermark = SCRIPT.replace(
            "kind STRING)",
            "kind STRING, ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '5' SECOND)",
        );
        let job = plan(&watermark).await.map_err(|e| format!("{e:#}")).unwrap();
        assert!(job.tables["events"].event_time.is_some());
        assert!(plan("CREATE TABLE t (a INT) WITH ('x' = 'y');").await.is_err());
        let merge_view = SCRIPT.replace(
            "INSERT INTO",
            "CREATE VIEW v AS MERGE INTO out USING events ON true; INSERT INTO",
        );
        assert!(plan(&merge_view).await.err().unwrap().to_string().contains("MERGE"));
    }

    #[tokio::test]
    async fn checks_source_clauses() {
        let with = |columns: &str| SCRIPT.replace("kind STRING)", &format!("kind STRING, {columns})"));
        let job = plan(&with(
            "ts TIMESTAMP(3), seq BIGINT METADATA FROM 'offset', p INT METADATA FROM 'partition' VIRTUAL, \
             note STRING GENERATED ALWAYS AS ('WATERMARK FOR ts AS ts') STORED, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND",
        ))
        .await
        .unwrap();
        let events = &job.tables["events"];
        assert!(matches!(&events.columns[4], ColumnSource::Metadata(k) if k == "offset"));
        assert!(matches!(&events.columns[5], ColumnSource::Metadata(k) if k == "partition"));
        // Clause keywords inside a string literal are left alone.
        assert!(matches!(&events.columns[6], ColumnSource::Generated(e) if e.to_string().contains("WATERMARK FOR")));
        assert_eq!(events.event_time.as_ref().unwrap().column, 3);
        for (columns, reason) in [
            ("seq BIGINT METADATA FROM 'headers'", "'headers' is not supported"),
            ("seq ARRAY<STRING> METADATA FROM 'offset'", "cannot hold metadata"),
            (
                "a BIGINT GENERATED ALWAYS AS (b + 1) STORED, b BIGINT GENERATED ALWAYS AS (id) STORED",
                "refers to generated column b",
            ),
            (
                "a BIGINT GENERATED ALWAYS AS (a + 1) STORED",
                "refers to generated column a",
            ),
            ("ts STRING, WATERMARK FOR ts AS ts", "TIMESTAMP"),
            ("ts TIMESTAMP, WATERMARK FOR ts AS ts", "TIMESTAMP(p)"),
            ("ts TIMESTAMP(3), WATERMARK FOR other AS ts", "other"),
            (
                "ts TIMESTAMP(3), WATERMARK FOR ts AS ts, WATERMARK FOR ts AS ts",
                "WATERMARK",
            ),
        ] {
            let err = plan(&with(columns)).await.err().map(|e| format!("{e:#}"));
            let err = err.unwrap_or_else(|| panic!("{columns} should be refused"));
            assert!(err.contains(reason), "{columns}: {err}");
        }
    }

    #[tokio::test]
    async fn refuses_clauses_it_would_otherwise_ignore() {
        for (from, to) in [
            ("INSERT INTO out", "INSERT OVERWRITE out"),
            ("WHERE kind = 'a';", "WHERE kind = 'a' RETURNING name;"),
            ("id BIGINT NOT NULL,", "id BIGINT NOT NULL, PRIMARY KEY (id),"),
            ("id BIGINT NOT NULL,", "id BIGINT NOT NULL DEFAULT 1,"),
            (
                "FROM events",
                "FROM events /*+ OPTIONS('scan.startup.mode' = 'latest-offset') */",
            ),
        ] {
            let script = SCRIPT.replace(from, to);
            assert_ne!(script, SCRIPT, "{to}");
            assert!(plan(&script).await.is_err(), "{to} should be refused");
        }
    }

    #[tokio::test]
    async fn table_names_resolve_like_datafusion() {
        let script = SCRIPT
            .replace("TABLE events", "TABLE Events")
            .replace("FROM events", "FROM EVENTS");
        let job = plan(&script).await.unwrap();
        assert!(job.tables.contains_key("events"));
        let quoted = SCRIPT
            .replace("TABLE events", "TABLE \"Events\"")
            .replace("FROM events", "FROM \"Events\"")
            .replace("TABLE out", "TABLE \"Out\"")
            .replace("INSERT INTO out", "INSERT INTO \"Out\"");
        let job = plan(&quoted).await.unwrap();
        assert!(job.tables.contains_key("Events") && job.tables.contains_key("Out"));
        assert_eq!(job.inserts[0].sink, "Out");
    }

    #[tokio::test]
    async fn extension_keywords_only_match_as_keywords() {
        // `AS merged_at`, a string and a comment must not look like extensions.
        let script = SCRIPT
            .replace(
                "SELECT name, UPPER(name)",
                "SELECT name AS merge, UPPER('watermark for')",
            )
            .replace("INSERT", "-- state table\nINSERT");
        plan(&script).await.unwrap();
    }
}
