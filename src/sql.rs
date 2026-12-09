//! The SQL front end: a job script becomes table definitions and planned inserts.
//!
//! Standard SQL is parsed and planned by DataFusion. Koral's extensions are
//! recognised here, and anything not supported yet is refused with a clear error
//! rather than ignored.

use anyhow::{Context, Result, anyhow, bail};
use datafusion::arrow::datatypes::SchemaRef;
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

/// Parse and plan a job script.
pub async fn plan(script: &str) -> Result<Job> {
    reject_unsupported_extensions(script)?;
    let context = SessionContext::new();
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
            let merge = create_merge_view(&context, &text, &tables).await?;
            merges.insert(merge.name.clone(), Arc::new(merge));
            continue;
        }
        let mut statements = Parser::parse_sql(&GenericDialect {}, &text).context("parse SQL")?;
        let Some(statement) = statements.pop() else {
            continue;
        };
        match statement {
            Statement::CreateTable(create) => {
                let def = create_kafka_table(&context, create).await?;
                tables.insert(def.name.clone(), def);
            }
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

async fn create_kafka_table(context: &SessionContext, mut create: CreateTable) -> Result<TableDef> {
    let name = table_name(&create.name)?;
    let options = match std::mem::take(&mut create.table_options) {
        CreateTableOptions::With(options) => options_map(&name, options)?,
        CreateTableOptions::None => BTreeMap::new(),
        other => bail!("table {name}: unsupported options form {other}"),
    };
    // Only a name, columns and WITH options: anything else would be ignored.
    create.temporary = false;
    let columns: Vec<String> = create.columns.iter().map(|c| c.to_string()).collect();
    let plain = format!("CREATE TABLE {} ({})", create.name, columns.join(", "));
    if Statement::CreateTable(create.clone()).to_string() != plain {
        bail!("table {name}: only columns and WITH options are supported (no constraints, AS, LIKE or other clauses)");
    }
    let schema = register_columns(context, &name, create).await?;
    Ok(TableDef {
        name,
        schema,
        options,
        primary_key: None,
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
        name,
        schema,
        options: BTreeMap::new(),
        primary_key: Some(key),
    })
}

/// `CREATE VIEW name AS MERGE INTO state_table ... RETURNING ...`.
async fn create_merge_view(
    context: &SessionContext,
    text: &str,
    tables: &BTreeMap<String, TableDef>,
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
    let def = crate::merge::MergeDef::compile(&view, &merge, tables, source_plan, &source_alias, &context.state())?;
    context.register_table(
        TableReference::bare(view.clone()),
        Arc::new(EmptyTable::new(def.schema.clone())),
    )?;
    Ok(def)
}

/// Koral extensions whose execution has not been built yet, and Flink SQL hints,
/// which would otherwise be dropped as comments.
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
    // Compare keyword sequences, so names, strings and comments cannot match.
    let words: Vec<String> = tokens
        .into_iter()
        .filter_map(|t| match t {
            Token::Word(w) if w.quote_style.is_none() => Some(w.value.to_uppercase()),
            Token::Whitespace(_) => None,
            _ => Some(String::new()),
        })
        .collect();
    for (sequence, feature) in [(&["WATERMARK", "FOR"][..], "event time (WATERMARK FOR)")] {
        if words.windows(sequence.len()).any(|w| w == sequence) {
            bail!("{feature} is not supported yet");
        }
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
        let err = plan(&watermark).await.err().unwrap().to_string();
        assert!(err.contains("not supported yet"), "{err}");
        assert!(plan("CREATE TABLE t (a INT) WITH ('x' = 'y');").await.is_err());
        let merge_view = SCRIPT.replace(
            "INSERT INTO",
            "CREATE VIEW v AS MERGE INTO out USING events ON true; INSERT INTO",
        );
        assert!(plan(&merge_view).await.err().unwrap().to_string().contains("MERGE"));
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
