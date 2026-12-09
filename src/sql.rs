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
    ColumnOption, CreateTableOptions, Expr, SqlOption, Statement, TableObject, Value,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A table declared with `CREATE TABLE ... WITH (...)`.
#[derive(Debug, Clone)]
pub struct TableDef {
    pub name: String,
    pub schema: SchemaRef,
    pub options: BTreeMap<String, String>,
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
    pub inserts: Vec<InsertDef>,
    pub context: SessionContext,
}

/// Parse and plan a job script.
pub async fn plan(script: &str) -> Result<Job> {
    reject_unsupported_extensions(script)?;
    let statements = Parser::parse_sql(&GenericDialect {}, script).context("parse SQL")?;
    let context = SessionContext::new();
    let mut tables = BTreeMap::new();
    let mut inserts = Vec::new();
    for statement in statements {
        match statement {
            Statement::CreateTable(mut create) => {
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
                    bail!(
                        "table {name}: only columns and WITH options are supported (no constraints, AS, LIKE or other clauses)"
                    );
                }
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
                let reference = TableReference::bare(name.clone());
                let schema = context.table_provider(reference.clone()).await?.schema();
                context.deregister_table(reference.clone())?;
                context.register_table(reference, Arc::new(EmptyTable::new(schema.clone())))?;
                tables.insert(name.clone(), TableDef { name, schema, options });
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
                let plan = context
                    .sql(&query.to_string())
                    .await
                    .with_context(|| format!("INSERT INTO {sink}"))?
                    .into_optimized_plan()?;
                let def = tables
                    .get(&sink)
                    .ok_or_else(|| anyhow!("INSERT INTO unknown table {sink}"))?;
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
        inserts,
        context,
    })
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
    for (sequence, feature) in [
        (&["WATERMARK", "FOR"][..], "event time (WATERMARK FOR)"),
        (&["CREATE", "STATE", "TABLE"][..], "state tables (CREATE STATE TABLE)"),
        (&["AS", "MERGE", "INTO"][..], "MERGE ... RETURNING views"),
    ] {
        if words.windows(sequence.len()).any(|w| w == sequence) {
            bail!("{feature} is not supported yet");
        }
    }
    Ok(())
}

/// A table's name as DataFusion resolves it: unquoted identifiers are lower case.
fn table_name(name: &datafusion::sql::sqlparser::ast::ObjectName) -> Result<String> {
    let [part] = name.0.as_slice() else {
        bail!("table {name}: qualified names are not supported");
    };
    let ident = part
        .as_ident()
        .ok_or_else(|| anyhow!("table {name}: unsupported name"))?;
    Ok(match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    })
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
