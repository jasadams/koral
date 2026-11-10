//! Statement splitting and the supported statement shapes.

mod support;

use arrow_schema::{DataType, TimeUnit};
use koral_sql::{
    ColumnDefinition, CreateTemporaryTable, InsertSelect, Session, SqlError, Statement,
    parse_script,
};
use std::collections::BTreeMap;

fn create(sql: &str) -> CreateTemporaryTable {
    match parse_script(sql).unwrap().remove(0) {
        Statement::CreateTemporaryTable(create) => *create,
        other => panic!("not a CREATE: {other:?}"),
    }
}

fn insert(sql: &str) -> InsertSelect {
    match parse_script(sql).unwrap().remove(0) {
        Statement::InsertSelect(insert) => insert,
        other => panic!("not an INSERT: {other:?}"),
    }
}

fn unsupported(sql: &str) -> String {
    match parse_script(sql) {
        Err(SqlError::Unsupported(what)) => what,
        other => panic!("expected Unsupported for {sql}: {other:?}"),
    }
}

/// What binding an `INSERT` of the given text over the tables `s (a INT, b INT, "" INT)` and
/// `k (x INT)` refuses: the names of the expressions of a select list are checked when they are
/// bound.
fn bind_refusal(insert: &str) -> String {
    let script = format!(
        "CREATE TEMPORARY TABLE s (a INT, b INT) WITH ('connector' = 'c', 'path' = '/i'); \
         CREATE TEMPORARY TABLE k (x INT) WITH ('connector' = 'c', 'path' = '/o'); {insert}"
    );
    match Session::new(support::insert_only()).plan_job(&script) {
        Err(SqlError::Unsupported(what)) => what,
        other => panic!("expected Unsupported for {insert}: {other:?}"),
    }
}

fn column(name: &str, data_type: DataType, nullable: bool) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        data_type,
        nullable,
    }
}

// ---- statement splitting -------------------------------------------------

#[test]
fn a_script_splits_into_its_statements_in_order() {
    let script = "CREATE TEMPORARY TABLE a (x INT) WITH ('connector'='c');\n\
                  CREATE TEMPORARY TABLE b (x INT) WITH ('connector'='c');\n\
                  INSERT INTO b SELECT x FROM a;";
    let statements = parse_script(script).unwrap();
    assert_eq!(statements.len(), 3);
    assert!(matches!(&statements[0], Statement::CreateTemporaryTable(t) if t.name == "a"));
    assert!(matches!(&statements[1], Statement::CreateTemporaryTable(t) if t.name == "b"));
    assert!(matches!(&statements[2], Statement::InsertSelect(i) if i.target == "b"));
}

#[test]
fn the_last_semicolon_is_optional_and_empty_statements_are_skipped() {
    assert_eq!(
        parse_script("INSERT INTO b SELECT x FROM a").unwrap().len(),
        1
    );
    assert_eq!(
        parse_script(";; INSERT INTO b SELECT x FROM a ;; ;")
            .unwrap()
            .len(),
        1
    );
    assert!(parse_script("   \n ").unwrap().is_empty());
}

#[test]
fn semicolons_inside_strings_and_quoted_names_do_not_split() {
    let statements = parse_script(
        "CREATE TEMPORARY TABLE `a;b` (`x;y` INT) WITH ('k;1' = 'v;1'); INSERT INTO `a;b` SELECT `x;y` FROM `a;b`",
    )
    .unwrap();
    assert_eq!(statements.len(), 2);
    let Statement::CreateTemporaryTable(table) = &statements[0] else {
        panic!()
    };
    assert_eq!(table.name, "a;b");
    assert_eq!(table.columns[0].name, "x;y");
    assert_eq!(table.options["k;1"], "v;1");
}

#[test]
fn comments_are_not_statements() {
    let statements = parse_script(
        "-- leading ; comment\n/* block ; */ INSERT INTO b SELECT x FROM a; -- trailing",
    )
    .unwrap();
    assert_eq!(statements.len(), 1);
}

// ---- CREATE TEMPORARY TABLE ---------------------------------------------

#[test]
fn columns_map_to_exact_arrow_types_and_nullability() {
    let table = create(
        "CREATE TEMPORARY TABLE t (
           a BOOLEAN NOT NULL, b TINYINT, c SMALLINT, d INT NOT NULL, e INTEGER, f BIGINT NULL,
           g FLOAT, h DOUBLE, i DECIMAL(10, 2), j DECIMAL(5), k DECIMAL, l DEC(38, 0), m NUMERIC(4, 4),
           n STRING, o VARCHAR(2147483647), p DATE,
           q TIMESTAMP(0), r TIMESTAMP(3), s TIMESTAMP(6), u TIMESTAMP(9), v TIMESTAMP,
           w BYTES, x VARBINARY(2147483647), y DOUBLE PRECISION
         ) WITH ('connector' = 'c')",
    );
    let expected = [
        ("a", DataType::Boolean, false),
        ("b", DataType::Int8, true),
        ("c", DataType::Int16, true),
        ("d", DataType::Int32, false),
        ("e", DataType::Int32, true),
        ("f", DataType::Int64, true),
        ("g", DataType::Float32, true),
        ("h", DataType::Float64, true),
        ("i", DataType::Decimal128(10, 2), true),
        ("j", DataType::Decimal128(5, 0), true),
        ("k", DataType::Decimal128(10, 0), true),
        ("l", DataType::Decimal128(38, 0), true),
        ("m", DataType::Decimal128(4, 4), true),
        ("n", DataType::Utf8, true),
        ("o", DataType::Utf8, true),
        ("p", DataType::Date32, true),
        ("q", DataType::Timestamp(TimeUnit::Second, None), true),
        ("r", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        ("s", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ("u", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ("v", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ("w", DataType::Binary, true),
        ("x", DataType::Binary, true),
        ("y", DataType::Float64, true),
    ]
    .map(|(n, t, nullable)| column(n, t, nullable));
    assert_eq!(table.columns, expected);
}

#[test]
fn type_names_and_keywords_are_case_insensitive_but_identifiers_are_not() {
    let table =
        create("create temporary table T (Id bigint not null, id STRING) with ('connector'='c')");
    assert_eq!(table.name, "T");
    assert_eq!(table.columns[0].name, "Id");
    assert_eq!(table.columns[1].name, "id");
    assert!(!table.columns[0].nullable);
}

#[test]
fn quoted_identifiers_keep_their_text() {
    let table = create(
        "CREATE TEMPORARY TABLE `my``table` (`select` INT, \"from\" INT, `a b` INT, `ünï` INT) WITH ('connector'='c')",
    );
    assert_eq!(table.name, "my`table");
    let names: Vec<_> = table.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["select", "from", "a b", "ünï"]);
}

#[test]
fn with_options_are_a_string_map_with_exact_keys_and_values() {
    let table = create(
        "CREATE TEMPORARY TABLE t (x INT) WITH ('connector' = 'kafka', 'a.b-c' = 'it''s', 'plain' = '', 'Mixed' = ' sp ')",
    );
    let expected: BTreeMap<String, String> = [
        ("connector", "kafka"),
        ("a.b-c", "it's"),
        ("plain", ""),
        ("Mixed", " sp "),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    assert_eq!(table.options, expected);
}

#[test]
fn option_keys_must_be_string_literals() {
    for key in ["connector", "`connector`", "\"connector\""] {
        let sql = format!("CREATE TEMPORARY TABLE t (x INT) WITH ({key} = 'c')");
        let what = unsupported(&sql);
        assert!(what.contains("key"), "{key}: {what}");
    }
}

#[test]
fn a_table_without_a_with_clause_has_no_options() {
    assert!(
        create("CREATE TEMPORARY TABLE t (x INT)")
            .options
            .is_empty()
    );
}

#[test]
fn option_values_must_be_string_literals() {
    for value in ["1", "true", "x + 1", "NULL", "ARRAY['a']", "f('a')"] {
        let sql = format!("CREATE TEMPORARY TABLE t (x INT) WITH ('k' = {value})");
        assert!(
            matches!(parse_script(&sql), Err(SqlError::InvalidOption { ref key }) if key == "k"),
            "{value}: {:?}",
            parse_script(&sql)
        );
    }
}

#[test]
fn a_duplicate_option_key_is_refused_by_name() {
    let error =
        parse_script("CREATE TEMPORARY TABLE t (x INT) WITH ('k'='1', 'k'='2')").unwrap_err();
    assert!(matches!(error, SqlError::DuplicateOption { ref key } if key == "k"));
    // Keys are case sensitive, as in Flink.
    parse_script("CREATE TEMPORARY TABLE t (x INT) WITH ('k'='1', 'K'='2')").unwrap();
}

#[test]
fn duplicate_columns_are_refused_but_case_differs() {
    let error = parse_script("CREATE TEMPORARY TABLE t (x INT, x STRING)").unwrap_err();
    assert!(
        matches!(error, SqlError::DuplicateColumn { ref table, ref column } if table == "t" && column == "x")
    );
    parse_script("CREATE TEMPORARY TABLE t (x INT, X INT)").unwrap();
}

#[test]
fn unsupported_create_forms_fail_with_the_construct_named() {
    let cases = [
        ("CREATE TABLE t (x INT)", "without TEMPORARY"),
        (
            "CREATE TEMPORARY TABLE IF NOT EXISTS t (x INT)",
            "IF NOT EXISTS",
        ),
        ("CREATE OR REPLACE TEMPORARY TABLE t (x INT)", "OR REPLACE"),
        ("CREATE TEMPORARY TABLE a.b (x INT)", "qualified"),
        ("CREATE TEMPORARY TABLE a.b.c (x INT)", "qualified"),
        ("CREATE TEMPORARY TABLE t (x INT PRIMARY KEY)", "constraint"),
        (
            "CREATE TEMPORARY TABLE t (x INT, PRIMARY KEY (x) NOT ENFORCED)",
            "constraint",
        ),
        ("CREATE TEMPORARY TABLE t (x INT UNIQUE)", "constraint"),
        (
            "CREATE TEMPORARY TABLE t (x INT DEFAULT 1)",
            "column option",
        ),
        (
            "CREATE TEMPORARY TABLE t (x INT NOT NULL NULL)",
            "NULL and NOT NULL",
        ),
        (
            "CREATE TEMPORARY TABLE t (x INT GENERATED ALWAYS AS (1))",
            "column option",
        ),
        ("CREATE TEMPORARY TABLE t AS SELECT 1", "AS SELECT"),
        ("CREATE TEMPORARY TABLE t", "columns"),
        ("CREATE TEMPORARY TABLE t ()", "columns"),
        ("CREATE TEMPORARY TABLE t (x INT) COMMENT 'c'", "WITH"),
    ];
    for (sql, expected) in cases {
        let what = unsupported(sql);
        assert!(
            what.contains(expected),
            "{sql}: '{what}' should mention '{expected}'"
        );
    }
}

/// Forms the parser itself does not read are still refused, as syntax errors.
#[test]
fn forms_the_parser_cannot_read_are_refused() {
    for sql in [
        "CREATE TEMPORARY TABLE t (x INT, y AS x + 1)",
        "CREATE TEMPORARY TABLE t (x INT) LIKE u",
        "CREATE TEMPORARY TABLE t (x INT) WITH ('a'='b') COMMENT 'c'",
        "INSERT INTO k SELECT a FROM s FOR SYSTEM_TIME AS OF t",
        "INSERT INTO k AS z SELECT a FROM s",
    ] {
        assert!(
            matches!(parse_script(sql), Err(SqlError::Syntax { .. })),
            "{sql}"
        );
    }
}

#[test]
fn a_watermark_clause_is_taken_out_of_the_column_list() {
    for (sql, columns) in [
        (
            "CREATE TEMPORARY TABLE t (x TIMESTAMP(3), y INT, WATERMARK FOR x AS x - INTERVAL '5' SECOND)",
            2,
        ),
        (
            "CREATE TEMPORARY TABLE t (WATERMARK FOR x AS x, x TIMESTAMP(3), y INT)",
            2,
        ),
        (
            "CREATE TEMPORARY TABLE t (x TIMESTAMP(3), watermark for `x` as x, y INT)",
            2,
        ),
    ] {
        let table = create(sql);
        assert_eq!(table.columns.len(), columns, "{sql}");
        let clause = table.watermark.expect(sql);
        assert_eq!(clause.column, "x", "{sql}");
    }
    assert!(
        create("CREATE TEMPORARY TABLE t (x INT)")
            .watermark
            .is_none()
    );
}

#[test]
fn a_watermark_is_found_in_its_own_statement_among_empty_ones_comments_and_a_nested_expression() {
    let statements = parse_script(
        ";; -- a comment\nCREATE TEMPORARY TABLE a (x INT);\n/* b */ ;\n\
         CREATE TEMPORARY TABLE b (t TIMESTAMP(3), u TIMESTAMP(3), \
         WATERMARK FOR t AS COALESCE(t, u) - INTERVAL '1' SECOND, v INT) WITH ('k' = 'v, (w)');\n\
         INSERT INTO b SELECT x FROM a;",
    )
    .unwrap();
    let [
        Statement::CreateTemporaryTable(a),
        Statement::CreateTemporaryTable(b),
        Statement::InsertSelect(_),
    ] = &statements[..]
    else {
        panic!("{statements:?}")
    };
    assert!(a.watermark.is_none());
    let clause = b.watermark.as_ref().expect("the second table's watermark");
    assert_eq!(clause.column, "t");
    assert_eq!(
        clause.expr.to_string(),
        "COALESCE(t, u) - INTERVAL '1' SECOND"
    );
    assert_eq!(b.columns.len(), 3);
    assert_eq!(b.options.get("k").map(String::as_str), Some("v, (w)"));
}

#[test]
fn watermark_is_not_a_clause_of_other_statements_and_a_quoted_name_is_a_column() {
    // Not a CREATE TABLE: the parser sees an unknown word.
    assert!(parse_script("INSERT INTO k SELECT a FROM s WATERMARK FOR a AS a").is_err());
    // A column that is called watermark (quoted) is a column.
    let table = create("CREATE TEMPORARY TABLE t (`WATERMARK` INT, x INT)");
    assert!(table.watermark.is_none());
    assert_eq!(table.columns.len(), 2);
}

#[test]
fn a_malformed_or_repeated_watermark_is_refused() {
    for sql in [
        "CREATE TEMPORARY TABLE t (x TIMESTAMP(3), WATERMARK x AS x)",
        "CREATE TEMPORARY TABLE t (x TIMESTAMP(3), WATERMARK FOR x)",
        "CREATE TEMPORARY TABLE t (x TIMESTAMP(3), WATERMARK FOR x AS x, WATERMARK FOR x AS x)",
        "CREATE TEMPORARY TABLE t (x TIMESTAMP(3), WATERMARK FOR x AS x x)",
    ] {
        assert!(
            matches!(
                parse_script(sql),
                Err(SqlError::Unsupported(_) | SqlError::Syntax { .. } | SqlError::Watermark(_))
            ),
            "{sql}"
        );
    }
}

/// Clauses nothing here looks at by name are still not dropped: whatever the parser
/// read and the accepted pieces do not account for is refused.
#[test]
fn a_clause_that_is_not_looked_at_is_not_dropped() {
    for sql in [
        "CREATE TEMPORARY TABLE t (x INT) PARTITIONED BY (x)",
        "INSERT INTO k SELECT a FROM s TABLESAMPLE (10)",
        "INSERT INTO k SELECT a FROM s FOR UPDATE",
        "INSERT INTO k SELECT a FROM s CLUSTER BY a",
        "INSERT INTO k SELECT a FROM s SORT BY a",
        "INSERT INTO k SELECT a FROM s LATERAL VIEW explode(x) t AS c",
        "INSERT INTO k SELECT a INTO x FROM s",
        "INSERT INTO k SELECT a FROM s ON CONFLICT DO NOTHING",
        "INSERT INTO k SELECT a FROM s RETURNING a",
        "INSERT IGNORE INTO k SELECT a FROM s",
        "INSERT OR REPLACE INTO k SELECT a FROM s",
        "INSERT INTO TABLE k SELECT a FROM s",
    ] {
        let what = unsupported(sql);
        assert!(what.contains("clause"), "{sql}: {what}");
    }
}

#[test]
fn unsupported_column_types_say_why() {
    let cases = [
        "VARCHAR(10)",
        "VARCHAR",
        "CHAR(3)",
        "CHAR",
        "BINARY(4)",
        "VARBINARY(10)",
        "TIMESTAMP(2)",
        "TIMESTAMP(12)",
        "TIMESTAMP WITH TIME ZONE",
        "TIMESTAMP(3) WITH LOCAL TIME ZONE",
        "TIME",
        "DECIMAL(39, 0)",
        "DECIMAL(5, 6)",
        "DECIMAL(0)",
        "INT UNSIGNED",
        "INT ARRAY",
        "ARRAY<INT>",
        "REAL",
        "JSON",
        "UUID",
        "INTERVAL",
        "FLOAT(10)",
    ];
    for kind in cases {
        let sql = format!("CREATE TEMPORARY TABLE t (x {kind})");
        match parse_script(&sql) {
            Err(SqlError::UnsupportedType { .. }) | Err(SqlError::Syntax { .. }) => {}
            other => panic!("{kind}: expected a refusal, got {other:?}"),
        }
    }
    let error = parse_script("CREATE TEMPORARY TABLE t (x VARCHAR(10))").unwrap_err();
    assert!(matches!(error, SqlError::UnsupportedType { .. }), "{error}");
    assert!(error.to_string().contains("VARCHAR(10)"));
}

// ---- INSERT INTO ... SELECT -----------------------------------------------

fn items(insert: &InsertSelect) -> Vec<(String, Option<String>)> {
    insert
        .items
        .iter()
        .map(|item| (item.expr.to_string(), item.alias.clone()))
        .collect()
}

#[test]
fn insert_select_of_column_references() {
    let insert = insert("INSERT INTO sink SELECT id, name FROM src");
    assert_eq!(insert.target, "sink");
    assert_eq!(insert.source, "src");
    assert_eq!(insert.source_alias, None);
    assert_eq!(insert.selection, None);
    assert_eq!(
        items(&insert),
        [("id".to_owned(), None), ("name".to_owned(), None)]
    );
}

#[test]
fn aliases_qualifiers_and_quoted_names() {
    let insert = insert(
        "INSERT INTO `s k` SELECT s.`id` AS `key`, `src t`.v v2, \"w\" AS \"W\" FROM `src t` AS s",
    );
    assert_eq!(insert.target, "s k");
    assert_eq!(insert.source, "src t");
    assert_eq!(insert.source_alias.as_deref(), Some("s"));
    assert_eq!(
        items(&insert),
        [
            ("s.`id`".to_owned(), Some("key".to_owned())),
            ("`src t`.v".to_owned(), Some("v2".to_owned())),
            ("\"w\"".to_owned(), Some("W".to_owned())),
        ]
    );
}

#[test]
fn expressions_and_a_where_are_kept_as_syntax_for_the_binder() {
    let insert = insert(
        "INSERT INTO k SELECT a + 1 AS n, upper(b), 'x' FROM s WHERE a > 1 AND b IS NOT NULL",
    );
    assert_eq!(
        items(&insert),
        [
            ("a + 1".to_owned(), Some("n".to_owned())),
            ("upper(b)".to_owned(), None),
            ("'x'".to_owned(), None),
        ]
    );
    assert_eq!(
        insert
            .selection
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("a > 1 AND b IS NOT NULL")
    );
}

#[test]
fn source_alias_without_as() {
    assert_eq!(
        insert("INSERT INTO k SELECT s.a FROM src s")
            .source_alias
            .as_deref(),
        Some("s")
    );
}

#[test]
fn only_a_select_of_expressions_from_one_table_is_planned() {
    let cases = [
        ("INSERT INTO k SELECT * FROM s", "wildcard"),
        ("INSERT INTO k SELECT s.* FROM s", "wildcard"),
        ("INSERT INTO k SELECT a FROM s GROUP BY a", "GROUP BY"),
        ("INSERT INTO k SELECT a FROM s HAVING a > 1", "HAVING"),
        ("INSERT INTO k SELECT a FROM s ORDER BY a", "ORDER BY"),
        ("INSERT INTO k SELECT a FROM s LIMIT 1", "LIMIT"),
        ("INSERT INTO k SELECT DISTINCT a FROM s", "DISTINCT"),
        ("INSERT INTO k SELECT a FROM s JOIN t ON s.a = t.a", "JOIN"),
        ("INSERT INTO k SELECT a FROM s, t", "one table"),
        ("INSERT INTO k SELECT a FROM (SELECT a FROM s)", "subquer"),
        ("INSERT INTO k SELECT a FROM s.t", "qualified"),
        ("INSERT INTO k SELECT a FROM s WINDOW w AS ()", "WINDOW"),
        (
            "INSERT INTO k WITH c AS (SELECT a FROM s) SELECT a FROM c",
            "WITH",
        ),
        (
            "INSERT INTO k SELECT a FROM s UNION SELECT a FROM t",
            "UNION",
        ),
        ("INSERT INTO k VALUES (1)", "VALUES"),
        ("INSERT INTO k SELECT 1", "one table"),
        ("INSERT INTO k (x) SELECT a FROM s", "column list"),
        ("INSERT OVERWRITE k SELECT a FROM s", "OVERWRITE"),
        ("INSERT INTO k PARTITION (p=1) SELECT a FROM s", "PARTITION"),
        ("INSERT INTO a.b SELECT a FROM s", "qualified"),
        ("INSERT INTO k SELECT a FROM s LIMIT 1 OFFSET 1", "LIMIT"),
    ];
    for (sql, expected) in cases {
        let what = unsupported(sql);
        assert!(
            what.to_lowercase().contains(&expected.to_lowercase()),
            "{sql}: '{what}' should mention '{expected}'"
        );
    }
}

#[test]
fn other_statements_are_not_part_of_a_job() {
    for sql in [
        "SELECT a FROM s",
        "DROP TABLE t",
        "SET 'a' = 'b'",
        "CREATE VIEW v AS SELECT a FROM s",
        "CREATE STATE TABLE t (x INT)",
        "UPDATE t SET a = 1",
        "DELETE FROM t",
    ] {
        match parse_script(sql) {
            Err(SqlError::Unsupported(_)) | Err(SqlError::Syntax { .. }) => {}
            other => panic!("{sql}: {other:?}"),
        }
    }
    assert!(matches!(
        parse_script("SELECT a FROM s"),
        Err(SqlError::Unsupported(_))
    ));
}

// ---- syntax errors ---------------------------------------------------------

#[test]
fn a_syntax_error_names_the_position_not_the_text() {
    let error =
        parse_script("CREATE TEMPORARY TABLE t (x INT) WITH ('password' = 'hunter2' 'more')")
            .unwrap_err();
    let SqlError::Syntax { line, column, .. } = &error else {
        panic!("{error:?}")
    };
    assert_eq!(*line, 1);
    assert!(*column > 1);
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(!text.contains("hunter2"), "{text}");
        assert!(!text.contains("more"), "{text}");
    }
    // At the end of the script the parser reports no position; the end is reported.
    let multi = parse_script("INSERT INTO a\nSELECT x FROM").unwrap_err();
    assert!(
        matches!(
            multi,
            SqlError::Syntax {
                line: 2,
                column: 14,
                ..
            }
        ),
        "{multi:?}"
    );
    let error = parse_script("INSERT INTO a SELECT 'unterminated hunter2 FROM b").unwrap_err();
    assert!(matches!(error, SqlError::Syntax { .. }), "{error:?}");
    assert!(!format!("{error} {error:?}").contains("hunter2"));
}

// ---- identifiers -----------------------------------------------------------------

#[test]
fn empty_delimited_identifiers_are_refused_everywhere() {
    for sql in [
        "CREATE TEMPORARY TABLE \"\" (x INT)",
        "CREATE TEMPORARY TABLE `` (x INT)",
        "CREATE TEMPORARY TABLE t (`` INT)",
        "CREATE TEMPORARY TABLE t (\"\" INT)",
        "INSERT INTO `` SELECT a FROM s",
        "INSERT INTO k SELECT a AS `` FROM s",
        "INSERT INTO k SELECT a FROM ``",
        "INSERT INTO k SELECT a FROM s AS \"\"",
    ] {
        let what = unsupported(sql);
        assert!(what.contains("empty identifier"), "{sql}: {what}");
    }
    // In an expression the name is checked when it is bound.
    for sql in [
        "INSERT INTO k SELECT \"\" FROM s",
        "INSERT INTO k SELECT \"\".a FROM s",
        "INSERT INTO k SELECT a FROM s WHERE \"\" > 1",
    ] {
        let what = bind_refusal(sql);
        assert!(what.contains("empty identifier"), "{sql}: {what}");
    }
    // A delimited name of one space is a name.
    assert_eq!(create("CREATE TEMPORARY TABLE ` ` (x INT)").name, " ");
}

#[test]
fn single_quotes_never_delimit_a_name() {
    for sql in [
        "CREATE TEMPORARY TABLE 'a' (x INT)",
        "CREATE TEMPORARY TABLE t ('x' INT)",
        "INSERT INTO 'k' SELECT a FROM s",
        "INSERT INTO k SELECT a AS 'b' FROM s",
        "INSERT INTO k SELECT a FROM 's'",
        "INSERT INTO k SELECT a FROM s AS 'x'",
    ] {
        match parse_script(sql) {
            Err(SqlError::Unsupported(_)) | Err(SqlError::Syntax { .. }) => {}
            other => panic!("{sql}: {other:?}"),
        }
    }
    for sql in [
        "CREATE TEMPORARY TABLE 'a' (x INT)",
        "INSERT INTO k SELECT a AS 'b' FROM s",
        "INSERT INTO 'k' SELECT a FROM s",
    ] {
        let what = unsupported(sql);
        assert!(what.contains("quoted with '"), "{sql}: {what}");
    }
    // A string is a literal in an expression, never a name: `'a'.b` is not a column.
    let what = bind_refusal("INSERT INTO k SELECT 'a'.b FROM s");
    assert!(!what.is_empty(), "{what}");
}

#[test]
fn reserved_words_need_quotes_to_be_names() {
    for word in [
        "select",
        "FROM",
        "Table",
        "value",
        "user",
        "date",
        "count",
        "out",
        "straight_join",
        "sql_calc_found_rows",
        "distinctrow",
    ] {
        let what = unsupported(&format!("CREATE TEMPORARY TABLE {word} (x INT)"));
        assert!(what.contains("reserved"), "{word}: {what}");
        let what = unsupported(&format!("CREATE TEMPORARY TABLE t ({word} INT)"));
        assert!(what.contains("reserved"), "{word}: {what}");
        let what = unsupported(&format!("INSERT INTO k SELECT a AS {word} FROM s"));
        assert!(what.contains("reserved"), "{word}: {what}");
        // Quoted, the same word is a name.
        let table = create(&format!("CREATE TEMPORARY TABLE `{word}` (\"{word}\" INT)"));
        assert_eq!(table.name, word);
        assert_eq!(table.columns[0].name, word);
    }
    // Words that are not reserved stay names.
    create("CREATE TEMPORARY TABLE name (label INT, path INT, id INT, amount INT, title INT)");
}

#[test]
fn dialect_select_modifiers_are_not_columns() {
    for sql in [
        "INSERT INTO k SELECT STRAIGHT_JOIN a FROM s",
        "INSERT INTO k SELECT SQL_NO_CACHE a FROM s",
        "INSERT INTO k SELECT HIGH_PRIORITY a FROM s",
    ] {
        let what = bind_refusal(sql);
        assert!(what.contains("reserved"), "{sql}: {what}");
    }
}

#[test]
fn a_large_table_is_checked_in_linear_time() {
    let columns: Vec<String> = (0..40_000).map(|i| format!("c{i} INT")).collect();
    let started = std::time::Instant::now();
    let table = create(&format!(
        "CREATE TEMPORARY TABLE t ({})",
        columns.join(", ")
    ));
    assert_eq!(table.columns.len(), 40_000);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    let mut repeated = columns;
    repeated.push("c39999 INT".into());
    let error = parse_script(&format!(
        "CREATE TEMPORARY TABLE t ({})",
        repeated.join(", ")
    ))
    .unwrap_err();
    assert!(matches!(error, SqlError::DuplicateColumn { ref column, .. } if column == "c39999"));
}
