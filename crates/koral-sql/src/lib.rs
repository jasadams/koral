#![forbid(unsafe_code)]
use koral_aggregate_api::{Bound, Registry};
use koral_plan::{Argument, Plan, Projection};
use koral_types::{Column, Result};
use sqlparser::{ast::*, dialect::GenericDialect, parser::Parser};

fn ident(i: &Ident) -> String {
    if i.quote_style.is_some() {
        i.value.clone()
    } else {
        i.value.to_lowercase()
    }
}
fn object(name: &ObjectName) -> Result<String> {
    if name.0.len() != 1 {
        return Err("qualified object names unsupported".into());
    }
    let ObjectNamePart::Identifier(i) = &name.0[0];
    Ok(ident(i))
}
fn query(sql: &str) -> Result<Box<Query>> {
    let mut statements = Parser::parse_sql(&GenericDialect {}, sql)?;
    if statements.len() != 1 {
        return Err("exactly one SELECT required".into());
    }
    match statements.remove(0) {
        Statement::Query(q) => Ok(q),
        _ => Err("SELECT required".into()),
    }
}
fn column(e: &Expr, schema: &[Column], qualifier: &str) -> Result<usize> {
    let name = match e {
        Expr::Identifier(i) => ident(i),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 && ident(&parts[0]) == qualifier => {
            ident(&parts[1])
        }
        _ => return Err("direct bound column required".into()),
    };
    schema
        .iter()
        .position(|c| c.name == name)
        .ok_or_else(|| format!("unknown column {name}").into())
}
pub struct Compiled {
    pub plan: Plan,
    pub bindings: Vec<Bound>,
}
/// Structural allowlist: after extracting supported fields, compare the entire
/// AST to a minimal template. Newly added AST fields cannot silently slip through.
pub fn compile(
    sql: &str,
    relation: &str,
    schema: &[Column],
    registry: &Registry,
) -> Result<Compiled> {
    if sql.len() > 65536 {
        return Err("SQL byte bound exceeded".into());
    }
    let q = query(sql)?;
    let SetExpr::Select(select) = q.body.as_ref() else {
        return Err("simple SELECT required".into());
    };
    let mut template = query("SELECT x FROM input GROUP BY x")?;
    template.body = q.body.clone();
    if template != q {
        return Err("unsupported query clause".into());
    }
    let mut template = query("SELECT x FROM input GROUP BY x")?;
    let SetExpr::Select(base) = template.body.as_mut() else {
        unreachable!()
    };
    base.projection = select.projection.clone();
    base.from = select.from.clone();
    base.group_by = select.group_by.clone();
    if base != select {
        return Err("unsupported SELECT clause".into());
    }
    if select.from.len() != 1 || !select.from[0].joins.is_empty() {
        return Err("one input without joins required".into());
    }
    let table = &select.from[0].relation;
    let TableFactor::Table { name, alias, .. } = table else {
        return Err("named input required".into());
    };
    if object(name)? != relation {
        return Err("unknown input relation".into());
    }
    let mut table_base = base.from[0].relation.clone();
    // Start from a fresh minimal table, not the copied user AST.
    let fresh = query("SELECT x FROM input GROUP BY x")?;
    if let SetExpr::Select(s) = fresh.body.as_ref() {
        table_base = s.from[0].relation.clone();
    }
    if let TableFactor::Table {
        name: n, alias: a, ..
    } = &mut table_base
    {
        *n = name.clone();
        *a = alias.clone();
    }
    if &table_base != table || alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
        return Err("unsupported input modifier".into());
    }
    let qualifier = alias
        .as_ref()
        .map(|a| ident(&a.name))
        .unwrap_or_else(|| relation.into());
    let GroupByExpr::Expressions(expressions, modifiers) = &select.group_by else {
        return Err("explicit grouped columns required".into());
    };
    if expressions.is_empty() || !modifiers.is_empty() || expressions.len() > 128 {
        return Err("unsupported GROUP BY".into());
    }
    let groups = expressions
        .iter()
        .map(|e| column(e, schema, &qualifier))
        .collect::<Result<Vec<_>>>()?;
    if groups
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
        .len()
        != groups.len()
    {
        return Err("duplicate grouping column".into());
    }
    if select.projection.len() > 128 {
        return Err("projection bound exceeded".into());
    }
    let mut projection = Vec::new();
    let mut output = Vec::new();
    let mut bindings = Vec::new();
    for (position, item) in select.projection.iter().enumerate() {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(ident(alias))),
            _ => return Err("unsupported projection".into()),
        };
        if let Expr::Function(f) = expr {
            if f.uses_odbc_syntax
                || f.parameters != FunctionArguments::None
                || f.filter.is_some()
                || f.null_treatment.is_some()
                || f.over.is_some()
                || !f.within_group.is_empty()
            {
                return Err("unsupported aggregate modifier".into());
            }
            let FunctionArguments::List(args) = &f.args else {
                return Err("one aggregate argument required".into());
            };
            if args.duplicate_treatment.is_some()
                || !args.clauses.is_empty()
                || args.args.len() != 1
            {
                return Err("unsupported aggregate arguments".into());
            }
            let argument = match &args.args[0] {
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => Argument::Star,
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                    Argument::Column(column(e, schema, &qualifier)?)
                }
                _ => return Err("unsupported aggregate argument".into()),
            };
            let c = match argument {
                Argument::Column(i) => Some(&schema[i]),
                Argument::Star => None,
            };
            let mut bound = registry.bind(&object(&f.name)?, argument, c)?;
            bound.plan.output.name = alias.unwrap_or_else(|| format!("aggregate_{position}"));
            output.push(bound.plan.output.clone());
            projection.push(Projection::Aggregate(bindings.len()));
            bindings.push(bound);
        } else {
            let i = column(expr, schema, &qualifier)?;
            let group = groups
                .iter()
                .position(|g| *g == i)
                .ok_or("projection column is not grouped")?;
            let mut c = schema[i].clone();
            if let Some(a) = alias {
                c.name = a;
            }
            output.push(c);
            projection.push(Projection::Group(group));
        }
    }
    if bindings.is_empty() {
        return Err("at least one aggregate required".into());
    }
    if output
        .iter()
        .map(|c| &c.name)
        .collect::<std::collections::BTreeSet<_>>()
        .len()
        != output.len()
    {
        return Err("duplicate output column".into());
    }
    let plan = Plan {
        input: relation.into(),
        schema: schema.to_vec(),
        groups,
        aggregates: bindings.iter().map(|b| b.plan.clone()).collect(),
        projection,
        output,
    };
    Ok(Compiled { plan, bindings })
}

#[cfg(test)]
mod tests {
    use super::*;
    use koral_aggregate_api::{Definition, Kernel};
    use koral_types::{Kind, Value};
    use std::sync::Arc;
    struct Extension;
    impl Definition for Extension {
        fn name(&self) -> &str {
            "extension"
        }
        fn bind(&self, argument: Argument, _: Option<&Column>) -> Result<Bound> {
            Ok(Bound {
                plan: koral_plan::Aggregate {
                    component: "test:extension".into(),
                    layout: 1,
                    argument,
                    output: Column {
                        name: String::new(),
                        kind: Kind::BigInt,
                        nullable: false,
                    },
                },
                kernel: Arc::new(Self),
            })
        }
    }
    impl Kernel for Extension {
        fn initial(&self) -> Vec<u8> {
            vec![0]
        }
        fn apply(&self, state: &[u8], _: &Value) -> Result<Vec<u8>> {
            Ok(state.to_vec())
        }
        fn value(&self, _: &[u8]) -> Result<Value> {
            Ok(Value::BigInt(0))
        }
        fn state_bound(&self) -> usize {
            1
        }
    }
    #[test]
    fn ast_allowlist_and_bound_identifiers() {
        let mut r = Registry::default();
        r.register(Arc::new(Extension)).unwrap();
        let schema = vec![Column {
            name: "category".into(),
            kind: Kind::Varchar,
            nullable: true,
        }];
        let c = compile(
            "SELECT t.category AS label, EXTENSION(*) AS n FROM input t GROUP BY t.category",
            "input",
            &schema,
            &r,
        )
        .unwrap();
        assert_eq!(c.plan.output[0].name, "label");
        for sql in [
            "SELECT extension(*) FROM input",
            "SELECT category, extension(*) FROM input GROUP BY category LIMIT 1",
            "SELECT category, extension(DISTINCT category) FROM input GROUP BY category",
            "SELECT category, extension(*) OVER () FROM input GROUP BY category",
            "SELECT category, extension(*) FILTER (WHERE true) FROM input GROUP BY category",
            "SELECT category, extension(*) FROM input GROUP BY category HAVING true",
            "SELECT category, extension(*) FROM input GROUP BY category ORDER BY category",
            "SELECT \"Category\", extension(*) FROM input GROUP BY \"Category\"",
            "SELECT category, extension(*) FROM input t GROUP BY input.category",
        ] {
            assert!(compile(sql, "input", &schema, &r).is_err(), "{sql}");
        }
    }
}
