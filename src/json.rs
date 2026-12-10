//! SQL/JSON: `JSON_VALUE(json, path)` and `JSON_QUERY(json, path)`, as in Flink with
//! their default behaviour.
//!
//! - `JSON_VALUE` returns the scalar at `path` as a STRING: a JSON string's text, a
//!   number's or boolean's JSON text. It is NULL when the path finds nothing, a JSON
//!   null, an object or an array, or when the input is not JSON (`NULL ON EMPTY`,
//!   `NULL ON ERROR`).
//! - `JSON_QUERY` returns the object or array at `path` as JSON text. It is NULL when
//!   the path finds nothing or a scalar, or when the input is not JSON (`WITHOUT ARRAY
//!   WRAPPER`, `NULL ON EMPTY`, `NULL ON ERROR`). Object keys keep their order.
//!
//! Paths are lax mode: `$` followed by member accessors (`.name`, `."name"`,
//! `['name']`) and array elements (`[0]`). Wildcards, filters, `last` and `strict`
//! mode are refused, as are the `RETURNING` and `ON EMPTY`/`ON ERROR` clauses; cast
//! the result to get another type.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use serde_json::Value;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    Member(String),
    Element(usize),
}

/// Parse a lax-mode JSON path of member and element accessors.
fn parse_path(path: &str) -> std::result::Result<Vec<Step>, String> {
    let refuse = |why: &str| Err(format!("JSON path '{path}': {why}"));
    let mut rest = path.trim();
    if let Some(r) = rest.strip_prefix("lax ") {
        rest = r.trim_start();
    } else if rest.starts_with("strict ") {
        return refuse("strict mode is not supported");
    }
    let Some(mut rest) = rest.strip_prefix('$') else {
        return refuse("a path starts with $");
    };
    let mut steps = Vec::new();
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix(".\"") {
            let Some(end) = r.find('"') else {
                return refuse("unterminated quoted name");
            };
            steps.push(Step::Member(r[..end].to_string()));
            rest = &r[end + 1..];
        } else if let Some(r) = rest.strip_prefix('.') {
            let end = r
                .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
                .unwrap_or(r.len());
            if end == 0 {
                return refuse("expected a member name after '.' (wildcards are not supported)");
            }
            steps.push(Step::Member(r[..end].to_string()));
            rest = &r[end..];
        } else if let Some(r) = rest.strip_prefix('[') {
            let Some(end) = r.find(']') else {
                return refuse("unterminated '['");
            };
            let inside = r[..end].trim();
            let quoted = inside
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
                .or_else(|| inside.strip_prefix('"').and_then(|s| s.strip_suffix('"')));
            match (quoted, inside.parse::<usize>()) {
                (Some(name), _) => steps.push(Step::Member(name.to_string())),
                (None, Ok(index)) => steps.push(Step::Element(index)),
                (None, Err(_)) => return refuse("only [index] and ['name'] are supported in brackets"),
            }
            rest = &r[end + 1..];
        } else {
            return refuse("expected '.' or '['");
        }
    }
    Ok(steps)
}

/// The item at `path`, if there is exactly one.
fn find<'a>(value: &'a Value, path: &[Step]) -> Option<&'a Value> {
    path.iter().try_fold(value, |v, step| match step {
        Step::Member(name) => v.as_object()?.get(name),
        Step::Element(i) => v.as_array()?.get(*i),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Value,
    Query,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonFunction {
    kind: Kind,
    signature: Signature,
}

impl JsonFunction {
    fn apply(&self, json: &str, path: &[Step]) -> Option<String> {
        let parsed: Value = serde_json::from_str(json).ok()?;
        let item = find(&parsed, path)?;
        match (self.kind, item) {
            (Kind::Value, Value::String(s)) => Some(s.clone()),
            (Kind::Value, Value::Number(_) | Value::Bool(_)) => Some(item.to_string()),
            (Kind::Query, Value::Object(_) | Value::Array(_)) => Some(item.to_string()),
            _ => None,
        }
    }
}

impl ScalarUDFImpl for JsonFunction {
    fn name(&self) -> &str {
        match self.kind {
            Kind::Value => "json_value",
            Kind::Query => "json_query",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let json = cast(&arrays[0], &DataType::Utf8)?;
        let paths = cast(&arrays[1], &DataType::Utf8)?;
        let (json, paths) = (json.as_string::<i32>(), paths.as_string::<i32>());
        let mut parsed: Option<(String, Vec<Step>)> = None;
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            if json.is_null(row) || paths.is_null(row) {
                out.push(None);
                continue;
            }
            let path = paths.value(row);
            if parsed.as_ref().is_none_or(|(p, _)| p != path) {
                match parse_path(path) {
                    Ok(steps) => parsed = Some((path.to_string(), steps)),
                    Err(e) => return exec_err!("{}: {e}", self.name().to_uppercase()),
                }
            }
            out.push(self.apply(json.value(row), &parsed.as_ref().unwrap().1));
        }
        let array: ArrayRef = Arc::new(StringArray::from(out));
        Ok(match &args.args[..] {
            [ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)] => {
                ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?)
            }
            _ => ColumnarValue::Array(array),
        })
    }
}

/// Refuse a constant path in `expr` that is not supported, when the job is planned
/// rather than when the first row arrives.
pub fn check(expr: &Expr) -> anyhow::Result<()> {
    let mut refused = None;
    expr.apply(|e| {
        if let Expr::ScalarFunction(f) = e
            && matches!(f.func.name(), "json_value" | "json_query")
            && let Some(Expr::Literal(path, _)) = f.args.get(1)
            && let Some(Some(path)) = path.try_as_str()
            && let Err(why) = parse_path(path)
        {
            refused = Some(format!("{}: {why}", f.func.name().to_uppercase()));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    match refused {
        Some(why) => anyhow::bail!(why),
        None => Ok(()),
    }
}

pub fn register(context: &SessionContext) {
    for kind in [Kind::Value, Kind::Query] {
        context.register_udf(ScalarUDF::from(JsonFunction {
            kind,
            signature: Signature::string(2, Volatility::Immutable),
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_parse_or_are_refused() {
        use Step::*;
        assert_eq!(
            parse_path("$.a.b_1[2]['c d'].\"e.f\""),
            Ok(vec![
                Member("a".into()),
                Member("b_1".into()),
                Element(2),
                Member("c d".into()),
                Member("e.f".into())
            ])
        );
        assert_eq!(parse_path("lax $"), Ok(vec![]));
        for bad in [
            "a.b",
            "$.*",
            "$[*]",
            "$.a[last]",
            "strict $.a",
            "$.a[?(@.x)]",
            "$..a",
            "$['a",
        ] {
            assert!(parse_path(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn values_and_queries() {
        let value = JsonFunction {
            kind: Kind::Value,
            signature: Signature::string(2, Volatility::Immutable),
        };
        let query = JsonFunction {
            kind: Kind::Query,
            signature: Signature::string(2, Volatility::Immutable),
        };
        let doc = r#"{"s": "text", "n": 1.5, "b": true, "z": null, "o": {"y": 1, "x": [1, 2]}}"#;
        let at = |f: &JsonFunction, p: &str| f.apply(doc, &parse_path(p).unwrap());
        assert_eq!(at(&value, "$.s"), Some("text".into()));
        assert_eq!(at(&value, "$.n"), Some("1.5".into()));
        assert_eq!(at(&value, "$.b"), Some("true".into()));
        assert_eq!(at(&value, "$.z"), None);
        assert_eq!(at(&value, "$.o"), None);
        assert_eq!(at(&value, "$.missing"), None);
        assert_eq!(at(&value, "$.o.x[1]"), Some("2".into()));
        // Keys keep their order.
        assert_eq!(at(&query, "$.o"), Some(r#"{"y":1,"x":[1,2]}"#.into()));
        assert_eq!(at(&query, "$.o.x"), Some("[1,2]".into()));
        assert_eq!(at(&query, "$.s"), None);
        assert_eq!(value.apply("not json", &[]), None);
        // Numbers are kept exactly, and one out of f64's range does not spoil the document.
        let big = r#"{"o": {"n": 12345678901234567890123, "d": 0.10}, "x": 1e400, "y": 2}"#;
        assert_eq!(
            query.apply(big, &parse_path("$.o").unwrap()),
            Some(r#"{"n":12345678901234567890123,"d":0.10}"#.into())
        );
        assert_eq!(value.apply(big, &parse_path("$.y").unwrap()), Some("2".into()));
        assert_eq!(value.apply(big, &parse_path("$.x").unwrap()), Some("1e+400".into()));
    }
}
