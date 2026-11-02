use koral_aggregate_api::{Bound, Definition, Kernel, Registry};
use koral_aggregate_execution::Execution;
use koral_checkpoint::Capture;
use koral_operator_api::{Operator, Sink};
use koral_plan::{Aggregate, Argument};
use koral_state_api::State;
use koral_types::{Change, Column, Kind, Record, Result, Value};
use std::{collections::BTreeMap, path::Path, sync::Arc};
struct Independent;
impl Definition for Independent {
    fn name(&self) -> &str {
        "independent"
    }
    fn bind(&self, argument: Argument, _column: Option<&Column>) -> Result<Bound> {
        Ok(Bound {
            plan: Aggregate {
                component: "test:independent".into(),
                layout: 7,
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
impl Kernel for Independent {
    fn initial(&self) -> Vec<u8> {
        vec![0]
    }
    fn apply(&self, state: &[u8], _: &Value) -> Result<Vec<u8>> {
        Ok(vec![state[0].checked_add(2).ok_or("overflow")?])
    }
    fn value(&self, state: &[u8]) -> Result<Value> {
        Ok(Value::BigInt(state[0] as i64))
    }
    fn state_bound(&self) -> usize {
        1
    }
}
#[derive(Default)]
struct Reference(BTreeMap<Vec<u8>, Vec<u8>>);
impl Capture for Reference {
    fn capture(&mut self, _: &Path) -> Result<()> {
        Err("reference capture unused".into())
    }
}
impl State for Reference {
    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.0.get(k).cloned())
    }
    fn replace(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
        self.0.insert(k.into(), v.into());
        Ok(())
    }
}
#[derive(Default)]
struct Changes(Vec<u8>);
impl Sink for Changes {
    fn stage(&self, c: &Change) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(c)?)
    }
    fn write(&mut self, b: &[u8]) -> Result<()> {
        self.0.extend_from_slice(b);
        Ok(())
    }
    fn flush(&mut self) -> Result<(u64, String)> {
        Ok((self.0.len() as u64, String::new()))
    }
}
fn schema() -> Vec<Column> {
    vec![
        Column {
            name: "category".into(),
            kind: Kind::Varchar,
            nullable: true,
        },
        Column {
            name: "amount".into(),
            kind: Kind::BigInt,
            nullable: true,
        },
    ]
}
fn operator(sql: &str, registry: &Registry) -> koral_operator_group::Group {
    let c = koral_sql::compile(sql, "input", &schema(), registry).unwrap();
    let execution = Execution::new(c.plan.clone(), c.bindings, 65536).unwrap();
    koral_operator_group::Group {
        plan: c.plan,
        execution,
        key_limit: 16384,
    }
}
#[test]
fn independent_public_aggregate_registration_and_alias_projection() {
    let mut registry = Registry::default();
    registry.register(Arc::new(Independent)).unwrap();
    assert!(registry.register(Arc::new(Independent)).is_err());
    let op = operator(
        "SELECT independent(t.amount) AS custom, t.category AS label FROM input AS t GROUP BY t.category",
        &registry,
    );
    let mut state = Reference::default();
    let mut sink = Changes::default();
    op.accept(
        &mut state,
        &mut sink,
        &Record {
            start: 0,
            end: 1,
            values: vec![Value::Null, Value::Null],
        },
        "job",
        1,
    )
    .unwrap();
    let c: Change = serde_json::from_slice(&sink.0).unwrap();
    assert_eq!(c.new.unwrap(), vec![Value::BigInt(2), Value::Null]);
    assert_eq!(c.columns[0].name, "custom");
}
#[test]
fn same_operator_reference_and_rocks_with_atomic_multifunction_overflow() {
    let mut registry = Registry::default();
    koral_aggregates::register(&mut registry).unwrap();
    let op = operator(
        "SELECT category, COUNT(*), COUNT(amount), SUM(amount) FROM input GROUP BY category",
        &registry,
    );
    let root = std::path::PathBuf::from(format!(
        "/tmp/opencode/koral-contract-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("rocks");
    let mut rocks = koral_state_rocksdb::Rocks::open(&path, Default::default()).unwrap();
    let mut reference = Reference::default();
    let mut a = Changes::default();
    let mut b = Changes::default();
    for (i, value) in [
        Value::Null,
        Value::BigInt(-1),
        Value::BigInt(1),
        Value::BigInt(i64::MAX),
    ]
    .into_iter()
    .enumerate()
    {
        let record = Record {
            start: i as u64,
            end: i as u64 + 1,
            values: vec![Value::Varchar("x".into()), value],
        };
        op.accept(&mut reference, &mut a, &record, "job", i as u64 + 1)
            .unwrap();
        op.accept(&mut rocks, &mut b, &record, "job", i as u64 + 1)
            .unwrap();
    }
    assert_eq!(a.0, b.0);
    let before = reference.0.clone();
    let output = a.0.clone();
    let record = Record {
        start: 4,
        end: 5,
        values: vec![Value::Varchar("x".into()), Value::BigInt(1)],
    };
    assert!(
        op.accept(&mut reference, &mut a, &record, "job", 5)
            .is_err()
    );
    assert!(op.accept(&mut rocks, &mut b, &record, "job", 5).is_err());
    assert_eq!(before, reference.0);
    assert_eq!(a.0, output);
    assert_eq!(a.0, b.0);
    for (key, value) in &reference.0 {
        assert_eq!(rocks.get(key).unwrap().as_ref(), Some(value));
    }
    drop(rocks);
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn exact_identifier_and_composite_group_binding() {
    let mut r = Registry::default();
    koral_aggregates::register(&mut r).unwrap();
    assert!(
        koral_sql::compile(
            "SELECT CATEGORY, COUNT(*) FROM INPUT GROUP BY CATEGORY",
            "input",
            &schema(),
            &r
        )
        .is_ok()
    );
    assert!(
        koral_sql::compile(
            "SELECT \"Category\", COUNT(*) FROM input GROUP BY \"Category\"",
            "input",
            &schema(),
            &r
        )
        .is_err()
    );
    assert!(
        koral_sql::compile(
            "SELECT input.category, COUNT(*) FROM input t GROUP BY input.category",
            "input",
            &schema(),
            &r
        )
        .is_err()
    );
    assert!(
        koral_sql::compile(
            "SELECT category AS x, COUNT(*) FROM input GROUP BY x",
            "input",
            &schema(),
            &r
        )
        .is_err()
    );
    assert!(
        koral_sql::compile(
            "SELECT amount, category, COUNT(*) FROM input GROUP BY category, amount",
            "input",
            &schema(),
            &r
        )
        .is_ok()
    );
}

#[test]
fn runtime_sink_io_failure_stops_before_progress_or_checkpoint_publication() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Input(Arc<AtomicUsize>);
    impl koral_operator_api::Source for Input {
        fn next(&mut self) -> Result<Option<Record>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Some(Record {
                start: 0,
                end: 1,
                values: vec![Value::Null, Value::Null],
            }))
        }
        fn seek(&mut self, _: u64) -> Result<()> {
            Ok(())
        }
        fn verify(&mut self) -> Result<()> {
            Ok(())
        }
    }
    struct FailedSink;
    impl Sink for FailedSink {
        fn stage(&self, c: &Change) -> Result<Vec<u8>> {
            Ok(serde_json::to_vec(c)?)
        }
        fn write(&mut self, _: &[u8]) -> Result<()> {
            Err("injected sink I/O failure after state commit".into())
        }
        fn flush(&mut self) -> Result<(u64, String)> {
            panic!("poisoned attempt must not flush/checkpoint")
        }
    }
    struct Unpublished;
    impl koral_checkpoint::Storage for Unpublished {
        fn capture_path(&self, _: &str) -> std::path::PathBuf {
            panic!("poisoned attempt must not capture")
        }
        fn publish(&mut self, _: &koral_checkpoint::Frontier) -> Result<()> {
            panic!("poisoned attempt must not publish")
        }
    }
    let mut registry = Registry::default();
    koral_aggregates::register(&mut registry).unwrap();
    let op = operator(
        "SELECT category, COUNT(*), SUM(amount) FROM input GROUP BY category",
        &registry,
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let source = Input(calls.clone());
    let sink = FailedSink;
    let state = Reference::default();
    let storage = Unpublished;
    let frontier = koral_checkpoint::Frontier {
        version: 1,
        job: "job".into(),
        fingerprint: "plan".into(),
        generation: 1,
        checkpoint: "initial".into(),
        offset: 0,
        sequence: 0,
        output_len: 0,
        output_digest: String::new(),
        completed: false,
    };
    let mut runner = koral_runtime::Runner::new(
        Box::new(source),
        Box::new(sink),
        Box::new(state),
        Box::new(op),
        Box::new(storage),
        1,
    );
    assert!(runner.run(frontier).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
