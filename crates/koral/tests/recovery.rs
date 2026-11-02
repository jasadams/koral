use koral::Job;
use koral_checkpoint::Frontier;
use koral_connector_api::FileBinding;
use koral_state_rocksdb::Budget;
use koral_types::{Column, Kind, Limits};
use std::{
    fs,
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Fixture {
    root: PathBuf,
    job: Job,
    config: PathBuf,
}
impl Fixture {
    fn new(input: &str) -> Self {
        let root = PathBuf::from("/tmp/opencode").join(format!(
            "koral-recovery-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("input.ndjson"), input).unwrap();
        let job=Job{sql:"SELECT category, COUNT(*) AS rows, COUNT(amount) AS present, SUM(amount) AS total FROM input GROUP BY category".into(),files:FileBinding{input:root.join("input.ndjson"),output:root.join("changes.ndjson"),relation:"input".into(),schema:vec![Column{name:"category".into(),kind:Kind::Varchar,nullable:true},Column{name:"amount".into(),kind:Kind::BigInt,nullable:true}]},directory:root.join("job"),limits:Limits::default(),backend:Budget::default(),checkpoint_every:2};
        let config = root.join("config.json");
        let f = Self { root, job, config };
        f.save();
        f
    }
    fn save(&self) {
        fs::write(&self.config, serde_json::to_vec(&self.job).unwrap()).unwrap();
    }
    fn command(&self) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_koral"));
        c.arg(&self.config)
            .env_remove("KORAL_PAUSE")
            .env_remove("KORAL_PUBLICATION_ERROR");
        c
    }
    fn run(&self) -> Output {
        self.command().output().unwrap()
    }
    fn success(&self) {
        let o = self.run();
        assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    }
    fn pause(&self, point: &str) -> Paused {
        let release = self.job.directory.join("fault-release");
        if release.exists() {
            fs::remove_file(release).unwrap();
        }
        let ready = self.job.directory.join("fault-ready");
        if ready.exists() {
            fs::remove_file(&ready).unwrap();
        }
        let child = self
            .command()
            .env("KORAL_PAUSE", point)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut paused = Paused(child);
        let deadline = Instant::now() + Duration::from_secs(60);
        while !ready.exists() {
            if let Some(status) = paused.0.try_wait().unwrap() {
                let output = paused
                    .0
                    .stderr
                    .take()
                    .map(|mut e| {
                        use std::io::Read;
                        let mut s = String::new();
                        e.read_to_string(&mut s).unwrap();
                        s
                    })
                    .unwrap_or_default();
                panic!("child exited {status}: {output}");
            }
            assert!(Instant::now() < deadline, "fault point {point} not reached");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(fs::read_to_string(ready).unwrap(), point);
        paused
    }
    fn frontier(&self) -> Frontier {
        serde_json::from_slice(&fs::read(self.job.directory.join("frontier.json")).unwrap())
            .unwrap()
    }
    fn reset(&self, frontier: &Frontier) {
        fs::write(
            self.job.directory.join("frontier.json"),
            serde_json::to_vec(frontier).unwrap(),
        )
        .unwrap();
    }
    fn bytes(&self) -> Vec<u8> {
        fs::read(&self.job.files.output).unwrap()
    }
    fn remove_abandoned_work(&self) {
        for entry in fs::read_dir(&self.job.directory).unwrap() {
            let entry = entry.unwrap();
            if entry.file_name().to_string_lossy().starts_with("work-") {
                fs::remove_dir_all(entry.path()).unwrap();
            }
        }
    }
}

#[test]
fn process_review_output_replacement_before_open_cannot_truncate_foreign_file() {
    let f = Fixture::new(INPUT);
    f.pause("published:0").sigkill();
    let initial = f.frontier();
    f.success();
    f.reset(&initial);
    let mut child = f.pause("before-output-open:0");
    fs::rename(&f.job.files.output, f.root.join("owned-output")).unwrap();
    let victim = b"foreign replacement with matching empty committed prefix";
    fs::write(&f.job.files.output, victim).unwrap();
    fs::write(f.job.directory.join("fault-release"), b"release").unwrap();
    let status = child.0.wait().unwrap();
    assert!(
        !status.success(),
        "replacement must fail descriptor identity validation"
    );
    assert_eq!(f.bytes(), victim);
}
#[test]
fn process_review_input_and_output_hardlinks_are_rejected() {
    let f = Fixture::new(INPUT);
    fs::hard_link(&f.job.files.input, f.root.join("foreign-input-alias")).unwrap();
    assert!(!f.run().status.success(), "hardlinked input accepted");
    let f = Fixture::new(INPUT);
    f.pause("published:0").sigkill();
    let initial = f.frontier();
    f.success();
    f.reset(&initial);
    let alias = f.root.join("foreign-output-alias");
    fs::hard_link(&f.job.files.output, &alias).unwrap();
    let before = fs::read(&alias).unwrap();
    assert!(!f.run().status.success(), "hardlinked output accepted");
    assert_eq!(fs::read(alias).unwrap(), before);
}
#[test]
fn process_review_pending_metadata_links_never_modify_foreign_victims() {
    let mut failures = Vec::new();
    for name in ["identity.json.pending", "frontier.pending"] {
        for symlink in [false, true] {
            let f = Fixture::new(INPUT);
            f.pause("published:0").sigkill();
            let initial = f.frontier();
            f.success();
            f.reset(&initial);
            let victim = f.root.join("foreign-victim");
            fs::write(&victim, b"foreign bytes").unwrap();
            let pending = f.job.directory.join(name);
            if symlink {
                std::os::unix::fs::symlink(&victim, &pending).unwrap();
            } else {
                fs::hard_link(&victim, &pending).unwrap();
            }
            let o = f.run();
            if o.status.success() || fs::read(&victim).unwrap() != b"foreign bytes" {
                failures.push((name, symlink));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "unsafe pending metadata links: {failures:?}"
    );
}

#[test]
fn process_full_independent_composite_null_change_oracle_before_and_after_sigkill() {
    use koral_types::{
        Change,
        Value::{BigInt, Null, Varchar},
    };
    let lines = [
        r#"{"category":null,"bucket":"","amount":null}"#,
        r#"{"category":"","bucket":null,"amount":-2}"#,
        r#"{"category":"a|b","bucket":"c","amount":5}"#,
        r#"{"category":"a","bucket":"b|c","amount":0}"#,
        r#"{"category":null,"bucket":"","amount":4}"#,
        r#"{"category":"","bucket":null,"amount":2}"#,
        r#"{"category":"a|b","bucket":"c","amount":null}"#,
        r#"{"category":"λ","bucket":"","amount":0}"#,
    ];
    let mut f = Fixture::new(&(lines.join("\n") + "\n"));
    f.job.files.schema.insert(
        1,
        Column {
            name: "bucket".into(),
            kind: Kind::Varchar,
            nullable: true,
        },
    );
    f.job.sql="SELECT SUM(amount) AS total, bucket AS b, COUNT(amount) AS present, category AS c, COUNT(*) AS rows FROM input GROUP BY category, bucket".into();
    f.job.checkpoint_every = 4;
    f.save();
    f.pause("published:0").sigkill();
    let initial = f.frontier();
    // Literal versioned physical keys, not the engine codec or an encoded oracle.
    let keys = [
        vec![1, 0, 0, 0, 2, 0, 2, 0, 0, 0, 0],
        vec![1, 0, 0, 0, 2, 2, 0, 0, 0, 0, 0],
        vec![1, 0, 0, 0, 2, 2, 0, 0, 0, 3, 97, 124, 98, 2, 0, 0, 0, 1, 99],
        vec![1, 0, 0, 0, 2, 2, 0, 0, 0, 1, 97, 2, 0, 0, 0, 3, 98, 124, 99],
        vec![1, 0, 0, 0, 2, 2, 0, 0, 0, 2, 206, 187, 2, 0, 0, 0, 0],
    ];
    let a = vec![Null, Varchar("".into()), BigInt(0), Null, BigInt(1)];
    let b = vec![BigInt(-2), Null, BigInt(1), Varchar("".into()), BigInt(1)];
    let c = vec![
        BigInt(5),
        Varchar("c".into()),
        BigInt(1),
        Varchar("a|b".into()),
        BigInt(1),
    ];
    let d = vec![
        BigInt(0),
        Varchar("b|c".into()),
        BigInt(1),
        Varchar("a".into()),
        BigInt(1),
    ];
    let rows = vec![
        (0, None, a.clone()),
        (1, None, b.clone()),
        (2, None, c.clone()),
        (3, None, d),
        (
            0,
            Some(a),
            vec![BigInt(4), Varchar("".into()), BigInt(1), Null, BigInt(2)],
        ),
        (
            1,
            Some(b),
            vec![BigInt(0), Null, BigInt(2), Varchar("".into()), BigInt(2)],
        ),
        (
            2,
            Some(c),
            vec![
                BigInt(5),
                Varchar("c".into()),
                BigInt(1),
                Varchar("a|b".into()),
                BigInt(2),
            ],
        ),
        (
            4,
            None,
            vec![
                BigInt(0),
                Varchar("".into()),
                BigInt(1),
                Varchar("λ".into()),
                BigInt(1),
            ],
        ),
    ];
    let columns = vec![
        Column {
            name: "total".into(),
            kind: Kind::BigInt,
            nullable: true,
        },
        Column {
            name: "b".into(),
            kind: Kind::Varchar,
            nullable: true,
        },
        Column {
            name: "present".into(),
            kind: Kind::BigInt,
            nullable: false,
        },
        Column {
            name: "c".into(),
            kind: Kind::Varchar,
            nullable: true,
        },
        Column {
            name: "rows".into(),
            kind: Kind::BigInt,
            nullable: false,
        },
    ];
    let mut expected = Vec::new();
    let mut offset = 0;
    for (i, (key, old, new)) in rows.into_iter().enumerate() {
        let change = Change {
            version: 1,
            id: format!("{}:operator-group-v1:{offset}", initial.job),
            sequence: i as u64 + 1,
            key: keys[key].clone(),
            columns: columns.clone(),
            old,
            new: Some(new),
        };
        serde_json::to_writer(&mut expected, &change).unwrap();
        expected.push(b'\n');
        offset += lines[i].len() + 1;
    }
    f.success();
    assert_eq!(
        f.bytes(),
        expected,
        "uninterrupted output versus hand-specified oracle"
    );
    for point in ["before-publication:4", "published:4", "accepted:5"] {
        f.reset(&initial);
        f.pause(point).sigkill();
        f.remove_abandoned_work();
        f.success();
        assert_eq!(
            f.bytes(),
            expected,
            "recovered output versus oracle at {point}"
        );
    }
}

#[test]
fn process_differing_group_cardinality_uses_same_bounded_native_owner() {
    for cardinality in [1usize, 513] {
        let input = (0..cardinality)
            .map(|i| {
                format!(
                    "{{\"category\":\"key-{i}\",\"amount\":{}}}\n",
                    i as i64 - 256
                )
            })
            .collect::<String>();
        let mut f = Fixture::new(&input);
        f.job.checkpoint_every = 257;
        f.save();
        f.success();
        let bytes = f.bytes();
        let changes = bytes
            .split(|b| *b == b'\n')
            .filter(|r| !r.is_empty())
            .map(|r| serde_json::from_slice::<koral_types::Change>(r).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(changes.len(), cardinality);
        for (i, change) in changes.iter().enumerate() {
            assert!(change.old.is_none());
            assert_eq!(
                change.new.as_ref().unwrap(),
                &vec![
                    koral_types::Value::Varchar(format!("key-{i}")),
                    koral_types::Value::BigInt(1),
                    koral_types::Value::BigInt(1),
                    koral_types::Value::BigInt(i as i64 - 256)
                ]
            );
        }
        f.success();
        assert_eq!(f.bytes(), bytes);
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
struct Paused(Child);
impl Paused {
    fn sigkill(mut self) {
        self.0.kill().unwrap();
        let status = self.0.wait().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9));
    }
}
impl Drop for Paused {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
const INPUT: &str = "{\"category\":null,\"amount\":null}\n{\"category\":\"\",\"amount\":-3}\n{\"category\":\"λ\",\"amount\":0}\n{\"category\":\"\",\"amount\":3}\n{\"category\":null,\"amount\":4}";

#[test]
fn process_sigkill_recovery_replays_exact_bytes_from_only_published_frontier() {
    for point in ["before-publication:2", "published:2", "accepted:3"] {
        let f = Fixture::new(INPUT);
        f.pause("published:0").sigkill();
        let initial = f.frontier();
        f.success();
        let baseline = f.bytes();
        f.reset(&initial);
        f.pause(point).sigkill();
        f.remove_abandoned_work();
        f.success();
        assert_eq!(f.bytes(), baseline, "{point}");
        let completed = f.frontier();
        assert!(completed.completed);
        f.success();
        assert_eq!(f.bytes(), baseline);
        let rows = baseline
            .split(|b| *b == b'\n')
            .filter(|r| !r.is_empty())
            .map(|r| serde_json::from_slice::<koral_types::Change>(r).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 5);
        assert!(rows[0].old.is_none());
        assert_eq!(rows[0].new.as_ref().unwrap()[3], koral_types::Value::Null);
        assert_eq!(
            rows[3].new.as_ref().unwrap()[3],
            koral_types::Value::BigInt(0)
        );
    }
}
#[test]
fn process_lock_contention_and_attempt_generation_do_not_change_logical_bytes() {
    let f = Fixture::new(INPUT);
    let child = f.pause("published:0");
    let initial = f.frontier();
    let id: serde_json::Value =
        serde_json::from_slice(&fs::read(f.job.directory.join("identity.json")).unwrap()).unwrap();
    assert!(!f.run().status.success());
    child.sigkill();
    f.success();
    let baseline = f.bytes();
    f.reset(&initial);
    f.success();
    assert_eq!(baseline, f.bytes());
    let newer: serde_json::Value =
        serde_json::from_slice(&fs::read(f.job.directory.join("identity.json")).unwrap()).unwrap();
    assert!(newer["generation"].as_u64() > id["generation"].as_u64());
}
#[test]
fn crash_publication_io_failure_stops_attempt_and_selects_surviving_frontier() {
    for point in ["before-rename", "after-rename"] {
        let f = Fixture::new(INPUT);
        f.pause("published:0").sigkill();
        let initial = f.frontier();
        f.success();
        let baseline = f.bytes();
        f.reset(&initial);
        let o = f
            .command()
            .env("KORAL_PUBLICATION_ERROR", point)
            .output()
            .unwrap();
        assert!(!o.status.success());
        let selected = f.frontier();
        assert_eq!(
            selected.sequence,
            if point == "after-rename" { 2 } else { 0 }
        );
        f.success();
        assert_eq!(f.bytes(), baseline);
    }
}
#[test]
fn process_selected_snapshot_is_authority_and_corruption_never_falls_back() {
    for corrupt in ["missing", "manifest", "artifact"] {
        let f = Fixture::new(INPUT);
        f.success();
        let selected = f.frontier();
        let snapshot = f.job.directory.join(&selected.checkpoint);
        match corrupt {
            "missing" => fs::rename(&snapshot, f.root.join("removed-snapshot")).unwrap(),
            "manifest" => fs::write(snapshot.join("manifest.json"), b"{").unwrap(),
            _ => fs::write(snapshot.join("CURRENT"), b"corrupt").unwrap(),
        };
        let before = f.bytes();
        assert!(!f.run().status.success());
        assert_eq!(f.bytes(), before);
    }
}
#[test]
fn process_output_prefix_identity_and_input_fingerprints_are_validated_before_writes() {
    for corrupt in ["short", "replaced", "prefix", "input", "plan"] {
        let mut f = Fixture::new(INPUT);
        f.success();
        match corrupt {
            "short" => {
                fs::OpenOptions::new()
                    .write(true)
                    .open(&f.job.files.output)
                    .unwrap()
                    .set_len(1)
                    .unwrap();
            }
            "replaced" => {
                let bytes = f.bytes();
                fs::rename(&f.job.files.output, f.root.join("old-output")).unwrap();
                fs::write(&f.job.files.output, bytes).unwrap();
            }
            "prefix" => {
                use std::io::Write;
                fs::OpenOptions::new()
                    .write(true)
                    .open(&f.job.files.output)
                    .unwrap()
                    .write_all(b"X")
                    .unwrap();
            }
            "input" => {
                fs::write(&f.job.files.input, INPUT.replace(":4", ":5")).unwrap();
            }
            _ => {
                f.job.sql = f.job.sql.replace("SUM(amount)", "COUNT(amount)");
                f.save();
            }
        }
        let before = f.bytes();
        assert!(!f.run().status.success(), "{corrupt}");
        assert_eq!(f.bytes(), before, "{corrupt}");
    }
}
#[test]
fn process_rejects_sql_before_any_state_or_output_side_effect() {
    for sql in [
        "SELECT COUNT(*) FROM input",
        "SELECT category, COUNT(DISTINCT amount) FROM input GROUP BY category",
        "SELECT category, SUM(amount) FROM input GROUP BY category LIMIT 1",
        "SELECT category, SUM(amount) FILTER (WHERE amount>0) FROM input GROUP BY category",
        "SELECT category, COUNT(*) OVER () FROM input GROUP BY category",
        "SELECT category, SUM(amount+1) FROM input GROUP BY category",
        "SELECT category, COUNT(*) FROM input JOIN input b ON true GROUP BY category",
    ] {
        let mut f = Fixture::new(INPUT);
        f.job.sql = sql.into();
        f.save();
        assert!(!f.run().status.success(), "{sql}");
        assert!(!f.job.directory.exists());
        assert!(!f.job.files.output.exists());
    }
}
#[test]
fn process_exact_input_validation_and_empty_grouped_input() {
    let f = Fixture::new("");
    f.success();
    assert!(f.bytes().is_empty());
    assert!(f.frontier().completed);
    for row in [
        "{\"category\":\"x\"}",
        "{\"category\":\"x\",\"amount\":1,\"extra\":0}",
        "{\"category\":\"x\",\"amount\":1,\"amount\":2}",
        "{\"category\":\"x\",\"amount\":1.5}",
        "{\"category\":\"x\",\"amount\":9223372036854775808}",
        "{\"category\":\"x\",\"amount\":",
    ] {
        let f = Fixture::new(row);
        assert!(!f.run().status.success(), "{row}");
        assert!(f.bytes().is_empty());
        assert_eq!(f.frontier().sequence, 0);
    }
}
#[test]
fn process_overflow_refuses_entire_record_and_budgets_refuse_without_truncation() {
    let mut f = Fixture::new(
        "{\"category\":\"x\",\"amount\":9223372036854775807}\n{\"category\":\"x\",\"amount\":1}\n",
    );
    f.job.checkpoint_every = 1;
    f.save();
    assert!(!f.run().status.success());
    let bytes = f.bytes();
    assert_eq!(
        bytes
            .split(|b| *b == b'\n')
            .filter(|r| !r.is_empty())
            .count(),
        1
    );
    assert_eq!(f.frontier().sequence, 1);
    assert!(!f.run().status.success());
    assert_eq!(f.bytes(), bytes);
    for budget in ["record", "output", "key", "native"] {
        let mut f = Fixture::new(INPUT);
        match budget {
            "record" => f.job.limits.record_bytes = 8,
            "output" => f.job.limits.output_bytes = 8,
            "key" => f.job.limits.key_bytes = 1,
            _ => f.job.backend.request_bytes = 1,
        };
        f.save();
        assert!(!f.run().status.success());
        assert!(f.bytes().is_empty());
        assert_eq!(f.frontier().sequence, 0);
    }
}

#[test]
fn crash_interrupted_bootstrap_generation_and_unpublished_capture_states() {
    for point in ["generation:0", "output-owned:0", "captured:0"] {
        let f = Fixture::new(INPUT);
        f.pause(point).sigkill();
        f.success();
        assert!(f.frontier().completed);
    }
    let f = Fixture::new(INPUT);
    f.pause("output-created:0").sigkill();
    let before = f.bytes();
    assert!(!f.run().status.success());
    assert_eq!(before, f.bytes());
    let f = Fixture::new(INPUT);
    f.pause("published:0").sigkill();
    let incomplete = f.job.directory.join("c-unpublished");
    fs::create_dir(&incomplete).unwrap();
    fs::write(incomplete.join("manifest.json"), b"{").unwrap();
    fs::write(f.job.directory.join("frontier.pending"), b"{").unwrap();
    f.success();
    assert!(f.frontier().completed);
    fs::write(f.job.directory.join("frontier.json"), b"{").unwrap();
    let before = f.bytes();
    assert!(!f.run().status.success());
    assert_eq!(before, f.bytes());
}
