//! Durable job identity and exclusive local ownership.

use koral::{JobDirectory, OwnershipError};
use std::fs;
use std::sync::{Mutex, MutexGuard};

/// A test that spawns a process forks this one, and until the child execs it holds a copy of
/// every descriptor open at that moment, including another test's directory lock: that lock
/// would then appear held after its owner dropped it. Tests of this file therefore run one at
/// a time.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[test]
fn the_first_owner_creates_an_identity_and_later_owners_keep_it_and_advance_the_generation() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let first = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .identity();
    assert_eq!(first.generation, 1);
    assert_eq!(first.plan, 7);

    let second = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .identity();
    assert_eq!(second.job_id, first.job_id);
    assert_eq!(second.generation, 2);
}

#[test]
fn the_generation_is_durable_before_the_owner_does_anything_else() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let owner = JobDirectory::acquire(dir.path(), 7, None).unwrap();
    let text = fs::read_to_string(dir.path().join("identity")).unwrap();
    assert!(text.contains("generation=1\n"), "{text}");
    assert!(
        text.contains(&format!("id={:032x}\n", owner.identity().job_id)),
        "{text}"
    );
}

#[test]
fn a_directory_has_one_owner_at_a_time_and_dropping_releases_it() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let owner = JobDirectory::acquire(dir.path(), 7, None).unwrap();

    let refused = JobDirectory::acquire(dir.path(), 7, None).unwrap_err();
    assert!(matches!(refused, OwnershipError::Owned(_)), "{refused}");
    // A refused attempt changes nothing: it did not take a generation.
    assert!(
        fs::read_to_string(dir.path().join("identity"))
            .unwrap()
            .contains("generation=1\n")
    );

    drop(owner);
    assert_eq!(
        JobDirectory::acquire(dir.path(), 7, None)
            .unwrap()
            .identity()
            .generation,
        2
    );
}

#[test]
fn an_identity_that_does_not_parse_is_refused_and_left_alone() {
    let _serial = serial();
    for garbage in [
        "".to_owned(),
        "koral-job 2\nid=00000000000000000000000000000001\ngeneration=1\nplan=0000000000000007\n".to_owned(),
        "koral-job 1\nid=00000000000000000000000000000001\ngeneration=0\nplan=0000000000000007\n".to_owned(),
        "koral-job 1\nid=00000000000000000000000000000001\ngeneration=1\nplan=0000000000000007\nextra\n".to_owned(),
        "koral-job 1\nid=1\ngeneration=1\nplan=0000000000000007\n".to_owned(),
        "koral-job 1\nid=00000000000000000000000000000001\ngeneration=x\nplan=0000000000000007\n".to_owned(),
    ] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("identity"), &garbage).unwrap();
        let error = JobDirectory::acquire(dir.path(), 7, None).unwrap_err();
        assert!(matches!(error, OwnershipError::CorruptIdentity(_)), "{garbage:?}: {error}");
        assert_eq!(fs::read_to_string(dir.path().join("identity")).unwrap(), garbage);
    }
}

#[test]
fn a_crashed_writers_temporary_file_is_never_read_as_the_identity() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    JobDirectory::acquire(dir.path(), 7, None).unwrap();
    fs::write(dir.path().join("identity.tmp"), "torn").unwrap();

    let identity = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .identity();

    assert_eq!(identity.generation, 2);
    assert!(!dir.path().join("identity.tmp").exists());
}

/// A published checkpoint of generation `generation` of the job `job_id`, laid out as the
/// checkpoint storage lays it out.
fn checkpoint_of(dir: &std::path::Path, generation: u64, job_id: u128) -> std::path::PathBuf {
    let path = dir
        .join("checkpoints")
        .join(format!("gen-{generation}"))
        .join(koral_runtime::coordination::JobId::new(job_id).to_string())
        .join("chk-1");
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("_metadata"), b"m").unwrap();
    path
}

#[test]
fn a_restore_is_judged_against_the_plan_of_the_checkpoint_it_names() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let job = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .identity()
        .job_id;
    let old = checkpoint_of(dir.path(), 1, job);
    // A later run under another plan does not make the older checkpoint restorable by it.
    drop(JobDirectory::acquire(dir.path(), 8, None).unwrap());

    let refused = JobDirectory::acquire(dir.path(), 8, Some(&old)).unwrap_err();
    assert!(matches!(refused, OwnershipError::PlanChanged), "{refused}");
    assert!(
        fs::read_to_string(dir.path().join("identity"))
            .unwrap()
            .contains("generation=2\n"),
        "a refused restore takes no generation"
    );
    // The same checkpoint under its own plan is accepted, and a `file:` pointer is understood.
    let pointer = std::path::PathBuf::from(format!("file:{}", old.display()));
    assert!(JobDirectory::acquire(dir.path(), 7, Some(&pointer)).is_ok());
}

#[test]
fn a_checkpoint_outside_the_job_directory_cannot_be_judged_and_is_refused() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let job = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .identity()
        .job_id;
    // A checkpoint of another job, copied under this job's generation, is refused too.
    let other = checkpoint_of(dir.path(), 1, job ^ 1);

    for path in [
        elsewhere.path().to_owned(),
        dir.path().join("checkpoints").join("missing"),
        dir.path().join("checkpoints").join("gen-1"),
        other,
    ] {
        let refused = JobDirectory::acquire(dir.path(), 7, Some(&path)).unwrap_err();
        assert!(
            matches!(refused, OwnershipError::ForeignCheckpoint(_)),
            "{refused}"
        );
    }
}

#[test]
fn each_generation_records_its_plan_beside_its_checkpoints() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let owner = JobDirectory::acquire(dir.path(), 0xabc, None).unwrap();
    assert_eq!(
        fs::read_to_string(owner.checkpoint_directory().join("plan")).unwrap(),
        "0000000000000abc\n"
    );
}

#[test]
fn an_exhausted_generation_counter_is_refused() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("identity"),
        format!(
            "koral-job 1\nid=00000000000000000000000000000001\ngeneration={}\nplan=0000000000000007\n",
            u64::MAX
        ),
    )
    .unwrap();
    let error = JobDirectory::acquire(dir.path(), 7, None).unwrap_err();
    assert!(
        matches!(error, OwnershipError::GenerationExhausted),
        "{error}"
    );
}

#[test]
fn each_generation_has_its_own_checkpoint_directory() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let first = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .checkpoint_directory();
    let second = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .checkpoint_directory();
    assert_ne!(first, second);
    // The directory is resolved, so a symlinked temporary directory is compared resolved.
    let root = dir.path().canonicalize().unwrap();
    assert!(first.starts_with(&root) && second.starts_with(&root));
}

#[test]
fn a_checkpoint_without_published_metadata_or_a_plan_record_is_told_apart_from_a_foreign_one() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let job = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .identity()
        .job_id;

    let unpublished = checkpoint_of(dir.path(), 1, job);
    fs::remove_file(unpublished.join("_metadata")).unwrap();
    let refused = JobDirectory::acquire(dir.path(), 7, Some(&unpublished)).unwrap_err();
    assert!(
        matches!(refused, OwnershipError::NoCheckpoint(_)),
        "{refused}"
    );

    let published = checkpoint_of(dir.path(), 1, job);
    fs::remove_file(dir.path().join("checkpoints").join("gen-1").join("plan")).unwrap();
    let refused = JobDirectory::acquire(dir.path(), 7, Some(&published)).unwrap_err();
    assert!(
        matches!(refused, OwnershipError::MissingPlanRecord(_)),
        "{refused}"
    );
}

#[test]
fn the_latest_checkpoint_is_the_highest_published_id_of_the_highest_generation() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(JobDirectory::latest_checkpoint(dir.path()).unwrap(), None);
    let make = |generation: u64, id: u64, published: bool| {
        let path = dir
            .path()
            .join("checkpoints")
            .join(format!("gen-{generation}"))
            .join("job")
            .join(format!("chk-{id}"));
        fs::create_dir_all(&path).unwrap();
        if published {
            fs::write(path.join("_metadata"), b"m").unwrap();
        }
        path
    };
    make(1, 9, true);
    let expected = make(2, 3, true);
    make(2, 4, false);
    assert_eq!(
        JobDirectory::latest_checkpoint(dir.path()).unwrap(),
        Some(expected)
    );
}

const LOCK_CHILD: &str = "KORAL_LOCK_CHILD_DIR";

/// Holds the directory in a separate process until its stdin closes.
#[test]
fn child_holds_the_directory() {
    use std::io::{Read, Write};
    let Some(dir) = std::env::var_os(LOCK_CHILD) else {
        return;
    };
    let _owner = JobDirectory::acquire(std::path::Path::new(&dir), 7, None).unwrap();
    let mut out = std::io::stdout();
    writeln!(out, "owned").unwrap();
    out.flush().unwrap();
    let mut sink = Vec::new();
    std::io::stdin().read_to_end(&mut sink).unwrap();
}

#[test]
fn another_process_cannot_take_a_directory_while_a_process_owns_it() {
    let _serial = serial();
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    let dir = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_holds_the_directory",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(LOCK_CHILD, dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    while !lines.next().unwrap().unwrap().ends_with("owned") {}

    let refused = JobDirectory::acquire(dir.path(), 7, None).unwrap_err();
    assert!(matches!(refused, OwnershipError::Owned(_)), "{refused}");

    drop(child.stdin.take());
    child.wait().unwrap();
    assert!(JobDirectory::acquire(dir.path(), 7, None).is_ok());
}
