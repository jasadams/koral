//! Durable job identity and exclusive local ownership.

use koral::{JobDirectory, OwnershipError};
use std::fs;

#[test]
fn the_first_owner_creates_an_identity_and_later_owners_keep_it_and_advance_the_generation() {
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
    let dir = tempfile::tempdir().unwrap();
    JobDirectory::acquire(dir.path(), 7, None).unwrap();
    fs::write(dir.path().join("identity.tmp"), "torn").unwrap();

    let identity = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .identity();

    assert_eq!(identity.generation, 2);
    assert!(!dir.path().join("identity.tmp").exists());
}

/// A checkpoint of generation `generation` of the directory, as the runner would point at it.
fn checkpoint_of(dir: &std::path::Path, generation: u64) -> std::path::PathBuf {
    let path = dir
        .join("checkpoints")
        .join(format!("gen-{generation}"))
        .join("job")
        .join("chk-1");
    fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn a_restore_is_judged_against_the_plan_of_the_checkpoint_it_names() {
    let dir = tempfile::tempdir().unwrap();
    drop(JobDirectory::acquire(dir.path(), 7, None).unwrap());
    let old = checkpoint_of(dir.path(), 1);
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
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    drop(JobDirectory::acquire(dir.path(), 7, None).unwrap());

    for path in [
        elsewhere.path().to_owned(),
        dir.path().join("checkpoints").join("missing"),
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
    let dir = tempfile::tempdir().unwrap();
    let owner = JobDirectory::acquire(dir.path(), 0xabc, None).unwrap();
    assert_eq!(
        fs::read_to_string(owner.checkpoint_directory().join("plan")).unwrap(),
        "0000000000000abc\n"
    );
}

#[test]
fn an_exhausted_generation_counter_is_refused() {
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
    let dir = tempfile::tempdir().unwrap();
    let first = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .checkpoint_directory();
    let second = JobDirectory::acquire(dir.path(), 7, None)
        .unwrap()
        .checkpoint_directory();
    assert_ne!(first, second);
    assert!(first.starts_with(dir.path()) && second.starts_with(dir.path()));
}
