//! The command line is a thin caller of the engine API.

mod support;

use koral::cli;
use std::time::Duration;
use support::{World, engine, model, script};

fn args(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_owned()).collect()
}

#[test]
fn arguments_become_a_job_configuration() {
    let command = cli::parse(&args(&[
        "run",
        "--job-dir",
        "/j",
        "--restore",
        "/c",
        "--checkpoint-interval-ms",
        "250",
        "s.sql",
    ]))
    .unwrap();
    assert_eq!(command.script, std::path::Path::new("s.sql"));
    assert_eq!(command.config.job_directory, std::path::Path::new("/j"));
    assert_eq!(
        command.config.restore_from.as_deref(),
        Some(std::path::Path::new("/c"))
    );
    assert_eq!(
        command.config.checkpoint_interval,
        Duration::from_millis(250)
    );
}

#[test]
fn non_restored_state_is_refused_unless_the_flag_allows_it() {
    let without = cli::parse(&args(&["run", "--job-dir", "/j", "s.sql"])).unwrap();
    assert!(!without.config.allow_non_restored_state);
    let with = cli::parse(&args(&[
        "run",
        "--job-dir",
        "/j",
        "--allow-non-restored-state",
        "s.sql",
    ]))
    .unwrap();
    assert!(with.config.allow_non_restored_state);
}

#[test]
fn malformed_command_lines_are_refused_with_the_usage_exit_code() {
    for bad in [
        vec![],
        vec!["walk"],
        vec!["run", "s.sql"],
        vec!["run", "--job-dir", "/j"],
        vec!["run", "--job-dir"],
        vec!["run", "--job-dir", "/j", "--bogus", "s.sql"],
        vec!["run", "--job-dir", "/j", "a.sql", "b.sql"],
        vec![
            "run",
            "--job-dir",
            "/j",
            "--checkpoint-interval-ms",
            "soon",
            "s.sql",
        ],
    ] {
        assert!(cli::parse(&args(&bad)).is_err(), "{bad:?}");
        let world = World::new(vec![1], true);
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = cli::run(&args(&bad), &engine(model("m", &world)), &mut out, &mut err);
        assert_eq!(code, 2, "{bad:?}");
    }
}

#[test]
fn a_script_file_runs_through_the_engine_and_reports_its_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.sql"), script("m")).unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let job = dir.path().join("job");
    let (mut out, mut err) = (Vec::new(), Vec::new());

    let code = cli::run(
        &args(&[
            "run",
            "--job-dir",
            job.to_str().unwrap(),
            dir.path().join("s.sql").to_str().unwrap(),
        ]),
        &engine(model("m", &world)),
        &mut out,
        &mut err,
    );

    assert_eq!(code, 0, "{}", String::from_utf8_lossy(&err));
    assert_eq!(world.published(), [1, 2, 3]);
    let out = String::from_utf8(out).unwrap();
    assert!(out.starts_with("finished: job "), "{out}");
}

#[test]
fn a_failing_job_exits_nonzero_and_says_why_on_stderr() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.sql"), "not sql").unwrap();
    let world = World::new(vec![1], true);
    let (mut out, mut err) = (Vec::new(), Vec::new());

    let code = cli::run(
        &args(&[
            "run",
            "--job-dir",
            dir.path().join("job").to_str().unwrap(),
            dir.path().join("s.sql").to_str().unwrap(),
        ]),
        &engine(model("m", &world)),
        &mut out,
        &mut err,
    );

    assert_eq!(code, 1);
    assert!(
        String::from_utf8(err)
            .unwrap()
            .starts_with("koral: script:")
    );
}

#[test]
fn the_built_in_engine_links_no_connector_so_a_script_fails_binding() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.sql"), script("m")).unwrap();
    let (mut out, mut err) = (Vec::new(), Vec::new());

    let code = cli::run(
        &args(&[
            "run",
            "--job-dir",
            dir.path().join("job").to_str().unwrap(),
            dir.path().join("s.sql").to_str().unwrap(),
        ]),
        &koral::builtin_engine(),
        &mut out,
        &mut err,
    );

    assert_eq!(code, 1);
    assert!(!dir.path().join("job").exists());
}

fn job_args(dir: &std::path::Path, extra: &[&str]) -> Vec<String> {
    let mut args = args(&["run", "--job-dir", dir.join("job").to_str().unwrap()]);
    args.extend(extra.iter().map(|s| (*s).to_owned()));
    args
}

#[test]
fn a_missing_script_file_exits_nonzero() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1], true);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = cli::run(
        &job_args(dir.path(), &[dir.path().join("none.sql").to_str().unwrap()]),
        &engine(model("m", &world)),
        &mut out,
        &mut err,
    );
    assert_eq!(code, 1);
    assert!(
        String::from_utf8(err)
            .unwrap()
            .contains("cannot read the script")
    );
}

#[test]
fn restore_latest_without_a_checkpoint_fails_and_after_a_run_resumes_it() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.sql"), script("m")).unwrap();
    let sql = dir.path().join("s.sql");
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world));

    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = cli::run(
        &job_args(dir.path(), &["--restore", "latest", sql.to_str().unwrap()]),
        &engine,
        &mut out,
        &mut err,
    );
    assert_eq!(code, 1);
    assert!(
        String::from_utf8(err)
            .unwrap()
            .contains("no completed checkpoint")
    );

    let (mut out, mut err) = (Vec::new(), Vec::new());
    assert_eq!(
        cli::run(
            &job_args(dir.path(), &[sql.to_str().unwrap()]),
            &engine,
            &mut out,
            &mut err
        ),
        0
    );
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = cli::run(
        &job_args(dir.path(), &["--restore", "latest", sql.to_str().unwrap()]),
        &engine,
        &mut out,
        &mut err,
    );
    assert_eq!(code, 0, "{}", String::from_utf8_lossy(&err));
    assert_eq!(world.published(), [1, 2, 3]);
}

#[test]
fn a_restore_path_that_is_not_a_checkpoint_of_the_job_exits_nonzero() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.sql"), script("m")).unwrap();
    let world = World::new(vec![1], true);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = cli::run(
        &job_args(
            dir.path(),
            &[
                "--restore",
                "/nonexistent/chk-1",
                dir.path().join("s.sql").to_str().unwrap(),
            ],
        ),
        &engine(model("m", &world)),
        &mut out,
        &mut err,
    );
    assert_eq!(code, 1);
    assert!(world.events().is_empty());
}

#[test]
fn a_failed_run_names_the_last_checkpoint_it_completed() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.sql"), script("m")).unwrap();
    let world = World::new((1..=10).collect(), true);
    let mut connector = model("m", &world);
    connector.pace = Duration::from_millis(5);
    world.set_fail_commit(true);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = cli::run(
        &job_args(
            dir.path(),
            &[
                "--checkpoint-interval-ms",
                "10",
                dir.path().join("s.sql").to_str().unwrap(),
            ],
        ),
        &engine(connector),
        &mut out,
        &mut err,
    );
    assert_eq!(code, 1);
    let err = String::from_utf8(err).unwrap();
    assert!(err.contains("last completed checkpoint:"), "{err}");
}

#[test]
fn an_empty_job_directory_exits_nonzero_with_a_configuration_error() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.sql"), script("m")).unwrap();
    let world = World::new(vec![1], true);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = cli::run(
        &args(&[
            "run",
            "--job-dir",
            "",
            dir.path().join("s.sql").to_str().unwrap(),
        ]),
        &engine(model("m", &world)),
        &mut out,
        &mut err,
    );
    assert_eq!(code, 1);
    assert!(String::from_utf8(err).unwrap().contains("configuration:"));
    assert!(world.events().is_empty());
}

#[test]
fn a_relative_job_directory_runs_instead_of_panicking() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.sql"), script("m")).unwrap();
    let world = World::new(vec![1, 2], true);
    let relative = format!("koral-cli-relative-{}", std::process::id());
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = cli::run(
        &args(&[
            "run",
            "--job-dir",
            &relative,
            dir.path().join("s.sql").to_str().unwrap(),
        ]),
        &engine(model("m", &world)),
        &mut out,
        &mut err,
    );
    let _ = std::fs::remove_dir_all(&relative);
    assert_eq!(code, 0, "{}", String::from_utf8_lossy(&err));
    assert_eq!(world.published(), [1, 2]);
}

#[cfg(unix)]
#[test]
fn a_non_utf8_argument_is_a_usage_error_not_a_panic() {
    use std::os::unix::ffi::OsStrExt;
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_koral"))
        .arg("run")
        .arg("--job-dir")
        .arg(std::ffi::OsStr::from_bytes(b"/tmp/\xff\xfe"))
        .arg("s.sql")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("UTF-8"));
}
