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
        let code = cli::run(
            &args(&bad),
            &engine(model("m", &world), true),
            &mut out,
            &mut err,
        );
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
        &engine(model("m", &world), true),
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
        &engine(model("m", &world), true),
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
