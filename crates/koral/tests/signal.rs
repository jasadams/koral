//! Graceful stop on SIGINT and SIGTERM.

mod support;

use koral::{JobDirectory, StopHandle, cli};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use support::{World, engine, model, script};

const CHILD_ENV: &str = "KORAL_SIGNAL_CHILD_DIR";

#[test]
fn the_flag_path_a_signal_sets_stops_a_handle() {
    let stop = StopHandle::new();
    cli::stop_on_signals(&stop).unwrap();
    assert!(!stop.is_stop_requested());

    signal_hook::low_level::raise(signal_hook::consts::SIGTERM).unwrap();
    assert!(stop.is_stop_requested());
    // A second signal changes nothing and does not terminate the process.
    signal_hook::low_level::raise(signal_hook::consts::SIGTERM).unwrap();
    signal_hook::low_level::raise(signal_hook::consts::SIGINT).unwrap();
    assert!(stop.is_stop_requested());
}

#[test]
fn a_flag_set_elsewhere_is_a_stop_request() {
    let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = StopHandle::from_flag(std::sync::Arc::clone(&flag));
    assert!(!stop.is_stop_requested());
    flag.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(stop.is_stop_requested());
}

/// The job the child process runs: an unbounded paced source, signal handlers installed as
/// the binary installs them. It exits with the command line's exit code.
#[test]
fn child_signalled_job() {
    let Some(dir) = std::env::var_os(CHILD_ENV).map(PathBuf::from) else {
        return;
    };
    let world = World::new((1..=100_000).collect(), false);
    world.set_publish_file(&dir.join("published"));
    let ready = dir.join("ready");
    world.set_on_read(move |reads| {
        if reads == 20 {
            std::fs::write(&ready, b"ready").unwrap();
        }
    });
    let mut connector = model("m", &world);
    connector.pace = Duration::from_millis(5);
    let engine = engine(connector, true);
    std::fs::write(dir.join("job.sql"), script("m")).unwrap();
    let args: Vec<String> = [
        "run",
        "--job-dir",
        dir.join("job").to_str().unwrap(),
        "--checkpoint-interval-ms",
        "50",
        dir.join("job.sql").to_str().unwrap(),
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    let code = cli::run_until_signalled(
        &args,
        &engine,
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    );
    let reads = world
        .events()
        .iter()
        .filter(|event| matches!(event, support::Event::Read(_)))
        .count();
    std::fs::write(dir.join("reads"), reads.to_string()).unwrap();
    std::process::exit(code);
}

fn wait_for(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !path.exists() {
        assert!(Instant::now() < deadline, "the child never became ready");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn signal(pid: u32, name: &str) {
    let status = Command::new("kill")
        .args([&format!("-{name}"), &pid.to_string()])
        .status()
        .unwrap();
    assert!(status.success());
}

fn run_child_and_signal(signals: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_signalled_job",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_ENV, dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    wait_for(&dir.path().join("ready"));
    for name in signals {
        signal(pid, name);
    }
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    // Exited by itself with the success status, not killed by the signal.
    assert_eq!(output.status.code(), Some(0), "{stdout}\n{stderr}");
    assert!(stdout.contains("stopped: job "), "{stdout}");

    // Everything committed is a gapless prefix of the input, each value once, and the
    // final checkpoint is durable.
    let published: Vec<i64> = std::fs::read_to_string(dir.path().join("published"))
        .unwrap_or_default()
        .lines()
        .map(|line| line.parse().unwrap())
        .collect();
    assert!(
        !published.is_empty(),
        "the final checkpoint committed nothing"
    );
    assert_eq!(
        published,
        (1..=published.len() as i64).collect::<Vec<i64>>()
    );
    // The final checkpoint covered every row read before the stop was observed: the stop did
    // not leave a tail uncommitted.
    let reads: usize = std::fs::read_to_string(dir.path().join("reads"))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(published.len(), reads);
    let job = dir.path().join("job");
    let metadata = std::fs::read_dir(job.join("checkpoints").join("gen-1"))
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .flat_map(|job_id| std::fs::read_dir(job_id.path()).unwrap().flatten())
        .filter(|chk| chk.path().join("_metadata").exists())
        .count();
    assert!(metadata >= 1);

    // The lock is released: another owner takes the directory.
    assert!(JobDirectory::acquire(&job, 0, None).is_ok());
}

#[test]
fn a_sigterm_takes_and_commits_a_final_checkpoint_releases_the_lock_and_exits_cleanly() {
    run_child_and_signal(&["TERM"]);
}

#[test]
fn sigint_stops_the_job_the_same_way() {
    run_child_and_signal(&["INT"]);
}

#[test]
fn a_second_signal_during_the_final_checkpoint_changes_nothing() {
    run_child_and_signal(&["TERM", "TERM", "INT"]);
}
