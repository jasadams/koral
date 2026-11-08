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
        // Periodic checkpointing never fires within the test: the stop's checkpoint is the
        // only one that can commit anything.
        "--checkpoint-interval-ms",
        "3600000",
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

/// Kills the child on drop, so a failing test never leaves a process behind.
struct Guard(std::process::Child);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for(path: &Path, child: &mut Guard) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !path.exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "the child exited before it was ready"
        );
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
    let mut child = Guard(
        Command::new(std::env::current_exe().unwrap())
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
            .unwrap(),
    );
    let pid = child.0.id();
    wait_for(&dir.path().join("ready"), &mut child);
    for name in signals {
        signal(pid, name);
    }
    // The job must stop by itself, within a bound.
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "the child did not stop after the signal"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    let read = |pipe: Option<&mut dyn std::io::Read>| {
        let mut text = String::new();
        if let Some(pipe) = pipe {
            let _ = pipe.read_to_string(&mut text);
        }
        text
    };
    let stdout = read(child.0.stdout.as_mut().map(|p| p as &mut dyn std::io::Read));
    let stderr = read(child.0.stderr.as_mut().map(|p| p as &mut dyn std::io::Read));

    // Exited by itself with the success status, not killed by the signal.
    assert_eq!(status.code(), Some(0), "{stdout}\n{stderr}");
    assert!(stdout.contains("stopped: job "), "{stdout}");
    // One checkpoint completed in the run: the final one.
    assert!(stdout.contains(", 1 checkpoints, last "), "{stdout}");

    // Everything committed is a gapless prefix of the input, each value once.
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
    // not leave a tail uncommitted. With no periodic checkpoint, only it can have committed.
    let reads: usize = std::fs::read_to_string(dir.path().join("reads"))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(published.len(), reads);

    // Exactly one checkpoint exists, it is the final one (chk-1), and it is published.
    let job = dir.path().join("job");
    let checkpoints: Vec<PathBuf> = std::fs::read_dir(job.join("checkpoints").join("gen-1"))
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .flat_map(|job_id| std::fs::read_dir(job_id.path()).unwrap().flatten())
        .map(|chk| chk.path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("chk-")
        })
        .collect();
    assert_eq!(checkpoints.len(), 1, "{checkpoints:?}");
    assert_eq!(checkpoints[0].file_name().unwrap(), "chk-1");
    assert!(checkpoints[0].join("_metadata").exists());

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
