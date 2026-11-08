//! The runner against test-only connector models: the real transitions between binding,
//! checkpointing, commit and restore.

mod support;

use koral::{JobConfig, Outcome, RunError, StopHandle};
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::{Event, Fault, World, engine, model, script};

fn config(dir: &Path) -> JobConfig {
    let mut config = JobConfig::new(dir.join("job"));
    config.checkpoint_interval = Duration::from_secs(3600);
    config
}

/// The newest `chk-<n>` directory under the job directory, by id.
fn latest_checkpoint(job_dir: &Path) -> Option<PathBuf> {
    fn walk(path: &Path, best: &mut Option<(u64, PathBuf)>) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let id = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_prefix("chk-"))
                .and_then(|id| id.parse::<u64>().ok());
            match id {
                Some(id) if path.join("_metadata").exists() => {
                    if best.as_ref().is_none_or(|(b, _)| id > *b) {
                        *best = Some((id, path));
                    }
                }
                _ => walk(&path, best),
            }
        }
    }
    let mut best = None;
    walk(job_dir, &mut best);
    best.map(|(_, path)| path)
}

/// Stops a job that is still running after `seconds`, so a regression that loses the input
/// fails an assertion instead of running forever.
fn watchdog(stop: &StopHandle, seconds: u64) {
    let stop = stop.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(seconds));
        stop.request_stop();
    });
}

fn position(events: &[Event], wanted: impl Fn(&Event) -> bool) -> Option<usize> {
    events.iter().position(wanted)
}

#[test]
fn a_bounded_job_publishes_every_row_once_through_its_final_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3, 4, 5], true);
    let engine = engine(model("m", &world), true);

    let report = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();

    assert_eq!(report.outcome, Outcome::Finished);
    assert_eq!(report.batches, 5);
    assert_eq!(report.checkpoints, [1]);
    assert_eq!(world.published(), [1, 2, 3, 4, 5]);
    assert_eq!(report.identity.generation, 1);
}

#[test]
fn the_projection_reaches_the_sink_under_the_sink_schema() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![7], true);
    let engine = engine(model("m", &world), true);

    engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();

    // The source has two columns, the sink one named `k`.
    assert_eq!(world.sink_columns(), [vec!["k".to_owned()]]);
}

#[test]
fn a_commit_happens_only_after_its_checkpoint_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let cfg = config(dir.path());
    world.set_checkpoint_root(&cfg.job_directory.join("checkpoints"));
    let engine = engine(model("m", &world), true);

    engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap();

    let probes = world.commit_probes();
    assert!(!probes.is_empty());
    for (index, (metadata, _)) in probes.iter().enumerate() {
        assert!(
            *metadata > index,
            "commit {index} ran with {metadata} checkpoint metadata files durable"
        );
    }
}

#[test]
fn periodic_checkpoints_commit_in_order_and_a_stop_commits_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=12).collect(), false);
    let stop = StopHandle::new();
    watchdog(&stop, 20);
    let hook_stop = stop.clone();
    world.set_on_read(move |reads| {
        if reads == 12 {
            hook_stop.request_stop();
        }
    });
    let mut connector = model("m", &world);
    connector.pace = Duration::from_millis(15);
    let engine = engine(connector, true);
    let mut cfg = config(dir.path());
    cfg.checkpoint_interval = Duration::from_millis(40);

    let report = engine.run_script(&script("m"), &cfg, &stop).unwrap();

    assert_eq!(report.outcome, Outcome::Stopped);
    assert!(report.checkpoints.len() >= 2, "{:?}", report.checkpoints);
    let expected: Vec<i64> = (1..=report.checkpoints.len() as i64).collect();
    assert_eq!(report.checkpoints, expected, "ids are contiguous");
    assert_eq!(world.published(), (1..=12).collect::<Vec<i64>>());
}

#[test]
fn a_stop_before_any_input_commits_nothing_and_stops_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], false);
    let engine = engine(model("m", &world), true);
    let stop = StopHandle::new();
    stop.request_stop();

    let report = engine
        .run_script(&script("m"), &config(dir.path()), &stop)
        .unwrap();

    assert_eq!(report.outcome, Outcome::Stopped);
    assert_eq!(world.published(), Vec::<i64>::new());
}

#[test]
fn a_restore_commits_the_checkpoint_before_it_accepts_input_and_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=10).collect(), true);
    let mut connector = model("m", &world);
    connector.pace = Duration::from_millis(5);
    let engine = engine(connector, true);
    let mut first = config(dir.path());
    first.checkpoint_interval = Duration::from_millis(10);

    // The checkpoint completes and is durable, then the committer fails: the run dies with
    // the checkpoint's committables prepared but unpublished.
    world.set_fail_commit(true);
    let error = engine
        .run_script(&script("m"), &first, &StopHandle::new())
        .unwrap_err();
    assert!(matches!(error, RunError::Commit(_)), "{error}");
    assert_eq!(world.published(), Vec::<i64>::new());
    let pointer = latest_checkpoint(&first.job_directory).expect("a durable checkpoint");

    world.set_fail_commit(false);
    world.clear_events();
    let mut second = config(dir.path());
    second.restore_from = Some(pointer);
    let report = engine
        .run_script(&script("m"), &second, &StopHandle::new())
        .unwrap();

    assert_eq!(report.outcome, Outcome::Finished);
    assert!(report.restored_checkpoint.is_some());
    assert_eq!(report.identity.generation, 2);
    assert_eq!(world.published(), (1..=10).collect::<Vec<i64>>());
    let events = world.events();
    let commit = position(&events, |e| matches!(e, Event::Commit(_))).expect("a restore commit");
    let writer = position(&events, |e| *e == Event::WriterCreated).unwrap();
    let read = position(&events, |e| matches!(e, Event::Read(_)));
    let write = position(&events, |e| matches!(e, Event::Write(_)));
    assert!(
        commit < writer,
        "the restored committable commits before the writer exists"
    );
    assert!(read.is_none_or(|read| commit < read));
    assert!(write.is_none_or(|write| commit < write));
}

#[test]
fn a_restore_continues_from_the_checkpointed_position_without_duplicates() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=10).collect(), false);
    let stop = StopHandle::new();
    watchdog(&stop, 20);
    let hook_stop = stop.clone();
    world.set_on_read(move |reads| {
        if reads == 6 {
            hook_stop.request_stop();
        }
    });
    let engine = engine(model("m", &world), true);

    let first = engine
        .run_script(&script("m"), &config(dir.path()), &stop)
        .unwrap();
    assert_eq!(first.outcome, Outcome::Stopped);
    assert_eq!(world.published(), (1..=6).collect::<Vec<i64>>());

    // The same world, now bounded input is not possible, so stop again after the rest.
    let stop = StopHandle::new();
    watchdog(&stop, 20);
    let hook_stop = stop.clone();
    world.set_on_read(move |reads| {
        if reads == 10 {
            hook_stop.request_stop();
        }
    });
    let mut second = config(dir.path());
    second.restore_from = first.last_checkpoint.clone();
    second.retained_checkpoints = 1;
    let report = engine.run_script(&script("m"), &second, &stop).unwrap();

    assert_eq!(
        report.restored_checkpoint,
        first.checkpoints.last().copied()
    );
    assert_eq!(world.published(), (1..=10).collect::<Vec<i64>>());
}

#[test]
fn a_restore_under_a_different_plan_is_refused_before_anything_runs() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world), true);
    let first = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    world.clear_events();
    let aliased = script("m").replace("FROM src", "FROM src s");
    let other = script("m").replace("'/out'", "'/elsewhere'");
    let mut cfg = config(dir.path());
    cfg.restore_from = first.last_checkpoint.clone();

    // A table alias does not change the plan, so its restore is accepted.
    engine
        .run_script(&aliased, &cfg, &StopHandle::new())
        .unwrap();
    world.clear_events();
    // A different sink path is a different sink configuration: refused.
    let error = engine
        .run_script(&other, &cfg, &StopHandle::new())
        .unwrap_err();

    assert!(
        matches!(
            error,
            RunError::Ownership(koral::OwnershipError::PlanChanged)
        ),
        "{error}"
    );
    assert!(world.events().is_empty());
}

#[test]
fn a_restore_of_an_older_checkpoint_is_refused_after_a_run_under_another_plan() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world), true);
    let first = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    // A run without a restore under another plan, in the same directory.
    let other = script("m").replace("'/out'", "'/elsewhere'");
    engine
        .run_script(&other, &config(dir.path()), &StopHandle::new())
        .unwrap();
    world.clear_events();
    let mut cfg = config(dir.path());
    cfg.restore_from = first.last_checkpoint.clone();

    let error = engine
        .run_script(&other, &cfg, &StopHandle::new())
        .unwrap_err();

    assert!(
        matches!(
            error,
            RunError::Ownership(koral::OwnershipError::PlanChanged)
        ),
        "{error}"
    );
    assert!(world.events().is_empty());
}

#[test]
fn a_run_without_a_restore_reads_nothing_an_earlier_run_left() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world), true);

    engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    let second = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();

    // The same directory, a new generation, the whole input again: nothing carried over.
    assert_eq!(second.identity.generation, 2);
    assert_eq!(second.restored_checkpoint, None);
    assert_eq!(second.checkpoints, [1]);
    assert_eq!(world.published(), [1, 2, 3, 1, 2, 3]);
}

#[test]
fn a_checkpoint_interval_the_coordinator_would_refuse_is_a_configuration_error() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1], true);
    let engine = engine(model("m", &world), true);
    let mut cfg = config(dir.path());
    cfg.checkpoint_interval = Duration::from_millis(1);

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();

    assert!(matches!(error, RunError::Config(_)), "{error}");
    assert!(!cfg.job_directory.exists());
}

#[test]
fn a_connector_without_a_source_runtime_fails_the_job_before_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world), false);

    let error = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap_err();

    assert!(matches!(error, RunError::Binding { .. }), "{error}");
    assert!(world.events().is_empty());
}

#[test]
fn a_source_that_is_not_the_registered_type_fails_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1], true);
    let mut connector = model("m", &world);
    connector.fault = Fault::NoSourceProvider;
    let engine = engine(connector, true);

    let error = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap_err();

    assert!(matches!(error, RunError::Binding { .. }), "{error}");
    assert!(world.events().is_empty());
}

#[test]
fn a_sink_without_a_provider_fails_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1], true);
    let mut connector = model("m", &world);
    connector.fault = Fault::NoSinkProvider;
    let engine = engine(connector, true);

    let error = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap_err();

    assert!(matches!(error, RunError::Binding { .. }), "{error}");
    assert!(world.events().is_empty());
}

#[test]
fn a_script_that_does_not_bind_fails_before_the_job_directory_exists() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1], true);
    let engine = engine(model("m", &world), true);
    let cfg = config(dir.path());

    let error = engine
        .run_script("INSERT INTO nowhere SELECT 1", &cfg, &StopHandle::new())
        .unwrap_err();

    assert!(matches!(error, RunError::Script(_)), "{error}");
    assert!(!cfg.job_directory.exists());
}

#[test]
fn a_checkpoint_storage_that_cannot_be_written_fails_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world), true);
    let cfg = config(dir.path());
    // `checkpoints` is a file, so no generation directory can be created under it.
    std::fs::create_dir_all(&cfg.job_directory).unwrap();
    std::fs::write(cfg.job_directory.join("checkpoints"), b"in the way").unwrap();

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();

    // The directory cannot even be prepared for this generation's checkpoints.
    assert!(
        matches!(
            error,
            RunError::Checkpoint { .. } | RunError::Ownership(koral::OwnershipError::Io { .. })
        ),
        "{error}"
    );
    assert_eq!(world.published(), Vec::<i64>::new());
}

#[test]
fn a_checkpoint_write_that_fails_mid_run_fails_the_job_and_commits_nothing_of_it() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=6).collect(), true);
    let mut connector = model("m", &world);
    connector.pace = Duration::from_millis(8);
    let engine = engine(connector, true);
    let cfg = config(dir.path());
    let generation = cfg.job_directory.join("checkpoints").join("gen-1");
    let hook_dir = generation.clone();
    // After the third row the job's checkpoint storage becomes read-only.
    let locked = std::sync::Arc::new(std::sync::Mutex::new(None::<PathBuf>));
    let hook_locked = std::sync::Arc::clone(&locked);
    world.set_on_read(move |reads| {
        if reads == 3 {
            let job = std::fs::read_dir(&hook_dir)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.is_dir())
                .unwrap();
            std::fs::set_permissions(&job, std::fs::Permissions::from_mode(0o555)).unwrap();
            *hook_locked.lock().unwrap() = Some(job);
        }
    });
    let mut cfg = cfg;
    cfg.checkpoint_interval = Duration::from_millis(10);

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();
    let job = locked
        .lock()
        .unwrap()
        .clone()
        .expect("the storage was locked");
    std::fs::set_permissions(&job, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(matches!(error, RunError::Checkpoint { .. }), "{error}");
    // Only what checkpoints completed before the failure was published: never the rows
    // read after the storage stopped accepting writes.
    let published = world.published();
    assert!(published.len() <= 3, "{published:?}");
    // The first failed checkpoint ended the run: the source was not read to its end.
    let reads = world
        .events()
        .iter()
        .filter(|event| matches!(event, Event::Read(_)))
        .count();
    assert!(reads < 6, "{reads} rows were read after the storage failed");
    assert_eq!(
        published,
        (1..=published.len() as i64).collect::<Vec<i64>>()
    );
}

#[test]
fn a_writer_failure_fails_the_job_and_publishes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    world.set_fail_write_at(Some(2));
    let engine = engine(model("m", &world), true);

    let error = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap_err();

    assert!(matches!(error, RunError::Sink(_)), "{error}");
    assert_eq!(world.published(), Vec::<i64>::new());
}

#[test]
fn two_jobs_in_one_directory_cannot_run_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], false);
    let engine = std::sync::Arc::new(engine(model("m", &world), true));
    let cfg = config(dir.path());
    let stop = StopHandle::new();
    let (started, running) = std::sync::mpsc::channel();
    let hook_started = std::sync::Mutex::new(Some(started));
    let wait_stop = stop.clone();
    world.set_on_read(move |reads| {
        if reads == 1
            && let Some(started) = hook_started.lock().unwrap().take()
        {
            started.send(()).unwrap();
        }
        if reads == 3 {
            // Stay alive until the test has tried to take the directory.
            std::thread::sleep(Duration::from_millis(300));
            wait_stop.request_stop();
        }
    });
    let runner = {
        let engine = std::sync::Arc::clone(&engine);
        let cfg = cfg.clone();
        let stop = stop.clone();
        std::thread::spawn(move || engine.run_script(&script("m"), &cfg, &stop))
    };
    running.recv().unwrap();

    // Were the directory not owned, this run would also start; it is told to stop at once so a
    // regression fails the assertion instead of running forever.
    let second_stop = StopHandle::new();
    second_stop.request_stop();
    let error = engine
        .run_script(&script("m"), &cfg, &second_stop)
        .unwrap_err();

    assert!(
        matches!(error, RunError::Ownership(koral::OwnershipError::Owned(_))),
        "{error}"
    );
    runner.join().unwrap().unwrap();
}
