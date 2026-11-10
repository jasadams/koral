//! The runner against test-only connector models: the real transitions between binding,
//! checkpointing, commit and restore.

mod support;

use koral::{JobConfig, JobDirectory, Outcome, RunError, StopHandle};
use std::path::{Path, PathBuf};
use std::time::Duration;
use support::{Event, Fault, World, engine, model, script, script_with_watermark};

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
    let engine = engine(model("m", &world));

    let report = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();

    assert_eq!(report.outcome, Outcome::Finished);
    assert_eq!(report.records, 5);
    assert_eq!(report.checkpoints, [1]);
    assert_eq!(world.published(), [1, 2, 3, 4, 5]);
    assert_eq!(report.identity.generation, 1);
}

#[test]
fn the_projection_reaches_the_sink_under_the_sink_schema() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![7], true);
    let engine = engine(model("m", &world));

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
    let engine = engine(model("m", &world));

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
    let engine = engine(connector);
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
    // The reader holds before its first row: the stop's checkpoint is the cut at no input.
    world.set_gate(0);
    let engine = engine(model("m", &world));
    let stop = StopHandle::new();
    stop.request_stop();

    let report = engine
        .run_script(&script("m"), &config(dir.path()), &stop)
        .unwrap();

    assert_eq!(report.outcome, Outcome::Stopped);
    assert_eq!(report.checkpoints, [1]);
    assert_eq!(world.reads(), 0);
    assert_eq!(world.published(), Vec::<i64>::new());
}

#[test]
fn a_restore_commits_the_checkpoint_before_it_accepts_input_and_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=10).collect(), true);
    let mut connector = model("m", &world);
    connector.pace = Duration::from_millis(5);
    let engine = engine(connector);
    let mut first = config(dir.path());
    first.checkpoint_interval = Duration::from_millis(10);

    // The checkpoint completes and is durable, then the committer fails: the run dies with
    // the checkpoint's committables prepared but unpublished.
    world.set_fail_commit(true);
    let error = engine
        .run_script(&script("m"), &first, &StopHandle::new())
        .unwrap_err();
    match &error {
        RunError::Failed(cause) => {
            assert!(cause.contains("injected commit failure"), "{cause}");
        }
        other => panic!("not a task failure: {other}"),
    }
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
    let engine = engine(model("m", &world));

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

/// Restore matches state by operator identity, and the identity of an operator is its place in
/// the job graph: a different sink path or a table alias leaves every operator where it was.
#[test]
fn a_restore_is_accepted_when_the_operators_keep_their_identities() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world));
    let first = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    world.clear_events();
    let aliased = script("m").replace("FROM src", "FROM src s");
    let other = script("m").replace("'/out'", "'/elsewhere'");
    let mut cfg = config(dir.path());
    cfg.restore_from = first.last_checkpoint.clone();

    engine
        .run_script(&aliased, &cfg, &StopHandle::new())
        .unwrap();
    engine.run_script(&other, &cfg, &StopHandle::new()).unwrap();
}

/// `Checkpoints.loadAndValidateCheckpoint`: state that no operator of the job
/// maps to fails the restore with Flink's message, unless the job allows non restored state
/// (`--allowNonRestoredState`). The checkpoint here holds the writer's and the committer's state;
/// the job restored into has no committer, so the writer's identity changed too (it is chained to
/// no successor) and neither maps.
#[test]
fn state_no_operator_maps_to_fails_the_restore_unless_it_is_allowed_to_be_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let first = engine(model("m", &world))
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    world.clear_events();
    let mut changed = model("m", &world);
    changed.fault = Fault::NoCommitter;
    let engine = engine(changed);
    let mut cfg = config(dir.path());
    cfg.restore_from = first.last_checkpoint.clone();

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();
    let RunError::Restore(cause) = &error else {
        panic!("{error}")
    };
    // Flink's `Checkpoints.loadAndValidateCheckpoint` refuses it first.
    assert!(
        cause.contains("Cannot map checkpoint/savepoint state for operator")
            && cause.contains("--allowNonRestoredState"),
        "{cause}"
    );
    assert!(world.events().is_empty());

    cfg.allow_non_restored_state = true;
    engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap();
}

#[test]
fn a_run_without_a_restore_reads_nothing_an_earlier_run_left() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world));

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
    let engine = engine(model("m", &world));
    let mut cfg = config(dir.path());
    cfg.checkpoint_interval = Duration::from_millis(1);

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();

    assert!(matches!(error, RunError::Config(_)), "{error}");
    assert!(!cfg.job_directory.exists());
}

#[test]
fn a_source_without_a_source_provider_fails_the_job() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1], true);
    let mut connector = model("m", &world);
    connector.fault = Fault::NoSourceProvider;
    let engine = engine(connector);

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
    let engine = engine(connector);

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
    let engine = engine(model("m", &world));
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
    let engine = engine(model("m", &world));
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
    // A read-only directory stops nobody who may bypass permissions.
    let probe = tempfile::tempdir().unwrap();
    std::fs::set_permissions(probe.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
    let bypassed = std::fs::write(probe.path().join("f"), b"x").is_ok();
    std::fs::set_permissions(probe.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    if bypassed {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=6).collect(), true);
    // The reader holds before its first row, while the checkpoint storage becomes read-only, then
    // may read three rows and holds again for good: the job fails at its first checkpoint
    // after that, and nothing is read past the three rows.
    world.set_gate(0);
    let engine = engine(model("m", &world));
    let mut cfg = config(dir.path());
    cfg.checkpoint_interval = Duration::from_millis(10);
    let generation = cfg.job_directory.join("checkpoints").join("gen-1");
    let locker = {
        let world = std::sync::Arc::clone(&world);
        std::thread::spawn(move || {
            let job = loop {
                let found = std::fs::read_dir(&generation)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .map(|entry| entry.path())
                    .find(|path| path.is_dir());
                // The base locations exist once the job is ready to take checkpoints.
                if let Some(found) = found
                    .filter(|path| path.join("shared").is_dir() && path.join("taskowned").is_dir())
                {
                    break found;
                }
                std::thread::sleep(Duration::from_millis(1));
            };
            std::fs::set_permissions(&job, std::fs::Permissions::from_mode(0o555)).unwrap();
            world.set_gate(3);
            job
        })
    };

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();
    let job = locker.join().unwrap();
    std::fs::set_permissions(&job, std::fs::Permissions::from_mode(0o755)).unwrap();

    match &error {
        // Flink's `CheckpointFailureManager` message and the failure reason of the checkpoint
        // (the port's `CheckpointException` has no cause chain below the reason).
        RunError::Failed(cause) => {
            assert!(
                cause.contains("Exceeded checkpoint tolerable failure threshold"),
                "{cause}"
            );
            assert!(cause.contains("Failure to finalize checkpoint"), "{cause}");
        }
        other => panic!("not a task failure: {other}"),
    }
    // No checkpoint could be written after the storage locked, and the rows were read after it:
    // nothing is published, and the source did not read past its three rows.
    assert_eq!(world.published(), Vec::<i64>::new());
    assert!(world.reads() <= 3, "{} rows were read", world.reads());
}

#[test]
fn a_writer_failure_fails_the_job_and_publishes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    world.set_fail_write_at(Some(2));
    let engine = engine(model("m", &world));

    let error = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap_err();

    match &error {
        RunError::Failed(cause) => {
            assert!(cause.contains("injected write failure"), "{cause}");
        }
        other => panic!("not a task failure: {other}"),
    }
    assert_eq!(world.published(), Vec::<i64>::new());
}

#[test]
fn two_jobs_in_one_directory_cannot_run_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], false);
    let engine = std::sync::Arc::new(engine(model("m", &world)));
    let cfg = config(dir.path());
    let stop = StopHandle::new();
    watchdog(&stop, 30);
    let (started, running) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let hook = std::sync::Mutex::new((Some(started), Some(released)));
    let hook_stop = stop.clone();
    world.set_on_read(move |reads| {
        if reads == 3 {
            let (started, released) = {
                let mut hook = hook.lock().unwrap();
                (hook.0.take(), hook.1.take())
            };
            if let (Some(started), Some(released)) = (started, released) {
                // Hold the directory until the test has tried to take it.
                started.send(()).unwrap();
                released.recv().unwrap();
                hook_stop.request_stop();
            }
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
    release.send(()).unwrap();

    assert!(
        matches!(error, RunError::Ownership(koral::OwnershipError::Owned(_))),
        "{error}"
    );
    runner.join().unwrap().unwrap();
}

#[test]
fn a_relative_job_directory_is_resolved_instead_of_panicking() {
    let world = World::new(vec![1, 2], true);
    let engine = engine(model("m", &world));
    let relative = PathBuf::from(format!("koral-relative-job-{}", std::process::id()));
    let mut cfg = JobConfig::new(&relative);
    cfg.checkpoint_interval = Duration::from_secs(3600);

    let result = engine.run_script(&script("m"), &cfg, &StopHandle::new());
    let _ = std::fs::remove_dir_all(&relative);

    assert_eq!(result.unwrap().outcome, Outcome::Finished);
    assert_eq!(world.published(), [1, 2]);
}

#[test]
fn an_empty_job_directory_or_zero_retention_is_a_configuration_error() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1], true);
    let engine = engine(model("m", &world));
    let mut empty = config(dir.path());
    empty.job_directory = PathBuf::new();
    let mut none = config(dir.path());
    none.retained_checkpoints = 0;

    for cfg in [empty, none] {
        let error = engine
            .run_script(&script("m"), &cfg, &StopHandle::new())
            .unwrap_err();
        assert!(matches!(error, RunError::Config(_)), "{error}");
    }
}

#[test]
fn the_sink_is_told_whether_its_source_is_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let bounded = World::new(vec![1], true);
    engine(model("m", &bounded))
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    assert_eq!(bounded.sink_bounded(), [true]);

    let unbounded = World::new(vec![1], false);
    let stop = StopHandle::new();
    stop.request_stop();
    engine(model("m", &unbounded))
        .run_script(&script("m"), &config(&dir.path().join("other")), &stop)
        .unwrap();
    assert_eq!(unbounded.sink_bounded(), [false]);
}

#[test]
fn a_checkpoint_is_committed_before_the_source_is_told_it_completed() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    engine(model("m", &world))
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();

    let events = world.events();
    let commit = position(&events, |e| matches!(e, Event::Commit(_))).expect("a commit");
    let notified = position(&events, |e| matches!(e, Event::SourceNotified(_)))
        .expect("the source was notified");
    assert!(commit < notified, "{events:?}");
}

#[test]
fn a_calc_emits_records_without_a_timestamp_and_a_table_without_a_watermark_has_none() {
    // The source stamps each record (`SourceOperator`, `StreamRecord`), and the generated Calc
    // emits `outElement.replace(row)` on a `StreamRecord(null)`: the record reaches the sink writer
    // without a timestamp (a rowtime is a column; the accepted clock stays in the change). The
    // table has no `WATERMARK`, so no watermark is assigned and the writer's current watermark
    // stays at its initial value.
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2], true);
    world.set_event_time(true);
    engine(model("m", &world))
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();

    assert_eq!(world.published(), [1, 2]);
    assert_eq!(world.sink_contexts(), [(None, i64::MIN), (None, i64::MIN)]);
}

#[test]
fn a_watermark_declared_in_the_ddl_reaches_the_sink_writer() {
    // `WATERMARK FOR ts AS ts - INTERVAL '2' SECOND` over rows whose event time is `id` seconds.
    // The assigner (`WatermarkAssignerOperator`) forwards each record and then, when the watermark
    // has advanced by more than the 200 ms interval, emits it: the writer sees the watermark of
    // the rows before the one it is writing. The watermark starts at 0, so the first rows (whose
    // watermark is not above 0) emit none.
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=8).collect(), true);
    let report = engine(model("m", &world))
        .run_script(
            &script_with_watermark("m"),
            &config(dir.path()),
            &StopHandle::new(),
        )
        .unwrap();

    assert_eq!(report.outcome, Outcome::Finished);
    assert_eq!(world.published(), [1, 2, 3, 4, 5, 6, 7, 8]);
    let watermarks: Vec<i64> = world.sink_contexts().iter().map(|(_, w)| *w).collect();
    assert_eq!(
        watermarks,
        [
            i64::MIN,
            i64::MIN,
            i64::MIN,
            1_000,
            2_000,
            3_000,
            4_000,
            5_000
        ]
    );
}

#[test]
fn a_watermark_and_a_filter_compose() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=8).collect(), true);
    let script =
        script_with_watermark("m").replace("FROM src;", "FROM src WHERE id <> 4 AND id <> 5;");
    engine(model("m", &world))
        .run_script(&script, &config(dir.path()), &StopHandle::new())
        .unwrap();

    // The assigner sees every row, the filter drops two after it: the watermark still advances
    // through them (the rows that reach the sink see the watermark of the rows before them).
    assert_eq!(world.published(), [1, 2, 3, 6, 7, 8]);
    let watermarks: Vec<i64> = world.sink_contexts().iter().map(|(_, w)| *w).collect();
    assert_eq!(
        watermarks,
        [i64::MIN, i64::MIN, i64::MIN, 3_000, 4_000, 5_000]
    );
}

#[test]
fn a_corrupt_checkpoint_fails_the_restore_instead_of_panicking() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world));
    let first = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    let pointer = first.last_checkpoint.unwrap();
    let text = pointer.to_string_lossy().into_owned();
    let checkpoint = PathBuf::from(text.strip_prefix("file:").unwrap_or(&text));
    std::fs::write(checkpoint.join("_metadata"), b"not a checkpoint").unwrap();
    let mut cfg = config(dir.path());
    cfg.restore_from = Some(checkpoint);

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();

    assert!(matches!(error, RunError::Restore(_)), "{error}");
}

#[test]
fn the_frontier_of_a_failed_run_is_its_last_published_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=10).collect(), true);
    let mut connector = model("m", &world);
    connector.pace = Duration::from_millis(5);
    let engine = engine(connector);
    let mut cfg = config(dir.path());
    cfg.checkpoint_interval = Duration::from_millis(10);
    world.set_fail_commit(true);

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();
    match &error {
        RunError::Failed(cause) => {
            assert!(cause.contains("injected commit failure"), "{cause}");
        }
        other => panic!("not a task failure: {other}"),
    }

    let latest = JobDirectory::latest_checkpoint(&cfg.job_directory)
        .unwrap()
        .expect("the failed run published a checkpoint");
    assert_eq!(latest, latest_checkpoint(&cfg.job_directory).unwrap());
    // And it is a usable restore point.
    world.set_fail_commit(false);
    let mut next = config(dir.path());
    next.restore_from = Some(latest);
    engine
        .run_script(&script("m"), &next, &StopHandle::new())
        .unwrap();
    assert_eq!(world.published(), (1..=10).collect::<Vec<i64>>());
}

#[test]
fn a_report_keeps_a_count_of_every_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let report = engine(model("m", &world))
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    assert_eq!(report.checkpoint_count, report.checkpoints.len() as u64);
    assert_eq!(report.checkpoint_count, 1);
}

#[test]
fn a_sink_without_a_committer_checkpoints_and_publishes() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let mut connector = model("m", &world);
    connector.fault = Fault::NoCommitter;
    let engine = engine(connector);

    let report = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();

    assert_eq!(report.outcome, Outcome::Finished);
    assert_eq!(report.checkpoint_count, 1);
    assert_eq!(world.published(), [1, 2, 3]);
    // The checkpoint is restorable: there is simply no committer state in it.
    let mut next = config(dir.path());
    next.restore_from = report.last_checkpoint.clone();
    engine
        .run_script(&script("m"), &next, &StopHandle::new())
        .unwrap();
}

#[test]
fn the_events_a_reader_sent_in_its_last_poll_are_in_the_checkpoint_it_is_cut_with() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=10).collect(), false);
    world.set_send_events(true);
    let stop = StopHandle::new();
    watchdog(&stop, 20);
    let hook_stop = stop.clone();
    world.set_on_read(move |reads| {
        if reads == 6 {
            hook_stop.request_stop();
        }
    });
    let engine = engine(model("m", &world));

    // One checkpoint, the stop's, taken right after the sixth row and its event.
    let first = engine
        .run_script(&script("m"), &config(dir.path()), &stop)
        .unwrap();
    assert_eq!(first.checkpoint_count, 1);
    assert_eq!(
        world.enum_snapshots().last(),
        Some(&6),
        "{:?}",
        world.enum_snapshots()
    );

    // The restored enumerator is handed that count: the event is not lost or replayed.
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
    engine.run_script(&script("m"), &second, &stop).unwrap();
    assert_eq!(world.enum_restored(), [6]);
    assert_eq!(world.enum_snapshots().last(), Some(&10));
}

#[test]
fn a_stop_alone_takes_the_final_checkpoint_that_commits_the_tail() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=10).collect(), false);
    let stop = StopHandle::new();
    watchdog(&stop, 20);
    let hook_stop = stop.clone();
    world.set_on_read(move |reads| {
        if reads == 5 {
            hook_stop.request_stop();
        }
    });
    let engine = engine(model("m", &world));

    // The interval is an hour: the only checkpoint is the stop's.
    let report = engine
        .run_script(&script("m"), &config(dir.path()), &stop)
        .unwrap();

    assert_eq!(report.outcome, Outcome::Stopped);
    assert_eq!(report.checkpoints, [1]);
    assert_eq!(world.published(), [1, 2, 3, 4, 5]);
}

#[test]
fn no_flipped_byte_of_a_checkpoints_metadata_panics_the_restore() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world));
    let first = engine
        .run_script(&script("m"), &config(dir.path()), &StopHandle::new())
        .unwrap();
    let pointer = first.last_checkpoint.unwrap();
    let text = pointer.to_string_lossy().into_owned();
    let checkpoint = PathBuf::from(text.strip_prefix("file:").unwrap_or(&text));
    let metadata = checkpoint.join("_metadata");
    let original = std::fs::read(&metadata).unwrap();

    for offset in 0..original.len() {
        let mut flipped = original.clone();
        flipped[offset] ^= 0xff;
        std::fs::write(&metadata, &flipped).unwrap();
        let mut cfg = config(dir.path());
        cfg.restore_from = Some(checkpoint.clone());
        // Whatever the result, it is a result: a panic fails this test.
        let _ = engine.run_script(&script("m"), &cfg, &StopHandle::new());
    }
    std::fs::write(&metadata, &original).unwrap();
}

#[test]
fn a_checkpoint_that_fails_midway_leaves_no_partial_checkpoint_behind() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    world.set_fail_snapshot(true);
    let engine = engine(model("m", &world));
    let cfg = config(dir.path());

    let error = engine
        .run_script(&script("m"), &cfg, &StopHandle::new())
        .unwrap_err();

    match &error {
        RunError::Failed(cause) => {
            assert!(cause.contains("injected snapshot failure"), "{cause}")
        }
        other => panic!("not a task failure: {other}"),
    }
    // The checkpoint's directory was created before the failure; closing the job aborts the
    // pending checkpoint and disposes it.
    fn chk_dirs(path: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("chk-"))
                {
                    found.push(path.clone());
                }
                chk_dirs(&path, found);
            }
        }
    }
    let mut found = Vec::new();
    chk_dirs(&cfg.job_directory, &mut found);
    assert!(found.is_empty(), "{found:?}");
    assert_eq!(world.published(), Vec::<i64>::new());
}

/// The ids a checkpoint stores state under are the job graph's: a change to the operators or to
/// the algorithm that names them must change these on purpose, because it makes older checkpoints
/// unrestorable (Flink's `StreamGraphHasherV2` is stable for the same reason).
#[test]
fn the_operator_ids_of_the_standard_job_are_pinned() {
    let world = World::new(vec![1], true);
    let engine = engine(model("m", &world));
    let graph = koral::build_job_graph(&engine.plan(&script("m")).unwrap()).unwrap();
    let vertex = &graph.vertices()[0];
    let ids: Vec<String> = vertex
        .operator_ids()
        .iter()
        .map(|pair| pair.generated_operator_id().to_string())
        .collect();
    assert_eq!(vertex.id().to_string(), PINNED_VERTEX);
    // The last operator first and the head last.
    assert_eq!(ids, PINNED_OPERATORS);
    assert!(
        vertex
            .operator_ids()
            .iter()
            .all(|pair| pair.user_defined_operator_id().is_none())
    );
    assert_eq!(
        vertex.name(),
        "Source: ModelSource -> Calc -> ModelSink: Writer -> ModelSink: Committer"
    );
}

const PINNED_VERTEX: &str = "cbc357ccb763df2852fee8c4fc7d55f2";
const PINNED_OPERATORS: [&str; 4] = [
    "3d05135cf7d8f1375d8f655ba9d20255",
    "ba40499bacce995f15693b1735928377",
    "570f707193e0fe32f4d86d067aba243b",
    "cbc357ccb763df2852fee8c4fc7d55f2",
];

/// More than the three nodes of a SQL job, bound, translated and run: a source, two calcs
/// and a sink (which expands into a writer and a committer) are five operators of one chain.
#[test]
fn a_graph_of_more_than_three_nodes_is_translated_and_run() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world));
    // The nodes of the SQL job, rebuilt into a longer graph.
    let sql = engine.plan(&script("m")).unwrap();
    let [source, calc, sink] = sql.graph().nodes() else {
        panic!("three nodes")
    };
    let (
        koral_plan::OperatorBinding::Source(source),
        koral_plan::OperatorBinding::Calc(calc),
        koral_plan::OperatorBinding::Sink(sink),
    ) = (source.binding(), calc.binding(), sink.binding())
    else {
        panic!("source, calc, sink")
    };
    // Both columns of the source, then the id column of those.
    let select = |schema: &std::sync::Arc<koral_types::BoundSchema>, indices: &[usize]| {
        let columns = indices
            .iter()
            .map(|&index| {
                koral_plan::ProjectedColumn::new(
                    schema.arrow().field(index).name().clone(),
                    koral_plan::Expr::column(schema, index).unwrap(),
                )
            })
            .collect();
        koral_plan::CalcNode::new(schema.clone(), columns, None).unwrap()
    };
    let widen = select(source.schema(), &[1, 0]);
    let narrow = select(widen.output(), &[0]);
    assert_eq!(calc.pass_through(), Some(vec![1]));
    let mut graph = koral_plan::OperatorGraph::builder();
    let source = graph.add_source(source.clone());
    let widen = graph.add_calc(source, widen).unwrap();
    let narrow = graph.add_calc(widen, narrow).unwrap();
    graph.add_sink(narrow, sink.clone()).unwrap();
    let plan = koral_sql::JobPlan::from_graph(graph.build().unwrap()).unwrap();

    let job_graph = koral::build_job_graph(&plan).unwrap();
    assert_eq!(
        job_graph.vertices()[0].name(),
        "Source: ModelSource -> Calc -> Calc -> ModelSink: Writer -> ModelSink: Committer"
    );
    assert_eq!(job_graph.vertices()[0].operator_ids().len(), 5);

    let report = koral::run(&engine, &plan, &config(dir.path()), &StopHandle::new()).unwrap();

    assert_eq!(report.outcome, koral::Outcome::Finished);
    assert_eq!(report.records, 3);
    assert_eq!(world.published(), vec![1, 2, 3]);
}

// ---- the Calc operator in a job ------------------------------------------------------------

/// The model's script with a `WHERE` on the rows it reads (`name` is `row-<id>`).
fn filtered(id: &str, condition: &str) -> String {
    script(id).replace("FROM src;", &format!("FROM src WHERE {condition};"))
}

#[test]
fn a_where_lets_only_the_matching_rows_reach_the_sink() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=10).collect(), true);
    let engine = engine(model("m", &world));

    let report = engine
        .run_script(
            &filtered(
                "m",
                "id > 2 AND id <= 8 AND name <> 'row-5' AND NOT (id = 7)",
            ),
            &config(dir.path()),
            &StopHandle::new(),
        )
        .unwrap();

    // The source emitted all ten rows; the Calc let [3, 4, 6, 8] through.
    assert_eq!(report.outcome, Outcome::Finished);
    assert_eq!(report.records, 10);
    assert_eq!(world.published(), [3, 4, 6, 8]);
}

#[test]
fn a_where_that_matches_nothing_publishes_nothing_and_still_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=4).collect(), true);
    let engine = engine(model("m", &world));

    let report = engine
        .run_script(
            &filtered("m", "id > 100"),
            &config(dir.path()),
            &StopHandle::new(),
        )
        .unwrap();

    assert_eq!(report.outcome, Outcome::Finished);
    assert_eq!(report.records, 4);
    assert_eq!(world.published(), Vec::<i64>::new());
    assert_eq!(report.checkpoints, [1]);
}

/// The checkpoint completes and is durable, then the committer fails; the restore commits what
/// the checkpoint prepared before it takes input, and the matching rows come out once, in order.
#[test]
fn a_filtered_job_loses_and_duplicates_nothing_across_a_kill_and_a_restore() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new((1..=10).collect(), true);
    let mut connector = model("m", &world);
    connector.pace = Duration::from_millis(5);
    let engine = engine(connector);
    let script = filtered("m", "id > 3 AND id <> 7");
    let mut first = config(dir.path());
    first.checkpoint_interval = Duration::from_millis(10);

    world.set_fail_commit(true);
    let error = engine
        .run_script(&script, &first, &StopHandle::new())
        .unwrap_err();
    assert!(matches!(error, RunError::Failed(_)), "{error}");
    assert_eq!(world.published(), Vec::<i64>::new());
    let pointer = latest_checkpoint(&first.job_directory).expect("a durable checkpoint");

    world.set_fail_commit(false);
    world.clear_events();
    let mut second = config(dir.path());
    second.restore_from = Some(pointer);
    let report = engine
        .run_script(&script, &second, &StopHandle::new())
        .unwrap();

    assert_eq!(report.outcome, Outcome::Finished);
    assert!(report.restored_checkpoint.is_some());
    assert_eq!(world.published(), [4, 5, 6, 8, 9, 10]);
}

#[test]
fn a_computed_column_reaches_the_sink_with_its_values() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 2, 3], true);
    let engine = engine(model("m", &world));
    // The model sink publishes its first column as it receives it.
    let script = script("m").replace(
        "SELECT id FROM src;",
        "SELECT id * 10 + 1 FROM src WHERE name <> 'row-2';",
    );

    engine
        .run_script(&script, &config(dir.path()), &StopHandle::new())
        .unwrap();

    assert_eq!(world.published(), [11, 31]);
}

#[test]
fn an_arithmetic_error_fails_the_job_as_flinks_generated_operator_does() {
    let dir = tempfile::tempdir().unwrap();
    let world = World::new(vec![1, 0, 3], true);
    let engine = engine(model("m", &world));
    let script = script("m").replace("SELECT id FROM src;", "SELECT 6 / id FROM src;");

    let error = engine
        .run_script(&script, &config(dir.path()), &StopHandle::new())
        .unwrap_err();

    assert!(
        matches!(&error, RunError::Failed(cause) if cause.contains("division by zero")),
        "{error}"
    );
    // The row before the failing one was never committed: the checkpoint did not complete.
    assert_eq!(world.published(), Vec::<i64>::new());
}
