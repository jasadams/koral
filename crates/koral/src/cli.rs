//! The thin command line: arguments in, the same [`Engine`] API called, exit code out.
//! It owns no SQL execution and no recovery protocol.

use crate::engine::Engine;
use crate::job_dir::JobDirectory;
use crate::runner::{JobConfig, Outcome, StopHandle};
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

const USAGE: &str = "usage: koral run --job-dir <dir> [--restore <checkpoint>|latest] \
[--checkpoint-interval-ms <n>] [--allow-non-restored-state] <script.sql>";

/// A parsed command line.
#[derive(Debug)]
pub struct RunCommand {
    pub script: PathBuf,
    pub config: JobConfig,
}

/// Parses `args` (without the program name).
pub fn parse(args: &[String]) -> Result<RunCommand, String> {
    let mut args = args.iter();
    match args.next().map(String::as_str) {
        Some("run") => {}
        Some(other) => return Err(format!("unknown command '{other}'")),
        None => return Err("missing command".into()),
    }
    let mut job_dir = None;
    let mut restore = None;
    let mut interval = None;
    let mut allow_non_restored_state = false;
    let mut script = None;
    while let Some(arg) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .cloned()
                .ok_or_else(|| format!("{name} needs a value"))
        };
        match arg.as_str() {
            "--job-dir" => job_dir = Some(PathBuf::from(value("--job-dir")?)),
            "--restore" => restore = Some(PathBuf::from(value("--restore")?)),
            "--checkpoint-interval-ms" => {
                let text = value("--checkpoint-interval-ms")?;
                let millis = text
                    .parse::<u64>()
                    .map_err(|_| "--checkpoint-interval-ms is not a number".to_owned())?;
                interval = Some(Duration::from_millis(millis));
            }
            "--allow-non-restored-state" => allow_non_restored_state = true,
            flag if flag.starts_with("--") => return Err(format!("unknown option '{flag}'")),
            path => {
                if script.replace(PathBuf::from(path)).is_some() {
                    return Err("more than one script".into());
                }
            }
        }
    }
    let mut config = JobConfig::new(job_dir.ok_or("--job-dir is required")?);
    config.restore_from = restore;
    config.allow_non_restored_state = allow_non_restored_state;
    if let Some(interval) = interval {
        config.checkpoint_interval = interval;
    }
    Ok(RunCommand {
        script: script.ok_or("a script is required")?,
        config,
    })
}

/// Runs the command line against `engine`. Returns the process exit code: 0 when the job
/// finished or was stopped with its final checkpoint committed, 1 when it failed, 2 for a
/// usage error.
pub fn run(args: &[String], engine: &Engine, out: &mut dyn Write, err: &mut dyn Write) -> i32 {
    run_with_stop(args, engine, &StopHandle::new(), out, err)
}

/// Makes SIGINT and SIGTERM request a stop on `stop`.
///
/// The handlers only set a flag, so they are async-signal-safe and a second signal changes
/// nothing: the loop observes the flag between steps, takes the final checkpoint, commits it
/// once it is durable and returns. The default termination action is replaced for the life of
/// the process.
pub fn stop_on_signals(stop: &StopHandle) -> std::io::Result<()> {
    for signal in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        signal_hook::flag::register(signal, stop.flag())?;
    }
    Ok(())
}

/// [`run`], with SIGINT and SIGTERM stopping the job gracefully. This is what the binary calls.
pub fn run_until_signalled(
    args: &[String],
    engine: &Engine,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> i32 {
    let stop = StopHandle::new();
    if let Err(error) = stop_on_signals(&stop) {
        let _ = writeln!(err, "koral: cannot install signal handlers: {error}");
        return 1;
    }
    run_with_stop(args, engine, &stop, out, err)
}

fn run_with_stop(
    args: &[String],
    engine: &Engine,
    stop: &StopHandle,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> i32 {
    let command = match parse(args) {
        Ok(command) => command,
        Err(message) => {
            let _ = writeln!(err, "koral: {message}\n{USAGE}");
            return 2;
        }
    };
    let mut command = command;
    if command.config.restore_from.as_deref() == Some(std::path::Path::new("latest")) {
        match JobDirectory::latest_checkpoint(&command.config.job_directory) {
            Ok(Some(path)) => command.config.restore_from = Some(path),
            Ok(None) => {
                let _ = writeln!(
                    err,
                    "koral: the job directory holds no completed checkpoint"
                );
                return 1;
            }
            Err(error) => {
                let _ = writeln!(err, "koral: cannot look for a checkpoint: {error}");
                return 1;
            }
        }
    }
    let script = match std::fs::read_to_string(&command.script) {
        Ok(script) => script,
        Err(error) => {
            let _ = writeln!(err, "koral: cannot read the script: {error}");
            return 1;
        }
    };
    match engine.run_script(&script, &command.config, stop) {
        Ok(report) => {
            let outcome = match report.outcome {
                Outcome::Finished => "finished",
                Outcome::Stopped => "stopped",
            };
            let _ = writeln!(
                out,
                "{outcome}: job {:032x} generation {}, {} checkpoints, last {}",
                report.identity.job_id,
                report.identity.generation,
                report.checkpoints.len(),
                report
                    .last_checkpoint
                    .as_deref()
                    .map_or("none".into(), |path| path.display().to_string()),
            );
            0
        }
        Err(error) => {
            let _ = writeln!(err, "koral: {error}");
            // Whatever the failed run completed is the frontier a restart resumes from.
            if let Ok(Some(path)) = JobDirectory::latest_checkpoint(&command.config.job_directory) {
                let _ = writeln!(err, "koral: last completed checkpoint: {}", path.display());
            }
            1
        }
    }
}
