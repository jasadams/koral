//! The `koral` command line, also for applications that build their own binary to add
//! their own functions:
//!
//! ```no_run
//! # use datafusion::logical_expr::ScalarUDF;
//! # fn my_functions() -> Vec<ScalarUDF> { Vec::new() }
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     koral::cli::main(my_functions()).await
//! }
//! ```

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use datafusion::logical_expr::ScalarUDF;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser)]
#[command(version, about = "Koral: a simple streaming SQL engine")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a SQL job until it finishes or is stopped (Ctrl-C or SIGTERM).
    Run {
        /// The job script.
        script: PathBuf,
        /// Directory for the job's checkpoints. A job resumes from its checkpoint here.
        #[arg(long, env = "KORAL_STATE_DIR")]
        state_dir: PathBuf,
        /// How often to checkpoint, in milliseconds.
        #[arg(long, env = "KORAL_CHECKPOINT_INTERVAL_MS", default_value_t = 10_000)]
        checkpoint_interval_ms: u64,
    },
}

/// Parse the command line and run it, with the application's scalar functions
/// available to jobs (see [`crate::plan_with`]).
pub async fn main(functions: Vec<ScalarUDF>) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    match Cli::parse().command {
        Command::Run {
            script,
            state_dir,
            checkpoint_interval_ms,
        } => {
            let text = std::fs::read_to_string(&script).with_context(|| format!("read {}", script.display()))?;
            let job = crate::plan_with(&text, &functions).await?;
            let config = crate::JobConfig {
                state_dir,
                checkpoint_interval: Duration::from_millis(checkpoint_interval_ms),
            };
            let (stop, stopped) = tokio::sync::watch::channel(false);
            tokio::spawn(async move {
                let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
                tracing::info!("stopping after the current batch");
                let _ = stop.send(true);
            });
            crate::run(job, &config, stopped).await?;
            Ok(())
        }
    }
}
