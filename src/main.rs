//! The `koral` command line.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::time::Duration;

/// Koral allocates with jemalloc: on the one large-state workload measured (6.5 GB), peak
/// memory was about 30% lower than with the system allocator. The library's tests keep the
/// system allocator; `tests/it/allocator.rs` checks that the binary does not.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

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
        /// Keys of each continuously updated GROUP BY, and of each window, kept in memory;
        /// the rest are read from the state store when needed.
        #[arg(long, env = "KORAL_GROUP_CACHE", default_value_t = koral::group::CACHE_GROUPS)]
        group_cache: usize,
        /// The unpacked bytes each source partition's reader holds: the batch being
        /// unpacked, the records and rows being decoded, and the slices waiting for the
        /// source instance. The reader stops unpacking when it holds this many unpacked
        /// bytes, so it can go over by one record batch. Plain bytes.
        #[arg(
            long,
            env = "KORAL_READ_BUFFER_SIZE",
            default_value_t = koral::connector::DEFAULT_READ_BUFFER_SIZE
        )]
        read_buffer_size: usize,
        /// Process each input batch as a whole, as in Flink's mini-batch mode, instead of
        /// giving the same rows as feeding one record at a time.
        #[arg(long, env = "KORAL_MINI_BATCH_ENABLED", default_value_t = false)]
        mini_batch_enabled: bool,
        /// How many cores the job may use (default: every core available).
        #[arg(long, env = "KORAL_CORES", default_value_t = available_cores())]
        cores: usize,
        #[command(flatten)]
        state_store: koral::state::options::StateStoreOptions,
    },
}

/// The cores available to this process, the default for `--cores`.
fn available_cores() -> usize {
    std::thread::available_parallelism()
        .map(|cores| cores.get())
        .unwrap_or(1)
}

#[tokio::main]
async fn main() -> Result<()> {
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
            group_cache,
            read_buffer_size,
            mini_batch_enabled,
            cores,
            state_store,
        } => {
            let text = std::fs::read_to_string(&script).with_context(|| format!("read {}", script.display()))?;
            let job = koral::plan(&text).await?;
            let config = koral::JobConfig {
                state_dir,
                checkpoint_interval: Duration::from_millis(checkpoint_interval_ms),
                group_cache,
                read_buffer_size,
                mini_batch_enabled,
                cores,
                state_store,
                chunk_keys: koral::pipeline::STEP_CHUNK_KEYS,
                channel_capacity: 2,
                hook: None,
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
            koral::run(job, &config, stopped).await?;
            Ok(())
        }
    }
}
