//! Durable job identity and exclusive local ownership.
//!
//! A job directory holds `lock`, `identity` and the checkpoints of every generation:
//!
//! ```text
//! <job-dir>/lock                 exclusive advisory lock, held for the life of the owner
//! <job-dir>/identity             job id, generation, plan fingerprint (text, one key per line)
//! <job-dir>/checkpoints/gen-<n>/ checkpoint storage of generation n
//! ```
//!
//! # Persistence sequence
//!
//! 1. Create the directory; open `lock`; take the exclusive lock without blocking. A process
//!    that dies releases it, so a crash never leaves the directory owned.
//! 2. Only the lock holder touches `identity` or `identity.tmp`. A leftover `identity.tmp` is
//!    a crashed writer's and is removed.
//! 3. Read `identity`. A file that does not parse is an error and is never regenerated, so a
//!    torn or foreign file cannot silently restart the job under a new identity.
//! 4. The next identity is the same job id with generation + 1 (or a new id and generation 1).
//!    It is written to `identity.tmp`, synced, renamed over `identity`, and the directory is
//!    synced. The generation is therefore durable before the attempt does anything else, and a
//!    crash at any point leaves either the old identity or the new one, never a mixture.
//!
//! A restore names a checkpoint under this directory's `checkpoints/gen-<n>/<job-id>/chk-<m>`: one
//! outside it, or of another job, or without published metadata, is refused. Whether the
//! checkpoint's state fits the job is decided by the runtime's restore, by operator identity
//! (`OperatorIDPair`), not by a fingerprint of the plan.
//!
//! A local lock is not a distributed lease and does not fence a remote writer: fencing of
//! external effects belongs to each connector's own protocol.

use crate::error::OwnershipError;
use koral_runtime::coordination::JobId;
use koral_runtime::jobgraph::AbstractId;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const MAGIC: &str = "koral-job 1";

/// What the directory remembers about the job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobIdentity {
    pub job_id: u128,
    /// Starts at 1; each owner of the directory takes the next one, durably, before it runs.
    pub generation: u64,
}

impl JobIdentity {
    fn render(&self) -> String {
        format!(
            "{MAGIC}\nid={:032x}\ngeneration={}\n",
            self.job_id, self.generation
        )
    }

    fn parse(text: &str) -> Option<Self> {
        let mut lines = text.lines();
        if lines.next()? != MAGIC {
            return None;
        }
        let id = lines.next()?.strip_prefix("id=")?;
        let generation = lines.next()?.strip_prefix("generation=")?;
        // A directory written before operator identity replaced the plan fingerprint has a
        // `plan=` line, which is ignored.
        match lines.next() {
            None => {}
            Some(line) if line.starts_with("plan=") && lines.next().is_none() => {}
            Some(_) => return None,
        }
        if id.len() != 32 {
            return None;
        }
        let generation = generation.parse::<u64>().ok()?;
        if generation == 0 {
            return None;
        }
        Some(Self {
            job_id: u128::from_str_radix(id, 16).ok()?,
            generation,
        })
    }
}

/// The owned job directory. Dropping it releases the lock.
#[derive(Debug)]
pub struct JobDirectory {
    root: PathBuf,
    identity: JobIdentity,
    _lock: File,
}

fn io_error(operation: &'static str) -> impl FnOnce(io::Error) -> OwnershipError {
    move |source| OwnershipError::Io { operation, source }
}

impl JobDirectory {
    /// Takes exclusive ownership of `root` and durably advances its generation.
    ///
    /// With `restore`, the checkpoint must be a published checkpoint of this job under the
    /// directory.
    pub fn acquire(root: &Path, restore: Option<&Path>) -> Result<Self, OwnershipError> {
        fs::create_dir_all(root).map_err(io_error("create"))?;
        // Every later path, and the checkpoint storage, needs an absolute directory.
        let root = &root.canonicalize().map_err(io_error("resolve"))?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("lock"))
            .map_err(io_error("open lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(OwnershipError::Owned(root.to_owned())),
            Err(TryLockError::Error(source)) => {
                return Err(OwnershipError::Io {
                    operation: "lock",
                    source,
                });
            }
        }
        // A temporary file is left only by a crashed owner, and only the owner may write it.
        match fs::remove_file(root.join("identity.tmp")) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_error("remove temporary identity")(error)),
        }
        let previous = match fs::read_to_string(root.join("identity")) {
            Ok(text) => Some(
                JobIdentity::parse(&text)
                    .ok_or_else(|| OwnershipError::CorruptIdentity(root.join("identity")))?,
            ),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(io_error("read identity")(error)),
        };
        if let Some(restore) = restore {
            check_restore_source(root, restore, previous.map(|previous| previous.job_id))?;
        }
        let identity = match previous {
            Some(previous) => JobIdentity {
                job_id: previous.job_id,
                generation: previous
                    .generation
                    .checked_add(1)
                    .ok_or(OwnershipError::GenerationExhausted)?,
            },
            None => JobIdentity {
                job_id: new_job_id(),
                generation: 1,
            },
        };
        persist(root, &identity)?;
        let directory = Self {
            root: root.to_owned(),
            identity,
            _lock: lock,
        };
        let checkpoints = directory.checkpoint_directory();
        fs::create_dir_all(&checkpoints).map_err(io_error("create checkpoint directory"))?;
        File::open(&checkpoints)
            .and_then(|handle| handle.sync_all())
            .map_err(io_error("sync checkpoint directory"))?;
        Ok(directory)
    }

    pub fn identity(&self) -> JobIdentity {
        self.identity
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Where this generation writes its checkpoints. A generation never writes into
    /// another's directory, so a run without a restore cannot collide with, or read,
    /// an earlier run's checkpoints.
    pub fn checkpoint_directory(&self) -> PathBuf {
        self.root
            .join("checkpoints")
            .join(format!("gen-{}", self.identity.generation))
    }
}

/// Checks that `restore` is (or contains) a published checkpoint at
/// `<root>/checkpoints/gen-<n>/<job-id>/chk-<m>`, where `<job-id>` is this directory's job: a
/// checkpoint of another job copied under it is refused.
fn check_restore_source(
    root: &Path,
    restore: &Path,
    job_id: Option<u128>,
) -> Result<(), OwnershipError> {
    let foreign = || OwnershipError::ForeignCheckpoint(restore.to_owned());
    let text = restore.to_string_lossy();
    let path = PathBuf::from(text.strip_prefix("file:").unwrap_or(&text));
    let path = path.canonicalize().map_err(|_| foreign())?;
    let checkpoints = root
        .join("checkpoints")
        .canonicalize()
        .map_err(|_| foreign())?;
    let relative = path.strip_prefix(&checkpoints).map_err(|_| foreign())?;
    let mut components = relative.components();
    components.next().ok_or_else(foreign)?;
    let job = components.next().ok_or_else(foreign)?;
    let expected = job_id.map(|id| JobId::new(id).to_string());
    if expected.as_deref() != job.as_os_str().to_str() {
        return Err(foreign());
    }
    let published = path.join("_metadata").is_file()
        || (path.file_name().is_some_and(|name| name == "_metadata") && path.is_file());
    if !published {
        return Err(OwnershipError::NoCheckpoint(restore.to_owned()));
    }
    Ok(())
}

impl JobDirectory {
    /// The newest published checkpoint under `root`: the highest checkpoint id of the highest
    /// generation that has one. A checkpoint counts once its `_metadata` is published, so a
    /// checkpoint a failed run left half-written is skipped. This is the frontier a restore
    /// without an explicit path resumes from.
    pub fn latest_checkpoint(root: &Path) -> io::Result<Option<PathBuf>> {
        let mut best: Option<((u64, u64), PathBuf)> = None;
        let checkpoints = root.join("checkpoints");
        let generations = match fs::read_dir(&checkpoints) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        for generation in generations.flatten() {
            let Some(number) = numbered(&generation.path(), "gen-") else {
                continue;
            };
            for job in fs::read_dir(generation.path())?.flatten() {
                if !job.path().is_dir() {
                    continue;
                }
                for checkpoint in fs::read_dir(job.path())?.flatten() {
                    let path = checkpoint.path();
                    let Some(id) = numbered(&path, "chk-") else {
                        continue;
                    };
                    if path.join("_metadata").is_file()
                        && best.as_ref().is_none_or(|(key, _)| (number, id) > *key)
                    {
                        best = Some(((number, id), path));
                    }
                }
            }
        }
        Ok(best.map(|(_, path)| path))
    }
}

fn numbered(path: &Path, prefix: &str) -> Option<u64> {
    path.file_name()?
        .to_str()?
        .strip_prefix(prefix)?
        .parse()
        .ok()
}

fn new_job_id() -> u128 {
    let mut id = 0u128;
    for byte in AbstractId::new_random().bytes() {
        id = (id << 8) | u128::from(byte);
    }
    id
}

fn persist(root: &Path, identity: &JobIdentity) -> Result<(), OwnershipError> {
    let temporary = root.join("identity.tmp");
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(io_error("create identity"))?;
    file.write_all(identity.render().as_bytes())
        .map_err(io_error("write identity"))?;
    file.sync_all().map_err(io_error("sync identity"))?;
    drop(file);
    fs::rename(&temporary, root.join("identity")).map_err(io_error("publish identity"))?;
    File::open(root)
        .and_then(|directory| directory.sync_all())
        .map_err(io_error("sync directory"))
}
