#![forbid(unsafe_code)]
mod storage;
use koral_connector_api::FileBinding;
use koral_state_rocksdb::Budget;
use koral_types::Limits;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub sql: String,
    pub files: FileBinding,
    pub directory: PathBuf,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub backend: Budget,
    pub checkpoint_every: u64,
}

use fs2::FileExt;
use koral_aggregate_api::Registry;
use koral_checkpoint::{Frontier, Identity, ObjectId, Storage};
use koral_connector_file::{FileSink, FileSource, digest};
use koral_operator_api::Source;
use koral_runtime::Runner;
use koral_state_rocksdb::Rocks;
use koral_types::Result;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::MetadataExt,
    path::Path,
};
fn object(path: &Path) -> Result<ObjectId> {
    let m = fs::metadata(path)?;
    Ok(ObjectId {
        device: m.dev(),
        inode: m.ino(),
    })
}
fn no_symlink(path: &Path) -> Result<()> {
    for ancestor in path.ancestors() {
        if fs::symlink_metadata(ancestor).is_ok_and(|m| m.file_type().is_symlink()) {
            return Err("symlink paths unsupported".into());
        }
    }
    Ok(())
}
fn absolute(path: &Path) -> Result<PathBuf> {
    if !path.is_absolute() {
        return Err("job paths must be absolute".into());
    }
    no_symlink(path)?;
    if path.exists() {
        Ok(fs::canonicalize(path)?)
    } else {
        let parent = path.parent().ok_or("path requires parent")?;
        Ok(fs::canonicalize(parent)?.join(path.file_name().ok_or("path requires filename")?))
    }
}
pub fn run(job: Job) -> Result<Frontier> {
    job.files.validate(&job.limits)?;
    if job.checkpoint_every == 0 {
        return Err("checkpoint interval must be positive".into());
    }
    let mut registry = Registry::default();
    koral_aggregates::register(&mut registry)?;
    let compiled = koral_sql::compile(&job.sql, &job.files.relation, &job.files.schema, &registry)?;
    let execution = koral_aggregate_execution::Execution::new(
        compiled.plan.clone(),
        compiled.bindings,
        job.limits.state_bytes,
    )?;
    let operator = koral_operator_group::Group {
        plan: compiled.plan.clone(),
        execution,
        key_limit: job.limits.key_bytes,
    };
    let input = absolute(&job.files.input)?;
    let output = absolute(&job.files.output)?;
    let directory = absolute(&job.directory)?;
    if input == output
        || input.starts_with(&directory)
        || output.starts_with(&directory)
        || directory.starts_with(&input)
        || directory.starts_with(&output)
        || (output.exists() && object(&input)? == object(&output)?)
    {
        return Err("input/output/job paths alias".into());
    }
    let mut source = FileSource::open(&input, job.files.schema.clone(), job.limits.record_bytes)?;
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(
            1u32,
            "file-truncate-replay-v1",
            "operator-group-v1",
            &compiled.plan,
            &job.limits,
            &job.backend,
            &source.fingerprint,
            source.identity_stamp(),
            &input,
            &output
        ))?)
    );
    if !directory.exists() {
        fs::create_dir(&directory)?;
        storage::sync_directory(directory.parent().ok_or("job parent missing")?)?;
    }
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join("LOCK"))?;
    lock.try_lock_exclusive().map_err(|_| "job already owned")?;
    if !fs::symlink_metadata(directory.join("LOCK"))?.is_file()
        || !lock.metadata()?.is_file()
        || lock.metadata()?.nlink() != 1
    {
        return Err("unsafe job lock".into());
    }
    storage::validate_metadata_paths(&directory)?;
    let identity_path = directory.join("identity.json");
    let frontier_path = directory.join("frontier.json");
    let mut identity: Identity = if identity_path.exists() {
        storage::read(&identity_path)?
    } else {
        if fs::read_dir(&directory)?.any(|e| e.map(|e| e.file_name() != "LOCK").unwrap_or(true))
            || output.exists()
        {
            return Err("new bootstrap requires clean job directory and absent output".into());
        }
        let id = Identity {
            version: 1,
            job: storage::nonce()?,
            fingerprint: fingerprint.clone(),
            input: object(&input)?,
            output: None,
            generation: 0,
        };
        storage::atomic(&directory, "identity.json", &id)?;
        id
    };
    if identity.version != 1
        || identity.fingerprint != fingerprint
        || identity.input != object(&input)?
    {
        return Err("job identity/input/plan fingerprint mismatch".into());
    }
    identity.generation = identity
        .generation
        .checked_add(1)
        .ok_or("generation overflow")?;
    storage::atomic(&directory, "identity.json", &identity)?;
    let storage = storage::LocalStorage {
        directory: directory.clone(),
    };
    storage.fault_point("generation", 0)?;
    let mut frontier = if frontier_path.exists() {
        let f: Frontier = storage::read(&frontier_path)?;
        f.validate(&identity)?;
        Some(f)
    } else {
        None
    };
    let mut bootstrap_output = None;
    if let Some(expected) = &identity.output {
        if object(&output)? != *expected {
            return Err("output object replaced".into());
        }
    } else {
        if frontier.is_some() || output.exists() {
            return Err("interrupted bootstrap has unowned output".into());
        }
        let f = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&output)?;
        f.sync_all()?;
        storage::sync_directory(output.parent().ok_or("output parent missing")?)?;
        storage.fault_point("output-created", 0)?;
        let metadata = f.metadata()?;
        identity.output = Some(ObjectId {
            device: metadata.dev(),
            inode: metadata.ino(),
        });
        storage::atomic(&directory, "identity.json", &identity)?;
        storage.fault_point("output-owned", 0)?;
        bootstrap_output = Some(f);
    }
    if frontier.is_none() && fs::metadata(&output)?.len() != 0 {
        return Err("bootstrap output is not empty".into());
    }
    source.verify()?;
    let working = directory.join(format!("work-{}", identity.generation));
    let state = if let Some(f) = &frontier {
        let artifact = storage.validate(f)?;
        Rocks::restore(&artifact, &working, job.backend.clone())?
    } else {
        Rocks::open(&working, job.backend.clone())?
    };
    storage.fault_point("before-output-open", 0)?;
    let initial_digest = digest(&mut File::open(&output)?, 0)?;
    let expected = identity.output.as_ref().ok_or("missing output identity")?;
    let output_identity = (expected.device, expected.inode);
    let sink = if let Some(f) = &frontier {
        FileSink::restore(
            &output,
            output_identity,
            f.output_len,
            &f.output_digest,
            job.limits.output_bytes,
        )?
    } else {
        if let Some(file) = bootstrap_output {
            FileSink::restore_owned(
                file,
                &output,
                output_identity,
                0,
                &initial_digest,
                job.limits.output_bytes,
            )?
        } else {
            FileSink::restore(
                &output,
                output_identity,
                0,
                &initial_digest,
                job.limits.output_bytes,
            )?
        }
    };
    let mut runner = Runner::new(
        Box::new(source),
        Box::new(sink),
        Box::new(state),
        Box::new(operator),
        Box::new(storage),
        job.checkpoint_every,
    );
    if frontier.is_none() {
        let mut f = Frontier {
            version: 1,
            job: identity.job.clone(),
            fingerprint,
            generation: identity.generation,
            checkpoint: String::new(),
            offset: 0,
            sequence: 0,
            output_len: 0,
            output_digest: initial_digest,
            completed: false,
        };
        runner.checkpoint(&mut f)?;
        frontier = Some(f);
    }
    let mut frontier = frontier.ok_or("missing initial frontier")?;
    frontier.generation = identity.generation;
    let result = runner.run(frontier);
    drop(runner);
    drop(lock);
    result
}
