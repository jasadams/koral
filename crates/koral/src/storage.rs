use koral_checkpoint::{Frontier, Storage};
use koral_connector_file::digest;
use koral_types::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    let file = File::open(path)?;
    if !fs::symlink_metadata(path)?.is_file()
        || !file.metadata()?.is_file()
        || file.metadata()?.nlink() != 1
    {
        return Err("unsafe metadata object".into());
    }
    if file.metadata()?.len() > 1024 * 1024 {
        return Err("metadata bound exceeded".into());
    }
    Ok(serde_json::from_reader(file)?)
}
pub fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}
pub fn atomic<T: Serialize>(directory: &Path, name: &str, value: &T) -> Result<()> {
    validate_metadata_paths(directory)?;
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > 1024 * 1024 {
        return Err("metadata bound exceeded".into());
    }
    let temp = directory.join(format!("{name}.pending-{}", nonce()?));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temp, directory.join(name))?;
    sync_directory(directory)
}
pub fn validate_metadata_paths(directory: &Path) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == "identity.json"
            || name == "frontier.json"
            || name.starts_with("identity.json.pending")
            || name.starts_with("frontier.pending")
            || name.starts_with("frontier.json.pending")
        {
            let metadata = fs::symlink_metadata(entry.path())?;
            if !metadata.is_file() || metadata.nlink() != 1 {
                return Err("unsafe metadata alias or pending file".into());
            }
        }
    }
    Ok(())
}
#[derive(Serialize, Deserialize, PartialEq, Eq, Debug)]
struct Artifact {
    length: u64,
    digest: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    frontier: Frontier,
    files: BTreeMap<String, Artifact>,
}
fn files(directory: &Path) -> Result<BTreeMap<String, Artifact>> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| "non-UTF8 artifact name")?;
        if name == "manifest.json" {
            continue;
        }
        if !entry.file_type()?.is_file() || name.contains('/') || out.len() >= 4096 {
            return Err("invalid checkpoint artifact".into());
        }
        let mut file = File::open(entry.path())?;
        let length = file.metadata()?.len();
        let hash = digest(&mut file, length)?;
        out.insert(
            name,
            Artifact {
                length,
                digest: hash,
            },
        );
    }
    Ok(out)
}
pub struct LocalStorage {
    pub directory: PathBuf,
}
impl LocalStorage {
    pub fn validate(&self, frontier: &Frontier) -> Result<PathBuf> {
        let path = self.capture_path(&frontier.checkpoint);
        let manifest: Manifest = read(&path.join("manifest.json"))?;
        if manifest.version != 1
            || manifest.frontier != *frontier
            || manifest.files.is_empty()
            || manifest.files != files(&path)?
        {
            return Err("selected checkpoint manifest/artifact mismatch".into());
        }
        Ok(path)
    }
}
impl Storage for LocalStorage {
    fn capture_path(&self, id: &str) -> PathBuf {
        self.directory.join(id)
    }
    fn publish(&mut self, frontier: &Frontier) -> Result<()> {
        validate_metadata_paths(&self.directory)?;
        let path = self.capture_path(&frontier.checkpoint);
        let artifacts = files(&path)?;
        for name in artifacts.keys() {
            File::open(path.join(name))?.sync_all()?;
        }
        let manifest = Manifest {
            version: 1,
            frontier: frontier.clone(),
            files: artifacts,
        };
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path.join("manifest.json"))?;
        let manifest_bytes = serde_json::to_vec(&manifest)?;
        if manifest_bytes.len() > 1024 * 1024 {
            return Err("checkpoint manifest bound exceeded".into());
        }
        file.write_all(&manifest_bytes)?;
        file.sync_all()?;
        drop(file);
        sync_directory(&path)?;
        sync_directory(&self.directory)?;
        self.fault_point("before-publication", frontier.sequence)?;
        let pending = self
            .directory
            .join(format!("frontier.pending-{}", nonce()?));
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&pending)?;
        file.write_all(&serde_json::to_vec(frontier)?)?;
        file.sync_all()?;
        drop(file);
        if std::env::var("KORAL_PUBLICATION_ERROR").as_deref() == Ok("before-rename") {
            return Err("injected publication I/O failure before rename".into());
        }
        fs::rename(pending, self.directory.join("frontier.json"))?;
        if std::env::var("KORAL_PUBLICATION_ERROR").as_deref() == Ok("after-rename") {
            return Err("injected ambiguous publication I/O failure".into());
        }
        sync_directory(&self.directory)
    }
    fn fault_point(&self, point: &str, sequence: u64) -> Result<()> {
        if std::env::var("KORAL_PAUSE").as_deref() == Ok(&format!("{point}:{sequence}")) {
            let path = self.directory.join("fault-ready");
            let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
            file.write_all(format!("{point}:{sequence}").as_bytes())?;
            file.sync_all()?;
            while !self.directory.join("fault-release").exists() {
                std::thread::park_timeout(std::time::Duration::from_millis(10));
            }
        }
        Ok(())
    }
}
pub fn nonce() -> Result<String> {
    let mut bytes = [0u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}
