#![forbid(unsafe_code)]
use koral_connector_api::{Sink, Source};
use koral_types::{Change, Column, Kind, Record, Result, Value};
use serde::{
    Deserialize,
    de::{MapAccess, Visitor},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, Metadata, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

pub fn digest(file: &mut File, len: u64) -> Result<String> {
    let position = file.stream_position()?;
    file.seek(SeekFrom::Start(0))?;
    let result = (|| {
        let mut hash = Sha256::new();
        let mut left = len;
        let mut bytes = [0u8; 65536];
        while left > 0 {
            let n = file.read(&mut bytes[..left.min(65536) as usize])?;
            if n == 0 {
                return Err("short file prefix".into());
            }
            hash.update(&bytes[..n]);
            left -= n as u64;
        }
        Ok(format!("{:x}", hash.finalize()))
    })();
    file.seek(SeekFrom::Start(position))?;
    result
}
fn stamp(m: &Metadata) -> (u64, u64, u64, i64, i64, i64, i64) {
    (
        m.dev(),
        m.ino(),
        m.len(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
    )
}
pub struct FileSource {
    reader: BufReader<File>,
    path: PathBuf,
    original: Metadata,
    pub fingerprint: String,
    schema: Vec<Column>,
    limit: usize,
    offset: u64,
}
impl FileSource {
    pub fn identity_stamp(&self) -> (u64, u64, u64, i64, i64, i64, i64) {
        stamp(&self.original)
    }
    pub fn open(path: &Path, schema: Vec<Column>, limit: usize) -> Result<Self> {
        let mut file = File::open(path)?;
        let original = file.metadata()?;
        if !original.is_file() || original.nlink() != 1 {
            return Err("input must be regular and exclusively linked".into());
        }
        let fingerprint = digest(&mut file, original.len())?;
        let mut source = Self {
            reader: BufReader::new(file),
            path: path.into(),
            original,
            fingerprint,
            schema,
            limit,
            offset: 0,
        };
        source.verify()?;
        Ok(source)
    }
}
struct Fields(BTreeMap<String, serde_json::Value>);
impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct FieldsVisitor;
        impl<'de> Visitor<'de> for FieldsVisitor {
            type Value = Fields;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("unique object fields")
            }
            fn visit_map<M: MapAccess<'de>>(
                self,
                mut map: M,
            ) -> std::result::Result<Fields, M::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, serde_json::Value>()? {
                    if fields.insert(key, value).is_some() {
                        return Err(serde::de::Error::custom("duplicate field"));
                    }
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(FieldsVisitor)
    }
}
impl Source for FileSource {
    fn next(&mut self) -> Result<Option<Record>> {
        let start = self.offset;
        let mut bytes = Vec::new();
        loop {
            let available = self.reader.fill_buf()?;
            if available.is_empty() {
                break;
            }
            let n = available
                .iter()
                .position(|b| *b == b'\n')
                .map(|i| i + 1)
                .unwrap_or(available.len());
            if bytes.len().checked_add(n).ok_or("record length overflow")? > self.limit {
                return Err("input record byte bound exceeded".into());
            }
            let newline = available[n - 1] == b'\n';
            bytes.extend_from_slice(&available[..n]);
            self.reader.consume(n);
            self.offset += n as u64;
            if newline {
                break;
            }
        }
        if bytes.is_empty() {
            return Ok(None);
        }
        let Fields(mut fields) = serde_json::from_slice(&bytes)?;
        if fields.len() != self.schema.len() {
            return Err("missing or unknown input field".into());
        }
        let mut values = Vec::with_capacity(self.schema.len());
        for c in &self.schema {
            let value = fields.remove(&c.name).ok_or("missing field")?;
            values.push(match (&c.kind, value) {
                (_, serde_json::Value::Null) if c.nullable => Value::Null,
                (Kind::Varchar, serde_json::Value::String(s)) => Value::Varchar(s),
                (Kind::BigInt, serde_json::Value::Number(n)) => {
                    Value::BigInt(n.as_i64().ok_or("exact BIGINT required")?)
                }
                _ => return Err("input type or nullability mismatch".into()),
            });
        }
        Ok(Some(Record {
            start,
            end: self.offset,
            values,
        }))
    }
    fn seek(&mut self, offset: u64) -> Result<()> {
        if offset > self.original.len() {
            return Err("source frontier beyond input".into());
        }
        self.reader.seek(SeekFrom::Start(offset))?;
        self.offset = offset;
        Ok(())
    }
    fn verify(&mut self) -> Result<()> {
        if self.reader.get_ref().metadata()?.nlink() != 1
            || !std::fs::symlink_metadata(&self.path)?.is_file()
        {
            return Err("input path or link ownership changed".into());
        }
        if stamp(&self.reader.get_ref().metadata()?) != stamp(&self.original)
            || stamp(&std::fs::metadata(&self.path)?) != stamp(&self.original)
        {
            return Err("immutable input object changed".into());
        }
        if digest(self.reader.get_mut(), self.original.len())? != self.fingerprint {
            return Err("immutable input digest changed".into());
        }
        Ok(())
    }
}
pub struct FileSink {
    file: File,
    limit: usize,
    path: PathBuf,
    identity: (u64, u64),
}
struct Bounded(Vec<u8>, usize);
impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.1.saturating_sub(self.0.len()) {
            return Err(std::io::Error::other("output bound exceeded"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl FileSink {
    pub fn restore(
        path: &Path,
        identity: (u64, u64),
        len: u64,
        expected: &str,
        limit: usize,
    ) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        Self::restore_owned(file, path, identity, len, expected, limit)
    }
    pub fn restore_owned(
        mut file: File,
        path: &Path,
        identity: (u64, u64),
        len: u64,
        expected: &str,
        limit: usize,
    ) -> Result<Self> {
        Self::validate_object(&file, path, identity)?;
        if !file.metadata()?.is_file()
            || file.metadata()?.len() < len
            || digest(&mut file, len)? != expected
        {
            return Err("invalid committed output prefix".into());
        }
        file.set_len(len)?;
        file.sync_all()?;
        file.seek(SeekFrom::Start(len))?;
        Ok(Self {
            file,
            limit,
            path: path.into(),
            identity,
        })
    }
    fn validate_object(file: &File, path: &Path, identity: (u64, u64)) -> Result<()> {
        let actual = file.metadata()?;
        let named = std::fs::symlink_metadata(path)?;
        if !actual.is_file()
            || actual.nlink() != 1
            || (actual.dev(), actual.ino()) != identity
            || !named.is_file()
            || named.nlink() != 1
            || (named.dev(), named.ino()) != identity
        {
            return Err("output descriptor identity or link ownership mismatch".into());
        }
        Ok(())
    }
}
impl Sink for FileSink {
    fn stage(&self, change: &Change) -> Result<Vec<u8>> {
        let mut out = Bounded(Vec::new(), self.limit);
        serde_json::to_writer(&mut out, change)?;
        out.write_all(b"\n")?;
        Ok(out.0)
    }
    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        Self::validate_object(&self.file, &self.path, self.identity)?;
        self.file.write_all(bytes)?;
        Ok(())
    }
    fn flush(&mut self) -> Result<(u64, String)> {
        Self::validate_object(&self.file, &self.path, self.identity)?;
        self.file.sync_all()?;
        let len = self.file.metadata()?.len();
        Ok((len, digest(&mut self.file, len)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_ndjson_fields_types_final_record_and_immutability() {
        let root = PathBuf::from(format!(
            "/tmp/opencode/koral-source-unit-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let input = root.join("input");
        let schema = vec![
            Column {
                name: "key".into(),
                kind: Kind::Varchar,
                nullable: false,
            },
            Column {
                name: "value".into(),
                kind: Kind::BigInt,
                nullable: true,
            },
        ];
        std::fs::write(&input, b"{\"key\":\"\",\"value\":null}").unwrap();
        let mut source = FileSource::open(&input, schema.clone(), 1024).unwrap();
        let r = source.next().unwrap().unwrap();
        assert_eq!(r.values, vec![Value::Varchar(String::new()), Value::Null]);
        assert!(source.next().unwrap().is_none());
        std::fs::write(&input, b"{\"key\":\"x\",\"value\":null}").unwrap();
        assert!(source.verify().is_err());
        for bytes in [
            "{\"key\":null,\"value\":1}",
            "{\"key\":\"x\"}",
            "{\"key\":\"x\",\"value\":1,\"other\":1}",
            "{\"key\":\"x\",\"value\":1,\"value\":2}",
            "{\"key\":\"x\",\"value\":1.0}",
            "{\"key\":\"x\",\"value\":1.5}",
            "{\"key\":\"x\",\"value\":9223372036854775808}",
            "{\"key\":\"x\",\"value\":",
        ] {
            std::fs::write(&input, bytes).unwrap();
            let mut source = FileSource::open(&input, schema.clone(), 1024).unwrap();
            assert!(source.next().is_err(), "{bytes}");
        }
        std::fs::write(&input, "x".repeat(2048)).unwrap();
        let mut source = FileSource::open(&input, schema, 10).unwrap();
        assert!(source.next().is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}
