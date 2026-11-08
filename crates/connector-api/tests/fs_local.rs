// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The local file system, the scheme registry and `Path` serialization.
//! `Path` serialization bytes come from Flink's `Path.serializeToDataOutputView`
//! over `java.net.URI` (OpenJDK 25).

use koral_connector_api::data::{DataInputDeserializer, DataOutputSerializer};
use koral_connector_api::fs::{
    FileStatus, FileSystem, FileSystemFactory, FileSystemKind, LocalFileSystem, Path, Uri,
};
use std::io::{ErrorKind, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("koral-fs-{name}-{}-{unique}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, name: &str) -> std::path::PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn local() -> Arc<dyn FileSystem> {
    <dyn FileSystem>::get_local_file_system()
}

fn flink_path(file: &std::path::Path) -> Path {
    Path::from_local_file(file).unwrap()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn a_file_status_describes_the_file() {
    let dir = TempDir::new("status");
    let file = dir.path("data.bin");
    std::fs::write(&file, b"12345").unwrap();
    let status = local().get_file_status(&flink_path(&file)).unwrap();
    assert_eq!(status.get_len(), 5);
    assert_eq!(status.get_block_size(), 5);
    assert_eq!(status.get_replication(), 1);
    assert_eq!(status.get_access_time(), 0);
    assert!(!status.is_dir());
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    assert!((now - status.get_modification_time()).abs() < 60_000);
    assert_eq!(status.get_path().get_scheme(), Some("file"));
    assert_eq!(status.get_path().get_authority(), None);
    assert_eq!(status.get_path().get_path(), file.to_str().unwrap());
}

#[test]
fn a_directory_status_is_a_directory_without_a_trailing_slash() {
    let dir = TempDir::new("dirstatus");
    let status = local().get_file_status(&flink_path(&dir.0)).unwrap();
    assert!(status.is_dir());
    assert!(!status.get_path().get_path().ends_with('/'));
    assert_eq!(status.get_path().get_path(), dir.0.to_str().unwrap());
}

#[test]
fn a_missing_file_is_not_found_with_flinks_message() {
    let dir = TempDir::new("missing");
    let missing = flink_path(&dir.path("absent"));
    let error = local().get_file_status(&missing).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);
    let message = error.to_string();
    assert!(
        message.starts_with(&format!(
            "File {missing} does not exist or the user running Flink ('"
        )),
        "{message}"
    );
    assert!(
        message.ends_with("') has insufficient permissions to access it."),
        "{message}"
    );
    assert!(!local().exists(&missing).unwrap());
    assert!(local().exists(&flink_path(&dir.0)).unwrap());
}

#[test]
fn list_status_lists_a_directory_a_file_and_a_missing_path() {
    let dir = TempDir::new("list");
    std::fs::write(dir.path("a.txt"), b"a").unwrap();
    std::fs::write(dir.path("b.txt"), b"bb").unwrap();
    std::fs::create_dir(dir.path("sub")).unwrap();
    std::fs::write(dir.path("sub").join("c.txt"), b"ccc").unwrap();

    let listed = local().list_status(&flink_path(&dir.0)).unwrap().unwrap();
    let mut names: Vec<(String, bool, i64)> = listed
        .iter()
        .map(|status| {
            (
                status.get_path().get_name().to_owned(),
                status.is_dir(),
                if status.is_dir() { 0 } else { status.get_len() },
            )
        })
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            ("a.txt".to_owned(), false, 1),
            ("b.txt".to_owned(), false, 2),
            ("sub".to_owned(), true, 0),
        ]
    );

    let single = local()
        .list_status(&flink_path(&dir.path("b.txt")))
        .unwrap()
        .unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].get_len(), 2);

    assert!(
        local()
            .list_status(&flink_path(&dir.path("nope")))
            .unwrap()
            .is_none()
    );
    std::fs::create_dir(dir.path("empty")).unwrap();
    assert!(
        local()
            .list_status(&flink_path(&dir.path("empty")))
            .unwrap()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn block_locations_of_a_local_file_are_one_block_without_hosts() {
    let dir = TempDir::new("blocks");
    let file = dir.path("f");
    std::fs::write(&file, vec![0_u8; 1234]).unwrap();
    let fs = local();
    let status = fs.get_file_status(&flink_path(&file)).unwrap();
    let blocks = fs
        .get_file_block_locations(status.as_ref(), 0, 1234)
        .unwrap();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].get_offset(), 0);
    assert_eq!(blocks[0].get_length(), 1234);
    assert!(blocks[0].get_hosts().unwrap().is_empty());
    assert_eq!(
        blocks[0].compare_to(blocks[0].as_ref()),
        std::cmp::Ordering::Equal
    );
}

#[derive(Debug)]
struct ForeignStatus(Path);

impl FileStatus for ForeignStatus {
    fn get_len(&self) -> i64 {
        0
    }
    fn get_block_size(&self) -> i64 {
        0
    }
    fn get_replication(&self) -> i16 {
        0
    }
    fn get_modification_time(&self) -> i64 {
        0
    }
    fn get_access_time(&self) -> i64 {
        0
    }
    fn is_dir(&self) -> bool {
        false
    }
    fn get_path(&self) -> &Path {
        &self.0
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[test]
fn block_locations_of_a_foreign_status_are_refused() {
    let status = ForeignStatus(Path::new("/x").unwrap());
    let error = local()
        .get_file_block_locations(&status, 0, 1)
        .err()
        .unwrap();
    assert!(
        error
            .to_string()
            .starts_with("File status does not belong to the LocalFileSystem: ForeignStatus"),
        "{error}"
    );
}

#[test]
fn an_opened_stream_reads_seeks_and_reports_its_position() {
    let dir = TempDir::new("open");
    let file = dir.path("f");
    std::fs::write(&file, b"0123456789").unwrap();
    for stream in [
        local().open(&flink_path(&file)).unwrap(),
        local()
            .open_with_buffer_size(&flink_path(&file), 4096)
            .unwrap(),
    ] {
        let mut stream = stream;
        assert_eq!(stream.get_pos().unwrap(), 0);
        let mut buffer = [0_u8; 4];
        stream.read_exact(&mut buffer).unwrap();
        assert_eq!(&buffer, b"0123");
        assert_eq!(stream.get_pos().unwrap(), 4);
        stream.seek(8).unwrap();
        assert_eq!(stream.get_pos().unwrap(), 8);
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"89");
        stream.seek(2).unwrap();
        stream.seek(2).unwrap();
        stream.read_exact(&mut buffer).unwrap();
        assert_eq!(&buffer, b"2345");
        stream.seek(100).unwrap();
        assert_eq!(stream.get_pos().unwrap(), 100);
        assert_eq!(stream.read(&mut buffer).unwrap(), 0);
    }
    let error = local()
        .open(&flink_path(&dir.path("absent")))
        .err()
        .unwrap();
    assert_eq!(error.kind(), ErrorKind::NotFound);
}

#[test]
fn a_path_without_a_path_component_is_the_current_directory() {
    let fs = LocalFileSystem::new();
    assert_eq!(
        fs.path_to_file(&Path::new("hdfs://host").unwrap()),
        std::path::PathBuf::from(".")
    );
    assert_eq!(
        fs.path_to_file(&Path::new("/a/b").unwrap()),
        std::path::PathBuf::from("/a/b")
    );
    assert_eq!(
        fs.path_to_file(&Path::new("rel/x").unwrap()),
        std::path::PathBuf::from("rel/x")
    );
}

#[test]
fn the_local_file_system_describes_itself() {
    let fs = local();
    let uri = fs.get_uri();
    assert_eq!(uri.get_scheme(), Some("file"));
    assert_eq!(uri.get_authority(), None);
    assert_eq!(uri.get_path(), "/");
    assert!(!fs.is_distributed_fs());
    assert_eq!(fs.get_kind(), FileSystemKind::FileSystem);
    assert_eq!(fs.get_default_block_size(), 32 * 1024 * 1024);
    let working = std::env::current_dir().unwrap();
    // `File.toURI` ends the path of an existing directory with a slash, and the working
    // directory is not normalised afterwards.
    assert_eq!(
        fs.get_working_directory().get_path(),
        format!("{}/", working.to_str().unwrap())
    );
    assert_eq!(fs.get_working_directory().get_scheme(), Some("file"));
    if let Some(home) = std::env::var_os("HOME") {
        let home = std::path::PathBuf::from(home);
        let expected = format!("{}/", home.to_str().unwrap().trim_end_matches('/'));
        assert_eq!(fs.get_home_directory().get_path(), expected);
    }
}

#[test]
fn from_local_file_is_the_file_uri_of_an_absolute_path() {
    let dir = TempDir::new("uri");
    let file = dir.path("f");
    std::fs::write(&file, b"x").unwrap();
    let as_file = Path::from_local_file(&file).unwrap();
    assert_eq!(as_file.to_string(), format!("file:{}", file.display()));
    let as_dir = Path::from_local_file(&dir.0).unwrap();
    assert_eq!(as_dir.get_path(), format!("{}/", dir.0.display()));
    let relative = Path::from_local_file(std::path::Path::new("some/where")).unwrap();
    assert!(relative.get_path().ends_with("/some/where"));
    assert!(relative.is_absolute());
}

// ---------------------------------------------------------------------------
// FileSystem.get and the scheme registry
// ---------------------------------------------------------------------------

#[test]
fn a_file_uri_and_a_scheme_less_uri_resolve_to_the_local_file_system() {
    let shared = local();
    for text in ["file:///x/y", "file:/x", "/plain/path", "relative/path"] {
        let path = Path::new(text).unwrap();
        let fs = path.get_file_system().unwrap();
        assert!(Arc::ptr_eq(&fs, &shared), "{text}");
    }
}

#[test]
fn a_file_uri_with_an_authority_is_refused_with_a_hint() {
    let path = Path::new("file://host/x").unwrap();
    let error = path.get_file_system().err().unwrap();
    assert_eq!(
        error.to_string(),
        "Found local file path with authority 'host' in path 'file://host/x'. Hint: Did you forget a slash? (correct path would be 'file:///host/x')"
    );
}

#[test]
fn an_unknown_scheme_has_no_file_system() {
    let path = Path::new("kor-unknown://h/x").unwrap();
    let error = path.get_file_system().err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(
        error.to_string(),
        concat!(
            "Could not find a file system implementation for scheme 'kor-unknown'. ",
            "The scheme is not directly supported by Flink and no Hadoop file system to ",
            "support this scheme could be loaded. For a full list of supported file systems, ",
            "please see https://nightlies.apache.org/flink/flink-docs-stable/ops/filesystems/."
        )
    );
}

struct CountingFactory {
    scheme: &'static str,
    created: AtomicUsize,
}

impl FileSystemFactory for CountingFactory {
    fn get_scheme(&self) -> &str {
        self.scheme
    }

    fn create(&self, _fs_uri: &Uri) -> std::io::Result<Arc<dyn FileSystem>> {
        self.created.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(LocalFileSystem::new()))
    }
}

#[test]
fn a_registered_factory_serves_its_scheme_and_is_cached_by_authority() {
    let factory = Arc::new(CountingFactory {
        scheme: "kor-registry",
        created: AtomicUsize::new(0),
    });
    <dyn FileSystem>::register_factory(Arc::clone(&factory) as Arc<dyn FileSystemFactory>);

    let a1 = Path::new("kor-registry://a/x")
        .unwrap()
        .get_file_system()
        .unwrap();
    let a2 = Path::new("kor-registry://a/y")
        .unwrap()
        .get_file_system()
        .unwrap();
    let b = Path::new("kor-registry://b/x")
        .unwrap()
        .get_file_system()
        .unwrap();
    assert!(Arc::ptr_eq(&a1, &a2));
    assert!(!Arc::ptr_eq(&a1, &b));
    assert_eq!(factory.created.load(Ordering::SeqCst), 2);

    // Registering again drops what was cached for the scheme.
    <dyn FileSystem>::register_factory(Arc::clone(&factory) as Arc<dyn FileSystemFactory>);
    let a3 = Path::new("kor-registry://a/x")
        .unwrap()
        .get_file_system()
        .unwrap();
    assert!(!Arc::ptr_eq(&a1, &a3));
    assert_eq!(factory.created.load(Ordering::SeqCst), 3);

    <dyn FileSystem>::unregister_factory("kor-registry");
    let error = Path::new("kor-registry://a/x")
        .unwrap()
        .get_file_system()
        .err()
        .unwrap();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}

// ---------------------------------------------------------------------------
// Path serialization
// ---------------------------------------------------------------------------

fn serialized(path: &Path) -> String {
    let mut out = DataOutputSerializer::new();
    path.serialize_to(&mut out);
    hex(out.as_slice())
}

#[test]
fn a_path_serializes_like_flinks_data_output_view() {
    assert_eq!(
        serialized(&Path::new("hdfs://h:80/a/b").unwrap()),
        "01010568646673000102680000005001052f612f620000"
    );
    assert_eq!(
        serialized(&Path::new("hdfs://u@h:80/a/b").unwrap()),
        "010105686466730102750102680000005001052f612f620000"
    );
    assert_eq!(
        serialized(&Path::new("/x/y").unwrap()),
        "01000000ffffffff01052f782f790000"
    );
    assert_eq!(
        serialized(&Path::from_parts(Some("file"), None, "/C:/x \u{e9}").unwrap()),
        "01010566696c650000ffffffff01082f433a2f7820e9010000"
    );
    assert_eq!(
        serialized(&Path::new("hdfs://h:1/a").unwrap()),
        "01010568646673000102680000000101032f610000"
    );
}

#[test]
fn a_serialized_path_round_trips_and_a_null_path_is_one_byte() {
    for text in [
        "hdfs://h:80/a/b",
        "hdfs://u@h:80/a/b",
        "/x/y",
        "file:///C:/x/\u{e9}\u{4e2d}",
        "hdfs://[::1]:9/a",
        "relative/path",
    ] {
        let path = Path::new(text).unwrap();
        let mut out = DataOutputSerializer::new();
        path.serialize_to(&mut out);
        let mut input = DataInputDeserializer::new(out.as_slice());
        let restored = Path::deserialize_from(&mut input).unwrap().unwrap();
        assert_eq!(restored, path, "{text}");
        assert_eq!(restored.to_string(), path.to_string(), "{text}");
        assert_eq!(input.available(), 0);
    }
    let mut out = DataOutputSerializer::new();
    Path::serialize_null_to(&mut out);
    assert_eq!(out.as_slice(), &[0]);
    assert!(
        Path::deserialize_from(&mut DataInputDeserializer::new(out.as_slice()))
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_truncated_or_inconsistent_serialized_path_is_an_error() {
    let mut out = DataOutputSerializer::new();
    Path::new("hdfs://h:80/a/b").unwrap().serialize_to(&mut out);
    let bytes = out.into_vec();
    for cut in [1, 5, bytes.len() - 1] {
        let error =
            Path::deserialize_from(&mut DataInputDeserializer::new(&bytes[..cut])).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnexpectedEof, "{cut}");
    }
    // A scheme with a relative path cannot be rebuilt as a URI.
    let mut bad = DataOutputSerializer::new();
    bad.write_boolean(true);
    bad.write_nullable_string(Some("hdfs"));
    bad.write_nullable_string(None);
    bad.write_nullable_string(None);
    bad.write_int(-1);
    bad.write_nullable_string(Some("relative"));
    bad.write_nullable_string(None);
    bad.write_nullable_string(None);
    let error =
        Path::deserialize_from(&mut DataInputDeserializer::new(bad.as_slice())).unwrap_err();
    assert!(
        error.to_string().starts_with("Error reconstructing URI: "),
        "{error}"
    );
}

#[test]
fn a_serialized_host_that_is_not_a_server_host_cannot_be_rebuilt() {
    // Java's host-based `URI` constructor demands a server-based authority: an underscore is
    // fine in a registry name but not in a host name.
    for (host, expected) in [
        (
            "_x",
            "Error reconstructing URI: java.net.URISyntaxException: Illegal character in hostname at index 7: hdfs://_x/a",
        ),
        (
            "a_b",
            "Error reconstructing URI: java.net.URISyntaxException: Illegal character in hostname at index 8: hdfs://a_b/a",
        ),
        (
            "a b",
            "Error reconstructing URI: java.net.URISyntaxException: Illegal character in authority at index 8: hdfs://a b/a",
        ),
    ] {
        let mut bad = DataOutputSerializer::new();
        bad.write_boolean(true);
        bad.write_nullable_string(Some("hdfs"));
        bad.write_nullable_string(None);
        bad.write_nullable_string(Some(host));
        bad.write_int(-1);
        bad.write_nullable_string(Some("/a"));
        bad.write_nullable_string(None);
        bad.write_nullable_string(None);
        let error =
            Path::deserialize_from(&mut DataInputDeserializer::new(bad.as_slice())).unwrap_err();
        assert_eq!(error.to_string(), expected, "{host}");
    }
    // A host name and an IPv6 literal rebuild.
    for host in ["h", "1.2.3.4", "[::1]"] {
        let mut good = DataOutputSerializer::new();
        good.write_boolean(true);
        good.write_nullable_string(Some("hdfs"));
        good.write_nullable_string(None);
        good.write_nullable_string(Some(host));
        good.write_int(-1);
        good.write_nullable_string(Some("/a"));
        good.write_nullable_string(None);
        good.write_nullable_string(None);
        let path = Path::deserialize_from(&mut DataInputDeserializer::new(good.as_slice()))
            .unwrap()
            .unwrap();
        assert_eq!(path.to_uri().get_host(), Some(host), "{host}");
    }
}

// ---------------------------------------------------------------------------
// Behaviour checked against Flink's classes on OpenJDK 25
// ---------------------------------------------------------------------------

#[test]
fn from_local_file_follows_file_to_uri() {
    let cwd = std::env::current_dir()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let cwd = cwd.trim_end_matches('/');
    let dir = TempDir::new("tourl");
    let existing = dir.0.to_str().unwrap().to_owned();
    for (given, expected) in [
        ("nonexist/".to_owned(), format!("{cwd}/nonexist")),
        ("a/./b".to_owned(), format!("{cwd}/a/./b")),
        ("x//y".to_owned(), format!("{cwd}/x/y")),
        (String::new(), format!("{cwd}/")),
        (".".to_owned(), format!("{cwd}/./")),
        ("..".to_owned(), format!("{cwd}/../")),
        ("/nonexist/dir/".to_owned(), "/nonexist/dir".to_owned()),
        ("//".to_owned(), "/".to_owned()),
        ("/".to_owned(), "/".to_owned()),
        (format!("{existing}//"), format!("{existing}/")),
        (format!("{existing}/."), format!("{existing}/./")),
        (existing.clone(), format!("{existing}/")),
        ("a\\b".to_owned(), format!("{cwd}/a\\b")),
    ] {
        let path = Path::from_local_file(std::path::Path::new(&given)).unwrap();
        assert_eq!(path.get_path(), expected, "{given:?}");
        assert_eq!(path.get_scheme(), Some("file"));
    }
}

#[test]
fn a_directory_cannot_be_opened_for_reading() {
    let dir = TempDir::new("opendir");
    let fs = local();
    let error = fs.open(&flink_path(&dir.0)).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::NotFound);
    assert_eq!(
        error.to_string(),
        format!("{} (Is a directory)", dir.0.display())
    );
}

#[test]
fn a_modification_time_before_1970_is_negative() {
    let dir = TempDir::new("oldfile");
    let file = dir.path("old");
    let handle = std::fs::File::create(&file).unwrap();
    handle
        .set_modified(UNIX_EPOCH - std::time::Duration::from_secs(5))
        .unwrap();
    let status = local().get_file_status(&flink_path(&file)).unwrap();
    assert_eq!(status.get_modification_time(), -5000);
}

#[test]
fn the_plugin_schemes_get_flinks_plugin_message() {
    const TAIL: &str = "Please ensure that each plugin resides within its own subfolder within the plugins directory. See https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/filesystems/plugins/ for more information. If you want to use a Hadoop file system for that scheme, please add the scheme to the configuration fs.allowed-fallback-filesystems. For a full list of supported file systems, please see https://nightlies.apache.org/flink/flink-docs-stable/ops/filesystems/.";
    for (scheme, plugins) in [
        ("wasb", "flink-fs-azure-hadoop"),
        ("wasbs", "flink-fs-azure-hadoop"),
        ("abfs", "flink-fs-azure-hadoop"),
        ("abfss", "flink-fs-azure-hadoop"),
        ("oss", "flink-oss-fs-hadoop"),
        (
            "s3",
            "flink-s3-fs-hadoop, flink-s3-fs-presto, flink-s3-fs-native",
        ),
        ("s3a", "flink-s3-fs-hadoop, flink-s3-fs-native"),
        ("s3p", "flink-s3-fs-presto"),
        ("gs", "flink-gs-fs-hadoop"),
    ] {
        let error = Path::new(&format!("{scheme}://bucket/key"))
            .unwrap()
            .get_file_system()
            .err()
            .unwrap();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert_eq!(
            error.to_string(),
            format!(
                "Could not find a file system implementation for scheme '{scheme}'. The scheme is directly supported by Flink through the following plugin(s): {plugins}. {TAIL}"
            )
        );
    }
}

/// A file system that only knows its URI and working directory.
struct NamedFileSystem {
    uri: Uri,
    working_directory: Path,
}

impl FileSystem for NamedFileSystem {
    fn get_working_directory(&self) -> Path {
        self.working_directory.clone()
    }
    fn get_home_directory(&self) -> Path {
        unimplemented!()
    }
    fn get_uri(&self) -> Uri {
        self.uri.clone()
    }
    fn get_file_status(&self, _f: &Path) -> std::io::Result<Arc<dyn FileStatus>> {
        unimplemented!()
    }
    fn get_file_block_locations(
        &self,
        _file: &dyn FileStatus,
        _start: i64,
        _len: i64,
    ) -> std::io::Result<Vec<Arc<dyn koral_connector_api::fs::BlockLocation>>> {
        unimplemented!()
    }
    fn open_with_buffer_size(
        &self,
        _f: &Path,
        _buffer_size: usize,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::FsDataInputStream>> {
        unimplemented!()
    }
    fn open(
        &self,
        _f: &Path,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::FsDataInputStream>> {
        unimplemented!()
    }
    fn list_status(&self, _f: &Path) -> std::io::Result<Option<Vec<Arc<dyn FileStatus>>>> {
        unimplemented!()
    }
    fn delete(
        &self,
        _f: &koral_connector_api::fs::Path,
        _recursive: bool,
    ) -> std::io::Result<bool> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
    fn mkdirs(&self, _f: &koral_connector_api::fs::Path) -> std::io::Result<bool> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
    fn create(
        &self,
        _f: &koral_connector_api::fs::Path,
        _mode: koral_connector_api::fs::WriteMode,
    ) -> std::io::Result<Box<dyn koral_connector_api::fs::FsOutputStream>> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
    fn rename(
        &self,
        _src: &koral_connector_api::fs::Path,
        _dst: &koral_connector_api::fs::Path,
    ) -> std::io::Result<bool> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
    }
    fn is_distributed_fs(&self) -> bool {
        false
    }
    fn get_kind(&self) -> FileSystemKind {
        FileSystemKind::FileSystem
    }
}

#[test]
fn make_qualified_follows_flinks_path() {
    for (path, fs_uri, expected) in [
        ("hdfs://h/x", "file:///", "hdfs://h/x"),
        ("hdfs://h/x", "hdfs://other/", "hdfs://h/x"),
        ("hdfs:/x", "file:///", "hdfs:/x"),
        ("hdfs:/x", "hdfs://fsh/", "hdfs://fsh/x"),
        ("x/y", "hdfs://fsh/", "hdfs://fsh/work/dir/x/y"),
        ("/x", "hdfs://fsh:9/", "hdfs://fsh:9/x"),
        ("/x", "file:///", "file:/x"),
        ("file:/x", "hdfs://fsh/", "file://fsh/x"),
        ("file://a/x", "file:///", "file://a/x"),
        // A path with a scheme is rebuilt and normalized again when it has an authority
        // and the file system has none.
        ("file:/..././", "file:///", "file:/.../"),
        ("hdfs://h:9/%é//.", "file:///", "hdfs://h:9/%é/"),
        ("s3://b../ /.", "file:///", "s3://b../ /"),
        ("s3://b", "file:///", "s3://b"),
    ] {
        let fs_path = Path::new(fs_uri).unwrap();
        let fs = NamedFileSystem {
            uri: fs_path.to_uri().clone(),
            working_directory: Path::new("/work/dir").unwrap(),
        };
        let qualified = Path::new(path).unwrap().make_qualified(&fs).unwrap();
        assert_eq!(qualified.to_string(), expected, "{path} on {fs_uri}");
    }
}
