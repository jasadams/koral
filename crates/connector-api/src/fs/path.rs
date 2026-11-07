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
// Modified for Koral from flink-core core/fs/Path.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use super::FileSystem;
use super::uri::{Uri, build_server_uri, build_uri, normalize, normalize_path};
use crate::data::{DataInputDeserializer, DataOutputSerializer};
use std::fmt;
use std::io;
use std::sync::Arc;

/// Java's `IllegalArgumentException` from a `Path` constructor (an empty string, an
/// unparsable URI or a relative path under a scheme).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathError(pub String);

impl fmt::Display for PathError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for PathError {}

impl From<PathError> for io::Error {
    fn from(error: PathError) -> Self {
        Self::new(io::ErrorKind::InvalidInput, error.0)
    }
}

/// The directory separator, a slash.
pub const SEPARATOR: &str = "/";

/// Character denoting the current directory.
pub const CUR_DIR: &str = ".";

/// Flink `Path`: a hierarchical, normalised file or directory name in a file system,
/// optionally qualified by a scheme and an authority.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Path {
    uri: Uri,
}

fn check_path_arg(path: &str) -> Result<&str, PathError> {
    if path.is_empty() {
        return Err(PathError(
            "Can not create a Path from an empty string".to_owned(),
        ));
    }
    Ok(path)
}

/// Whether the text starts with a Windows drive such as `C:`; with `slashed` the
/// drive follows a slash.
fn has_windows_drive(path: &str, slashed: bool) -> bool {
    let start = usize::from(slashed);
    let bytes = path.as_bytes();
    bytes.len() >= start + 2
        && (!slashed || bytes[0] == b'/')
        && bytes[start + 1] == b':'
        && bytes[start].is_ascii_alphabetic()
}

impl Path {
    /// `new Path(URI)`.
    pub fn from_uri(uri: Uri) -> Self {
        Self { uri }
    }

    /// `new Path(String)`: parses `scheme://authority/path`, `scheme:/path` and plain
    /// paths. Backslashes become slashes, repeated slashes collapse and a trailing
    /// slash is dropped.
    pub fn new(path_string: &str) -> Result<Self, PathError> {
        let mut path_string = check_path_arg(path_string)?.to_owned();
        if has_windows_drive(&path_string, false) {
            path_string.insert(0, '/');
        }
        let mut scheme = None;
        let mut authority = None;
        let mut start = 0;
        let colon = path_string.find(':');
        let slash = path_string.find('/');
        if let Some(colon) = colon
            && slash.is_none_or(|slash| colon < slash)
        {
            scheme = Some(path_string[..colon].to_owned());
            start = colon + 1;
        }
        if path_string[start..].starts_with("//") && path_string.len() - start > 2 {
            let next_slash = path_string[start + 2..].find('/').map(|i| i + start + 2);
            let auth_end = match next_slash {
                Some(next) if next > 0 => next,
                _ => path_string.len(),
            };
            authority = Some(path_string[start + 2..auth_end].to_owned());
            start = auth_end;
        }
        Self::initialize(
            scheme.as_deref(),
            authority.as_deref(),
            &path_string[start..],
        )
    }

    /// `new Path(String scheme, String authority, String path)`.
    pub fn from_parts(
        scheme: Option<&str>,
        authority: Option<&str>,
        path: &str,
    ) -> Result<Self, PathError> {
        Self::initialize(scheme, authority, check_path_arg(path)?)
    }

    fn initialize(
        scheme: Option<&str>,
        authority: Option<&str>,
        path: &str,
    ) -> Result<Self, PathError> {
        let uri = build_uri(scheme, authority, &normalize_path(path))?;
        Ok(Self { uri })
    }

    /// `new Path(Path parent, String child)`.
    pub fn with_child(parent: &Self, child: &str) -> Result<Self, PathError> {
        Self::join(parent, &Self::new(child)?)
    }

    /// `new Path(String parent, String child)`.
    pub fn from_strings(parent: &str, child: &str) -> Result<Self, PathError> {
        Self::join(&Self::new(parent)?, &Self::new(child)?)
    }

    /// `new Path(Path parent, Path child)`: resolves `child` against `parent` as a
    /// directory.
    pub fn join(parent: &Self, child: &Self) -> Result<Self, PathError> {
        let parent_path = parent.uri.get_path();
        let parent_path = if parent_path == "/" || parent_path.is_empty() {
            parent_path.to_owned()
        } else {
            format!("{parent_path}/")
        };
        let child = if child.uri.get_path().starts_with(SEPARATOR) {
            Self::from_parts(
                child.uri.get_scheme(),
                child.uri.get_authority(),
                &child.uri.get_path()[1..],
            )?
        } else {
            child.clone()
        };
        let (scheme, authority, path) = resolve(
            parent.uri.get_scheme(),
            parent.uri.get_authority(),
            &parent_path,
            &child.uri,
        );
        Self::initialize(scheme.as_deref(), authority.as_deref(), &path)
    }

    /// `toUri`.
    pub fn to_uri(&self) -> &Uri {
        &self.uri
    }

    /// `getPath`: the path component.
    pub fn get_path(&self) -> &str {
        self.uri.get_path()
    }

    /// The scheme, if any.
    pub fn get_scheme(&self) -> Option<&str> {
        self.uri.get_scheme()
    }

    /// The authority, if any.
    pub fn get_authority(&self) -> Option<&str> {
        self.uri.get_authority()
    }

    /// `getFileSystem`: the file system this path belongs to.
    pub fn get_file_system(&self) -> io::Result<Arc<dyn FileSystem>> {
        <dyn FileSystem>::get(&self.uri)
    }

    /// `isAbsolute`.
    pub fn is_absolute(&self) -> bool {
        let path = self.uri.get_path();
        let start = if has_windows_drive(path, true) { 3 } else { 0 };
        path[start..].starts_with(SEPARATOR)
    }

    /// `getName`: the last path element.
    pub fn get_name(&self) -> &str {
        let path = self.uri.get_path();
        path.rfind(SEPARATOR)
            .map_or(path, |slash| &path[slash + 1..])
    }

    /// `getParent`: `None` for the root and for an empty path.
    pub fn get_parent(&self) -> Result<Option<Self>, PathError> {
        let path = self.uri.get_path();
        let last_slash = path.rfind('/');
        let drive = has_windows_drive(path, true);
        let start = if drive { 3 } else { 0 };
        if path.len() == start || (last_slash == Some(start) && path.len() == start + 1) {
            return Ok(None);
        }
        let parent = match last_slash {
            None => CUR_DIR,
            Some(slash) => &path[..if slash == start { start + 1 } else { slash }],
        };
        Self::from_parts(self.uri.get_scheme(), self.uri.get_authority(), parent).map(Some)
    }

    /// `suffix`: a path with the same parent whose last element has the suffix
    /// appended.
    pub fn suffix(&self, suffix: &str) -> Result<Self, PathError> {
        // `new Path(getParent(), getName() + suffix)`: the child is parsed before the parent
        // is read, so a root path fails on a bad child with that error first.
        let parent = self.get_parent()?;
        let child = Self::new(&format!("{}{suffix}", self.get_name()))?;
        match parent {
            Some(parent) => Self::join(&parent, &child),
            None => Err(PathError(
                "java.lang.NullPointerException: Cannot read field \"uri\" because \"parent\" is null"
                    .to_owned(),
            )),
        }
    }

    /// `depth`: the number of elements.
    pub fn depth(&self) -> usize {
        let path = self.uri.get_path().as_bytes();
        let mut depth = 0;
        let mut slash = if path == b"/" { None } else { Some(0) };
        while let Some(at) = slash {
            depth += 1;
            // `indexOf(SEPARATOR, at + 1)`; the separator is ASCII, so bytes suffice.
            slash = path
                .get(at + 1..)
                .and_then(|rest| rest.iter().position(|&byte| byte == b'/'))
                .map(|next| next + at + 1);
        }
        depth
    }

    /// `makeQualified`: the path with the scheme and authority of `fs`.
    pub fn make_qualified(&self, fs: &dyn FileSystem) -> Result<Self, PathError> {
        let path = if self.is_absolute() {
            self.clone()
        } else {
            Self::join(&fs.get_working_directory(), self)?
        };
        let fs_uri = fs.get_uri();
        let scheme = path.uri.get_scheme();
        let authority = path.uri.get_authority();
        if scheme.is_some() && (authority.is_some() || fs_uri.get_authority().is_none()) {
            return Ok(path);
        }
        let scheme = scheme.or_else(|| fs_uri.get_scheme());
        let authority = authority.or_else(|| fs_uri.get_authority()).unwrap_or("");
        Self::new(&format!(
            "{}://{authority}{}",
            scheme.unwrap_or("null"),
            path.uri.get_path()
        ))
    }

    /// `hasWindowsDrive`.
    pub fn has_windows_drive(&self) -> bool {
        has_windows_drive(self.uri.get_path(), true)
    }

    /// `Path.fromLocalFile`: the path `java.io.File#toURI` produces, `file:/abs/path`
    /// with a trailing slash for an existing directory.
    pub fn from_local_file(file: &std::path::Path) -> io::Result<Self> {
        // `java.io.File` collapses repeated slashes and drops a trailing one, resolves a
        // relative path against the working directory without touching `.` or `..`, and
        // `toURI` ends the path of an existing directory with a slash.
        let given = file.to_string_lossy().into_owned();
        let mut normalized = String::with_capacity(given.len());
        for character in given.chars() {
            if !(character == '/' && normalized.ends_with('/')) {
                normalized.push(character);
            }
        }
        if normalized.len() > 1 && normalized.ends_with('/') {
            normalized.pop();
        }
        let mut text = if normalized.starts_with('/') {
            normalized
        } else {
            let working = std::env::current_dir()?.to_string_lossy().into_owned();
            if normalized.is_empty() {
                working
            } else if working.ends_with('/') {
                format!("{working}{normalized}")
            } else {
                format!("{working}/{normalized}")
            }
        };
        if !text.starts_with('/') {
            text.insert(0, '/');
        }
        if std::path::Path::new(&text).is_dir() && !text.ends_with('/') {
            text.push('/');
        }
        Ok(Self::from_uri(Uri::new(Some("file"), None, &text)?))
    }

    /// `serializeToDataOutputView` for a path that is not null.
    pub fn serialize_to(&self, out: &mut DataOutputSerializer) {
        out.write_boolean(true);
        out.write_nullable_string(self.uri.get_scheme());
        out.write_nullable_string(self.uri.get_user_info());
        out.write_nullable_string(self.uri.get_host());
        out.write_int(self.uri.get_port());
        out.write_nullable_string(Some(self.uri.get_path()));
        out.write_nullable_string(None);
        out.write_nullable_string(None);
    }

    /// `serializeToDataOutputView` for a null path.
    pub fn serialize_null_to(out: &mut DataOutputSerializer) {
        out.write_boolean(false);
    }

    /// `deserializeFromDataInputView`: `None` for a serialized null path.
    pub fn deserialize_from(input: &mut DataInputDeserializer<'_>) -> io::Result<Option<Self>> {
        if !input.read_boolean()? {
            return Ok(None);
        }
        let scheme = input.read_nullable_string()?;
        let user_info = input.read_nullable_string()?;
        let host = input.read_nullable_string()?;
        let port = input.read_int()?;
        let path = input.read_nullable_string()?;
        let _query = input.read_nullable_string()?;
        let _fragment = input.read_nullable_string()?;
        let uri = build_server_uri(
            scheme.as_deref(),
            user_info.as_deref(),
            host.as_deref(),
            port,
            path.as_deref().unwrap_or(""),
        )
        .map_err(|cause| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Error reconstructing URI: {cause}"),
            )
        })?;
        Ok(Some(Self { uri }))
    }
}

/// `URI.resolve(URI)` for the hierarchical URIs a `Path` holds, returning the
/// scheme, authority and path of the result.
fn resolve(
    base_scheme: Option<&str>,
    base_authority: Option<&str>,
    base_path: &str,
    child: &Uri,
) -> (Option<String>, Option<String>, String) {
    if child.get_scheme().is_some() {
        return (
            child.get_scheme().map(str::to_owned),
            child.get_authority().map(str::to_owned),
            child.get_path().to_owned(),
        );
    }
    if child.get_authority().is_some() {
        return (
            base_scheme.map(str::to_owned),
            child.get_authority().map(str::to_owned),
            child.get_path().to_owned(),
        );
    }
    let path = if child.get_path().starts_with('/') {
        child.get_path().to_owned()
    } else {
        let base_directory = base_path.rfind('/').map_or("", |i| &base_path[..=i]);
        if base_scheme.is_some() && base_path.is_empty() && !child.get_path().is_empty() {
            // A base with a scheme and an empty path (`s3://bucket`) puts a slash before a
            // non-empty relative path, and the result is normalized with it.
            normalize(&format!("/{}", child.get_path()))
        } else {
            normalize(&format!("{base_directory}{}", child.get_path()))
        }
    };
    (
        base_scheme.map(str::to_owned),
        base_authority.map(str::to_owned),
        path,
    )
}

/// `toString`: the scheme, `//authority` and the path; the slash before a Windows
/// drive is dropped when there is neither a scheme nor an authority.
impl fmt::Display for Path {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(scheme) = self.uri.get_scheme() {
            write!(formatter, "{scheme}:")?;
        }
        if let Some(authority) = self.uri.get_authority() {
            write!(formatter, "//{authority}")?;
        }
        let path = self.uri.get_path();
        if path.starts_with('/')
            && has_windows_drive(path, true)
            && self.uri.get_scheme().is_none()
            && self.uri.get_authority().is_none()
        {
            formatter.write_str(&path[1..])
        } else {
            formatter.write_str(path)
        }
    }
}
