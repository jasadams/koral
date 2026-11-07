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
// Modified for Koral from flink-runtime runtime/state/storage/
// ExternalizedSnapshotLocation.java, flink-core core/fs/Path.java and the
// JDK's java.net.URI at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Validated base paths for checkpoints and savepoints, and the URI-style path
//! they are parsed into.
//!
//! `SnapshotPath::parse` follows Flink's `Path(String)`: the text is split into
//! scheme, authority and path, the path is normalised, and the pieces are handed to
//! the five-argument `java.net.URI` constructor, whose quoting, `Relative path in
//! absolute URI` check and RFC 2396 parser are ported below, followed by
//! `URI.normalize()`. A rejected text fails with the `URISyntaxException` text Flink
//! wraps in an `IllegalArgumentException`.
//!
//! Rust-forced differences and deferrals:
//!
//! - Only the `file` scheme can be opened (there is one local file system), so
//!   [`SnapshotPath::to_local_path`] rejects every other scheme where Flink fails
//!   later, when it looks the file system up.
//! - The IPv6 scope-id handling of `URI.getAuthority()` is reduced to keeping the
//!   text inside brackets undecoded.
//! - A local path that is not valid UTF-8 is kept as given for opening it and is
//!   rendered lossily in messages and `Display`.
//! - No logging, `equals`/`hashCode` beyond derived equality, or serialization.

use koral_connector_api::config::{ConfigOption, ReadableConfig, ReadableConfigOptions};
use std::fmt;
use std::path::{Path, PathBuf};

/// Flink's `IllegalArgumentException`, `IllegalConfigurationException` and
/// `DynamicCodeLoadingException` as raised while building or loading a checkpoint
/// storage from configuration. Operator-supplied configuration reaches these
/// paths, so they are returned instead of panicking.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StorageConfigError {
    IllegalArgument(String),
    IllegalConfiguration {
        message: String,
        cause: Option<String>,
    },
    DynamicCodeLoading(String),
}

impl StorageConfigError {
    pub(crate) fn illegal_configuration(message: impl Into<String>) -> Self {
        Self::IllegalConfiguration {
            message: message.into(),
            cause: None,
        }
    }

    pub(crate) fn illegal_configuration_caused_by(
        message: impl Into<String>,
        cause: &StorageConfigError,
    ) -> Self {
        Self::IllegalConfiguration {
            message: message.into(),
            cause: Some(cause.to_string()),
        }
    }

    /// The cause text of an `IllegalConfiguration` error, if any.
    pub fn cause(&self) -> Option<&str> {
        match self {
            Self::IllegalConfiguration { cause, .. } => cause.as_deref(),
            _ => None,
        }
    }
}

impl fmt::Display for StorageConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IllegalArgument(message) | Self::DynamicCodeLoading(message) => {
                formatter.write_str(message)
            }
            Self::IllegalConfiguration { message, .. } => formatter.write_str(message),
        }
    }
}

impl std::error::Error for StorageConfigError {}

/// Flink `Path`: scheme, authority and a normalised, decoded path.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SnapshotPath {
    scheme: Option<String>,
    authority: Option<String>,
    path: String,
    /// The exact local path when it is not valid UTF-8.
    local: Option<PathBuf>,
}

const NULL_SCHEME_MESSAGE: &str = "The scheme (hdfs://, file://, etc) is null. \
     Please specify the file system scheme explicitly in the URI.";

fn has_windows_drive(path: &str, slashed: bool) -> bool {
    let bytes = path.as_bytes();
    let start = usize::from(slashed);
    bytes.len() > start + 1
        && (!slashed || bytes[0] == b'/')
        && bytes[start + 1] == b':'
        && bytes[start].is_ascii_alphabetic()
}

impl SnapshotPath {
    /// Flink `new Path(String)`.
    pub fn parse(text: &str) -> Result<Self, StorageConfigError> {
        if text.is_empty() {
            return Err(StorageConfigError::IllegalArgument(
                "Can not create a Path from an empty string".to_owned(),
            ));
        }
        let text = if has_windows_drive(text, false) {
            format!("/{text}")
        } else {
            text.to_owned()
        };
        let mut start = 0;
        let mut scheme = None;
        if let Some(colon) = text.find(':') {
            let slash = text.find('/');
            if slash.is_none_or(|slash| colon < slash) {
                scheme = Some(&text[..colon]);
                start = colon + 1;
            }
        }
        let mut authority = None;
        if text[start..].starts_with("//") && text.len() - start > 2 {
            let auth_end = match text[start + 2..].find('/') {
                Some(next) => start + 2 + next,
                _ => text.len(),
            };
            authority = Some(&text[start + 2..auth_end]);
            start = auth_end;
        }
        Self::initialize(scheme, authority, &text[start..])
    }

    /// The path of a local file: an absolute path is a `file` path, a relative path
    /// has no scheme (and so fails validation, as Flink rejects a path without one).
    pub fn from_local(path: &Path) -> Result<Self, StorageConfigError> {
        let text = path.to_string_lossy();
        if text.is_empty() {
            return Err(StorageConfigError::IllegalArgument(
                "Can not create a Path from an empty string".to_owned(),
            ));
        }
        let scheme = path.is_absolute().then_some("file");
        let mut result = Self::initialize(scheme, None, &text)?;
        if path.to_str().is_none() {
            result.local = Some(path.to_path_buf());
        }
        Ok(result)
    }

    /// Flink's `initialize(scheme, authority, path)`.
    fn initialize(
        scheme: Option<&str>,
        authority: Option<&str>,
        path: &str,
    ) -> Result<Self, StorageConfigError> {
        let normalized = normalize_path(path);
        let uri = build_uri(scheme, authority, &normalized)?;
        Ok(Self {
            scheme: uri.scheme,
            authority: uri.authority,
            path: uri.path,
            local: None,
        })
    }

    pub fn scheme(&self) -> Option<&str> {
        self.scheme.as_deref()
    }

    pub fn authority(&self) -> Option<&str> {
        self.authority.as_deref()
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    /// Whether Flink's `getParent` is non-null: false for an empty path and for the
    /// root. Building the parent can fail like any `Path` construction.
    fn has_parent(&self) -> Result<bool, StorageConfigError> {
        let path = &self.path;
        let slashed_drive = has_windows_drive(path, true);
        let start = if slashed_drive { 3 } else { 0 };
        let last_slash = path.rfind('/');
        if path.len() == start || (last_slash == Some(start) && path.len() == start + 1) {
            return Ok(false);
        }
        let parent = match last_slash {
            None => ".".to_owned(),
            Some(slash) => path[..if slash == start { start + 1 } else { slash }].to_owned(),
        };
        // `new Path(scheme, authority, parent)` rejects an empty path argument.
        if parent.is_empty() {
            return Err(StorageConfigError::IllegalArgument(
                "Can not create a Path from an empty string".to_owned(),
            ));
        }
        Self::initialize(self.scheme(), self.authority(), &parent)?;
        Ok(true)
    }

    /// The local file system path of a `file` URI without an authority.
    pub fn to_local_path(&self) -> Result<PathBuf, StorageConfigError> {
        match (self.scheme.as_deref(), self.authority.as_deref()) {
            (Some("file"), None) => Ok(self
                .local
                .clone()
                .unwrap_or_else(|| PathBuf::from(&self.path))),
            (Some("file"), Some(_)) | (None, _) => Err(StorageConfigError::IllegalArgument(
                format!("Cannot use '{self}' as a local file system path."),
            )),
            (Some(scheme), _) => Err(StorageConfigError::IllegalArgument(format!(
                "Could not find a file system implementation for scheme '{scheme}'. \
                 Only the local 'file' scheme is supported."
            ))),
        }
    }
}

impl fmt::Display for SnapshotPath {
    /// Flink `Path.toString`.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(scheme) = &self.scheme {
            write!(formatter, "{scheme}:")?;
        }
        if let Some(authority) = &self.authority {
            write!(formatter, "//{authority}")?;
        }
        let path = if self.path.starts_with('/')
            && has_windows_drive(&self.path, true)
            && self.scheme.is_none()
            && self.authority.is_none()
        {
            &self.path[1..]
        } else {
            &self.path
        };
        formatter.write_str(path)
    }
}

/// Flink `Path.normalizePath`: backslashes become slashes, runs of slashes collapse
/// and a trailing slash is dropped (except for the root and a Windows root).
fn normalize_path(path: &str) -> String {
    let mut path = path.replace('\\', "/");
    if path.contains("//") {
        let mut collapsed = String::with_capacity(path.len());
        let mut previous_slash = false;
        for c in path.chars() {
            if c == '/' && previous_slash {
                continue;
            }
            previous_slash = c == '/';
            collapsed.push(c);
        }
        path = collapsed;
    }
    if path.ends_with('/') && path != "/" && !is_windows_root_dir(&path) {
        path.pop();
    }
    path
}

/// Whether the whole text matches `/\p{Alpha}+:/`.
fn is_windows_root_dir(path: &str) -> bool {
    path.strip_prefix('/')
        .and_then(|rest| rest.strip_suffix(":/"))
        .is_some_and(|letters| {
            !letters.is_empty() && letters.bytes().all(|byte| byte.is_ascii_alphabetic())
        })
}

// ---------------------------------------------------------------------------
// java.net.URI: the five-argument constructor, its parser and normalize().
// ---------------------------------------------------------------------------

/// The components of a parsed and normalised URI as `Path` reads them: the scheme
/// as given, the decoded authority and the decoded path.
struct UriParts {
    scheme: Option<String>,
    authority: Option<String>,
    path: String,
}

/// A `java.net.URISyntaxException`.
struct UriError {
    reason: String,
    index: Option<usize>,
    input: String,
}

impl UriError {
    fn into_storage_error(self) -> StorageConfigError {
        let index = self
            .index
            .map_or_else(String::new, |index| format!(" at index {index}"));
        StorageConfigError::IllegalArgument(format!(
            "java.net.URISyntaxException: {}{index}: {}",
            self.reason, self.input
        ))
    }
}

type UriResult<T> = Result<T, UriError>;

fn units_to_string(units: &[u16]) -> String {
    String::from_utf16_lossy(units)
}

fn is_space_char(unit: u16) -> bool {
    matches!(
        unit,
        0x20 | 0xA0 | 0x1680 | 0x2000..=0x200A | 0x2028 | 0x2029 | 0x202F | 0x205F | 0x3000
    )
}

fn is_iso_control(unit: u16) -> bool {
    matches!(unit, 0..=0x1F | 0x7F..=0x9F)
}

/// The RFC 2396 character classes of `java.net.URI`.
#[derive(Clone, Copy)]
enum Class {
    Alpha,
    Digit,
    DigitDot,
    Hex,
    AlphaNum,
    AlphaNumDash,
    Scheme,
    ScopeId,
    Uric,
    Path,
    UserInfo,
    RegName,
    Server,
    ServerPercent,
    RegOrServer,
}

impl Class {
    /// Whether the class admits escape pairs and non-ASCII characters
    /// (`L_ESCAPED`).
    fn allows_escapes(self) -> bool {
        matches!(
            self,
            Self::Uric
                | Self::Path
                | Self::UserInfo
                | Self::RegName
                | Self::Server
                | Self::ServerPercent
                | Self::RegOrServer
        )
    }

    fn matches(self, unit: u16) -> bool {
        if unit == 0 || unit >= 128 {
            return false;
        }
        let c = char::from(u8::try_from(unit).unwrap_or(0));
        let alpha = c.is_ascii_alphabetic();
        let digit = c.is_ascii_digit();
        let alphanum = alpha || digit;
        let unreserved = alphanum || "-_.!~*'()".contains(c);
        let user_info = unreserved || ";:&=+$,".contains(c);
        let reg_name = unreserved || "$,;:@&=+".contains(c);
        let server = user_info || alphanum || c == '-' || ".:@[]".contains(c);
        match self {
            Self::Alpha => alpha,
            Self::Digit => digit,
            Self::DigitDot => digit || c == '.',
            Self::Hex => c.is_ascii_hexdigit(),
            Self::AlphaNum => alphanum,
            Self::AlphaNumDash => alphanum || c == '-',
            Self::Scheme => alphanum || "+-.".contains(c),
            Self::ScopeId => alphanum || "_.".contains(c),
            Self::Uric => unreserved || ";/?:@&=+$,[]".contains(c),
            Self::Path => unreserved || ":@&=+$,;/".contains(c),
            Self::UserInfo => user_info,
            Self::RegName => reg_name,
            Self::Server => server,
            Self::ServerPercent => server || c == '%',
            Self::RegOrServer => reg_name || server,
        }
    }
}

fn append_escape(out: &mut String, byte: u8) {
    out.push_str(&format!("%{byte:02X}"));
}

/// `URI.quote`: escapes the characters the class does not admit; a space or control
/// character beyond ASCII is escaped as UTF-8.
fn quote(text: &str, class: Class) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if c.is_ascii() {
            let unit = u16::from(u8::try_from(u32::from(c)).unwrap_or(0));
            if class.matches(unit) {
                out.push(c);
            } else {
                append_escape(&mut out, u8::try_from(u32::from(c)).unwrap_or(0));
            }
        } else {
            let unit = u16::try_from(u32::from(c)).ok();
            let escaped = class.allows_escapes()
                && unit.is_some_and(|unit| is_space_char(unit) || is_iso_control(unit));
            if escaped {
                let mut buffer = [0; 4];
                for byte in c.encode_utf8(&mut buffer).bytes() {
                    append_escape(&mut out, byte);
                }
            } else {
                out.push(c);
            }
        }
    }
    out
}

/// `URI.decode`: percent escapes are decoded as UTF-8, except between brackets.
fn decode(text: &str) -> String {
    if !text.contains('%') {
        return text.to_owned();
    }
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut between_brackets = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '[' {
            between_brackets = true;
        } else if between_brackets && c == ']' {
            between_brackets = false;
        }
        if c != '%' || between_brackets {
            out.push(c);
            i += 1;
            continue;
        }
        let mut bytes = Vec::new();
        loop {
            let digit = |offset: usize| chars.get(i + offset).and_then(|c| c.to_digit(16));
            match (digit(1), digit(2)) {
                (Some(high), Some(low)) => {
                    bytes.push(u8::try_from(high * 16 + low).unwrap_or(0));
                    i += 3;
                }
                _ => {
                    bytes.push(b'%');
                    i += 1;
                }
            }
            if i >= chars.len() || chars[i] != '%' {
                break;
            }
        }
        out.push_str(&String::from_utf8_lossy(&bytes));
    }
    out
}

/// `new URI(scheme, authority, path, null, null).normalize()` as `Path.initialize`
/// uses it.
fn build_uri(
    scheme: Option<&str>,
    authority: Option<&str>,
    path: &str,
) -> Result<UriParts, StorageConfigError> {
    let mut text = String::new();
    if let Some(scheme) = scheme {
        text.push_str(scheme);
        text.push(':');
    }
    if let Some(authority) = authority {
        text.push_str("//");
        let bracket_end = authority.find(']');
        match bracket_end {
            Some(end) if authority.starts_with('[') && authority.contains(':') => {
                text.push_str(&authority[..=end]);
                text.push_str(&quote(&authority[end + 1..], Class::RegOrServer));
            }
            _ => text.push_str(&quote(authority, Class::RegOrServer)),
        }
    }
    text.push_str(&quote(path, Class::Path));
    // checkPath
    if scheme.is_some() && !path.is_empty() && !path.starts_with('/') {
        return Err(UriError {
            reason: "Relative path in absolute URI".to_owned(),
            index: None,
            input: text,
        }
        .into_storage_error());
    }
    let mut parser = Parser::new(&text);
    parser.parse().map_err(UriError::into_storage_error)?;
    let encoded_path = match parser.path {
        Some(path) if !path.is_empty() => normalize(&path),
        Some(path) => path,
        None => String::new(),
    };
    Ok(UriParts {
        scheme: parser.scheme,
        authority: parser.authority.map(|authority| decode(&authority)),
        path: decode(&encoded_path),
    })
}

/// `java.net.URI`'s private `Parser` with `requireServerAuthority` false. Only the
/// components `Path` reads are kept.
struct Parser {
    input: Vec<u16>,
    ipv6_byte_count: u32,
    scheme: Option<String>,
    authority: Option<String>,
    path: Option<String>,
}

impl Parser {
    fn new(text: &str) -> Self {
        Self {
            input: text.encode_utf16().collect(),
            ipv6_byte_count: 0,
            scheme: None,
            authority: None,
            path: None,
        }
    }

    fn substring(&self, start: usize, end: usize) -> String {
        units_to_string(&self.input[start..end])
    }

    fn error(&self, reason: &str, index: Option<usize>) -> UriError {
        UriError {
            reason: reason.to_owned(),
            index,
            input: units_to_string(&self.input),
        }
    }

    fn fail(&self, reason: &str, index: usize) -> UriError {
        self.error(reason, Some(index))
    }

    fn fail_expecting(&self, expected: &str, index: usize) -> UriError {
        self.fail(&format!("Expected {expected}"), index)
    }

    fn at(&self, start: usize, end: usize, c: char) -> bool {
        start < end && self.input[start] == c as u16
    }

    fn at_str(&self, start: usize, end: usize, text: &str) -> bool {
        let units: Vec<u16> = text.encode_utf16().collect();
        units.len() <= end.saturating_sub(start) && self.input[start..].starts_with(&units)
    }

    fn scan_char(&self, start: usize, end: usize, c: char) -> usize {
        if self.at(start, end, c) {
            start + 1
        } else {
            start
        }
    }

    /// `scan(start, end, err, stop)`: `None` if an `err` character comes first.
    fn scan_err_stop(&self, start: usize, end: usize, err: &str, stop: &str) -> Option<usize> {
        let mut p = start;
        while p < end {
            let c = self.input[p];
            if err.encode_utf16().any(|e| e == c) {
                return None;
            }
            if stop.encode_utf16().any(|s| s == c) {
                break;
            }
            p += 1;
        }
        Some(p)
    }

    fn scan_stop(&self, start: usize, end: usize, stop: &str) -> usize {
        let mut p = start;
        while p < end && !stop.encode_utf16().any(|s| s == self.input[p]) {
            p += 1;
        }
        p
    }

    fn scan_escape(&self, start: usize, n: usize, first: u16) -> UriResult<usize> {
        if first == u16::from(b'%') {
            if start + 3 <= n
                && Class::Hex.matches(self.input[start + 1])
                && Class::Hex.matches(self.input[start + 2])
            {
                return Ok(start + 3);
            }
            return Err(self.fail("Malformed escape pair", start));
        }
        if first > 128 && !is_space_char(first) && !is_iso_control(first) {
            return Ok(start + 1);
        }
        Ok(start)
    }

    fn scan_mask(&self, start: usize, n: usize, class: Class) -> UriResult<usize> {
        let mut p = start;
        while p < n {
            let c = self.input[p];
            if class.matches(c) {
                p += 1;
                continue;
            }
            if class.allows_escapes() {
                let q = self.scan_escape(p, n, c)?;
                if q > p {
                    p = q;
                    continue;
                }
            }
            break;
        }
        Ok(p)
    }

    fn check_chars(&self, start: usize, end: usize, class: Class, what: &str) -> UriResult<()> {
        let p = self.scan_mask(start, end, class)?;
        if p < end {
            return Err(self.fail(&format!("Illegal character in {what}"), p));
        }
        Ok(())
    }

    fn parse(&mut self) -> UriResult<()> {
        let n = self.input.len();
        let mut p;
        match self
            .scan_err_stop(0, n, "/?#", ":")
            .filter(|&p| self.at(p, n, ':'))
        {
            Some(colon) => {
                p = colon;
                if p == 0 {
                    return Err(self.fail_expecting("scheme name", 0));
                }
                self.check_chars(0, 1, Class::Alpha, "scheme name")?;
                self.check_chars(1, p, Class::Scheme, "scheme name")?;
                self.scheme = Some(self.substring(0, p));
                p += 1;
                if self.at(p, n, '/') {
                    p = self.parse_hierarchical(p, n)?;
                } else {
                    let q = self.scan_stop(p, n, "#");
                    if q <= p {
                        return Err(self.fail_expecting("scheme-specific part", p));
                    }
                    self.check_chars(p, q, Class::Uric, "opaque part")?;
                    p = q;
                }
            }
            None => p = self.parse_hierarchical(0, n)?,
        }
        if self.at(p, n, '#') {
            self.check_chars(p + 1, n, Class::Uric, "fragment")?;
            p = n;
        }
        if p < n {
            return Err(self.fail("end of URI", p));
        }
        Ok(())
    }

    fn parse_hierarchical(&mut self, start: usize, n: usize) -> UriResult<usize> {
        let mut p = start;
        if self.at(p, n, '/') && self.at(p + 1, n, '/') {
            p += 2;
            let q = self.scan_stop(p, n, "/?#");
            if q > p {
                p = self.parse_authority(p, q)?;
            } else if q >= n {
                return Err(self.fail_expecting("authority", p));
            }
        }
        let mut q = self.scan_stop(p, n, "?#");
        self.check_chars(p, q, Class::Path, "path")?;
        self.path = Some(self.substring(p, q));
        p = q;
        if self.at(p, n, '?') {
            p += 1;
            q = self.scan_stop(p, n, "#");
            self.check_chars(p, q, Class::Uric, "query")?;
            p = q;
        }
        Ok(p)
    }

    fn parse_authority(&mut self, start: usize, n: usize) -> UriResult<usize> {
        let p = start;
        let mut q = p;
        let mut ex = None;
        let server_chars = if self.scan_stop(p, n, "]") > p {
            self.scan_mask(p, n, Class::ServerPercent)? == n
        } else {
            self.scan_mask(p, n, Class::Server)? == n
        };
        let qreg = self.scan_mask(p, n, Class::RegName)?;
        let reg_chars = qreg == n;
        if reg_chars && !server_chars {
            self.authority = Some(self.substring(p, n));
            return Ok(n);
        }
        let skip_parse_exception = reg_chars;
        if server_chars {
            let outcome = match self.parse_server(p, n, skip_parse_exception) {
                Ok(parsed) if parsed < n => {
                    if skip_parse_exception {
                        Ok(p)
                    } else {
                        Err(self.fail_expecting("end of authority", parsed))
                    }
                }
                Ok(parsed) => {
                    self.authority = Some(self.substring(p, n));
                    Ok(parsed)
                }
                Err(error) => Err(error),
            };
            match outcome {
                Ok(parsed) => q = parsed,
                Err(error) => {
                    ex = Some(error);
                    q = p;
                }
            }
        }
        if q < n {
            if reg_chars {
                self.authority = Some(self.substring(p, n));
            } else if let Some(error) = ex {
                return Err(error);
            } else {
                return Err(self.fail(
                    "Illegal character in authority",
                    if server_chars { q } else { qreg },
                ));
            }
        }
        Ok(n)
    }

    fn parse_server(
        &mut self,
        start: usize,
        n: usize,
        skip_parse_exception: bool,
    ) -> UriResult<usize> {
        let mut p = start;
        if let Some(q) = self.scan_err_stop(p, n, "/?#", "@")
            && self.at(q, n, '@')
        {
            self.check_chars(p, q, Class::UserInfo, "user info")?;
            p = q + 1;
        }
        if self.at(p, n, '[') {
            p += 1;
            let q = self.scan_err_stop(p, n, "/?#", "]");
            match q {
                Some(q) if q > p && self.at(q, n, ']') => {
                    let r = self.scan_stop(p, q, "%");
                    if r > p {
                        self.parse_ipv6_reference(p, r)?;
                        if r + 1 == q {
                            return Err(self.error("scope id expected", None));
                        }
                        self.check_chars(r + 1, q, Class::ScopeId, "scope id")?;
                    } else {
                        self.parse_ipv6_reference(p, q)?;
                    }
                    p = q + 1;
                }
                other => {
                    return Err(self.error("Expected closing bracket for IPv6 address", other));
                }
            }
        } else {
            let q = self.parse_ipv4_address(p, n);
            let q = match q {
                Some(q) if q > p => q,
                _ => self.parse_hostname(p, n, skip_parse_exception)?,
            };
            p = q;
        }
        if self.at(p, n, ':') {
            p += 1;
            let q = self.scan_stop(p, n, "/");
            if q > p {
                self.check_chars(p, q, Class::Digit, "port number")?;
                let digits = self.substring(p, q);
                if digits.parse::<i32>().is_err() {
                    return Err(self.fail("Malformed port number", p));
                }
                p = q;
            }
        } else if p < n && skip_parse_exception {
            return Ok(p);
        }
        if p < n {
            return Err(self.fail_expecting("port number", p));
        }
        Ok(p)
    }

    fn scan_byte(&self, start: usize, n: usize) -> UriResult<usize> {
        let p = start;
        let q = self.scan_mask(p, n, Class::Digit)?;
        if q <= p {
            return Ok(q);
        }
        let mut i = p;
        while self.scan_char(i, q, '0') > i {
            i = self.scan_char(i, q, '0');
        }
        let significant = q - i;
        if significant < 3 {
            return Ok(q);
        }
        if significant > 3 {
            return Ok(p);
        }
        let value: u32 = self.substring(p, q).parse().unwrap_or(u32::MAX);
        if value > 255 {
            return Ok(p);
        }
        Ok(q)
    }

    /// `scanIPv4Address`: `None` is Java's `-1`.
    fn scan_ipv4_address(&self, start: usize, n: usize, strict: bool) -> UriResult<Option<usize>> {
        let mut p = start;
        let m = self.scan_mask(p, n, Class::DigitDot)?;
        if m <= p || (strict && m != n) {
            return Ok(None);
        }
        let mut q;
        'attempt: {
            for part in 0..7 {
                q = if part % 2 == 0 {
                    self.scan_byte(p, m)?
                } else {
                    self.scan_char(p, m, '.')
                };
                if q <= p {
                    break 'attempt;
                }
                p = q;
            }
            if p < m {
                break 'attempt;
            }
            return Ok(Some(p));
        }
        if strict {
            return Err(self.fail("Malformed IPv4 address", p));
        }
        Ok(None)
    }

    fn take_ipv4_address(&self, start: usize, n: usize, expected: &str) -> UriResult<usize> {
        match self.scan_ipv4_address(start, n, true)? {
            Some(p) if p > start => Ok(p),
            _ => Err(self.fail_expecting(expected, start)),
        }
    }

    fn parse_ipv4_address(&self, start: usize, n: usize) -> Option<usize> {
        let p = self.scan_ipv4_address(start, n, false).ok()??;
        if p > start && p < n && self.input[p] != u16::from(b':') {
            return None;
        }
        Some(p)
    }

    fn parse_hostname(
        &self,
        start: usize,
        n: usize,
        skip_parse_exception: bool,
    ) -> UriResult<usize> {
        let mut p = start;
        let mut last_label: Option<usize> = None;
        loop {
            let q = self.scan_mask(p, n, Class::AlphaNum)?;
            if q <= p {
                break;
            }
            last_label = Some(p);
            p = q;
            let q = self.scan_mask(p, n, Class::AlphaNumDash)?;
            if q > p {
                if self.input[q - 1] == u16::from(b'-') {
                    return Err(self.fail("Illegal character in hostname", q - 1));
                }
                p = q;
            }
            let q = self.scan_char(p, n, '.');
            if q <= p {
                break;
            }
            p = q;
            if p >= n {
                break;
            }
        }
        if p < n && !self.at(p, n, ':') {
            if skip_parse_exception {
                return Ok(p);
            }
            return Err(self.fail("Illegal character in hostname", p));
        }
        let Some(label) = last_label else {
            return Err(self.fail_expecting("hostname", start));
        };
        if label > start && !Class::Alpha.matches(self.input[label]) {
            return Err(self.fail("Illegal character in hostname", label));
        }
        Ok(p)
    }

    fn parse_ipv6_reference(&mut self, start: usize, n: usize) -> UriResult<usize> {
        let mut p = start;
        let mut compressed_zeros = false;
        match self.scan_hex_seq(p, n)? {
            Some(q) if q > p => {
                p = q;
                if self.at_str(p, n, "::") {
                    compressed_zeros = true;
                    p = self.scan_hex_post(p + 2, n)?;
                } else if self.at(p, n, ':') {
                    p = self.take_ipv4_address(p + 1, n, "IPv4 address")?;
                    self.ipv6_byte_count += 4;
                }
            }
            _ => {
                if self.at_str(p, n, "::") {
                    compressed_zeros = true;
                    p = self.scan_hex_post(p + 2, n)?;
                }
            }
        }
        if p < n {
            return Err(self.fail("Malformed IPv6 address", start));
        }
        if self.ipv6_byte_count > 16 {
            return Err(self.fail("IPv6 address too long", start));
        }
        if !compressed_zeros && self.ipv6_byte_count < 16 {
            return Err(self.fail("IPv6 address too short", start));
        }
        if compressed_zeros && self.ipv6_byte_count == 16 {
            return Err(self.fail("Malformed IPv6 address", start));
        }
        Ok(p)
    }

    fn scan_hex_post(&mut self, start: usize, n: usize) -> UriResult<usize> {
        let mut p = start;
        if p == n {
            return Ok(p);
        }
        match self.scan_hex_seq(p, n)? {
            Some(q) if q > p => {
                p = q;
                if self.at(p, n, ':') {
                    p += 1;
                    p = self.take_ipv4_address(p, n, "hex digits or IPv4 address")?;
                    self.ipv6_byte_count += 4;
                }
            }
            _ => {
                p = self.take_ipv4_address(p, n, "hex digits or IPv4 address")?;
                self.ipv6_byte_count += 4;
            }
        }
        Ok(p)
    }

    /// `scanHexSeq`: `None` is Java's `-1`.
    fn scan_hex_seq(&mut self, start: usize, n: usize) -> UriResult<Option<usize>> {
        let mut p = start;
        let mut q = self.scan_mask(p, n, Class::Hex)?;
        if q <= p || self.at(q, n, '.') {
            return Ok(None);
        }
        if q > p + 4 {
            return Err(self.fail("IPv6 hexadecimal digit sequence too long", p));
        }
        self.ipv6_byte_count += 2;
        p = q;
        while p < n {
            if !self.at(p, n, ':') || self.at(p + 1, n, ':') {
                break;
            }
            p += 1;
            q = self.scan_mask(p, n, Class::Hex)?;
            if q <= p {
                return Err(self.fail_expecting("digits for an IPv6 address", p));
            }
            if self.at(q, n, '.') {
                p -= 1;
                break;
            }
            if q > p + 4 {
                return Err(self.fail("IPv6 hexadecimal digit sequence too long", p));
            }
            self.ipv6_byte_count += 2;
            p = q;
        }
        Ok(Some(p))
    }
}

// ---- URI.normalize (RFC 2396 section 5.2) ----

/// `URI.normalize(String)`: removes `.` segments and `segment/..` pairs and
/// collapses repeated slashes; a leading `./` is added when a relative path's first
/// segment would otherwise read as a scheme.
fn normalize(path: &str) -> String {
    let units: Vec<u16> = path.encode_utf16().collect();
    let Some(segment_count) = needs_normalization(&units) else {
        return path.to_owned();
    };
    let mut chars = units;
    let mut segs = vec![0_i64; segment_count];
    split(&mut chars, &mut segs);
    remove_dots(&chars, &mut segs);
    maybe_add_leading_dot(&mut chars, &mut segs);
    let length = join(&mut chars, &segs);
    units_to_string(&chars[..length])
}

fn needs_normalization(path: &[u16]) -> Option<usize> {
    let slash = u16::from(b'/');
    let dot = u16::from(b'.');
    let mut normal = true;
    let mut segments = 0;
    let end = path.len() as isize - 1;
    let mut p: isize = 0;
    let at = |index: isize| path[index as usize];
    while p <= end {
        if at(p) != slash {
            break;
        }
        p += 1;
    }
    if p > 1 {
        normal = false;
    }
    while p <= end {
        if at(p) == dot
            && (p == end
                || at(p + 1) == slash
                || (at(p + 1) == dot && (p + 1 == end || at(p + 2) == slash)))
        {
            normal = false;
        }
        segments += 1;
        while p <= end {
            let c = at(p);
            p += 1;
            if c != slash {
                continue;
            }
            while p <= end {
                if at(p) != slash {
                    break;
                }
                normal = false;
                p += 1;
            }
            break;
        }
    }
    if normal { None } else { Some(segments) }
}

fn split(path: &mut [u16], segs: &mut [i64]) {
    let slash = u16::from(b'/');
    let end = path.len();
    let mut p = 0;
    let mut i = 0;
    while p < end {
        if path[p] != slash {
            break;
        }
        path[p] = 0;
        p += 1;
    }
    while p < end {
        segs[i] = p as i64;
        i += 1;
        p += 1;
        while p < end {
            let c = path[p];
            p += 1;
            if c != slash {
                continue;
            }
            path[p - 1] = 0;
            while p < end {
                if path[p] != slash {
                    break;
                }
                path[p] = 0;
                p += 1;
            }
            break;
        }
    }
}

fn remove_dots(path: &[u16], segs: &mut [i64]) {
    let dot = u16::from(b'.');
    let ns = segs.len();
    let end = path.len() - 1;
    let at = |index: usize| path.get(index).copied().unwrap_or(0xFFFF);
    let mut i = 0;
    while i < ns {
        let mut dots = 0;
        loop {
            let p = segs[i] as usize;
            if at(p) == dot {
                if p == end || at(p + 1) == 0 {
                    dots = 1;
                    break;
                } else if at(p + 1) == dot && (p + 1 == end || at(p + 2) == 0) {
                    dots = 2;
                    break;
                }
            }
            i += 1;
            if i >= ns {
                break;
            }
        }
        if i >= ns || dots == 0 {
            break;
        }
        if dots == 1 {
            segs[i] = -1;
        } else {
            let mut j = i as isize - 1;
            while j >= 0 {
                if segs[j as usize] != -1 {
                    break;
                }
                j -= 1;
            }
            if j >= 0 {
                let q = segs[j as usize] as usize;
                if !(at(q) == dot && at(q + 1) == dot && at(q + 2) == 0) {
                    segs[i] = -1;
                    segs[j as usize] = -1;
                }
            }
        }
        i += 1;
    }
}

fn maybe_add_leading_dot(path: &mut [u16], segs: &mut [i64]) {
    if path[0] == 0 {
        return;
    }
    let ns = segs.len();
    let mut first = 0;
    while first < ns {
        if segs[first] >= 0 {
            break;
        }
        first += 1;
    }
    if first >= ns || first == 0 {
        return;
    }
    let mut p = segs[first] as usize;
    while p < path.len() && path[p] != u16::from(b':') && path[p] != 0 {
        p += 1;
    }
    if p >= path.len() || path[p] == 0 {
        return;
    }
    path[0] = u16::from(b'.');
    path[1] = 0;
    segs[0] = 0;
}

fn join(path: &mut [u16], segs: &[i64]) -> usize {
    let end = path.len() as isize - 1;
    let mut p: isize = 0;
    if path[0] == 0 {
        path[0] = u16::from(b'/');
        p = 1;
    }
    for &seg in segs {
        if seg == -1 {
            continue;
        }
        let mut q = seg as isize;
        if p == q {
            while p <= end && path[p as usize] != 0 {
                p += 1;
            }
            if p <= end {
                path[p as usize] = u16::from(b'/');
                p += 1;
            }
        } else if p < q {
            while q <= end && path[q as usize] != 0 {
                path[p as usize] = path[q as usize];
                p += 1;
                q += 1;
            }
            if q <= end {
                path[p as usize] = u16::from(b'/');
                p += 1;
            }
        }
    }
    p as usize
}

/// Flink `ExternalizedSnapshotLocation`: the validated base checkpoint and
/// savepoint paths, either given explicitly or read from configuration.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub(crate) struct ExternalizedSnapshotLocation {
    base_checkpoint_path: Option<SnapshotPath>,
    base_savepoint_path: Option<SnapshotPath>,
}

impl ExternalizedSnapshotLocation {
    pub(crate) fn base_checkpoint_path(&self) -> Option<&SnapshotPath> {
        self.base_checkpoint_path.as_ref()
    }

    pub(crate) fn base_savepoint_path(&self) -> Option<&SnapshotPath> {
        self.base_savepoint_path.as_ref()
    }

    /// Flink's builder `build()`: an explicit path wins over the configured one.
    pub(crate) fn build(
        checkpoint_path: Option<SnapshotPath>,
        savepoint_path: Option<SnapshotPath>,
        config: &(impl ReadableConfig + ?Sized),
    ) -> Result<Self, StorageConfigError> {
        use crate::options::checkpointing_options::{CHECKPOINTS_DIRECTORY, SAVEPOINT_DIRECTORY};
        let base_checkpoint_path = validate_path(parameter_or_configured(
            checkpoint_path,
            config,
            &CHECKPOINTS_DIRECTORY,
        )?)?;
        let base_savepoint_path = validate_path(parameter_or_configured(
            savepoint_path,
            config,
            &SAVEPOINT_DIRECTORY,
        )?)?;
        Ok(Self {
            base_checkpoint_path,
            base_savepoint_path,
        })
    }
}

fn parameter_or_configured(
    path: Option<SnapshotPath>,
    config: &(impl ReadableConfig + ?Sized),
    option: &ConfigOption<String>,
) -> Result<Option<SnapshotPath>, StorageConfigError> {
    if path.is_some() {
        return Ok(path);
    }
    let configured = config
        .get_optional(option)
        .map_err(|error| StorageConfigError::IllegalArgument(error.to_string()))?;
    match configured {
        None => Ok(None),
        Some(text) => SnapshotPath::parse(&text).map(Some).map_err(|cause| {
            StorageConfigError::illegal_configuration_caused_by(
                format!(
                    "Cannot parse value for {} . Not a valid path.",
                    option.key()
                ),
                &cause,
            )
        }),
    }
}

fn validate_path(path: Option<SnapshotPath>) -> Result<Option<SnapshotPath>, StorageConfigError> {
    let Some(path) = path else {
        return Ok(None);
    };
    if path.scheme().is_none() {
        return Err(StorageConfigError::IllegalArgument(
            NULL_SCHEME_MESSAGE.to_owned(),
        ));
    }
    if !path.has_parent()? {
        return Err(StorageConfigError::IllegalArgument(
            "Cannot use the root directory for checkpoints.".to_owned(),
        ));
    }
    Ok(Some(path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use koral_connector_api::config::Configuration;

    fn path(text: &str) -> SnapshotPath {
        SnapshotPath::parse(text).unwrap()
    }

    fn parse_error(text: &str) -> String {
        SnapshotPath::parse(text).unwrap_err().to_string()
    }

    #[test]
    fn parse_matches_flink_path() {
        for (text, scheme, authority, normalized, rendered) in [
            ("file:/tmp/x/", Some("file"), None, "/tmp/x", "file:/tmp/x"),
            (
                "file:///tmp//x",
                Some("file"),
                None,
                "/tmp/x",
                "file:/tmp/x",
            ),
            (
                "hdfs://nn:8020/a/b",
                Some("hdfs"),
                Some("nn:8020"),
                "/a/b",
                "hdfs://nn:8020/a/b",
            ),
            ("/tmp/x", None, None, "/tmp/x", "/tmp/x"),
            ("file:/a/./b/../c", Some("file"), None, "/a/c", "file:/a/c"),
            ("file:/", Some("file"), None, "/", "file:/"),
            ("rel/dir", None, None, "rel/dir", "rel/dir"),
            ("x/a:b", None, None, "x/a:b", "x/a:b"),
            ("file:/a b/c", Some("file"), None, "/a b/c", "file:/a b/c"),
            ("file:/a%b", Some("file"), None, "/a%b", "file:/a%b"),
            ("file:/a/b/..", Some("file"), None, "/a/", "file:/a/"),
            ("C:\\data\\x", None, None, "/C:/data/x", "C:/data/x"),
        ] {
            let parsed = path(text);
            assert_eq!(parsed.scheme(), scheme, "{text}");
            assert_eq!(parsed.authority(), authority, "{text}");
            assert_eq!(parsed.path(), normalized, "{text}");
            assert_eq!(parsed.to_string(), rendered, "{text}");
        }
    }

    #[test]
    fn parse_rejects_what_flink_rejects() {
        for (text, message) in [
            ("", "Can not create a Path from an empty string"),
            (
                "file:tmp/x",
                "java.net.URISyntaxException: Relative path in absolute URI: file:tmp/x",
            ),
            (
                "ab:c/d",
                "java.net.URISyntaxException: Relative path in absolute URI: ab:c/d",
            ),
            (
                "file:",
                "java.net.URISyntaxException: Expected scheme-specific part at index 5: file:",
            ),
            (
                ":/x",
                "java.net.URISyntaxException: Expected scheme name at index 0: :/x",
            ),
            (
                "1:/x",
                "java.net.URISyntaxException: Illegal character in scheme name at index 0: 1:/x",
            ),
            (
                "a_b:/x",
                "java.net.URISyntaxException: Illegal character in scheme name at index 1: a_b:/x",
            ),
            (
                "ab://a[b]/x",
                "java.net.URISyntaxException: Illegal character in hostname at index 6: ab://a[b]/x",
            ),
            (
                "ab://[zz]/x",
                "java.net.URISyntaxException: Malformed IPv6 address at index 6: ab://[zz]/x",
            ),
            (
                "ab://[::1/x",
                "java.net.URISyntaxException: Expected closing bracket for IPv6 address at index 9: ab://[::1/x",
            ),
            (
                "ab://[::1]:x/p",
                "java.net.URISyntaxException: Illegal character in port number at index 11: ab://[::1]:x/p",
            ),
        ] {
            assert_eq!(parse_error(text), message, "{text}");
        }
    }

    #[test]
    fn a_one_letter_scheme_is_a_windows_drive() {
        let drive = path("a:b/c");
        assert_eq!(drive.scheme(), None);
        assert_eq!(drive.authority(), None);
        assert_eq!(drive.path(), "/a:b/c");
        assert_eq!(drive.to_string(), "a:b/c");
        assert_eq!(path("C:\\x\\y").path(), "/C:/x/y");
        // Two letters make a scheme, and a relative path after it is rejected.
        assert_eq!(
            parse_error("ab:c/d"),
            "java.net.URISyntaxException: Relative path in absolute URI: ab:c/d"
        );
    }

    #[test]
    fn a_windows_root_keeps_its_trailing_slash() {
        for (text, expected) in [
            ("/c:/", "/c:/"),
            ("/ab:/", "/ab:/"),
            ("/c:/x/", "/c:/x"),
            ("/ab/", "/ab"),
            ("/c:", "/c:"),
            ("/", "/"),
            ("/1:/", "/1:"),
        ] {
            assert_eq!(normalize_path(text), expected, "{text}");
        }
        assert!(is_windows_root_dir("/c:/"));
        assert!(is_windows_root_dir("/abc:/"));
        assert!(!is_windows_root_dir("//:/"));
        assert!(!is_windows_root_dir("/c:/x/"));
        assert_eq!(path("file:/c:/").path(), "/c:/");
    }

    #[test]
    fn the_rejected_text_is_echoed_untrimmed() {
        // JDK 11, 17 and 21 echo the input of a URISyntaxException unchanged;
        // only JDK 25 trims leading, trailing and repeated spaces.
        assert_eq!(
            parse_error("  a  :"),
            "java.net.URISyntaxException: Illegal character in scheme name at index 0:   a  :"
        );
    }

    #[test]
    fn parse_accepts_what_flink_accepts() {
        for text in [
            "ab://[::1]:80/x",
            "ab://u:p@host:8020/x",
            "ab://h_st/x",
            "ab://ho st/x",
            "ab://é/x",
            "file:/a?b#c",
            "file:/a b%/é\u{00a0}z",
            "hdfs://nn/a/",
        ] {
            assert!(SnapshotPath::parse(text).is_ok(), "{text}");
        }
        assert_eq!(path("ab://h_st/x").authority(), Some("h_st"));
        assert_eq!(path("file:/a?b#c").path(), "/a?b#c");
        assert_eq!(path("file:/a b%/é\u{00a0}z").path(), "/a b%/é\u{00a0}z");
    }

    #[test]
    fn build_validates_with_flink_messages() {
        let config = Configuration::new();
        let build = |checkpoint: &str| {
            ExternalizedSnapshotLocation::build(Some(path(checkpoint)), None, &config)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(build("/tmp/x"), NULL_SCHEME_MESSAGE);
        assert_eq!(
            build("file:/"),
            "Cannot use the root directory for checkpoints."
        );
        assert_eq!(build("rel/dir"), NULL_SCHEME_MESSAGE);
        assert!(ExternalizedSnapshotLocation::build(Some(path("file:/a")), None, &config).is_ok());
    }

    #[test]
    fn configured_paths_are_used_only_without_explicit_ones() {
        let mut config = Configuration::new();
        config.set_string("execution.checkpointing.dir", "file:/configured/cp");
        config.set_string("state.savepoints.dir", "file:/configured/sp");
        let location = ExternalizedSnapshotLocation::build(None, None, &config).unwrap();
        assert_eq!(
            location.base_checkpoint_path().unwrap().to_string(),
            "file:/configured/cp"
        );
        assert_eq!(
            location.base_savepoint_path().unwrap().to_string(),
            "file:/configured/sp"
        );
        let explicit =
            ExternalizedSnapshotLocation::build(Some(path("file:/explicit")), None, &config)
                .unwrap();
        assert_eq!(
            explicit.base_checkpoint_path().unwrap().to_string(),
            "file:/explicit"
        );

        for (text, cause) in [
            ("", "Can not create a Path from an empty string"),
            (
                "file:tmp/x",
                "java.net.URISyntaxException: Relative path in absolute URI: file:tmp/x",
            ),
        ] {
            let mut bad = Configuration::new();
            bad.set_string("execution.checkpointing.dir", text);
            let error = ExternalizedSnapshotLocation::build(None, None, &bad).unwrap_err();
            assert_eq!(
                error.to_string(),
                "Cannot parse value for execution.checkpointing.dir . Not a valid path."
            );
            assert_eq!(error.cause(), Some(cause));
        }
        assert_eq!(
            ExternalizedSnapshotLocation::build(None, None, &Configuration::new()).unwrap(),
            ExternalizedSnapshotLocation::default()
        );
    }

    #[test]
    fn only_local_file_paths_open() {
        assert_eq!(
            path("file:/a/b").to_local_path().unwrap(),
            PathBuf::from("/a/b")
        );
        assert_eq!(
            path("hdfs://nn/a").to_local_path().unwrap_err().to_string(),
            "Could not find a file system implementation for scheme 'hdfs'. Only the local 'file' scheme is supported."
        );
        assert!(path("file://host/a").to_local_path().is_err());
        assert!(path("/a").to_local_path().is_err());
    }

    #[test]
    fn from_local_keeps_the_exact_path() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let raw = PathBuf::from(OsStr::from_bytes(b"/tmp/\xff/x"));
        let local = SnapshotPath::from_local(&raw).unwrap();
        assert_eq!(local.scheme(), Some("file"));
        assert_eq!(local.to_local_path().unwrap(), raw);
        assert_eq!(
            SnapshotPath::from_local(Path::new("/tmp/a b"))
                .unwrap()
                .to_string(),
            "file:/tmp/a b"
        );
        let relative = SnapshotPath::from_local(Path::new("rel/x")).unwrap();
        assert_eq!(relative.scheme(), None);
        assert!(SnapshotPath::from_local(Path::new("")).is_err());
    }
}
