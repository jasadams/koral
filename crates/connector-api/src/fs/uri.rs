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
// Modified for Koral from flink-core core/fs/Path.java and the JDK's
// java.net.URI at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The part of `java.net.URI` that `Path` uses: the five-argument constructor
//! `new URI(scheme, authority, path, null, null)`, its parser and `normalize()`.

use super::PathError;

/// Flink `Path.normalizePath`: backslashes become slashes, runs of slashes collapse
/// and a trailing slash is dropped (except for the root and a Windows root).
pub(super) fn normalize_path(path: &str) -> String {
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

/// The components of a hierarchical `java.net.URI` as `Path` reads them: the scheme
/// as given and the decoded authority, user info, host, port and path. A URI built
/// by `Path` never has a query or fragment.
#[derive(Clone, Debug)]
pub struct Uri {
    scheme: Option<String>,
    authority: Option<String>,
    user_info: Option<String>,
    host: Option<String>,
    port: i32,
    path: String,
    /// The text `java.net.URI.toString` returns: the text the URI was parsed from, or the
    /// text `URI.normalize` builds from the components when it changed the path.
    text: String,
}

impl Uri {
    /// `new URI(scheme, authority, path, null, null)`: a URI with a scheme, an authority and a
    /// path and no further components, without normalization. Fails like Java's constructor,
    /// for example for a relative path under a scheme, except that an opaque URI (a scheme
    /// containing a colon, or a path that reads as `scheme:rest`), which Java builds and this
    /// type cannot hold, is an error too.
    pub fn new(
        scheme: Option<&str>,
        authority: Option<&str>,
        path: &str,
    ) -> Result<Self, PathError> {
        let text = uri_text(scheme, authority, path);
        parse_uri(text, scheme.is_some(), path, false, false)
    }

    /// `getScheme`.
    pub fn get_scheme(&self) -> Option<&str> {
        self.scheme.as_deref()
    }

    /// `getAuthority` (decoded).
    pub fn get_authority(&self) -> Option<&str> {
        self.authority.as_deref()
    }

    /// `getUserInfo` (decoded).
    pub fn get_user_info(&self) -> Option<&str> {
        self.user_info.as_deref()
    }

    /// `getHost`.
    pub fn get_host(&self) -> Option<&str> {
        self.host.as_deref()
    }

    /// `getPort`: `-1` when there is none.
    pub fn get_port(&self) -> i32 {
        self.port
    }

    /// `getPath` (decoded).
    pub fn get_path(&self) -> &str {
        &self.path
    }

    /// `toString`: the escaped form.
    pub fn to_uri_string(&self) -> String {
        self.text.clone()
    }
}

fn compare_utf16(left: &str, right: &str) -> std::cmp::Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

fn compare_ignoring_case(left: Option<&str>, right: Option<&str>) -> std::cmp::Ordering {
    match (left, right) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Less,
        (Some(_), None) => std::cmp::Ordering::Greater,
        (Some(left), Some(right)) => compare_utf16(&left.to_lowercase(), &right.to_lowercase()),
    }
}

fn compare_optional(left: Option<&str>, right: Option<&str>) -> std::cmp::Ordering {
    match (left, right) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Less,
        (Some(_), None) => std::cmp::Ordering::Greater,
        (Some(left), Some(right)) => compare_utf16(left, right),
    }
}

/// `URI.compareTo` for hierarchical URIs without a query or fragment.
impl Ord for Uri {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        compare_ignoring_case(self.get_scheme(), other.get_scheme())
            .then_with(|| {
                if self.host.is_some() && other.host.is_some() {
                    compare_optional(self.get_user_info(), other.get_user_info())
                        .then_with(|| compare_ignoring_case(self.get_host(), other.get_host()))
                        .then_with(|| self.port.cmp(&other.port))
                } else {
                    compare_optional(self.get_authority(), other.get_authority())
                }
            })
            .then_with(|| compare_utf16(&self.path, &other.path))
    }
}

impl PartialOrd for Uri {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// `URI.equals`: the scheme and a server-based host compare ignoring case.
impl PartialEq for Uri {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for Uri {}

impl std::hash::Hash for Uri {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.scheme.as_deref().map(str::to_lowercase).hash(state);
        if self.host.is_some() {
            self.user_info.hash(state);
            self.host.as_deref().map(str::to_lowercase).hash(state);
            self.port.hash(state);
        } else {
            self.authority.hash(state);
        }
        self.path.hash(state);
    }
}

/// A `java.net.URISyntaxException`.
struct UriError {
    reason: String,
    index: Option<usize>,
    input: String,
}

impl UriError {
    fn into_path_error(self) -> PathError {
        let index = self
            .index
            .map_or_else(String::new, |index| format!(" at index {index}"));
        PathError(format!(
            "java.net.URISyntaxException: {}{index}: {}",
            self.reason,
            collapse_spaces(&self.input)
        ))
    }
}

/// JDK 25 formats the input of a `URISyntaxException` message without leading and trailing
/// spaces and with every run of spaces (U+0020 only) replaced by one.
fn collapse_spaces(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for part in input.split(' ').filter(|part| !part.is_empty()) {
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(part);
    }
    out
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
pub(super) fn build_uri(
    scheme: Option<&str>,
    authority: Option<&str>,
    path: &str,
) -> Result<Uri, PathError> {
    let text = uri_text(scheme, authority, path);
    parse_uri(text, scheme.is_some(), path, true, false)
}

/// `new URI(scheme, userInfo, host, port, path, null, null)`: the constructor
/// `Path.deserializeFromDataInputView` uses. It does not normalise and requires a
/// server-based authority.
pub(super) fn build_server_uri(
    scheme: Option<&str>,
    user_info: Option<&str>,
    host: Option<&str>,
    port: i32,
    path: &str,
) -> Result<Uri, PathError> {
    let mut text = String::new();
    if let Some(scheme) = scheme {
        text.push_str(scheme);
        text.push(':');
    }
    if let Some(host) = host {
        text.push_str("//");
        if let Some(user_info) = user_info {
            text.push_str(&quote(user_info, Class::UserInfo));
            text.push('@');
        }
        if host.contains(':') && !host.starts_with('[') && !host.starts_with("%5B") {
            text.push('[');
            text.push_str(host);
            text.push(']');
        } else {
            text.push_str(host);
        }
        if port != -1 {
            text.push(':');
            text.push_str(&port.to_string());
        }
    }
    text.push_str(&quote(path, Class::Path));
    parse_uri(text, scheme.is_some(), path, false, host.is_some())
}

fn parse_uri(
    text: String,
    has_scheme: bool,
    path: &str,
    normalize_path: bool,
    require_server: bool,
) -> Result<Uri, PathError> {
    // checkPath
    if has_scheme && !path.is_empty() && !path.starts_with('/') {
        return Err(UriError {
            reason: "Relative path in absolute URI".to_owned(),
            index: None,
            input: text,
        }
        .into_path_error());
    }
    let mut parser = Parser::new(&text);
    parser.require_server_authority = require_server;
    parser.parse().map_err(UriError::into_path_error)?;
    // An opaque URI (a first path segment with a colon, read as a scheme) has no path;
    // Java's `Path` fails with a `NullPointerException` as soon as it reads it.
    let Some(parsed_path) = parser.path else {
        return Err(PathError(
            "java.lang.NullPointerException: the URI is opaque and has no path".to_owned(),
        ));
    };
    // `URI.normalize` returns the same URI, with its text, when the path is already normal.
    let encoded_path = if normalize_path && !parsed_path.is_empty() {
        normalize(&parsed_path)
    } else {
        parsed_path.clone()
    };
    let text = if encoded_path == parsed_path {
        text
    } else {
        define_string(
            parser.scheme.as_deref(),
            parser.authority.as_deref(),
            parser.user_info.as_deref(),
            parser.host.as_deref(),
            parser.port,
            &encoded_path,
        )
    };
    Ok(Uri {
        scheme: parser.scheme,
        authority: parser.authority.map(|authority| decode(&authority)),
        user_info: parser.user_info.map(|user_info| decode(&user_info)),
        host: parser.host,
        port: parser.port,
        path: decode(&encoded_path),
        text,
    })
}

/// `URI.defineString`: the text of a hierarchical URI built from its components. A server
/// authority is written as user info, host and port (none for an empty one); any other
/// authority as it is.
fn define_string(
    scheme: Option<&str>,
    authority: Option<&str>,
    user_info: Option<&str>,
    host: Option<&str>,
    port: i32,
    encoded_path: &str,
) -> String {
    let mut text = String::new();
    if let Some(scheme) = scheme {
        text.push_str(scheme);
        text.push(':');
    }
    if let Some(host) = host {
        text.push_str("//");
        if let Some(user_info) = user_info {
            text.push_str(user_info);
            text.push('@');
        }
        if host.contains(':') && !host.starts_with('[') && !host.ends_with(']') {
            text.push('[');
            text.push_str(host);
            text.push(']');
        } else {
            text.push_str(host);
        }
        if port != -1 {
            text.push(':');
            text.push_str(&port.to_string());
        }
    } else if let Some(authority) = authority {
        text.push_str("//");
        text.push_str(authority);
    }
    text.push_str(encoded_path);
    text
}

/// The text `new URI(scheme, authority, path, null, null)` parses.
fn uri_text(scheme: Option<&str>, authority: Option<&str>, path: &str) -> String {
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
    text
}

/// `java.net.URI`'s private `Parser` with `requireServerAuthority` false. Only the
/// components `Path` reads are kept.
struct Parser {
    input: Vec<u16>,
    ipv6_byte_count: u32,
    /// Java's `requireServerAuthority`: an authority that is not server-based is an error.
    require_server_authority: bool,
    scheme: Option<String>,
    authority: Option<String>,
    user_info: Option<String>,
    host: Option<String>,
    port: i32,
    path: Option<String>,
}

impl Parser {
    fn new(text: &str) -> Self {
        Self {
            input: text.encode_utf16().collect(),
            ipv6_byte_count: 0,
            require_server_authority: false,
            scheme: None,
            authority: None,
            user_info: None,
            host: None,
            port: -1,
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
        let skip_parse_exception = reg_chars && !self.require_server_authority;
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
                Ok(parsed) if parsed > p => q = parsed,
                Ok(_) => {
                    self.reset_server();
                    q = p;
                }
                Err(error) => {
                    self.reset_server();
                    if self.require_server_authority {
                        return Err(error);
                    }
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

    /// The parts of a failed server-based parse are discarded.
    fn reset_server(&mut self) {
        self.user_info = None;
        self.host = None;
        self.port = -1;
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
            self.user_info = Some(self.substring(p, q));
            p = q + 1;
        }
        let host_start = p;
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
        self.host = Some(self.substring(host_start, p));
        if self.at(p, n, ':') {
            p += 1;
            let q = self.scan_stop(p, n, "/");
            if q > p {
                self.check_chars(p, q, Class::Digit, "port number")?;
                let digits = self.substring(p, q);
                match digits.parse::<i32>() {
                    Ok(port) => self.port = port,
                    Err(_) => return Err(self.fail("Malformed port number", p)),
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
pub(super) fn normalize(path: &str) -> String {
    // The algorithm marks removed segments with U+0000 in place, and Java runs it on the
    // encoded form, where a U+0000 of the path is `%00`. Escaping U+0000 and `%` the same way
    // keeps the marker out of the text; neither escape contains a slash or a dot.
    if path.contains(['\0', '%']) {
        let escaped = path.replace('%', "%25").replace('\0', "%00");
        return normalize_escaped(&escaped)
            .replace("%00", "\0")
            .replace("%25", "%");
    }
    normalize_escaped(path)
}

fn normalize_escaped(path: &str) -> String {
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
