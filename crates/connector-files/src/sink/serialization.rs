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
// Modified for Koral from flink-core api/common/serialization/{Encoder,SimpleStringEncoder}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `Encoder` and `SimpleStringEncoder`.

use crate::charset::Charset;
use std::fmt::Display;
use std::io::{self, Write};
use std::marker::PhantomData;
use std::sync::OnceLock;

/// Flink `Encoder<IN>`: writes one element to a stream, for the row-wise file sink.
///
/// Flink's interface extends `Serializable`; a Rust encoder is `Send + Sync` instead.
pub trait Encoder<IN>: Send + Sync {
    /// `encode`.
    fn encode(&self, element: &IN, stream: &mut dyn Write) -> io::Result<()>;
}

/// Flink `SimpleStringEncoder`: the `toString` of an element in a character set, then a line
/// feed.
///
/// UTF-8, US-ASCII and ISO-8859-1 are supported, under every name OpenJDK 25 gives them. The
/// name is resolved at the first element, as Java's `Charset.forName` runs then, and the
/// failure is an `InvalidInput` error carrying the Java exception and its message; a set Java
/// knows but this crate does not fails the same way.
pub struct SimpleStringEncoder<T> {
    charset_name: String,
    charset: OnceLock<Option<Charset>>,
    element: PhantomData<fn(&T)>,
}

impl<T> SimpleStringEncoder<T> {
    /// The constructor without a name: UTF-8.
    pub fn new() -> Self {
        Self::with_charset("UTF-8")
    }

    /// The constructor with a character set name.
    pub fn with_charset(charset_name: impl Into<String>) -> Self {
        Self {
            charset_name: charset_name.into(),
            charset: OnceLock::new(),
            element: PhantomData,
        }
    }
}

impl<T> Default for SimpleStringEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Display> Encoder<T> for SimpleStringEncoder<T> {
    fn encode(&self, element: &T, stream: &mut dyn Write) -> io::Result<()> {
        let charset = (*self
            .charset
            .get_or_init(|| Charset::for_name(&self.charset_name)))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{}: {}",
                    charset_exception(&self.charset_name),
                    self.charset_name
                ),
            )
        })?;
        stream.write_all(&charset.encode(&element.to_string()))?;
        stream.write_all(b"\n")
    }
}

/// The exception `Charset.forName` throws for a name it cannot use: an
/// `IllegalCharsetNameException` for a name that is not legal (empty, or with a character
/// other than ASCII letters, digits and `-+.:_`, or not starting with a letter or digit), an
/// `UnsupportedCharsetException` otherwise.
fn charset_exception(name: &str) -> &'static str {
    let legal_start = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphanumeric());
    let legal = legal_start
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '+' | '.' | ':' | '_'));
    if legal {
        "java.nio.charset.UnsupportedCharsetException"
    } else {
        "java.nio.charset.IllegalCharsetNameException"
    }
}
