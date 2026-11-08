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
// Modified for Koral from jackson-dataformat-csv 2.22.2 CsvParser/CsvDecoder
// (the library Flink's flink-csv at c48b1f1746dfd8d38858fd35468f5ab90797513d reads with).

use std::fmt;
use std::io;

/// A line/column position as Jackson's `JsonLocation` reports it (1-based, in UTF-16 units).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Location {
    /// The 1-based row.
    pub line: i32,
    /// The 1-based column, counted in UTF-16 code units.
    pub column: i32,
}

/// The ways the tokenizer and parser fail: Jackson's `IOException` (including its
/// `CharConversionException`), `JsonParseException` and `CsvMappingException`.
#[derive(Debug)]
pub enum CsvError {
    /// An input failure, including malformed UTF-8 (Jackson's `CharConversionException`).
    Io(io::Error),
    /// Jackson's `JsonParseException`: a problem in the characters themselves.
    Parse {
        /// The message without the location suffix.
        message: String,
        /// Where the parser stood.
        location: Location,
    },
    /// Jackson's `CsvMappingException`: a row that does not fit the schema.
    Mapping {
        /// The message without the location suffix.
        message: String,
        /// Where the parser stood.
        location: Location,
    },
}

impl fmt::Display for CsvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CsvError::Io(e) => write!(f, "{e}"),
            CsvError::Parse { message, location } | CsvError::Mapping { message, location } => {
                write!(
                    f,
                    "{message}\n at [Source: UNKNOWN; line: {}, column: {}]",
                    location.line, location.column
                )
            }
        }
    }
}

impl std::error::Error for CsvError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CsvError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for CsvError {
    fn from(e: io::Error) -> Self {
        CsvError::Io(e)
    }
}
