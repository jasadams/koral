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
// Modified for Koral from flink-csv CsvReaderFormat.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! `CsvReaderFormat`: a `StreamFormat` that reads a CSV file with a CSV schema.

use crate::jackson::bootstrap::open_stream;
use crate::jackson::parser::{CsvParserFeatures, Node, NodeIterator};
use crate::jackson::schema::CsvSchema;
use crate::java_text::JavaError;
use koral_connector_api::config::Configuration;
use koral_connector_api::fs::FsDataInputStream;
use koral_connector_files::{Closeable, SimpleStreamFormat, StreamFormatReader};
use std::io::{self, Read};
use std::sync::Arc;

/// Converts the parsed record of one row to the produced element (Flink's
/// `Converter<R, T, Void>` with `R = JsonNode`). `None` is Flink's `null`, which ends the
/// stream as `StreamFormat.Reader.read` defines.
pub type RecordConverter<T> = Arc<dyn Fn(&Node) -> Result<Option<T>, JavaError> + Send + Sync>;

/// `CsvReaderFormat<T>`.
pub struct CsvReaderFormat<T> {
    schema: CsvSchema,
    features: CsvParserFeatures,
    converter: RecordConverter<T>,
    ignore_parse_errors: bool,
}

impl<T: Send + 'static> CsvReaderFormat<T> {
    /// `CsvReaderFormat.forSchema(mapperFactory, schemaGenerator, typeInformation)` with the
    /// parser features of the mapper and a converter from the parsed record. Flink's
    /// converter is the identity when `T` is the Jackson tree; here the tree is [`Node`].
    pub fn for_schema(
        schema: CsvSchema,
        features: CsvParserFeatures,
        converter: RecordConverter<T>,
    ) -> Self {
        Self {
            schema,
            features,
            converter,
            ignore_parse_errors: false,
        }
    }

    /// `withIgnoreParseErrors`.
    pub fn with_ignore_parse_errors(&self) -> Self {
        Self {
            schema: self.schema.clone(),
            features: self.features,
            converter: self.converter.clone(),
            ignore_parse_errors: true,
        }
    }
}

struct Reader<T> {
    iterator: NodeIterator,
    converter: RecordConverter<T>,
    ignore_parse_errors: bool,
}

fn to_io(e: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(e)
}

impl<T: Send> Closeable for Reader<T> {
    fn close(&mut self) -> io::Result<()> {
        self.iterator.close();
        Ok(())
    }
}

impl<T: Send> StreamFormatReader<T> for Reader<T> {
    fn read(&mut self) -> io::Result<Option<T>> {
        // `iterator.hasNext()` is outside Flink's try block: its failure is never ignored.
        while self.iterator.has_next_value().map_err(to_io)? {
            let outcome = match self.iterator.next_value() {
                Ok(Some(node)) => (self.converter)(&node).map_err(to_io),
                Ok(None) => return Ok(None),
                Err(e) => Err(to_io(e)),
            };
            match outcome {
                Ok(value) => return Ok(value),
                Err(e) => {
                    if !self.ignore_parse_errors {
                        return Err(e);
                    }
                }
            }
        }
        Ok(None)
    }
}

impl<T: Send + 'static> SimpleStreamFormat<T> for CsvReaderFormat<T> {
    fn create_reader(
        &self,
        _config: &Configuration,
        stream: Box<dyn FsDataInputStream>,
    ) -> io::Result<Box<dyn StreamFormatReader<T>>> {
        let source: Box<dyn Read + Send> = stream;
        let source = open_stream(source)?;
        let iterator =
            NodeIterator::new(source, self.schema.clone(), self.features).map_err(to_io)?;
        Ok(Box::new(Reader {
            iterator,
            converter: self.converter.clone(),
            ignore_parse_errors: self.ignore_parse_errors,
        }))
    }
}
