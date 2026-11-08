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
// Modified for Koral from flink-csv CsvBulkWriter.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! `CsvBulkWriter`: rows written to a part file's stream as CSV records.

use crate::jackson::generator::{CsvGenerator, GeneratorError};
use crate::jackson::schema::CsvSchema;
use crate::java_text::JavaError;
use crate::row_converters::{RowToCsvConverter, create_row_converter};
use koral_connector_files::sink::filesystem::{BulkWriter, BulkWriterFactory, PartOutputStream};
use koral_table_factory::data::GenericRowData;
use koral_table_factory::logical_type::LogicalType;
use std::io;

/// `CsvBulkWriter` for `RowData`: `forSchema(mapper, schema, converter, context, stream)`. The
/// mapper is Flink's default CSV mapper, so a decimal is written in scientific notation.
pub struct CsvBulkWriter {
    stream: PartOutputStream,
    converter: RowToCsvConverter,
    generator: CsvGenerator<PartOutputStream>,
}

impl CsvBulkWriter {
    /// `CsvBulkWriter.forSchema`.
    pub fn for_schema(
        schema: CsvSchema,
        converter: RowToCsvConverter,
        stream: PartOutputStream,
    ) -> Self {
        Self {
            generator: CsvGenerator::new(stream.clone(), schema, false),
            stream,
            converter,
        }
    }

    /// `addElement`, with the exception chain of a failure returned.
    pub fn try_add_element(&mut self, element: &GenericRowData) -> Result<(), BulkWriteError> {
        let fields = (self.converter)(element, false).map_err(BulkWriteError::Unchecked)?;
        self.generator.write_row(&fields).map_err(|e| match e {
            GeneratorError::Io(io) => BulkWriteError::Io(io),
            GeneratorError::Java(j) => BulkWriteError::Json(j),
        })
    }
}

/// A failure of [`CsvBulkWriter::try_add_element`].
#[derive(Debug)]
pub enum BulkWriteError {
    /// An `IOException` of the stream.
    Io(io::Error),
    /// A Jackson exception, which is an `IOException`.
    Json(JavaError),
    /// An unchecked exception of the row converters (a value of the wrong class, an unsupported
    /// type, an out-of-range date).
    Unchecked(JavaError),
}

fn io_of(e: GeneratorError) -> io::Error {
    match e {
        GeneratorError::Io(io) => io,
        GeneratorError::Java(j) => io::Error::other(j),
    }
}

impl BulkWriter<GenericRowData> for CsvBulkWriter {
    /// An `IOException`, Jackson's included, is returned. An unchecked exception of the row
    /// converters is a panic, as it is an uncaught exception in Flink.
    fn add_element(&mut self, element: &GenericRowData) -> io::Result<()> {
        match self.try_add_element(element) {
            Ok(()) => Ok(()),
            Err(BulkWriteError::Io(e)) => Err(e),
            Err(BulkWriteError::Json(j)) => Err(io::Error::other(j)),
            Err(BulkWriteError::Unchecked(j)) => {
                panic!("{}", j.message.unwrap_or_else(|| j.class.clone()))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.generator.flush().map_err(io_of)
    }

    fn finish(&mut self) -> io::Result<()> {
        self.generator.close().map_err(io_of)?;
        self.stream.sync()
    }
}

/// The `BulkWriter.Factory<RowData>` of `CsvFileFormatFactory.createCsvBulkWriterFactory`
/// (package-private in Flink).
pub struct CsvBulkWriterFactory {
    schema: CsvSchema,
    converter: RowToCsvConverter,
}

impl CsvBulkWriterFactory {
    /// `createCsvBulkWriterFactory(schema, rowType)`.
    pub fn new(schema: CsvSchema, row_type: &LogicalType) -> Result<Self, JavaError> {
        Ok(Self {
            schema,
            converter: create_row_converter(row_type)?,
        })
    }
}

impl CsvBulkWriterFactory {
    /// `create(out)`, as the concrete writer.
    pub fn create_writer(&self, out: PartOutputStream) -> CsvBulkWriter {
        CsvBulkWriter::for_schema(self.schema.clone(), self.converter.clone(), out)
    }
}

impl BulkWriterFactory<GenericRowData> for CsvBulkWriterFactory {
    fn create(&self, out: PartOutputStream) -> io::Result<Box<dyn BulkWriter<GenericRowData>>> {
        Ok(Box::new(self.create_writer(out)))
    }
}
