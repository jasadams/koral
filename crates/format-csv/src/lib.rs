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

//! The CSV format: a port of Flink's `flink-csv` at c48b1f1746dfd8d38858fd35468f5ab90797513d.
#![forbid(unsafe_code)]

mod bulk_writer;
mod converters;
mod deserialization_schema;
mod factory;
mod jackson;
mod java_format;
mod java_text;
pub mod options;
mod reader_format;
mod row_converters;
mod serialization_schema;
mod unescape;

pub use bulk_writer::{BulkWriteError, CsvBulkWriter, CsvBulkWriterFactory};
pub use converters::{CsvToRowDataConverters, NodeConverter, convert_row_type};
pub use deserialization_schema::{
    CsvRowDataDeserializationSchema, CsvRowDataDeserializationSchemaBuilder,
};
pub use factory::{
    CsvBulkDecodingFormat, CsvBulkEncodingFormat, CsvDecodingFormat, CsvEncodingFormat,
    CsvFileFormatFactory, CsvFormatFactory, CsvRowFormatFactory, RowBulkFormat,
    get_table_statistics,
};
pub use jackson::error::{CsvError, Location};
pub use jackson::parser::{CsvParserFeatures, Node as JsonNode};
pub use jackson::schema::{Column, ColumnType, CsvSchema, CsvSchemaBuilder};
pub use java_text::JavaError;
pub use reader_format::{CsvReaderFormat, RecordConverter};
pub use serialization_schema::{
    CsvRowDataSerializationSchema, CsvRowDataSerializationSchemaBuilder,
};
pub use unescape::unescape_java;
