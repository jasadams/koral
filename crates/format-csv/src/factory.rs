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
// Modified for Koral from flink-csv CsvFormatFactory.java, CsvFileFormatFactory.java and
// util/CsvFormatStatisticsReportUtil.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The CSV format factories: the record-at-a-time decoding format (`CsvFormatFactory`) and the
//! file-source bulk decoding format (`CsvFileFormatFactory`), and the statistics sampler.

use crate::bulk_writer::CsvBulkWriterFactory;
use crate::converters::{CsvToRowDataConverters, convert_row_type};
use crate::deserialization_schema::{
    CsvRowDataDeserializationSchema, CsvRowDataDeserializationSchemaBuilder,
};
use crate::jackson::parser::CsvParserFeatures;
use crate::jackson::schema::CsvSchema;
use crate::options::{self, first_unit, first_unit_unescaped, get, get_optional};
use crate::reader_format::CsvReaderFormat;
use crate::serialization_schema::{
    CsvRowDataSerializationSchema, CsvRowDataSerializationSchemaBuilder,
};
use koral_connector_api::config::ReadableConfig;
use koral_connector_files::sink::filesystem::BulkWriterFactory;
use koral_connector_files::{BulkFormat, FileSourceSplit, StreamFormatAdapter};
use koral_table_factory::catalog::DataType;
use koral_table_factory::changelog::ChangelogMode;
use koral_table_factory::connector::format::{
    DecodingFormat, EncodingFormat, Format, RowDataDeserializationSchema,
    RowDataSerializationSchema, RowDeserializer, RowSerializer, SchemaError,
};
use koral_table_factory::connector::sink::DynamicTableSinkContext;
use koral_table_factory::connector::source::DynamicTableSourceContext;
use koral_table_factory::data::{GenericRowData, Value};
use koral_table_factory::factories::{
    DecodingFormatFactory, DynamicTableFactoryContext, EncodingFormatFactory, Factory,
    FormatFactory,
};
use koral_table_factory::factory_util::validate_factory_options;
use koral_table_factory::logical_type::LogicalType;
use koral_table_factory::{OptionRef, ValidationException, erase};
use std::path::PathBuf;
use std::sync::Arc;

fn row_type_of(data_type: &DataType) -> LogicalType {
    LogicalType::row_of_schema(data_type.arrow()).unwrap_or_else(|e| panic!("{e}"))
}

fn unwrap_java<T>(r: Result<T, crate::java_text::JavaError>) -> T {
    // A Flink exception no ported caller catches is a panic.
    r.unwrap_or_else(|e| panic!("{}", e.message.unwrap_or_else(|| e.class.clone())))
}

/// The options `CsvFormatFactory` reads when it builds a deserializer; `None` when unset.
#[derive(Clone, Debug)]
struct RowDataOptions {
    field_delimiter: Option<String>,
    disable_quote: bool,
    quote: Option<String>,
    allow_comments: Option<bool>,
    ignore_parse_errors: Option<bool>,
    array_element_delimiter: Option<String>,
    escape: Option<String>,
    null_literal: Option<String>,
    trim_spaces: Option<bool>,
    ignore_trailing_unmappable: Option<bool>,
    allow_trailing_comma: Option<bool>,
    fail_on_missing_columns: Option<bool>,
    empty_string_as_null: Option<bool>,
}

impl RowDataOptions {
    fn read(o: &dyn ReadableConfig) -> Result<Self, ValidationException> {
        Ok(Self {
            field_delimiter: get_optional(o, &options::FIELD_DELIMITER)?,
            disable_quote: get(o, &options::DISABLE_QUOTE_CHARACTER)?,
            quote: get_optional(o, &options::QUOTE_CHARACTER)?,
            allow_comments: get_optional(o, &options::ALLOW_COMMENTS)?,
            ignore_parse_errors: get_optional(o, &options::IGNORE_PARSE_ERRORS)?,
            array_element_delimiter: get_optional(o, &options::ARRAY_ELEMENT_DELIMITER)?,
            escape: get_optional(o, &options::ESCAPE_CHARACTER)?,
            null_literal: get_optional(o, &options::NULL_LITERAL)?,
            trim_spaces: get_optional(o, &options::TRIM_SPACES)?,
            ignore_trailing_unmappable: get_optional(o, &options::IGNORE_TRAILING_UNMAPPABLE)?,
            allow_trailing_comma: get_optional(o, &options::ALLOW_TRAILING_COMMA)?,
            fail_on_missing_columns: get_optional(o, &options::FAIL_ON_MISSING_COLUMNS)?,
            empty_string_as_null: get_optional(o, &options::EMPTY_STRING_AS_NULL)?,
        })
    }

    /// `configureDeserializationSchema`.
    fn configure(
        &self,
        mut b: CsvRowDataDeserializationSchemaBuilder,
    ) -> Result<CsvRowDataDeserializationSchemaBuilder, ValidationException> {
        if let Some(d) = &self.field_delimiter {
            let unit = first_unit_unescaped(d)
                .map_err(|e| ValidationException::new(e.message.unwrap_or_default()))?;
            b = b.set_field_delimiter(unit);
        }
        if self.disable_quote {
            b = b.disable_quote_character();
        } else if let Some(q) = &self.quote {
            b = b.set_quote_character(first_unit(q));
        }
        if let Some(v) = self.allow_comments {
            b = b.set_allow_comments(v);
        }
        if let Some(v) = self.ignore_parse_errors {
            b = b.set_ignore_parse_errors(v);
        }
        if let Some(v) = &self.array_element_delimiter {
            b = b.set_array_element_delimiter(v);
        }
        if let Some(e) = &self.escape {
            b = b.set_escape_character(first_unit(e));
        }
        if let Some(v) = &self.null_literal {
            b = b.set_null_literal(v);
        }
        if let Some(v) = self.trim_spaces {
            b = b.set_trim_spaces(v);
        }
        if let Some(v) = self.ignore_trailing_unmappable {
            b = b.set_ignore_trailing_unmappable(v);
        }
        if let Some(v) = self.allow_trailing_comma {
            b = b.set_allow_trailing_comma(v);
        }
        if let Some(v) = self.fail_on_missing_columns {
            b = b.set_fail_on_missing_columns(v);
        }
        if let Some(v) = self.empty_string_as_null {
            b = b.set_empty_string_as_null(v);
        }
        Ok(b)
    }
}

/// `CsvFormatFactory`.
#[derive(Clone, Copy, Debug, Default)]
pub struct CsvFormatFactory;

impl Factory for CsvFormatFactory {
    fn factory_identifier(&self) -> &str {
        options::IDENTIFIER
    }

    fn required_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }

    fn optional_options(&self) -> Vec<OptionRef> {
        options::optional_options()
    }
}

impl FormatFactory for CsvFormatFactory {
    fn forward_options(&self) -> Vec<OptionRef> {
        options::forward_options()
    }
}

/// The decoding format `CsvFormatFactory` creates: a `ProjectableDecodingFormat` of
/// `DeserializationSchema<RowData>`.
pub struct CsvDecodingFormat {
    options: RowDataOptions,
}

impl CsvDecodingFormat {
    /// `createRuntimeDecoder(context, physicalDataType, projections)` with the projection
    /// already applied by the caller: `projected_data_type` is
    /// `Projection.of(projections).project(physicalDataType)`. A failure is a panic, as it is
    /// an uncaught exception in Flink.
    pub fn create_runtime_decoder_projected(
        &self,
        physical_data_type: &DataType,
        projected_data_type: &DataType,
    ) -> CsvRowDataDeserializationSchema {
        let physical = row_type_of(physical_data_type);
        let projected = row_type_of(projected_data_type);
        let builder = unwrap_java(CsvRowDataDeserializationSchemaBuilder::with_result_type(
            &physical, &projected,
        ));
        let builder = self
            .options
            .configure(builder)
            .unwrap_or_else(|e| panic!("{e}"));
        unwrap_java(builder.build())
    }
}

impl Format for CsvDecodingFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
}

impl DecodingFormat<CsvRowDataDeserializationSchema> for CsvDecodingFormat {
    fn create_runtime_decoder(
        &self,
        _context: &dyn DynamicTableSourceContext,
        physical_data_type: &DataType,
    ) -> CsvRowDataDeserializationSchema {
        self.create_runtime_decoder_projected(physical_data_type, physical_data_type)
    }
}

impl DecodingFormatFactory<CsvRowDataDeserializationSchema> for CsvFormatFactory {
    fn create_decoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn DecodingFormat<CsvRowDataDeserializationSchema>>, ValidationException> {
        validate_factory_options(self, format_options)?;
        options::validate_format_options(format_options)?;
        Ok(Arc::new(CsvDecodingFormat {
            options: RowDataOptions::read(format_options)?,
        }))
    }
}

impl RowDataDeserializationSchema for CsvRowDataDeserializationSchema {
    fn deserialize(&self, message: Option<&[u8]>) -> Result<Option<GenericRowData>, SchemaError> {
        CsvRowDataDeserializationSchema::deserialize(self, message).map_err(|e| Box::new(e) as _)
    }
}

impl RowDataSerializationSchema for CsvRowDataSerializationSchema {
    fn serialize(&self, row: &GenericRowData) -> Result<Vec<u8>, SchemaError> {
        CsvRowDataSerializationSchema::serialize(self, row).map_err(|e| Box::new(e) as _)
    }
}

/// `CsvDecodingFormat` seen through the connector-neutral decoder type: Flink's
/// `DecodingFormat<DeserializationSchema<RowData>>`, which a connector discovers without
/// naming this crate.
struct CsvRowDecodingFormat(Arc<dyn DecodingFormat<CsvRowDataDeserializationSchema>>);

impl Format for CsvRowDecodingFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        self.0.changelog_mode()
    }
}

impl DecodingFormat<RowDeserializer> for CsvRowDecodingFormat {
    fn create_runtime_decoder(
        &self,
        context: &dyn DynamicTableSourceContext,
        physical_data_type: &DataType,
    ) -> RowDeserializer {
        Arc::new(self.0.create_runtime_decoder(context, physical_data_type))
    }
}

/// The CSV format factory under the connector-neutral decoder and encoder types
/// ([`RowDeserializer`], [`RowSerializer`]), which a connector that names no concrete format
/// discovers it by (a Kafka table, for one). It is a separate type from [`CsvFormatFactory`], so
/// the typed registrations of that factory stay unambiguous, and delegates to it: the identifier,
/// the options, their validation and the formats are `CsvFormatFactory`'s.
#[derive(Clone, Copy, Debug, Default)]
pub struct CsvRowFormatFactory;

impl Factory for CsvRowFormatFactory {
    fn factory_identifier(&self) -> &str {
        CsvFormatFactory.factory_identifier()
    }

    fn required_options(&self) -> Vec<OptionRef> {
        CsvFormatFactory.required_options()
    }

    fn optional_options(&self) -> Vec<OptionRef> {
        CsvFormatFactory.optional_options()
    }
}

impl FormatFactory for CsvRowFormatFactory {
    fn forward_options(&self) -> Vec<OptionRef> {
        FormatFactory::forward_options(&CsvFormatFactory)
    }
}

impl DecodingFormatFactory<RowDeserializer> for CsvRowFormatFactory {
    fn create_decoding_format(
        &self,
        context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn DecodingFormat<RowDeserializer>>, ValidationException> {
        let format =
            DecodingFormatFactory::<CsvRowDataDeserializationSchema>::create_decoding_format(
                &CsvFormatFactory,
                context,
                format_options,
            )?;
        Ok(Arc::new(CsvRowDecodingFormat(format)))
    }
}

/// `CsvEncodingFormat` seen through the connector-neutral encoder type.
struct CsvRowEncodingFormat(Arc<dyn EncodingFormat<CsvRowDataSerializationSchema>>);

impl Format for CsvRowEncodingFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        self.0.changelog_mode()
    }
}

impl EncodingFormat<RowSerializer> for CsvRowEncodingFormat {
    fn create_runtime_encoder(
        &self,
        context: &dyn DynamicTableSinkContext,
        physical_data_type: &DataType,
    ) -> RowSerializer {
        Arc::new(self.0.create_runtime_encoder(context, physical_data_type))
    }
}

impl EncodingFormatFactory<RowSerializer> for CsvRowFormatFactory {
    fn create_encoding_format(
        &self,
        context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn EncodingFormat<RowSerializer>>, ValidationException> {
        let format =
            EncodingFormatFactory::<CsvRowDataSerializationSchema>::create_encoding_format(
                &CsvFormatFactory,
                context,
                format_options,
            )?;
        Ok(Arc::new(CsvRowEncodingFormat(format)))
    }
}

/// The options `CsvFormatFactory` reads when it builds a serializer; `None` when unset.
#[derive(Clone, Debug)]
struct SerializationOptions {
    field_delimiter: Option<String>,
    disable_quote: bool,
    quote: Option<String>,
    array_element_delimiter: Option<String>,
    escape: Option<String>,
    null_literal: Option<String>,
    write_bigdecimal_in_scientific_notation: Option<bool>,
}

impl SerializationOptions {
    fn read(o: &dyn ReadableConfig) -> Result<Self, ValidationException> {
        Ok(Self {
            field_delimiter: get_optional(o, &options::FIELD_DELIMITER)?,
            disable_quote: get(o, &options::DISABLE_QUOTE_CHARACTER)?,
            quote: get_optional(o, &options::QUOTE_CHARACTER)?,
            array_element_delimiter: get_optional(o, &options::ARRAY_ELEMENT_DELIMITER)?,
            escape: get_optional(o, &options::ESCAPE_CHARACTER)?,
            null_literal: get_optional(o, &options::NULL_LITERAL)?,
            write_bigdecimal_in_scientific_notation: get_optional(
                o,
                &options::WRITE_BIGDECIMAL_IN_SCIENTIFIC_NOTATION,
            )?,
        })
    }

    /// `configureSerializationSchema`.
    fn configure(
        &self,
        mut b: CsvRowDataSerializationSchemaBuilder,
    ) -> Result<CsvRowDataSerializationSchemaBuilder, ValidationException> {
        if let Some(d) = &self.field_delimiter {
            let unit = first_unit_unescaped(d)
                .map_err(|e| ValidationException::new(e.message.unwrap_or_default()))?;
            b = b.set_field_delimiter(unit);
        }
        if self.disable_quote {
            b = b.disable_quote_character();
        } else if let Some(q) = &self.quote {
            b = b.set_quote_character(first_unit(q));
        }
        if let Some(v) = &self.array_element_delimiter {
            b = b.set_array_element_delimiter(v);
        }
        if let Some(e) = &self.escape {
            b = b.set_escape_character(first_unit(e));
        }
        if let Some(v) = &self.null_literal {
            b = b.set_null_literal(v);
        }
        if let Some(v) = self.write_bigdecimal_in_scientific_notation {
            b = b.set_write_big_decimal_in_scientific_notation(v);
        }
        Ok(b)
    }
}

/// The encoding format `CsvFormatFactory` creates: an `EncodingFormat` of
/// `SerializationSchema<RowData>`.
pub struct CsvEncodingFormat {
    options: SerializationOptions,
}

impl Format for CsvEncodingFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
}

impl EncodingFormat<CsvRowDataSerializationSchema> for CsvEncodingFormat {
    /// A failure is a panic, as it is an uncaught exception in Flink.
    fn create_runtime_encoder(
        &self,
        _context: &dyn DynamicTableSinkContext,
        physical_data_type: &DataType,
    ) -> CsvRowDataSerializationSchema {
        let row_type = row_type_of(physical_data_type);
        let builder = unwrap_java(CsvRowDataSerializationSchemaBuilder::new(&row_type));
        let builder = self
            .options
            .configure(builder)
            .unwrap_or_else(|e| panic!("{e}"));
        unwrap_java(builder.build())
    }
}

impl EncodingFormatFactory<CsvRowDataSerializationSchema> for CsvFormatFactory {
    fn create_encoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn EncodingFormat<CsvRowDataSerializationSchema>>, ValidationException> {
        validate_factory_options(self, format_options)?;
        options::validate_format_options(format_options)?;
        Ok(Arc::new(CsvEncodingFormat {
            options: SerializationOptions::read(format_options)?,
        }))
    }
}

/// `CsvFileFormatFactory`.
#[derive(Clone, Copy, Debug, Default)]
pub struct CsvFileFormatFactory;

impl Factory for CsvFileFormatFactory {
    fn factory_identifier(&self) -> &str {
        options::IDENTIFIER
    }

    fn required_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }

    fn optional_options(&self) -> Vec<OptionRef> {
        let mut o = options::optional_options();
        o.push(erase(options::IGNORE_FIRST_LINE.clone()));
        o
    }
}

impl FormatFactory for CsvFileFormatFactory {
    fn forward_options(&self) -> Vec<OptionRef> {
        options::forward_options()
    }
}

/// The bulk format a file source reads rows with.
pub type RowBulkFormat = Arc<dyn BulkFormat<GenericRowData, FileSourceSplit>>;

/// `CsvFileFormatFactory.CsvBulkDecodingFormat`.
pub struct CsvBulkDecodingFormat {
    schema_options: FileOptions,
}

#[derive(Clone, Debug)]
struct FileOptions {
    field_delimiter: Option<String>,
    disable_quote: bool,
    quote: Option<String>,
    allow_comments: Option<bool>,
    ignore_first_line: Option<bool>,
    array_element_delimiter: Option<String>,
    escape: Option<String>,
    null_literal: Option<String>,
    ignore_parse_errors: bool,
    features: CsvParserFeatures,
}

impl FileOptions {
    fn read(o: &dyn ReadableConfig) -> Result<Self, ValidationException> {
        let features = CsvParserFeatures {
            trim_spaces: get(o, &options::TRIM_SPACES)?,
            ignore_trailing_unmappable: get(o, &options::IGNORE_TRAILING_UNMAPPABLE)?,
            allow_trailing_comma: get(o, &options::ALLOW_TRAILING_COMMA)?,
            fail_on_missing_columns: get(o, &options::FAIL_ON_MISSING_COLUMNS)?,
            empty_string_as_null: get(o, &options::EMPTY_STRING_AS_NULL)?,
            ..CsvParserFeatures::default()
        };
        Ok(Self {
            field_delimiter: get_optional(o, &options::FIELD_DELIMITER)?,
            disable_quote: get(o, &options::DISABLE_QUOTE_CHARACTER)?,
            quote: get_optional(o, &options::QUOTE_CHARACTER)?,
            allow_comments: get_optional(o, &options::ALLOW_COMMENTS)?,
            ignore_first_line: get_optional(o, &options::IGNORE_FIRST_LINE)?,
            array_element_delimiter: get_optional(o, &options::ARRAY_ELEMENT_DELIMITER)?,
            escape: get_optional(o, &options::ESCAPE_CHARACTER)?,
            null_literal: get_optional(o, &options::NULL_LITERAL)?,
            ignore_parse_errors: get(o, &options::IGNORE_PARSE_ERRORS)?,
            features,
        })
    }

    /// `buildCsvSchema`.
    fn build_csv_schema(
        &self,
        row_type: &LogicalType,
    ) -> Result<CsvSchema, crate::java_text::JavaError> {
        let mut builder = convert_row_type(row_type)?.rebuild();
        if let Some(d) = &self.field_delimiter {
            builder = builder.set_column_separator(first_unit_unescaped(d)?);
        }
        if self.disable_quote {
            builder = builder.disable_quote_char();
        } else if let Some(q) = &self.quote {
            builder = builder.set_quote_char(first_unit(q));
        }
        if let Some(v) = self.allow_comments {
            builder = builder.set_allow_comments(v);
        }
        if let Some(v) = self.ignore_first_line {
            builder = builder.set_skip_first_data_row(v);
        }
        if let Some(v) = &self.array_element_delimiter {
            builder = builder.set_array_element_separator(v);
        }
        if let Some(e) = &self.escape {
            builder = builder.set_escape_char(first_unit(e));
        }
        if let Some(v) = &self.null_literal {
            builder = builder.set_null_value(Some(v));
        }
        Ok(builder.build())
    }
}

impl CsvBulkDecodingFormat {
    /// `createRuntimeDecoder(context, physicalDataType, projections)` with the projection
    /// already applied by the caller. A failure is a panic, as it is an uncaught exception in
    /// Flink.
    pub fn create_runtime_decoder_projected(
        &self,
        physical_data_type: &DataType,
        projected_data_type: &DataType,
    ) -> RowBulkFormat {
        let projected = row_type_of(projected_data_type);
        let physical = row_type_of(physical_data_type);
        let schema = unwrap_java(self.schema_options.build_csv_schema(&physical));
        let converter = unwrap_java(
            CsvToRowDataConverters::new(self.schema_options.ignore_parse_errors)
                .create_row_converter(&projected, true),
        );
        let record: crate::reader_format::RecordConverter<GenericRowData> =
            Arc::new(move |node| match converter(node)? {
                None => Ok(None),
                Some(Value::Row(row)) => Ok(Some(row)),
                Some(_) => unreachable!("the row converter produces rows"),
            });
        let mut format = CsvReaderFormat::for_schema(schema, self.schema_options.features, record);
        if self.schema_options.ignore_parse_errors {
            format = format.with_ignore_parse_errors();
        }
        Arc::new(StreamFormatAdapter::new(Arc::new(format)))
    }

    /// `reportStatistics`: the estimated row count, `None` for `TableStats.UNKNOWN`.
    pub fn report_statistics(&self, files: &[PathBuf]) -> Option<u64> {
        get_table_statistics(files)
    }
}

impl Format for CsvBulkDecodingFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
}

impl DecodingFormat<RowBulkFormat> for CsvBulkDecodingFormat {
    fn create_runtime_decoder(
        &self,
        _context: &dyn DynamicTableSourceContext,
        physical_data_type: &DataType,
    ) -> RowBulkFormat {
        self.create_runtime_decoder_projected(physical_data_type, physical_data_type)
    }
}

impl DecodingFormatFactory<RowBulkFormat> for CsvFileFormatFactory {
    fn create_decoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn DecodingFormat<RowBulkFormat>>, ValidationException> {
        Ok(Arc::new(CsvBulkDecodingFormat {
            schema_options: FileOptions::read(format_options)?,
        }))
    }
}

/// The encoding format `CsvFileFormatFactory` creates: an `EncodingFormat` of
/// `BulkWriter.Factory<RowData>`.
pub struct CsvBulkEncodingFormat {
    schema_options: FileOptions,
}

impl Format for CsvBulkEncodingFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
}

impl EncodingFormat<Arc<dyn BulkWriterFactory<GenericRowData>>> for CsvBulkEncodingFormat {
    /// A failure is a panic, as it is an uncaught exception in Flink.
    fn create_runtime_encoder(
        &self,
        _context: &dyn DynamicTableSinkContext,
        physical_data_type: &DataType,
    ) -> Arc<dyn BulkWriterFactory<GenericRowData>> {
        let row_type = row_type_of(physical_data_type);
        let schema = unwrap_java(self.schema_options.build_csv_schema(&row_type));
        Arc::new(unwrap_java(CsvBulkWriterFactory::new(schema, &row_type)))
    }
}

impl EncodingFormatFactory<Arc<dyn BulkWriterFactory<GenericRowData>>> for CsvFileFormatFactory {
    fn create_encoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        format_options: &dyn ReadableConfig,
    ) -> Result<
        Arc<dyn EncodingFormat<Arc<dyn BulkWriterFactory<GenericRowData>>>>,
        ValidationException,
    > {
        Ok(Arc::new(CsvBulkEncodingFormat {
            schema_options: FileOptions::read(format_options)?,
        }))
    }
}

/// `CsvFormatStatisticsReportUtil.getTableStatistics`: the row count estimated from the first
/// 100 lines of the files and their total size.
pub fn get_table_statistics(files: &[PathBuf]) -> Option<u64> {
    use std::io::BufReader;
    const TOTAL_SAMPLE_LINE_COUNT: usize = 100;
    let sample = || -> std::io::Result<Option<u64>> {
        let mut total_file_size: u64 = 0;
        let mut sampled_row_count: usize = 0;
        let mut sampled_row_size: u64 = 0;
        for file in files {
            total_file_size += std::fs::metadata(file)?.len();
            if sampled_row_count < TOTAL_SAMPLE_LINE_COUNT {
                let reader = BufReader::new(std::fs::File::open(file)?);
                // `BufferedReader.readLine`: lines end at \n, \r or \r\n; a UTF-8 decoder
                // replaces malformed input.
                let mut lines = ReadLines::new(reader);
                while sampled_row_count < TOTAL_SAMPLE_LINE_COUNT {
                    let Some(line) = lines.next_line()? else {
                        break;
                    };
                    sampled_row_count += 1;
                    sampled_row_size += line.len() as u64 + 1;
                }
            }
        }
        if sampled_row_count < TOTAL_SAMPLE_LINE_COUNT {
            sampled_row_size = total_file_size;
        }
        if sampled_row_size == 0 {
            return Ok(None);
        }
        let real = sampled_row_count.min(TOTAL_SAMPLE_LINE_COUNT) as u64;
        Ok(Some(total_file_size * real / sampled_row_size))
    };
    sample().unwrap_or(None)
}

/// `BufferedReader.readLine` over bytes: lines end at `\n`, `\r` or `\r\n`; the text is
/// decoded as UTF-8 with malformed input replaced, as Java's `InputStreamReader` does.
struct ReadLines<R: std::io::Read> {
    reader: std::io::Bytes<R>,
    skip_lf: bool,
}

impl<R: std::io::BufRead> ReadLines<R> {
    fn new(reader: R) -> Self {
        Self {
            reader: reader.bytes(),
            skip_lf: false,
        }
    }

    fn next_line(&mut self) -> std::io::Result<Option<String>> {
        let mut bytes = Vec::new();
        let mut any = false;
        for byte in self.reader.by_ref() {
            let byte = byte?;
            if self.skip_lf {
                self.skip_lf = false;
                if byte == b'\n' {
                    continue;
                }
            }
            any = true;
            if byte == b'\n' || byte == b'\r' {
                self.skip_lf = byte == b'\r';
                return Ok(Some(koral_connector_files::decode_utf8_like_java(&bytes)));
            }
            bytes.push(byte);
        }
        Ok(any.then(|| koral_connector_files::decode_utf8_like_java(&bytes)))
    }
}
