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
// Ported from flink-csv CsvRowDataSerDeSchemaTest.java, CsvFormatFactoryTest.java,
// CsvBulkWriterITCase.java, CsvReaderFormatTest.java, DataStreamCsvITCase.java and
// CsvFormatStatisticsReportTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d. See the crate README for what is not ported.

use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use common::{open_dyn_part, open_part, open_recorded_part};
use koral_connector_api::config::Configuration;
use koral_connector_api::fs::{FileSystem, Path};
use koral_connector_api::fs::{LocalRecoverableWriter, RecoverableWriter, StdFileSystem};
use koral_connector_files::sink::filesystem::{
    BucketWriter, BulkBucketWriter, BulkWriter, BulkWriterFactory,
};
use koral_connector_files::{BulkFormat, FileSourceSplit, StreamFormat};
use koral_format_csv::{
    Column, ColumnType, CsvFileFormatFactory, CsvFormatFactory, CsvParserFeatures, CsvReaderFormat,
    CsvRowDataDeserializationSchema, CsvRowDataDeserializationSchemaBuilder,
    CsvRowDataSerializationSchema, CsvRowDataSerializationSchemaBuilder, CsvSchemaBuilder,
    JavaError, get_table_statistics,
};
use koral_table_factory::catalog::DataType as TableDataType;
use koral_table_factory::connector::sink::DynamicTableSinkContext;
use koral_table_factory::data::{
    DecimalData, GenericArrayData, GenericRowData, StringData, TimestampData, Value,
    days_from_civil,
};
use koral_table_factory::factories::{DecodingFormatFactory, EncodingFormatFactory};
use koral_table_factory::logical_type::{LogicalType, RowField};
use koral_types::{BoundSchema, FieldId};
use std::sync::Arc;

mod common;

type Builder = CsvRowDataDeserializationSchemaBuilder;
type SerBuilder = CsvRowDataSerializationSchemaBuilder;

fn field(name: &str, ty: LogicalType) -> RowField {
    RowField {
        name: name.to_owned(),
        data_type: ty,
    }
}

fn lt(ty: DataType) -> LogicalType {
    LogicalType::from_arrow(&ty, true).unwrap()
}

fn string() -> LogicalType {
    lt(DataType::Utf8)
}

fn int() -> LogicalType {
    lt(DataType::Int32)
}

fn row3(middle: LogicalType) -> LogicalType {
    LogicalType::row(
        vec![
            field("f0", string()),
            field("f1", middle),
            field("f2", string()),
        ],
        false,
    )
}

fn s(v: &str) -> Option<Value> {
    Some(Value::String(StringData::from_string(v)))
}

fn row_of(fields: Vec<Option<Value>>) -> GenericRowData {
    GenericRowData::of(fields)
}

fn deserialize(builder: Builder, csv: Option<&str>) -> Result<Option<GenericRowData>, JavaError> {
    builder.build().unwrap().deserialize(csv.map(str::as_bytes))
}

/// `testFieldDeserialization`: `BEGIN<delimiter>csv<delimiter>END`.
fn field_deser(
    ty: LogicalType,
    csv_value: &str,
    expected: Option<Value>,
    configure: impl FnOnce(Builder) -> Builder,
    delimiter: &str,
) {
    let row_type = row3(ty);
    let csv = format!("BEGIN{delimiter}{csv_value}{delimiter}END");
    let builder = configure(Builder::new(&row_type).unwrap());
    let actual = deserialize(builder, Some(&csv)).unwrap().unwrap();
    assert_eq!(
        actual,
        row_of(vec![s("BEGIN"), expected, s("END")]),
        "{csv_value}"
    );
}

fn serialize(builder: SerBuilder, row: &GenericRowData) -> Result<Vec<u8>, JavaError> {
    builder.build()?.serialize(row)
}

/// `testField`: the row read from `BEGIN<delimiter>csv<delimiter>END` is written again as the
/// same text.
fn field_roundtrip(
    ty: LogicalType,
    csv_value: &str,
    deser: impl FnOnce(Builder) -> Builder,
    ser: impl FnOnce(SerBuilder) -> SerBuilder,
    delimiter: &str,
) {
    let row_type = row3(ty);
    let expected_csv = format!("BEGIN{delimiter}{csv_value}{delimiter}END");
    let row = deserialize(deser(Builder::new(&row_type).unwrap()), Some(&expected_csv))
        .unwrap()
        .unwrap();
    let bytes = serialize(ser(SerBuilder::new(&row_type).unwrap()), &row).unwrap();
    assert_eq!(String::from_utf8(bytes).unwrap(), expected_csv);
}

fn nullable_field(ty: LogicalType, csv_value: &str, expected: Option<Value>) {
    field_deser(
        ty.clone(),
        csv_value,
        expected,
        |b| b.set_null_literal("null"),
        ",",
    );
    field_roundtrip(
        ty,
        csv_value,
        |b| b.set_null_literal("null"),
        |b| b.set_null_literal("null"),
        ",",
    );
}

fn epoch_day(y: i64, m: u32, d: u32) -> i32 {
    days_from_civil(y, m, d) as i32
}

#[test]
fn deserialize_every_type() {
    nullable_field(lt(DataType::Int64), "null", None);
    nullable_field(string(), "null", None);
    nullable_field(string(), "\"This is a test.\"", s("This is a test."));
    nullable_field(
        string(),
        "\"This is a test\n\r.\"",
        s("This is a test\n\r."),
    );
    nullable_field(lt(DataType::Boolean), "true", Some(Value::Boolean(true)));
    nullable_field(lt(DataType::Boolean), "null", None);
    nullable_field(lt(DataType::Int8), "124", Some(Value::TinyInt(124)));
    nullable_field(lt(DataType::Int16), "10000", Some(Value::SmallInt(10000)));
    nullable_field(int(), "1234567", Some(Value::Int(1_234_567)));
    nullable_field(
        lt(DataType::Int64),
        "12345678910",
        Some(Value::BigInt(12_345_678_910)),
    );
    nullable_field(
        lt(DataType::Float32),
        "0.33333334",
        Some(Value::Float(0.333_333_34)),
    );
    nullable_field(
        lt(DataType::Float64),
        "0.33333333332",
        Some(Value::Double(0.333_333_333_32)),
    );
    nullable_field(
        lt(DataType::Decimal128(38, 25)),
        "1234.0000000000000000000000001",
        Some(Value::Decimal(
            DecimalData::from_unscaled(12_340_000_000_000_000_000_000_000_001, 38, 25).unwrap(),
        )),
    );
    nullable_field(
        lt(DataType::Decimal128(38, 0)),
        "123400000000000000000000000001",
        Some(Value::Decimal(
            DecimalData::from_unscaled(123_400_000_000_000_000_000_000_000_001, 38, 0).unwrap(),
        )),
    );
    nullable_field(
        lt(DataType::Date32),
        "2018-10-12",
        Some(Value::Date(epoch_day(2018, 10, 12))),
    );
    nullable_field(
        LogicalType::time(0, true),
        "12:12:12",
        Some(Value::Time(43_932_000)),
    );
    nullable_field(
        LogicalType::timestamp(0, true),
        "\"2018-10-12 12:12:12\"",
        Some(Value::Timestamp(
            TimestampData::from_local_date_time(2018, 10, 12, 12, 12, 12, 0).unwrap(),
        )),
    );
    nullable_field(
        LogicalType::timestamp(0, true),
        "\"2018-10-12 12:12:12.123\"",
        Some(Value::Timestamp(
            TimestampData::from_local_date_time(2018, 10, 12, 12, 12, 12, 123_000_000).unwrap(),
        )),
    );
    nullable_field(
        LogicalType::timestamp_ltz(0, true),
        "\"1970-01-01 00:02:03Z\"",
        Some(Value::Timestamp(
            TimestampData::from_epoch_millis(123_000, 0).unwrap(),
        )),
    );
    nullable_field(
        LogicalType::timestamp_ltz(0, true),
        "\"1970-01-01 00:02:03.456Z\"",
        Some(Value::Timestamp(
            TimestampData::from_epoch_millis(123_456, 0).unwrap(),
        )),
    );
    nullable_field(
        LogicalType::row(
            vec![
                field("f0", string()),
                field("f1", int()),
                field("f2", lt(DataType::Boolean)),
            ],
            true,
        ),
        "Hello;42;false",
        Some(Value::Row(row_of(vec![
            s("Hello"),
            Some(Value::Int(42)),
            Some(Value::Boolean(false)),
        ]))),
    );
    nullable_field(
        LogicalType::array(string(), true),
        "a;b;c",
        Some(Value::Array(GenericArrayData::new(vec![
            s("a"),
            s("b"),
            s("c"),
        ]))),
    );
    nullable_field(
        LogicalType::array(lt(DataType::Int8), true),
        "12;4;null",
        Some(Value::Array(GenericArrayData::new(vec![
            Some(Value::TinyInt(12)),
            Some(Value::TinyInt(4)),
            None,
        ]))),
    );
    nullable_field(
        lt(DataType::Binary),
        "awML",
        Some(Value::Binary(vec![107, 3, 11])),
    );
    nullable_field(
        LogicalType::time(3, true),
        "12:12:12.232",
        Some(Value::Time(43_932_232)),
    );
    nullable_field(
        LogicalType::time(2, true),
        "12:12:12.23",
        Some(Value::Time(43_932_230)),
    );
    nullable_field(
        LogicalType::time(1, true),
        "12:12:12.2",
        Some(Value::Time(43_932_200)),
    );
    nullable_field(
        LogicalType::time(0, true),
        "12:12:12",
        Some(Value::Time(43_932_000)),
    );
}

#[test]
fn deserialize_customized_properties() {
    let configure = |b: Builder| {
        b.set_escape_character(u16::from(b'*'))
            .set_quote_character(u16::from(b'\''))
            .set_array_element_delimiter(":")
            .set_field_delimiter(u16::from(b';'))
    };
    let ser = |b: SerBuilder| {
        b.set_escape_character(u16::from(b'*'))
            .set_quote_character(u16::from(b'\''))
            .set_array_element_delimiter(":")
            .set_field_delimiter(u16::from(b';'))
    };
    let pair = LogicalType::row(vec![field("f0", string()), field("f1", string())], true);
    field_deser(string(), "123*'4**", s("123'4*"), configure, ";");
    field_roundtrip(string(), "'123''4**'", configure, ser, ";");
    field_deser(string(), "'a;b*'c'", s("a;b'c"), configure, ";");
    field_roundtrip(string(), "'a;b''c'", configure, ser, ";");
    field_deser(
        int(),
        "       12          ",
        Some(Value::Int(12)),
        configure,
        ";",
    );
    field_roundtrip(int(), "12", configure, ser, ";");
    field_deser(
        pair.clone(),
        "1:hello",
        Some(Value::Row(row_of(vec![s("1"), s("hello")]))),
        configure,
        ";",
    );
    field_roundtrip(pair.clone(), "'1:hello'", configure, ser, ";");
    field_roundtrip(pair, "'1:hello world'", configure, ser, ";");
    // A string, because the null literal has not been set.
    field_roundtrip(string(), "null", configure, ser, ";");
    let time = |p: u8, text: &str, millis: i32| {
        field_deser(
            LogicalType::time(p, true),
            text,
            Some(Value::Time(millis)),
            configure,
            ";",
        );
    };
    time(3, "12:12:12.232", 43_932_232);
    time(3, "12:12:12.232342", 43_932_232);
    time(3, "12:12:12.23", 43_932_230);
    time(2, "12:12:12.23", 43_932_230);
    time(2, "12:12:12.232312", 43_932_230);
    time(2, "12:12:12.2", 43_932_200);
    time(1, "12:12:12.2", 43_932_200);
    time(1, "12:12:12.2235", 43_932_200);
    time(1, "12:12:12", 43_932_000);
    time(0, "12:12:12", 43_932_000);
    time(0, "12:12:12.45", 43_932_000);
    // A precision above 3 is refused when the schema is built.
    let row_type = row3(LogicalType::time(5, true));
    let error = match Builder::new(&row_type).unwrap().build() {
        Ok(_) => panic!("TIME(5) must be refused"),
        Err(e) => e,
    };
    assert_eq!(
        error.message.as_deref(),
        Some("Csv does not support TIME type with precision: 5, it only supports precision 0 ~ 3.")
    );
}

fn deserialization(
    allow_parse_errors: bool,
    allow_comments: bool,
    csv: Option<&str>,
) -> Result<Option<GenericRowData>, JavaError> {
    let builder = Builder::new(&row3(int()))
        .unwrap()
        .set_ignore_parse_errors(allow_parse_errors)
        .set_allow_comments(allow_comments);
    deserialize(builder, csv)
}

#[test]
fn deserialize_parse_error() {
    let error = deserialization(false, false, Some("Test,null,Test")).unwrap_err();
    assert_eq!(error.class, "java.io.IOException");
}

#[test]
fn deserialize_unsupported_null() {
    assert_eq!(
        deserialization(true, false, Some("Test,null,Test")).unwrap(),
        Some(row_of(vec![s("Test"), None, s("Test")]))
    );
}

#[test]
fn deserialize_null_row() {
    assert_eq!(deserialization(false, false, None).unwrap(), None);
}

#[test]
fn deserialize_incomplete_row() {
    assert_eq!(
        deserialization(true, false, Some("Test")).unwrap(),
        Some(row_of(vec![s("Test"), None, None]))
    );
}

#[test]
fn deserialize_more_columns_than_expected() {
    assert_eq!(
        deserialization(true, false, Some("Test,12,Test,Test")).unwrap(),
        None
    );
}

#[test]
fn deserialize_ignore_comment() {
    assert_eq!(
        deserialization(false, false, Some("#Test,12,Test")).unwrap(),
        Some(row_of(vec![s("#Test"), Some(Value::Int(12)), s("Test")]))
    );
}

#[test]
fn deserialize_allow_comment() {
    assert_eq!(
        deserialization(true, true, Some("#Test,12,Test")).unwrap(),
        None
    );
}

#[test]
fn invalid_nesting_is_refused() {
    let nested = LogicalType::row(
        vec![field(
            "f0",
            LogicalType::row(vec![field("f0", string())], true),
        )],
        true,
    );
    let row_type = row3(nested);
    let error = match Builder::new(&row_type) {
        Ok(_) => panic!("a row inside a row column must be refused"),
        Err(e) => e,
    };
    assert_eq!(error.class, "java.lang.IllegalArgumentException");
    assert!(
        error.message.unwrap().starts_with(
            "Only simple types are supported in the second level nesting of fields 'f1'"
        )
    );
}

#[test]
fn invalid_type_is_refused() {
    // Flink's test uses a RAW type; a map is the unsupported type a Koral schema can hold.
    let map = lt(DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
            ])),
            false,
        )),
        false,
    ));
    let error = match Builder::new(&row3(map)) {
        Ok(_) => panic!("a map column must be refused"),
        Err(e) => e,
    };
    assert_eq!(error.class, "java.lang.IllegalArgumentException");
}

#[test]
fn deserialization_with_disable_quote_character() {
    field_deser(
        string(),
        "\"abc",
        s("\"abc"),
        |b| {
            b.disable_quote_character()
                .set_field_delimiter(u16::from(b','))
        },
        ",",
    );
}

fn any_cause_has_message(error: &JavaError, message: &str) -> bool {
    let mut cur = Some(error);
    while let Some(e) = cur {
        if e.message.as_deref() == Some(message) {
            return true;
        }
        cur = e.cause.as_deref();
    }
    false
}

#[test]
fn deserialization_with_types_mismatch() {
    let row_type = LogicalType::row(
        vec![
            field("f0", string()),
            field("f1", int()),
            field("f2", int()),
        ],
        false,
    );
    let error = deserialize(Builder::new(&row_type).unwrap(), Some("Test,1,Test")).unwrap_err();
    assert!(any_cause_has_message(
        &error,
        "Fail to deserialize at field: f2."
    ));
}

fn text_row(first: &str, number: i32, last: &str) -> GenericRowData {
    row_of(vec![s(first), Some(Value::Int(number)), s(last)])
}

#[test]
fn serialization_properties() {
    let row_type = row3(int());
    let builder = || SerBuilder::new(&row_type).unwrap();
    assert_eq!(
        serialize(builder(), &text_row("Test", 12, "Hello")).unwrap(),
        b"Test,12,Hello"
    );
    let row = text_row("Test", 12, "2019-12-26 12:12:12");
    assert_eq!(
        serialize(builder().set_quote_character(u16::from(b'#')), &row).unwrap(),
        b"Test,12,#2019-12-26 12:12:12#"
    );
    assert_eq!(
        serialize(builder().disable_quote_character(), &row).unwrap(),
        b"Test,12,2019-12-26 12:12:12"
    );
}

#[test]
fn serialization_with_types_mismatch() {
    let row_type = LogicalType::row(
        vec![
            field("f0", string()),
            field("f1", int()),
            field("f2", int()),
        ],
        false,
    );
    let error = serialize(
        SerBuilder::new(&row_type).unwrap(),
        &text_row("Test", 1, "Test"),
    )
    .unwrap_err();
    assert!(any_cause_has_message(
        &error,
        "Fail to serialize at field: f2."
    ));
}

#[test]
fn serialize_deserialize_nested_types() {
    let nested = |a: &str, b: &str, c: &str, d: &str| {
        LogicalType::row(
            vec![
                field(a, string()),
                field(b, int()),
                field(c, string()),
                field(d, LogicalType::timestamp(6, true)),
                field("f0c4", LogicalType::timestamp_ltz(6, true)),
            ],
            true,
        )
    };
    let row_type = LogicalType::row(
        vec![
            field("f0", nested("f0c0", "f0c1", "f0c2", "f0c3")),
            field("f1", nested("f1c0", "f1c1", "f1c2", "f0c3")),
        ],
        false,
    );
    let nested_row =
        |first: &str, number: i32, third: &str, local: (u32, u32, u32), instant: i64| {
            Some(Value::Row(row_of(vec![
                s(first),
                Some(Value::Int(number)),
                s(third),
                Some(Value::Timestamp(
                    TimestampData::from_local_date_time(1970, 1, 1, local.0, local.1, local.2, 0)
                        .unwrap(),
                )),
                Some(Value::Timestamp(
                    TimestampData::from_epoch_millis(instant, 0).unwrap(),
                )),
            ])))
        };
    for original in [
        row_of(vec![
            nested_row("hello", 1, "This is 1st top column", (1, 2, 3), 1000),
            nested_row("world", 2, "This is 2nd top column", (1, 2, 4), 2000),
        ]),
        row_of(vec![
            None,
            nested_row(
                "world",
                2,
                "This is 2nd top column after null",
                (1, 2, 5),
                3000,
            ),
        ]),
    ] {
        let bytes = serialize(SerBuilder::new(&row_type).unwrap(), &original).unwrap();
        let text = String::from_utf8(bytes).unwrap();
        let read = deserialize(Builder::new(&row_type).unwrap(), Some(&text))
            .unwrap()
            .unwrap();
        assert_eq!(read, original, "{text}");
    }
}

// ---------------------------------------------------------------------------------------------
// CsvFormatFactoryTest (decoding half)
// ---------------------------------------------------------------------------------------------

fn physical() -> TableDataType {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Boolean, true),
    ]);
    Arc::new(BoundSchema::new(Arc::new(schema), vec![FieldId(1), FieldId(2), FieldId(3)]).unwrap())
}

fn physical_type() -> LogicalType {
    LogicalType::row_of_schema(physical().arrow()).unwrap()
}

fn all_options() -> Configuration {
    let mut c = Configuration::new();
    for (k, v) in [
        ("field-delimiter", ";"),
        ("quote-character", "'"),
        ("allow-comments", "true"),
        ("ignore-parse-errors", "true"),
        ("array-element-delimiter", "|"),
        ("escape-character", "\\"),
        ("null-literal", "n/a"),
    ] {
        c.set_string(k, v);
    }
    c
}

fn modified(f: impl FnOnce(&mut Configuration)) -> Configuration {
    let mut c = all_options();
    f(&mut c);
    c
}

struct NoContext;

fn context() -> koral_table_factory::factory_util::DefaultDynamicTableContext {
    koral_table_factory::factory_util::DefaultDynamicTableContext::new(
        koral_table_factory::ObjectIdentifier::of("default", "default", "t1"),
        koral_table_factory::ResolvedCatalogTable::new(physical(), Default::default()),
        Arc::new(Configuration::new()),
        Arc::new(koral_table_factory::FactoryRegistry::new()),
        false,
    )
}

fn deser_schema(options: &Configuration) -> CsvRowDataDeserializationSchema {
    deser_schema_projected(options, &physical())
}

fn deser_schema_projected(
    options: &Configuration,
    projected: &TableDataType,
) -> CsvRowDataDeserializationSchema {
    let format = CsvFormatFactory
        .create_decoding_format(&context(), options)
        .unwrap();
    let any: &dyn std::any::Any = &*format;
    let format = any
        .downcast_ref::<koral_format_csv::CsvDecodingFormat>()
        .unwrap();
    format.create_runtime_decoder_projected(&physical(), projected)
}

fn expected_builder() -> Builder {
    Builder::new(&physical_type())
        .unwrap()
        .set_field_delimiter(u16::from(b';'))
        .set_quote_character(u16::from(b'\''))
        .set_allow_comments(true)
        .set_ignore_parse_errors(true)
        .set_array_element_delimiter("|")
        .set_escape_character(u16::from(b'\\'))
        .set_null_literal("n/a")
}

#[test]
fn factory_builds_the_configured_schema() {
    let options = modified(|o| {
        o.set_string("trim-spaces", "true");
        o.set_string("empty-string-as-null", "true");
    });
    let expected = expected_builder()
        .set_trim_spaces(true)
        .set_empty_string_as_null(true)
        .build()
        .unwrap();
    assert_eq!(deser_schema(&options), expected);
    let _ = NoContext;
}

#[test]
fn factory_disable_quote_character() {
    let options = modified(|o| {
        o.set_string("disable-quote-character", "true");
        o.remove_key("quote-character");
    });
    let expected = Builder::new(&physical_type())
        .unwrap()
        .set_field_delimiter(u16::from(b';'))
        .set_allow_comments(true)
        .set_ignore_parse_errors(true)
        .set_array_element_delimiter("|")
        .set_escape_character(u16::from(b'\\'))
        .set_null_literal("n/a")
        .disable_quote_character()
        .build()
        .unwrap();
    assert_eq!(deser_schema(&options), expected);
}

#[test]
fn factory_rejects_a_quote_character_and_disabled_quotes() {
    let options = modified(|o| o.set_string("disable-quote-character", "true"));
    let error = CsvFormatFactory
        .create_decoding_format(&context(), &options)
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "Format cannot define a quote character and disabled quote character at the same time."
    );
}

#[test]
fn factory_rejects_a_multi_character_option() {
    let options = modified(|o| o.set_string("quote-character", "abc"));
    let error = CsvFormatFactory
        .create_decoding_format(&context(), &options)
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "Option 'csv.quote-character' must be a string with single character, but was: abc"
    );
}

#[test]
fn factory_escaped_field_delimiter() {
    let expected = Builder::new(&physical_type())
        .unwrap()
        .set_field_delimiter(u16::from(b'\t'))
        .set_quote_character(u16::from(b'\''))
        .set_allow_comments(true)
        .set_ignore_parse_errors(true)
        .set_array_element_delimiter("|")
        .set_escape_character(u16::from(b'\\'))
        .set_null_literal("n/a")
        .build()
        .unwrap();
    for delimiter in ["\t", "\\t"] {
        let options = modified(|o| o.set_string("field-delimiter", delimiter));
        let schema = deser_schema(&options);
        assert_eq!(schema, expected);
        let row = schema
            .deserialize(Some(b"abc\t123\tfalse"))
            .unwrap()
            .unwrap();
        assert_eq!(
            row,
            row_of(vec![
                s("abc"),
                Some(Value::Int(123)),
                Some(Value::Boolean(false))
            ])
        );
    }
}

#[test]
fn factory_rejects_an_invalid_ignore_parse_errors_value() {
    let options = modified(|o| o.set_string("ignore-parse-errors", "abc"));
    let error = CsvFormatFactory
        .create_decoding_format(&context(), &options)
        .err()
        .unwrap();
    // Flink's test asserts the root cause.
    let mut root: &dyn std::error::Error = &error;
    while let Some(cause) = root.source() {
        root = cause;
    }
    assert_eq!(
        root.to_string(),
        "Unrecognized option for boolean: abc. Expected either true or false(case insensitive)"
    );
}

fn all_options_with(delimiter_only: bool) -> Configuration {
    let _ = delimiter_only;
    all_options()
}

#[test]
fn factory_projection_pushdown() {
    let projected = Arc::new(
        BoundSchema::new(
            Arc::new(Schema::new(vec![Field::new("c", DataType::Boolean, true)])),
            vec![FieldId(3)],
        )
        .unwrap(),
    );
    let schema = deser_schema_projected(&all_options_with(true), &projected);
    let row = schema.deserialize(Some(b"a1;2;false")).unwrap().unwrap();
    assert_eq!(row, row_of(vec![Some(Value::Boolean(false))]));
}

#[test]
fn factory_projection_pushdown_no_op_projection() {
    let schema = deser_schema_projected(&all_options(), &physical());
    let row = schema.deserialize(Some(b"a1;2;false")).unwrap().unwrap();
    assert_eq!(
        row,
        row_of(vec![
            s("a1"),
            Some(Value::Int(2)),
            Some(Value::Boolean(false))
        ])
    );
}

#[test]
fn factory_projection_pushdown_empty_projection() {
    let projected = Arc::new(BoundSchema::new(Arc::new(Schema::empty()), vec![]).unwrap());
    let schema = deser_schema_projected(&all_options(), &projected);
    // An empty projection keeps the row arity at zero: the converter of a zero-field row
    // sees a record with fields and produces an empty row.
    let result = schema.deserialize(Some(b"a1;2;false")).unwrap();
    assert_eq!(result, Some(row_of(vec![])));
}

#[test]
fn factory_trim_spaces() {
    let schema = deser_schema(&modified(|o| o.set_string("trim-spaces", "true")));
    let row = schema
        .deserialize(Some(b" abc ;123;false"))
        .unwrap()
        .unwrap();
    assert_eq!(
        row,
        row_of(vec![
            s("abc"),
            Some(Value::Int(123)),
            Some(Value::Boolean(false))
        ])
    );
}

#[test]
fn factory_empty_string_as_null() {
    let schema = deser_schema(&modified(|o| o.set_string("empty-string-as-null", "true")));
    let row = schema.deserialize(Some(b";123;false")).unwrap().unwrap();
    assert!(row.is_null_at(0));
    assert_eq!(row.field(1), Some(&Value::Int(123)));
    assert_eq!(row.field(2), Some(&Value::Boolean(false)));
}

#[test]
fn factory_allow_trailing_comma() {
    let schema = deser_schema(&modified(|o| o.set_string("allow-trailing-comma", "true")));
    let row = schema
        .deserialize(Some(b"abc;123;false;"))
        .unwrap()
        .unwrap();
    assert_eq!(
        row,
        row_of(vec![
            s("abc"),
            Some(Value::Int(123)),
            Some(Value::Boolean(false))
        ])
    );
}

#[test]
fn factory_ignore_trailing_unmappable() {
    let schema = deser_schema(&modified(|o| {
        o.set_string("ignore-trailing-unmappable", "true")
    }));
    let row = schema
        .deserialize(Some(b"abc;123;false;extra"))
        .unwrap()
        .unwrap();
    assert_eq!(
        row,
        row_of(vec![
            s("abc"),
            Some(Value::Int(123)),
            Some(Value::Boolean(false))
        ])
    );
}

#[test]
fn factory_fail_on_missing_columns() {
    let options = modified(|o| {
        o.set_string("fail-on-missing-columns", "true");
        o.remove_key("ignore-parse-errors");
    });
    let error = deser_schema(&options)
        .deserialize(Some(b"abc;123"))
        .unwrap_err();
    assert_eq!(error.class, "java.io.IOException");
}

#[test]
fn deserialization_schema_equality_with_features() {
    let build = |trim: bool, empty: Option<bool>| {
        let mut b = Builder::new(&physical_type())
            .unwrap()
            .set_trim_spaces(trim);
        if let Some(e) = empty {
            b = b.set_empty_string_as_null(e);
        }
        b.build().unwrap()
    };
    assert_eq!(build(true, Some(true)), build(true, Some(true)));
    assert_ne!(build(true, Some(true)), build(false, None));
}

// ---------------------------------------------------------------------------------------------
// CsvFormatFactoryTest (encoding half)
// ---------------------------------------------------------------------------------------------

/// `createRuntimeEncoder(null, ..)`: the context is not used.
struct NoSinkContext;

impl DynamicTableSinkContext for NoSinkContext {
    fn is_bounded(&self) -> bool {
        false
    }
}

fn ser_schema_for(
    options: &Configuration,
    data_type: &TableDataType,
) -> CsvRowDataSerializationSchema {
    let format = CsvFormatFactory
        .create_encoding_format(&context(), options)
        .unwrap();
    format.create_runtime_encoder(&NoSinkContext, data_type)
}

fn ser_schema(options: &Configuration) -> CsvRowDataSerializationSchema {
    ser_schema_for(options, &physical())
}

fn expected_ser_builder() -> SerBuilder {
    SerBuilder::new(&physical_type())
        .unwrap()
        .set_field_delimiter(u16::from(b';'))
        .set_quote_character(u16::from(b'\''))
        .set_array_element_delimiter("|")
        .set_escape_character(u16::from(b'\\'))
        .set_null_literal("n/a")
}

#[test]
fn factory_builds_the_configured_serialization_schema() {
    let options = modified(|o| {
        o.set_string("trim-spaces", "true");
        o.set_string("empty-string-as-null", "true");
    });
    assert_eq!(
        ser_schema(&options),
        expected_ser_builder().build().unwrap()
    );
}

#[test]
fn serialization_schema_equality() {
    let base = || expected_ser_builder();
    let schema = base().build().unwrap();
    assert_eq!(schema, base().build().unwrap());
    // The notation is not part of `equals`.
    assert_eq!(
        schema,
        base()
            .set_write_big_decimal_in_scientific_notation(true)
            .build()
            .unwrap()
    );
    let other = [
        base().set_field_delimiter(u16::from(b'#')),
        base().set_quote_character(u16::from(b'"')),
        base().disable_quote_character(),
        base().set_escape_character(u16::from(b'/')),
        base().set_array_element_delimiter(":"),
        base().set_null_literal("none"),
    ];
    for builder in other {
        assert_ne!(schema, builder.build().unwrap());
    }
    let narrower = SerBuilder::new(&LogicalType::row(vec![field("a", string())], false))
        .unwrap()
        .build()
        .unwrap();
    assert_ne!(schema, narrower);
}

#[test]
fn factory_disable_quote_character_for_serialization() {
    let options = modified(|o| {
        o.set_string("disable-quote-character", "true");
        o.remove_key("quote-character");
    });
    let expected = SerBuilder::new(&physical_type())
        .unwrap()
        .set_field_delimiter(u16::from(b';'))
        .set_array_element_delimiter("|")
        .set_escape_character(u16::from(b'\\'))
        .set_null_literal("n/a")
        .disable_quote_character()
        .build()
        .unwrap();
    assert_eq!(ser_schema(&options), expected);
}

#[test]
fn encoding_format_rejects_a_quote_character_and_disabled_quotes() {
    let options = modified(|o| o.set_string("disable-quote-character", "true"));
    let error = CsvFormatFactory
        .create_encoding_format(&context(), &options)
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "Format cannot define a quote character and disabled quote character at the same time."
    );
}

#[test]
fn encoding_format_rejects_a_multi_character_option() {
    let options = modified(|o| o.set_string("quote-character", "abc"));
    let error = CsvFormatFactory
        .create_encoding_format(&context(), &options)
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "Option 'csv.quote-character' must be a string with single character, but was: abc"
    );
}

#[test]
fn encoding_format_rejects_an_invalid_ignore_parse_errors_value() {
    let options = modified(|o| o.set_string("ignore-parse-errors", "abc"));
    let error = CsvFormatFactory
        .create_encoding_format(&context(), &options)
        .err()
        .unwrap();
    let mut root: &dyn std::error::Error = &error;
    while let Some(cause) = root.source() {
        root = cause;
    }
    assert_eq!(
        root.to_string(),
        "Unrecognized option for boolean: abc. Expected either true or false(case insensitive)"
    );
}

#[test]
fn factory_escaped_field_delimiter_for_serialization() {
    let expected = SerBuilder::new(&physical_type())
        .unwrap()
        .set_field_delimiter(u16::from(b'\t'))
        .set_quote_character(u16::from(b'\''))
        .set_array_element_delimiter("|")
        .set_escape_character(u16::from(b'\\'))
        .set_null_literal("n/a")
        .build()
        .unwrap();
    for delimiter in ["\t", "\\t"] {
        let schema = ser_schema(&modified(|o| o.set_string("field-delimiter", delimiter)));
        assert_eq!(schema, expected);
        let row = row_of(vec![
            s("abc"),
            Some(Value::Int(123)),
            Some(Value::Boolean(false)),
        ]);
        assert_eq!(schema.serialize(&row).unwrap(), b"abc\t123\tfalse");
    }
}

fn decimal_physical() -> TableDataType {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Utf8, true),
        Field::new("b", DataType::Decimal128(10, 3), true),
        Field::new("c", DataType::Boolean, true),
    ]);
    Arc::new(BoundSchema::new(Arc::new(schema), vec![FieldId(1), FieldId(2), FieldId(3)]).unwrap())
}

fn serialize_decimal(options: &Configuration) -> String {
    let schema = ser_schema_for(options, &decimal_physical());
    let row = row_of(vec![
        s("abc"),
        Some(Value::Decimal(
            DecimalData::from_unscaled(100_000_000, 10, 3).unwrap(),
        )),
        Some(Value::Boolean(false)),
    ]);
    String::from_utf8(schema.serialize(&row).unwrap()).unwrap()
}

#[test]
fn serialization_with_write_big_decimal_in_scientific_notation() {
    let options = modified(|o| o.set_string("write-bigdecimal-in-scientific-notation", "true"));
    assert_eq!(serialize_decimal(&options), "abc;1E+5;false");
}

#[test]
fn serialization_with_not_write_big_decimal_in_scientific_notation() {
    let options = modified(|o| o.set_string("write-bigdecimal-in-scientific-notation", "false"));
    assert_eq!(serialize_decimal(&options), "abc;100000.000;false");
}

/// The option has a default of `true`, but `configureSerializationSchema` reads it with
/// `getOptional`, which does not apply the default: unset, the builder's own default applies.
#[test]
fn serialization_without_the_notation_option_writes_a_plain_decimal() {
    assert_eq!(serialize_decimal(&all_options()), "abc;100000.000;false");
}

// ---------------------------------------------------------------------------------------------
// CsvBulkWriterITCase and CsvFileFormatFactory (encoding half)
// ---------------------------------------------------------------------------------------------

fn bulk_writer_factory(
    options: &Configuration,
    data_type: &TableDataType,
) -> Arc<dyn BulkWriterFactory<GenericRowData>> {
    CsvFileFormatFactory
        .create_encoding_format(&context(), options)
        .unwrap()
        .create_runtime_encoder(&NoSinkContext, data_type)
}

fn int_row(n: i32) -> GenericRowData {
    row_of(vec![Some(Value::Int(n))])
}

fn int_table() -> TableDataType {
    let schema = Schema::new(vec![Field::new("v", DataType::Int32, true)]);
    Arc::new(BoundSchema::new(Arc::new(schema), vec![FieldId(1)]).unwrap())
}

/// Flink's `CsvBulkWriterITCase.testNoDataIsWrittenBeforeFlinkFlush` (upstream issue FLINK-35240,
/// the Jackson writer flushing per record): the writer waits for the flush of its caller, and
/// `finish` does not close the stream.
#[test]
fn no_data_is_written_before_the_flush() {
    let mut open = open_dyn_part(bulk_writer_factory(&Configuration::new(), &int_table()));
    for n in 1..=2 {
        open.writer.add_element(&int_row(n)).unwrap();
        assert_eq!(open.bytes(), b"");
    }
    open.writer.flush().unwrap();
    assert_eq!(open.bytes(), b"1\n2\n");
    open.writer.add_element(&int_row(3)).unwrap();
    assert_eq!(open.bytes(), b"1\n2\n");
    open.writer.flush().unwrap();
    open.writer.finish().unwrap();
    assert_eq!(open.bytes(), b"1\n2\n3\n");
    // The stream is still open.
    assert_eq!(open.stream.pos().unwrap(), 6);
    open.part.dispose();
}

/// `flush` passes the written bytes to the stream and flushes it; `finish` does the same and then
/// syncs the stream; `addElement` alone reaches the stream with nothing.
#[test]
fn flush_and_finish_reach_the_stream() {
    let (mut open, calls) =
        open_recorded_part(bulk_writer_factory(&Configuration::new(), &int_table()));
    let calls = || calls.lock().unwrap().clone();
    open.writer.add_element(&int_row(1)).unwrap();
    assert!(calls().is_empty());
    open.writer.flush().unwrap();
    assert_eq!(calls(), ["write:2", "flush"]);
    open.writer.add_element(&int_row(2)).unwrap();
    open.writer.finish().unwrap();
    assert_eq!(calls(), ["write:2", "flush", "write:2", "flush", "sync"]);
    open.part.dispose();
}

fn array_table() -> TableDataType {
    let schema = Schema::new(vec![Field::new(
        "v",
        DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
        true,
    )]);
    Arc::new(BoundSchema::new(Arc::new(schema), vec![FieldId(1)]).unwrap())
}

fn array_row() -> GenericRowData {
    row_of(vec![Some(Value::Array(GenericArrayData::new(vec![Some(
        Value::Int(1),
    )])))])
}

/// Jackson's generator exceptions are `IOException`s: `addElement` returns them, it does not
/// throw an unchecked exception.
#[test]
fn an_array_without_an_element_separator_is_an_io_error() {
    let mut options = Configuration::new();
    options.set_string("array-element-delimiter", "");
    let mut open = open_dyn_part(bulk_writer_factory(&options, &array_table()));
    let error = open.writer.add_element(&array_row()).unwrap_err();
    assert_eq!(
        error.to_string(),
        "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerationException: CSV generator does not support Array values for properties without setting 'arrayElementSeparator' in schema"
    );
    open.part.dispose();
}

#[test]
fn a_null_literal_longer_than_the_encoder_buffer_is_an_io_error() {
    let mut options = Configuration::new();
    options.set_string("null-literal", "x".repeat(4001));
    let mut open = open_dyn_part(bulk_writer_factory(&options, &int_table()));
    let error = open.writer.add_element(&row_of(vec![None])).unwrap_err();
    assert_eq!(
        error.to_string(),
        "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonMappingException: arraycopy: last destination index 4001 out of bounds for char[4000]"
    );
    open.part.dispose();
}

/// The `IOException` keeps its cause chain: `getCause()` is the `source()`.
#[test]
fn the_io_error_exposes_the_java_cause_through_source() {
    let mut options = Configuration::new();
    options.set_string("null-literal", "x".repeat(4001));
    let mut open = open_dyn_part(bulk_writer_factory(&options, &int_table()));
    let error = open.writer.add_element(&row_of(vec![None])).unwrap_err();
    let cause = std::error::Error::source(&error).expect("the arraycopy failure is the cause");
    assert_eq!(
        cause.to_string(),
        "java.lang.ArrayIndexOutOfBoundsException: arraycopy: last destination index 4001 out of bounds for char[4000]"
    );
    assert!(cause.source().is_none());
    let java = error
        .get_ref()
        .and_then(|e| e.downcast_ref::<JavaError>())
        .expect("the error wraps the Java exception");
    assert_eq!(
        java.class,
        "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonMappingException"
    );
    open.part.dispose();
}

/// An unchecked exception of the row converters is not an `IOException`: `addElement` does not
/// return it, it is thrown, here as a panic.
#[test]
#[should_panic(expected = "Fail to serialize at field: v.")]
fn a_value_of_the_wrong_class_is_a_panic_not_an_io_error() {
    let mut open = open_dyn_part(bulk_writer_factory(&Configuration::new(), &int_table()));
    let _ = open.writer.add_element(&row_of(vec![s("not a number")]));
}

/// A schema whose columns are not those of the row type, through the public constructors:
/// `CsvWriteException`, an `IOException`.
#[test]
fn a_row_for_columns_the_schema_lacks_is_an_io_error() {
    let row_type = LogicalType::row(vec![field("v", int())], false);
    let schema = CsvSchemaBuilder::new().add_column_named("other").build();
    let factory = koral_format_csv::CsvBulkWriterFactory::new(schema, &row_type).unwrap();
    let mut open = open_part(factory);
    let error = open.writer.add_element(&int_row(1)).unwrap_err();
    assert_eq!(
        error.to_string(),
        "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvWriteException: Unrecognized column 'v': known columns: [\"other\"]"
    );
    open.part.dispose();
}

#[test]
fn the_bulk_writer_factory_applies_the_format_options() {
    let mut options = Configuration::new();
    options.set_string("field-delimiter", ";");
    options.set_string("quote-character", "'");
    options.set_string("null-literal", "n/a");
    let mut open = open_dyn_part(bulk_writer_factory(&options, &physical()));
    open.writer
        .add_element(&row_of(vec![s("a;b"), Some(Value::Int(1)), None]))
        .unwrap();
    open.writer
        .add_element(&row_of(vec![None, None, Some(Value::Boolean(true))]))
        .unwrap();
    open.writer.finish().unwrap();
    assert_eq!(open.bytes(), b"'a;b';1;n/a\nn/a;n/a;true\n");
    open.part.dispose();
}

#[test]
fn the_part_file_writer_flushes_and_finishes_when_closed_for_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = Path::from_local_file(&dir.path().join("part")).unwrap();
    let recoverable: Arc<dyn RecoverableWriter> =
        Arc::new(LocalRecoverableWriter::new(Arc::new(StdFileSystem)));
    let bucket_writer: BulkBucketWriter<GenericRowData, String> = BulkBucketWriter::new(
        recoverable,
        bulk_writer_factory(&Configuration::new(), &int_table()),
    );
    let mut part = bucket_writer
        .open_new_in_progress_file(&"b".to_owned(), &path, 0)
        .unwrap();
    part.write(&int_row(1), 0).unwrap();
    part.write(&int_row(2), 1).unwrap();
    let bytes = |dir: &std::path::Path| -> Vec<u8> {
        std::fs::read_dir(dir)
            .unwrap()
            .flat_map(|e| std::fs::read(e.unwrap().path()).unwrap())
            .collect()
    };
    assert_eq!(bytes(dir.path()), b"");
    part.close_for_commit().unwrap();
    assert_eq!(bytes(dir.path()), b"1\n2\n");
}

// ---------------------------------------------------------------------------------------------
// CsvFileFormatFactory
// ---------------------------------------------------------------------------------------------

fn header_type() -> TableDataType {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("amount", DataType::Utf8, true),
    ]);
    Arc::new(BoundSchema::new(Arc::new(schema), vec![FieldId(1), FieldId(2), FieldId(3)]).unwrap())
}

fn read_all(
    format: &Arc<dyn BulkFormat<GenericRowData, FileSourceSplit>>,
    content: &str,
) -> Vec<GenericRowData> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("with-header.csv");
    std::fs::write(&file, content).unwrap();
    let path = Path::from_local_file(&file).unwrap();
    let split = FileSourceSplit::new("0", path, 0, content.len() as i64, 0, content.len() as i64);
    let mut reader = format.create_reader(&Configuration::new(), &split).unwrap();
    let mut rows = Vec::new();
    while let Some(mut batch) = reader.read_batch().unwrap() {
        while let Some(record) = batch.next() {
            rows.push(record.get_record().clone());
        }
        batch.release_batch();
    }
    rows
}

fn bulk_format(
    options: &Configuration,
    data_type: &TableDataType,
) -> Arc<dyn BulkFormat<GenericRowData, FileSourceSplit>> {
    let format = CsvFileFormatFactory
        .create_decoding_format(&context(), options)
        .unwrap();
    let any: &dyn std::any::Any = &*format;
    let format = any
        .downcast_ref::<koral_format_csv::CsvBulkDecodingFormat>()
        .unwrap();
    format.create_runtime_decoder_projected(data_type, data_type)
}

const CSV_WITH_HEADER: &str = "id,name,amount\n1,Alice,100\n2,Bob,200";

#[test]
fn bulk_format_with_parser_features_can_be_created() {
    let mut options = Configuration::new();
    options.set_string("field-delimiter", ";");
    options.set_string("trim-spaces", "true");
    options.set_string("ignore-trailing-unmappable", "true");
    options.set_string("allow-trailing-comma", "true");
    options.set_string("empty-string-as-null", "true");
    let _ = bulk_format(&options, &physical());
}

#[test]
fn ignore_first_line_skips_the_first_record() {
    let mut options = Configuration::new();
    options.set_string("ignore-first-line", "true");
    let rows = read_all(&bulk_format(&options, &header_type()), CSV_WITH_HEADER);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], row_of(vec![s("1"), s("Alice"), s("100")]));
    assert_eq!(rows[1], row_of(vec![s("2"), s("Bob"), s("200")]));
}

#[test]
fn ignore_first_line_is_disabled_by_default() {
    let rows = read_all(
        &bulk_format(&Configuration::new(), &header_type()),
        CSV_WITH_HEADER,
    );
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0], row_of(vec![s("id"), s("name"), s("amount")]));
    assert_eq!(rows[2], row_of(vec![s("2"), s("Bob"), s("200")]));
}

// ---------------------------------------------------------------------------------------------
// CsvReaderFormatTest and DataStreamCsvITCase (the reader)
// ---------------------------------------------------------------------------------------------

fn city_row_type() -> LogicalType {
    let decimal = || lt(DataType::Decimal128(38, 18));
    LogicalType::row(
        vec![
            field("city", string()),
            field("lat", decimal()),
            field("lng", decimal()),
            field("country", string()),
            field("iso2", string()),
            field("adminName", string()),
            field("capital", string()),
            field("population", lt(DataType::Int64)),
        ],
        false,
    )
}

fn city_format(delimiter: u16, ignore_parse_errors: bool) -> CsvReaderFormat<GenericRowData> {
    let schema = koral_format_csv::convert_row_type(&city_row_type())
        .unwrap()
        .rebuild()
        .disable_quote_char()
        .set_column_separator(delimiter)
        .build();
    let converter = koral_format_csv::CsvToRowDataConverters::new(false)
        .create_row_converter(&city_row_type(), true)
        .unwrap();
    let record: koral_format_csv::RecordConverter<GenericRowData> =
        Arc::new(move |node| match converter(node)? {
            Some(Value::Row(row)) => Ok(Some(row)),
            _ => Ok(None),
        });
    let format = CsvReaderFormat::for_schema(schema, CsvParserFeatures::default(), record);
    if ignore_parse_errors {
        format.with_ignore_parse_errors()
    } else {
        format
    }
}

fn read_cities(
    format: &CsvReaderFormat<GenericRowData>,
    content: &str,
) -> std::io::Result<Vec<GenericRowData>> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("data.csv");
    std::fs::write(&file, content).unwrap();
    let path = Path::from_local_file(&file).unwrap();
    let stream = <dyn FileSystem>::get_local_file_system()
        .open(&path)
        .unwrap();
    let len = content.len() as i64;
    let mut reader = StreamFormat::create_reader(format, &Configuration::new(), stream, len, len)?;
    let mut rows = Vec::new();
    while let Some(row) = reader.read()? {
        rows.push(row);
    }
    Ok(rows)
}

#[allow(clippy::too_many_arguments)]
fn city(
    name: &str,
    lat: i128,
    lng: i128,
    country: &str,
    iso: &str,
    admin: &str,
    capital: &str,
    population: i64,
) -> GenericRowData {
    let dec = |unscaled: i128| {
        Some(Value::Decimal(
            DecimalData::from_unscaled(unscaled, 38, 18).unwrap(),
        ))
    };
    row_of(vec![
        s(name),
        dec(lat),
        dec(lng),
        s(country),
        s(iso),
        s(admin),
        s(capital),
        Some(Value::BigInt(population)),
    ])
}

/// A decimal literal as the unscaled value of a `DECIMAL(38, 18)`.
fn dec18(text: &str) -> i128 {
    let (int, frac) = text.split_once('.').unwrap();
    let frac = format!("{frac:0<18}");
    format!("{int}{frac}").parse().unwrap()
}

fn expected_cities() -> Vec<GenericRowData> {
    vec![
        city(
            "Berlin",
            dec18("52.5167"),
            dec18("13.3833"),
            "Germany",
            "DE",
            "Berlin",
            "primary",
            3_644_826,
        ),
        city(
            "San Francisco",
            dec18("37.7562"),
            dec18("-122.443"),
            "United States",
            "US",
            "California",
            "",
            3_592_294,
        ),
        city(
            "Beijing",
            dec18("39.905"),
            dec18("116.3914"),
            "China",
            "CN",
            "Beijing",
            "primary",
            19_433_000,
        ),
    ]
}

#[test]
fn reader_format_from_schema() {
    let content = "Berlin|52.5167|13.3833|Germany|DE|Berlin|primary|3644826\n\
                   San Francisco|37.7562|-122.443|United States|US|California||3592294\n\
                   Beijing|39.905|116.3914|China|CN|Beijing|primary|19433000";
    let rows = read_cities(&city_format(u16::from(b'|'), false), content).unwrap();
    let expected = expected_cities();
    assert_eq!(rows, expected);
}

#[test]
fn reader_format_malformed_rows_are_skipped_when_errors_are_ignored() {
    let content = "Berlin,52.5167,13.3833,Germany,DE,Berlin,primary,3644826\n\
                   San Francisco,MALFORMED,3592294\n\
                   Beijing,39.905,116.3914,China,CN,Beijing,primary,19433000";
    let strict = read_cities(&city_format(u16::from(b','), false), content);
    assert!(strict.is_err());
    let rows = read_cities(&city_format(u16::from(b','), true), content).unwrap();
    let expected = expected_cities();
    assert_eq!(rows, vec![expected[0].clone(), expected[2].clone()]);
}

#[test]
fn a_failing_has_next_is_not_ignored_when_parse_errors_are_ignored() {
    // `iterator.hasNext()` is outside the `try` of Flink's `Reader.read`. The second row fails in
    // `next()` (a character after a closing quote); skipping the rest of that row fails again,
    // in the `hasNext()` that resynchronises (a quote that is never closed), and that failure
    // is not ignored even with `withIgnoreParseErrors`.
    let content =
        "Berlin,52.5167,13.3833,Germany,DE,Berlin,primary,3644826\nx,\"y\"z,\"never closed";
    let schema_format = |ignore| {
        let quoting = koral_format_csv::convert_row_type(&city_row_type()).unwrap();
        let converter = koral_format_csv::CsvToRowDataConverters::new(false)
            .create_row_converter(&city_row_type(), true)
            .unwrap();
        let record: koral_format_csv::RecordConverter<GenericRowData> =
            Arc::new(move |node| match converter(node)? {
                Some(Value::Row(row)) => Ok(Some(row)),
                _ => Ok(None),
            });
        let format = CsvReaderFormat::for_schema(quoting, CsvParserFeatures::default(), record);
        if ignore {
            format.with_ignore_parse_errors()
        } else {
            format
        }
    };
    let strict = read_cities(&schema_format(false), content).unwrap_err();
    assert!(
        strict.to_string().contains("Unexpected character ('z'"),
        "{strict}"
    );
    let ignoring = read_cities(&schema_format(true), content).unwrap_err();
    assert!(
        ignoring
            .to_string()
            .contains("Missing closing quote for value"),
        "{ignoring}"
    );
}

#[test]
fn the_file_factory_lets_disable_quote_character_win_over_a_quote_character() {
    // CsvFileFormatFactory does not run CsvCommons.validateFormatOptions; buildCsvSchema checks
    // the disabling option first.
    let mut options = Configuration::new();
    options.set_string("disable-quote-character", "true");
    options.set_string("quote-character", "'");
    let rows = read_all(&bulk_format(&options, &header_type()), "'a,b,c\n");
    assert_eq!(rows, vec![row_of(vec![s("'a"), s("b"), s("c")])]);
}

#[test]
#[should_panic(expected = "Index 0 out of bounds for length 0")]
fn the_file_factory_panics_on_an_empty_quote_character_like_char_at() {
    // `CsvFileFormatFactory` does not validate; `s.charAt(0)` of an empty value throws.
    let mut options = Configuration::new();
    options.set_string("quote-character", "");
    let _ = bulk_format(&options, &header_type());
}

#[test]
fn creating_a_reader_over_an_empty_stream_succeeds() {
    // CsvReaderFormatTest.testCreatedMapperPassedToSchemaFunction: the reader is created
    // from the schema without reading rows.
    let rows = read_cities(&city_format(u16::from(b','), false), "").unwrap();
    assert!(rows.is_empty());
}

#[test]
fn schema_builder_and_reader_format_accept_a_custom_schema() {
    let schema = CsvSchemaBuilder::new()
        .add_column(Column::new(0, "x", ColumnType::String, ""))
        .build();
    let record: koral_format_csv::RecordConverter<String> = Arc::new(|node| {
        Ok(node.get_field("x").map(|n| match n {
            koral_format_csv::JsonNode::Text(t) => t.clone(),
            _ => String::new(),
        }))
    });
    let format = CsvReaderFormat::for_schema(schema, CsvParserFeatures::default(), record);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("x.csv");
    std::fs::write(&file, "a\nb\n").unwrap();
    let path = Path::from_local_file(&file).unwrap();
    let stream = <dyn FileSystem>::get_local_file_system()
        .open(&path)
        .unwrap();
    let mut reader =
        StreamFormat::create_reader(&format, &Configuration::new(), stream, 4, 4).unwrap();
    assert_eq!(reader.read().unwrap(), Some("a".to_owned()));
    assert_eq!(reader.read().unwrap(), Some("b".to_owned()));
    assert_eq!(reader.read().unwrap(), None);
}

// ---------------------------------------------------------------------------------------------
// CsvFormatStatisticsReportTest
// ---------------------------------------------------------------------------------------------

fn temp_file(content: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("test_contents.tmp");
    std::fs::write(&file, content).unwrap();
    (dir, file)
}

#[test]
fn statistics_of_one_and_two_files() {
    let (_d1, f1) = temp_file("Berlin,1\nSan Francisco,2\nBeijing,3\n");
    let (_d2, f2) = temp_file("Berlin,1\nSan Francisco,2\nBeijing,3\n");
    assert_eq!(get_table_statistics(std::slice::from_ref(&f1)), Some(3));
    assert_eq!(get_table_statistics(&[f1, f2]), Some(6));
}

#[test]
fn statistics_when_the_row_size_is_bigger_than_the_sample() {
    let mut content = String::new();
    for _ in 0..1000 {
        content.push_str("header1|header2|header3|header4|header5\n");
    }
    let (_d, file) = temp_file(&content);
    assert_eq!(get_table_statistics(&[file]), Some(1000));
}

#[test]
fn statistics_count_a_cesu_8_surrogate_as_one_replacement_character() {
    // `a` and `ED A0 80` (a surrogate in CESU-8): Java decodes the line to `a` and one U+FFFD,
    // which is 4 bytes in UTF-8, plus the terminator, so 5 bytes a line and 1000 lines.
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cesu.csv");
    let line = [b'a', 0xED, 0xA0, 0x80, b'\n'];
    std::fs::write(&file, line.repeat(1000)).unwrap();
    assert_eq!(get_table_statistics(&[file]), Some(1000));
}

#[test]
fn statistics_of_no_files_are_unknown() {
    assert_eq!(get_table_statistics(&[]), None);
    let (_d, empty) = temp_file("");
    assert_eq!(get_table_statistics(&[empty]), None);
}

#[test]
fn time_precision_in_an_arrow_schema_is_limited_to_its_units() {
    // The Arrow-derived logical type of a time has the precision of its unit.
    for (unit, precision) in [(TimeUnit::Second, 0u8), (TimeUnit::Millisecond, 3)] {
        let ty = LogicalType::from_arrow(&DataType::Time32(unit), true).unwrap();
        assert_eq!(ty.precision(), Some(precision));
    }
}
