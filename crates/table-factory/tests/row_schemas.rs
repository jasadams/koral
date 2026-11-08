//! The connector-neutral row schemas: `RowDataDeserializationSchema` and
//! `RowDataSerializationSchema` (Flink's `DeserializationSchema<RowData>` and
//! `SerializationSchema<RowData>`, byte level), and discovery of a format by them.

use koral_connector_api::RowKind;
use koral_connector_api::config::ReadableConfig;
use koral_table_factory::catalog::DataType;
use koral_table_factory::connector::format::{
    DecodingFormat, EncodingFormat, Format, RowDataDeserializationSchema,
    RowDataSerializationSchema, RowDeserializer, RowSerializer, SchemaError,
};
use koral_table_factory::connector::sink::DynamicTableSinkContext;
use koral_table_factory::connector::source::DynamicTableSourceContext;
use koral_table_factory::data::{GenericRowData, StringData, Value};
use koral_table_factory::factories::{
    DecodingFormatFactory, DynamicTableFactoryContext, EncodingFormatFactory, Factory,
    FormatFactory,
};
use koral_table_factory::factory_util::discover_factory;
use koral_table_factory::{ChangelogMode, FactoryRegistry, OptionRef, ValidationException};
use std::sync::Arc;

fn assert_send_sync<T: Send + Sync + ?Sized>() {}

#[test]
fn the_schemas_are_object_safe_and_shareable() {
    assert_send_sync::<dyn RowDataDeserializationSchema>();
    assert_send_sync::<dyn RowDataSerializationSchema>();
    assert_send_sync::<RowDeserializer>();
    assert_send_sync::<RowSerializer>();
}

/// `<text>` or nothing: a message of the bytes of one string field.
struct Text;

impl RowDataDeserializationSchema for Text {
    fn deserialize(&self, message: Option<&[u8]>) -> Result<Option<GenericRowData>, SchemaError> {
        let Some(message) = message else {
            return Ok(None);
        };
        let mut row = GenericRowData::new(1);
        row.set_field(
            0,
            Some(Value::String(StringData::from_string(std::str::from_utf8(
                message,
            )?))),
        );
        Ok(Some(row))
    }
}

impl RowDataSerializationSchema for Text {
    fn serialize(&self, row: &GenericRowData) -> Result<Vec<u8>, SchemaError> {
        match row.field(0) {
            Some(Value::String(s)) => Ok(s.as_str().as_bytes().to_vec()),
            _ => Err("not a string".into()),
        }
    }
}

struct TextFormat;

impl Format for TextFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
}

impl DecodingFormat<RowDeserializer> for TextFormat {
    fn create_runtime_decoder(
        &self,
        _: &dyn DynamicTableSourceContext,
        _: &DataType,
    ) -> RowDeserializer {
        Arc::new(Text)
    }
}

impl EncodingFormat<RowSerializer> for TextFormat {
    fn create_runtime_encoder(
        &self,
        _: &dyn DynamicTableSinkContext,
        _: &DataType,
    ) -> RowSerializer {
        Arc::new(Text)
    }
}

struct TextFactory;

impl Factory for TextFactory {
    fn factory_identifier(&self) -> &str {
        "text"
    }
    fn required_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
    fn optional_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
}

impl FormatFactory for TextFactory {}

impl DecodingFormatFactory<RowDeserializer> for TextFactory {
    fn create_decoding_format(
        &self,
        _: &dyn DynamicTableFactoryContext,
        _: &dyn ReadableConfig,
    ) -> Result<Arc<dyn DecodingFormat<RowDeserializer>>, ValidationException> {
        Ok(Arc::new(TextFormat))
    }
}

impl EncodingFormatFactory<RowSerializer> for TextFactory {
    fn create_encoding_format(
        &self,
        _: &dyn DynamicTableFactoryContext,
        _: &dyn ReadableConfig,
    ) -> Result<Arc<dyn EncodingFormat<RowSerializer>>, ValidationException> {
        Ok(Arc::new(TextFormat))
    }
}

#[test]
fn a_format_registered_for_the_neutral_types_is_found_by_them_and_by_nothing_else() {
    let mut registry = FactoryRegistry::new();
    registry.register_decoding_format_factory::<RowDeserializer, _>(Arc::new(TextFactory));
    registry.register_encoding_format_factory::<RowSerializer, _>(Arc::new(TextFactory));
    let decoding =
        discover_factory::<dyn DecodingFormatFactory<RowDeserializer>>(&registry, "text").unwrap();
    let encoding =
        discover_factory::<dyn EncodingFormatFactory<RowSerializer>>(&registry, "text").unwrap();
    assert_eq!(decoding.factory_identifier(), "text");
    assert_eq!(encoding.factory_identifier(), "text");
    // A decoder of another type is not this registration, and the failure says so cleanly.
    let other = discover_factory::<dyn DecodingFormatFactory<RowSerializer>>(&registry, "text")
        .err()
        .unwrap()
        .to_string();
    assert!(
        other.contains("Could not find any factories that implement"),
        "{other}"
    );
    let unknown = discover_factory::<dyn DecodingFormatFactory<RowDeserializer>>(&registry, "nope")
        .err()
        .unwrap()
        .to_string();
    assert!(
        unknown.contains("Could not find any factory for identifier 'nope'")
            && unknown.contains("text"),
        "{unknown}"
    );
    assert!(
        FactoryRegistry::new()
            .decoding_format_factories::<RowDeserializer>()
            .is_empty()
    );
}

#[test]
fn a_schema_reads_and_writes_one_message_as_one_row_and_a_missing_payload_is_no_row() {
    let schema: RowDeserializer = Arc::new(Text);
    let row = schema.deserialize(Some(b"hello")).unwrap().unwrap();
    assert_eq!(row.row_kind(), RowKind::Insert);
    assert_eq!(
        row.field(0),
        Some(&Value::String(StringData::from_string("hello")))
    );
    assert_eq!(schema.deserialize(None).unwrap(), None);
    // A failure is an error of the schema, not a panic and not a missing row.
    assert!(schema.deserialize(Some(&[0xff, 0xfe])).is_err());
    let encoder: RowSerializer = Arc::new(Text);
    assert_eq!(encoder.serialize(&row).unwrap(), b"hello");
    assert!(encoder.serialize(&GenericRowData::new(1)).is_err());
}
