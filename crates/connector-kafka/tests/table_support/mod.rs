// Shared helpers of the table connector tests: schemas, a registry with the Kafka and CSV
// factories, and a stub format whose bytes are `<kind>|<field>|<field>` so the tests can see
// exactly what the connector gave a format and what it read back.
#![allow(dead_code)]

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use koral_connector_api::RowKind;
use koral_connector_api::config::{Configuration, ReadableConfig};
use koral_connector_kafka::table::KafkaDynamicTableFactory;
use koral_format_csv::CsvRowFormatFactory;
use koral_table_factory::catalog::ResolvedCatalogTable;
use koral_table_factory::changelog::ChangelogMode;
use koral_table_factory::connector::format::{
    DecodingFormat, EncodingFormat, Format, RowDataDeserializationSchema,
    RowDataSerializationSchema, RowDeserializer, RowSerializer, SchemaError,
};
use koral_table_factory::connector::sink::{DynamicTableSink, DynamicTableSinkContext};
use koral_table_factory::connector::source::DynamicTableSourceContext;
use koral_table_factory::data::{GenericRowData, StringData, Value};
use koral_table_factory::factories::{
    DecodingFormatFactory, DynamicTableFactoryContext, EncodingFormatFactory, Factory,
    FormatFactory,
};
use koral_table_factory::factory_util::{create_dynamic_table_sink, create_dynamic_table_source};
use koral_table_factory::{
    DataType as TableDataType, FactoryRegistry, ObjectIdentifier, OptionRef, ValidationException,
};
use koral_types::{BoundSchema, FieldId};
use std::collections::BTreeMap;
use std::sync::Arc;

/// A bound schema of `(name, type, nullable)` columns with ids 1, 2, 3, ...
pub fn schema(columns: &[(&str, DataType, bool)]) -> TableDataType {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, data_type, nullable)| Field::new(*name, data_type.clone(), *nullable))
        .collect();
    let ids = (1..=fields.len() as u128).map(FieldId).collect();
    Arc::new(BoundSchema::new(Arc::new(Schema::new(fields)), ids).unwrap())
}

pub fn strings(names: &[&str]) -> TableDataType {
    schema(
        &names
            .iter()
            .map(|n| (*n, DataType::Utf8, true))
            .collect::<Vec<_>>(),
    )
}

pub fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// The options every table needs: the connector, a topic, a broker address.
pub fn base_options(extra: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut all = options(&[
        ("connector", "kafka"),
        ("topic", "orders"),
        ("properties.bootstrap.servers", "localhost:9092"),
        ("properties.group.id", "g"),
        ("format", "stub"),
    ]);
    all.extend(options(extra));
    all
}

pub fn registry() -> Arc<FactoryRegistry> {
    registry_with(KafkaDynamicTableFactory::new())
}

pub fn registry_with(kafka: KafkaDynamicTableFactory) -> Arc<FactoryRegistry> {
    let mut registry = FactoryRegistry::new();
    let kafka = Arc::new(kafka);
    registry.register_source_factory(Arc::clone(&kafka));
    registry.register_sink_factory(kafka);
    for (id, mode) in [
        ("stub", StubMode::InsertOnly),
        ("stub-all", StubMode::All),
        ("stub-upsert", StubMode::Upsert),
    ] {
        let factory = Arc::new(StubFormatFactory { id, mode });
        registry.register_decoding_format_factory::<RowDeserializer, _>(Arc::clone(&factory));
        registry.register_encoding_format_factory::<RowSerializer, _>(factory);
    }
    let csv = Arc::new(CsvRowFormatFactory);
    registry.register_decoding_format_factory::<RowDeserializer, _>(Arc::clone(&csv));
    registry.register_encoding_format_factory::<RowSerializer, _>(csv);
    Arc::new(registry)
}

fn config() -> Arc<dyn ReadableConfig + Send + Sync> {
    Arc::new(Configuration::new())
}

pub fn create_source(
    schema: TableDataType,
    options: BTreeMap<String, String>,
    primary_key: &[&str],
) -> Result<Box<dyn koral_table_factory::connector::source::DynamicTableSource>, ValidationException>
{
    create_source_in(registry(), schema, options, primary_key)
}

pub fn create_source_in(
    registry: Arc<FactoryRegistry>,
    schema: TableDataType,
    options: BTreeMap<String, String>,
    primary_key: &[&str],
) -> Result<Box<dyn koral_table_factory::connector::source::DynamicTableSource>, ValidationException>
{
    create_dynamic_table_source(
        None,
        ObjectIdentifier::of("default_catalog", "default_database", "t"),
        ResolvedCatalogTable::new(schema, options).with_primary_key(primary_key.iter().copied()),
        config(),
        registry,
        false,
    )
}

pub fn create_sink(
    schema: TableDataType,
    options: BTreeMap<String, String>,
    primary_key: &[&str],
) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
    create_sink_in(registry(), schema, options, primary_key)
}

pub fn create_sink_in(
    registry: Arc<FactoryRegistry>,
    schema: TableDataType,
    options: BTreeMap<String, String>,
    primary_key: &[&str],
) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
    create_dynamic_table_sink(
        None,
        ObjectIdentifier::of("default_catalog", "default_database", "t"),
        ResolvedCatalogTable::new(schema, options).with_primary_key(primary_key.iter().copied()),
        config(),
        registry,
        false,
    )
}

/// The full message chain of an error, outermost first.
pub fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(" <- ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

pub struct NoSinkContext;
impl DynamicTableSinkContext for NoSinkContext {
    fn is_bounded(&self) -> bool {
        false
    }
}

pub struct NoSourceContext;
impl DynamicTableSourceContext for NoSourceContext {}
impl koral_table_factory::connector::source::ScanContext for NoSourceContext {}

// ---- the stub format ----------------------------------------------------------------------

#[derive(Clone, Copy)]
pub enum StubMode {
    InsertOnly,
    All,
    Upsert,
}

pub fn kind_short(kind: RowKind) -> &'static str {
    match kind {
        RowKind::Insert => "+I",
        RowKind::UpdateBefore => "-U",
        RowKind::UpdateAfter => "+U",
        RowKind::Delete => "-D",
    }
}

pub fn kind_of(short: &str) -> Option<RowKind> {
    Some(match short {
        "+I" => RowKind::Insert,
        "-U" => RowKind::UpdateBefore,
        "+U" => RowKind::UpdateAfter,
        "-D" => RowKind::Delete,
        _ => return None,
    })
}

/// A row of string fields; `None` is null.
pub fn string_row(kind: RowKind, fields: &[Option<&str>]) -> GenericRowData {
    let mut row = GenericRowData::of_kind(kind, fields.len());
    for (position, field) in fields.iter().enumerate() {
        row.set_field(
            position,
            field.map(|s| Value::String(StringData::from_string(s))),
        );
    }
    row
}

pub fn row_text(row: &GenericRowData) -> String {
    let mut text = kind_short(row.row_kind()).to_owned();
    for field in row.fields() {
        text.push('|');
        match field {
            None => text.push_str("\\N"),
            Some(Value::String(s)) => text.push_str(s.as_str()),
            Some(other) => text.push_str(&format!("{other:?}")),
        }
    }
    text
}

pub struct StubCodec;

impl RowDataDeserializationSchema for StubCodec {
    fn deserialize(&self, message: Option<&[u8]>) -> Result<Option<GenericRowData>, SchemaError> {
        let Some(message) = message else {
            return Ok(None);
        };
        let text = std::str::from_utf8(message)?;
        let mut parts = text.split('|');
        let kind = kind_of(parts.next().unwrap_or_default())
            .ok_or_else(|| SchemaError::from("unknown row kind"))?;
        let fields: Vec<Option<&str>> = parts
            .map(|f| if f == "\\N" { None } else { Some(f) })
            .collect();
        Ok(Some(string_row(kind, &fields)))
    }
}

impl RowDataSerializationSchema for StubCodec {
    fn serialize(&self, row: &GenericRowData) -> Result<Vec<u8>, SchemaError> {
        if row.arity() > 0 && row.field(0) == Some(&Value::String(StringData::from_string("FAIL")))
        {
            return Err("stub serializer failure".into());
        }
        Ok(row_text(row).into_bytes())
    }
}

struct StubFormat {
    mode: StubMode,
}

impl StubFormat {
    fn changelog(&self) -> ChangelogMode {
        match self.mode {
            StubMode::InsertOnly => ChangelogMode::insert_only(),
            StubMode::All => ChangelogMode::all(),
            StubMode::Upsert => ChangelogMode::upsert(),
        }
    }
}

impl Format for StubFormat {
    fn changelog_mode(&self) -> ChangelogMode {
        self.changelog()
    }
}

impl DecodingFormat<RowDeserializer> for StubFormat {
    fn create_runtime_decoder(
        &self,
        _context: &dyn DynamicTableSourceContext,
        _physical_data_type: &TableDataType,
    ) -> RowDeserializer {
        Arc::new(StubCodec)
    }
}

impl EncodingFormat<RowSerializer> for StubFormat {
    fn create_runtime_encoder(
        &self,
        _context: &dyn DynamicTableSinkContext,
        _physical_data_type: &TableDataType,
    ) -> RowSerializer {
        Arc::new(StubCodec)
    }
}

pub struct StubFormatFactory {
    pub id: &'static str,
    pub mode: StubMode,
}

impl Factory for StubFormatFactory {
    fn factory_identifier(&self) -> &str {
        self.id
    }
    fn required_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
    fn optional_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
}

impl FormatFactory for StubFormatFactory {}

impl DecodingFormatFactory<RowDeserializer> for StubFormatFactory {
    fn create_decoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        _format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn DecodingFormat<RowDeserializer>>, ValidationException> {
        Ok(Arc::new(StubFormat { mode: self.mode }))
    }
}

impl EncodingFormatFactory<RowSerializer> for StubFormatFactory {
    fn create_encoding_format(
        &self,
        _context: &dyn DynamicTableFactoryContext,
        _format_options: &dyn ReadableConfig,
    ) -> Result<Arc<dyn EncodingFormat<RowSerializer>>, ValidationException> {
        Ok(Arc::new(StubFormat { mode: self.mode }))
    }
}

pub fn timestamp_type(unit: TimeUnit) -> DataType {
    DataType::Timestamp(unit, None)
}
