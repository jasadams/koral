//! The CSV format under the connector-neutral decoder and encoder types
//! (`RowDataDeserializationSchema`, `RowDataSerializationSchema`): the neutral factory must give
//! exactly what the typed factory gives, byte for byte and message for message.

use arrow_schema::{DataType, Field, Schema};
use koral_connector_api::RowKind;
use koral_connector_api::config::Configuration;
use koral_format_csv::{
    CsvFormatFactory, CsvRowDataDeserializationSchema, CsvRowDataSerializationSchema,
    CsvRowFormatFactory,
};
use koral_table_factory::connector::format::{
    RowDataDeserializationSchema, RowDeserializer, RowSerializer,
};
use koral_table_factory::connector::sink::DynamicTableSinkContext;
use koral_table_factory::connector::source::DynamicTableSourceContext;
use koral_table_factory::data::{DecimalData, GenericRowData, StringData, Value};
use koral_table_factory::factories::{DecodingFormatFactory, EncodingFormatFactory, Factory};
use koral_table_factory::factory_util::{DefaultDynamicTableContext, discover_factory};
use koral_table_factory::{
    DataType as TableDataType, FactoryRegistry, ObjectIdentifier, ResolvedCatalogTable,
};
use koral_types::{BoundSchema, FieldId};
use std::sync::Arc;

fn physical() -> TableDataType {
    Arc::new(
        BoundSchema::new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Decimal128(5, 2), true),
            ])),
            vec![FieldId(1), FieldId(2), FieldId(3)],
        )
        .unwrap(),
    )
}

fn context() -> DefaultDynamicTableContext {
    DefaultDynamicTableContext::new(
        ObjectIdentifier::of("default", "default", "t"),
        ResolvedCatalogTable::new(physical(), Default::default()),
        Arc::new(Configuration::new()),
        Arc::new(FactoryRegistry::new()),
        false,
    )
}

struct Source;
impl DynamicTableSourceContext for Source {}
struct Sink;
impl DynamicTableSinkContext for Sink {
    fn is_bounded(&self) -> bool {
        false
    }
}

fn config(pairs: &[(&str, &str)]) -> Configuration {
    Configuration::from_map(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
    )
}

const OPTION_SETS: &[&[(&str, &str)]] = &[
    &[],
    &[("field-delimiter", ";")],
    &[
        ("field-delimiter", ";"),
        ("null-literal", "NULL"),
        ("quote-character", "'"),
    ],
    &[("ignore-parse-errors", "true")],
    &[
        ("disable-quote-character", "true"),
        ("escape-character", "\\"),
    ],
    &[("allow-comments", "true"), ("trim-spaces", "true")],
];

const MESSAGES: &[&str] = &[
    "1,x,1.50",
    "1;x;1.50",
    "1;'x;y';NULL",
    "-2147483648,\"q,\"\"uote\",-999.99",
    "",
    "1,x",
    "1,x,1.50,extra",
    "notanumber,x,1.50",
    "# comment\n1,x,1.50",
    " 1 , x ,1.50",
];

fn typed_decoder(options: &Configuration) -> Option<CsvRowDataDeserializationSchema> {
    let format = DecodingFormatFactory::<CsvRowDataDeserializationSchema>::create_decoding_format(
        &CsvFormatFactory,
        &context(),
        options,
    )
    .ok()?;
    Some(format.create_runtime_decoder(&Source, &physical()))
}

fn neutral_decoder(options: &Configuration) -> Option<RowDeserializer> {
    let format = DecodingFormatFactory::<RowDeserializer>::create_decoding_format(
        &CsvRowFormatFactory,
        &context(),
        options,
    )
    .ok()?;
    Some(format.create_runtime_decoder(&Source, &physical()))
}

#[test]
fn both_decoders_read_every_message_alike() {
    let mut compared = 0;
    for pairs in OPTION_SETS {
        let options = config(pairs);
        let (typed, neutral) = (typed_decoder(&options), neutral_decoder(&options));
        assert_eq!(typed.is_some(), neutral.is_some(), "{pairs:?}");
        let (Some(typed), Some(neutral)) = (typed, neutral) else {
            continue;
        };
        for message in MESSAGES {
            let typed = typed.deserialize(Some(message.as_bytes()));
            let neutral =
                RowDataDeserializationSchema::deserialize(&*neutral, Some(message.as_bytes()));
            match (typed, neutral) {
                (Ok(a), Ok(b)) => assert_eq!(a, b, "{pairs:?} {message:?}"),
                (Err(a), Err(b)) => {
                    assert_eq!(a.to_string(), b.to_string(), "{pairs:?} {message:?}")
                }
                (a, b) => panic!("{pairs:?} {message:?}: {a:?} against {b:?}"),
            }
            compared += 1;
        }
        // A message with no payload is no row, in both.
        assert_eq!(neutral.deserialize(None).unwrap(), None);
    }
    assert!(compared >= 50, "{compared}");
}

fn row(a: Option<i32>, b: Option<&str>, c: Option<i128>) -> GenericRowData {
    let mut row = GenericRowData::of_kind(RowKind::Insert, 3);
    row.set_field(0, a.map(Value::Int));
    row.set_field(1, b.map(|s| Value::String(StringData::from_string(s))));
    row.set_field(
        2,
        c.map(|u| Value::Decimal(DecimalData::from_unscaled(u, 5, 2).unwrap())),
    );
    row
}

#[test]
fn both_encoders_write_every_row_alike() {
    let rows = [
        row(Some(1), Some("x"), Some(150)),
        row(None, None, None),
        row(Some(-7), Some("a,b\"c\nd"), Some(-99999)),
        row(Some(0), Some(""), Some(0)),
    ];
    for pairs in OPTION_SETS.iter().filter(|p| {
        p.iter().all(|(k, _)| {
            !k.starts_with("ignore") && !k.starts_with("allow") && !k.starts_with("trim")
        })
    }) {
        let options = config(pairs);
        let typed = EncodingFormatFactory::<CsvRowDataSerializationSchema>::create_encoding_format(
            &CsvFormatFactory,
            &context(),
            &options,
        );
        let neutral = EncodingFormatFactory::<RowSerializer>::create_encoding_format(
            &CsvRowFormatFactory,
            &context(),
            &options,
        );
        assert_eq!(typed.is_ok(), neutral.is_ok(), "{pairs:?}");
        let (Ok(typed), Ok(neutral)) = (typed, neutral) else {
            continue;
        };
        assert_eq!(typed.changelog_mode(), neutral.changelog_mode());
        let typed = typed.create_runtime_encoder(&Sink, &physical());
        let neutral = neutral.create_runtime_encoder(&Sink, &physical());
        for row in &rows {
            assert_eq!(
                typed.serialize(row).unwrap(),
                neutral.serialize(row).unwrap(),
                "{pairs:?}"
            );
        }
    }
}

#[test]
fn the_format_does_not_look_at_the_row_kind_so_the_connector_must() {
    let neutral = EncodingFormatFactory::<RowSerializer>::create_encoding_format(
        &CsvRowFormatFactory,
        &context(),
        &config(&[]),
    )
    .unwrap();
    assert!(neutral.changelog_mode().contains_only(RowKind::Insert));
    let encoder = neutral.create_runtime_encoder(&Sink, &physical());
    let mut delete = row(Some(1), Some("x"), Some(150));
    delete.set_row_kind(RowKind::Delete);
    assert_eq!(
        encoder.serialize(&delete).unwrap(),
        encoder
            .serialize(&row(Some(1), Some("x"), Some(150)))
            .unwrap()
    );
}

#[test]
fn the_neutral_factory_is_the_typed_factory_with_another_decoder_type() {
    assert_eq!(
        CsvRowFormatFactory.factory_identifier(),
        CsvFormatFactory.factory_identifier()
    );
    let keys = |f: &dyn Factory| {
        let mut keys: Vec<String> = f
            .required_options()
            .into_iter()
            .chain(f.optional_options())
            .map(|o| o.key().to_owned())
            .collect();
        keys.sort();
        keys
    };
    assert_eq!(keys(&CsvRowFormatFactory), keys(&CsvFormatFactory));
    // An invalid option is refused with the same message.
    let bad = config(&[("field-delimiter", "ab")]);
    let typed = DecodingFormatFactory::<CsvRowDataDeserializationSchema>::create_decoding_format(
        &CsvFormatFactory,
        &context(),
        &bad,
    )
    .err()
    .unwrap();
    let neutral = DecodingFormatFactory::<RowDeserializer>::create_decoding_format(
        &CsvRowFormatFactory,
        &context(),
        &bad,
    )
    .err()
    .unwrap();
    assert_eq!(typed.to_string(), neutral.to_string());
}

#[test]
fn a_registration_for_one_decoder_type_is_not_found_for_another() {
    let mut registry = FactoryRegistry::new();
    registry.register_decoding_format_factory::<RowDeserializer, _>(Arc::new(CsvRowFormatFactory));
    registry.register_encoding_format_factory::<RowSerializer, _>(Arc::new(CsvRowFormatFactory));
    assert!(
        discover_factory::<dyn DecodingFormatFactory<RowDeserializer>>(&registry, "csv").is_ok()
    );
    assert!(discover_factory::<dyn EncodingFormatFactory<RowSerializer>>(&registry, "csv").is_ok());
    // The typed decoder type has no registration here: a clean error naming the identifier.
    let missing = discover_factory::<dyn DecodingFormatFactory<CsvRowDataDeserializationSchema>>(
        &registry, "csv",
    )
    .err()
    .unwrap()
    .to_string();
    assert!(
        missing.contains(
            "Could not find any factories that implement 'koral_table_factory::factories::DecodingFormatFactory'"
        ),
        "{missing}"
    );
    // An identifier nobody registered fails the same way.
    let unknown = discover_factory::<dyn DecodingFormatFactory<RowDeserializer>>(&registry, "json")
        .err()
        .unwrap()
        .to_string();
    assert!(
        unknown.contains("Could not find any factory for identifier 'json'"),
        "{unknown}"
    );
}
