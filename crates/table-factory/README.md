# Table factory interfaces

Ports the factory and format interfaces of Flink's `flink-table-common`
(`c48b1f1746dfd8d38858fd35468f5ab90797513d`). Dependencies are `koral-types`, `koral-connector-api` and `arrow-schema`
(a normal dependency since the logical types are derived from Arrow schemas).

| Module | Flink unit | State |
|---|---|---|
| `changelog` | `table.connector.ChangelogMode` | Done |
| `identifier` | `table.catalog.ObjectIdentifier`, `table.utils.EncodingUtils.escapeIdentifier` | Done except `toObjectPath`. The class has no string parser; `ObjectPath.fromString` and the planner's identifier parsing are not ported |
| `error` | `table.api.{ValidationException,TableException}` | Done |
| `catalog` | `table.catalog.{ResolvedCatalogTable,ResolvedSchema}` | Reduced to schema, primary key, partition keys and options |
| `options` | `ConfigOption<?>` in `Factory` option sets | `OptionHandle` type-erased view |
| `factories` | `table.factories.{Factory,FormatFactory,DynamicTableFactory,DynamicTableSourceFactory,DynamicTableSinkFactory,DecodingFormatFactory,EncodingFormatFactory}` | Done |
| `connector::source` | `table.connector.source.{DynamicTableSource,ScanTableSource,SourceProvider}` | Done, `SourceProvider` wraps a `Source` of `ChangeBatch` |
| `connector::sink` | `table.connector.sink.{DynamicTableSink,SinkV2Provider}` | Done, `SinkV2Provider` wraps a `Sink` |
| `connector::format` | `table.connector.format.{Format,DecodingFormat,EncodingFormat}`, and `flink-core`'s `DeserializationSchema<RowData>`/`SerializationSchema<RowData>` | Interfaces, plus the connector-neutral row schemas `RowDataDeserializationSchema` and `RowDataSerializationSchema` (additive, below) |
| `data` | `table.data.{RowData,GenericRowData,ArrayData,GenericArrayData,StringData,DecimalData,TimestampData}` | `GenericRowData` (with `RowKind`), `GenericArrayData`, `StringData` (ordered by UTF-16 code units), `DecimalData` (an `i128` unscaled value, numeric equality and order), `TimestampData` (`from_local_date_time` validates the fields like `LocalDateTime.of`) and the `Value` enum for a field. Row and array equality follow Java's boxed equality (`NaN` equals `NaN`, `+0.0` differs from `-0.0`); `Hash` agrees with it. Not covered, deferred until a format needs them: `BinaryRowData` and the binary data layouts, `MapData`, `RawValueData`, the `RowData`/`ArrayData` interfaces with typed getters |
| `logical_type` | `table.types.logical.{LogicalType,LogicalTypeRoot,RowType,ArrayType,DecimalType,TimeType,TimestampType,LocalZonedTimestampType}` | The type roots and parameters a record format reads, derived from an Arrow `DataType`/`Schema`; `summary_string` for messages. Not covered: the type-system operations, `MULTISET`, `RAW`, `STRUCTURED`, `DISTINCT`, `SYMBOL`, `VARIANT`, `TIMESTAMP WITH TIME ZONE` |
| `big_decimal` | `java.math.BigDecimal(String)`, `setScale(.., HALF_UP)`, `precision`, `toString`, `toPlainString`, `stripTrailingZeros`; `Character.digit` | What `DecimalData.fromBigDecimal` needs, with Java's messages |
| `factory_util` | `table.factories.FactoryUtil` (`createDynamicTableSource`/`Sink`, `discoverFactory`, `validateFactoryOptions`, `validateUnconsumedKeys`, `getFormatPrefix`, `stringifyOption`, `FactoryHelper`, `TableFactoryHelper`, `DefaultDynamicTableContext`, watermark options) and `table.watermark.WatermarkEmitStrategy` | Done for table sources, sinks and formats |
| `test_utils` (feature `test-utils`) | the `flink-table-common` test fixtures `FactoryMocks`, `TestDynamicTableFactory`, `TestFormatFactory` and the factories registered with them | Done, with a decoder and encoder type of their own |
| `registry` | `FactoryUtil` service-loader discovery | `FactoryRegistry`, an explicit registry; no global state. Entries keep the registered type name, for the factory class names Flink prints, and duplicates |

The pinned `FactoryUtilTest` cases are mapped in `tests/factory_util.rs`; The class has 40 tests; 23 are ported and 17 are skipped for catalogs, non-empty enrichment options, class loaders and model providers, each listed in the file header. `tests/factory_util_corpus.rs` embeds an 810-case stratified sample, plus regression rows for every built-in sensitive key and for control characters, of an audit that compared the pure helpers with the pinned Java on 22,500 generated inputs; that audit is not checked in and agreed on every case.

## Differences from Flink

- **Registry.** Java discovers factories with `ServiceLoader` over a class loader. A
  `FactoryRegistry` is built explicitly and carried on the factory context, where
  `DynamicTableFactory.Context.getClassLoader` was. It stores factories by kind in
  registration order; format factories are registered per decoder or encoder type `I`.
- **Option sets.** `Set<ConfigOption<?>>` is a `Vec<OptionRef>` in declaration order, so
  duplicate options are not collapsed as a Java `Set` would. `OptionRef` erases the value
  type and offers `key`, `fallback_keys`, `has_default_value`, `can_be_prefix_map` and
  `validate_value`; `validate_value` succeeds for an option that is not set, because
  presence is checked separately from the keys.
- **`instanceof`.** `as_scan_table_source`, `as_source_provider` and `as_sink_v2_provider`
  return the narrower view, `None` by default.
- **`SourceProvider` and `SinkV2Provider`.** Rows are `ChangeBatch`es instead of
  `RowData`. `<dyn SourceProvider>::of(source)` wraps a `Source<Record = ChangeBatch>`
  behind the object-safe `ErasedSource`; `as_any` recovers the concrete source.
  `<dyn SinkV2Provider>::of(sink)` wraps an `Arc<dyn Sink>`. The overloads with a
  parallelism belong to `ParallelismProvider` and are not ported. `Arc<T>` implements the
  parent provider traits, so a provider can be returned from `scan_runtime_provider` and
  `sink_runtime_provider`. `additional_metric_variables` returns a `BTreeMap`.
- **Consuming a `SourceProvider`.** `ErasedSource` erases the split and enumerator
  checkpoint types, so the generic view cannot drive the source. The **typed accessor** is the way
  back to them: `<dyn ErasedSource>::downcast::<S>(Arc<dyn ErasedSource>) -> Option<Arc<S>>` (through the hidden
  `ErasedSource::into_any_arc`) and `<dyn SourceProvider>::typed_source::<S>()` return the provider's own
  allocation as the concrete source type, so a runtime that drives the source with its split and checkpoint
  types holds the source the provider holds; a different type is `None`. `as_any` still gives `&S`. It is
  callable on the borrowed `&dyn SourceProvider` that `ScanRuntimeProvider::as_source_provider` returns. A sink
  needs no accessor: `Sink` has no generic parameter (its writer, writer states and committables are bytes), and
  `SinkV2Provider` already hands out `Arc<dyn Sink>`.
- **Connector-neutral row schemas.** Flink discovers a format by `DeserializationFormatFactory`, whose runtime
  decoder is `DeserializationSchema<RowData>`; this crate defines the byte-level equivalents, so a connector finds
  any format through the registry without depending on one: `RowDataDeserializationSchema::deserialize(Option<&[u8]>) ->
  Result<Option<GenericRowData>, SchemaError>` (`None` message: a message with no payload, such as a Kafka tombstone;
  `Ok(None)` result: Flink's `null`, no row) and `RowDataSerializationSchema::serialize(&GenericRowData) ->
  Result<Vec<u8>, SchemaError>`, with `SchemaError = Box<dyn Error + Send + Sync>`. `RowDeserializer` and `RowSerializer`
  are the `Arc<dyn …>` aliases a connector registers and discovers format factories for. The schemas keep a message to
  one row (the `Collector` overload, `open`, `getProducedType` and `isEndOfStream` are not ported). A schema serializes
  the row it is given and does not look at its `RowKind`, like Flink's insert-only formats; the connector asks the format
  for its `ChangelogMode` and does the changelog handling (an upsert tombstone, for one). This is an additive contract:
  existing typed registrations (`DecodingFormatFactory<CsvRowDataDeserializationSchema>`, for one) are unchanged.
- **`FactoryUtil`.** Messages say "factory registry" where Flink says "classpath"; the interface named in a message is the Koral trait path (for example `koral_table_factory::factories::DynamicTableSourceFactory`, and the decoding and encoding format factories without their type parameter). The "Ambiguous factory classes" lines are the Rust type names a factory was registered under; `std::any::type_name` is not a stable string, so those names are for diagnostics only and must not be parsed. A factory registered as both a source and a sink factory is one table factory when the connector hint is built. Java's `Set`s are iterated in declaration order, so when several options fail to parse the first in declaration order is reported (the watermark options are checked in a fixed order). Sorting follows Java's `String` order, by UTF-16 code unit. `createDynamicTableSource` and `createDynamicTableSink` take the registry and a shared configuration in place of the class loader and drop the enrichment options and the enrichment merge of forwarded options (`forwardOptions` is declared but not applied); a factory that panics is not caught, only a returned error is wrapped. A format factory is looked up by its interface and runtime type `I`, in place of Flink's factory class. The options for the model provider, connection, parallelism, SQL gateway and workflow scheduler, and the catalog, module and model helpers, are not ported.
- **Connector hint.** The "does neither implement" branch of the connector hint is kept for fidelity but cannot be reached: the registry holds only source and sink factories, so a discovered table factory is always one of the two.
- **Fixtures.** The mock sources and sinks, whose methods return null in Flink, return fixed values; the source-only, sink-only and conflicting factories return a `ValidationException` where Flink returns null or throws `UnsupportedOperationException`; the test format rejects a non-empty readable-metadata map.
- **Invalid enum values.** A value that is not one of an enum option's names fails with the same outer message as in Flink (`Invalid value for option '...'.`), but the cause lists the configured names (for example `[on-event, on-periodic]` for the watermark strategy, where Java's cause says `[ON_EVENT, ON_PERIODIC]` and names the enum class) and a Rust type path.
- **Registering factories.** `register_*` take the concrete factory type, so a factory behind `Arc<dyn Factory>` cannot be registered: the registry records the concrete type name at registration, and discovery needs no more than the typed trait objects it stores.
- **Exceptions.** Factory creation methods return `Result<_, ValidationException>`
  because `FactoryUtil` catches and wraps their failures. `ObjectIdentifier::of` with a
  catalog or database named `<UNKNOWN>`, and `ChangelogModeBuilder::build` with no kind,
  are uncaught `IllegalArgumentException`s in Flink and panic with its messages.
  `as_serializable_string` returns the `TableException` text as an error because
  callers handle anonymous identifiers.
- **Names.** `ChangelogMode.upsert(boolean)` is `upsert_with_key_only_deletes`, and
  `ChangelogMode.Builder` is `ChangelogModeBuilder`.
  `DynamicTableFactory.Context` is `DynamicTableFactoryContext`; `DynamicTableSource.Context`
  and `DynamicTableSink.Context` are `DynamicTableSourceContext` and
  `DynamicTableSinkContext`; `ScanTableSource.ScanContext` is `ScanContext`.
- **`ObjectIdentifier`.** `ofAnonymous` is package-private in Flink and public here,
  because the planner and its tests are in other crates; `UNKNOWN` is public.
  `as_serializable_string` returns the `TableException` text as an error, and `Display`
  (`toString`) falls back to the object name for an anonymous identifier, which is the
  caller-side handling Flink does with an explicit anonymous check.
- **Traits.** `Factory` and the other interfaces require `Send + Sync`, which Java does
  not state. `ChangelogModeBuilder` derives `Default` and `build` consumes it, so a built
  mode cannot be changed through its builder (Java's builder shares its set with the
  built mode). `ChangelogMode`'s derived `Hash` is not Java's `hashCode`.
- **`ResolvedCatalogTable`.** The schema is the physical row (`koral_types::BoundSchema`),
  and key columns are not checked against it; `primary_key_indexes` gives `-1` for a
  missing column as `List.indexOf` does. Options are an ordered map, and `Debug` hides
  the values of sensitive option keys; `ChangelogModeBuilder` derives `Default`. `Format`, `DynamicTableSource` and `DynamicTableSink` have `Any` as a supertrait so a consumer can downcast to the concrete type.

## Not ported

Concrete formats; `ProjectableDecodingFormat`; `CatalogTable.fromProperties` and
`ResolvedCatalogTable.toProperties`; the full `DeserializationSchema` and `SerializationSchema` (the byte-level row schemas above stand in
for the `RowData` ones) and the
`DeserializationFormatFactory` and `SerializationFormatFactory` subclasses; YAML and
configuration-file loading; rich-text descriptions; `ParallelismProvider`; readable and
writable metadata and the abilities interfaces; `TypeInformation`, `DataStructureConverter`
and `ProviderContext`; lookup, vector-search, input-format, output-format and
transformation providers; `ObjectPath` and `toObjectPath`; catalog, catalog-store,
module, model-provider and secret-store factories; `getEnrichmentOptions`; the batch
runtime-mode branch; Java serialization.
