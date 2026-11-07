# Table factory interfaces

Ports the factory and format interfaces of Flink's `flink-table-common`
(`c48b1f1746dfd8d38858fd35468f5ab90797513d`). Dependencies are `koral-types` and
`koral-connector-api`; `arrow-schema` is a dev-dependency used to build test schemas.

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
| `connector::format` | `table.connector.format.{Format,DecodingFormat,EncodingFormat}` | Interfaces only |
| `registry` | `FactoryUtil` service-loader discovery | `FactoryRegistry`, an explicit registry; no global state. Entries keep the registered type name, for the factory class names Flink prints, and duplicates |

`FactoryUtil`, its helpers and the test fixtures (`FactoryMocks`, `TestDynamicTableFactory`,
`TestFormatFactory`) are not ported yet, so the pinned `FactoryUtilTest` cases are not mapped.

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
  checkpoint types, so a consumer reads the boundedness and downcasts to the concrete
  source with `as_any`; it cannot drive the source generically. This suits the composition
  root that builds the source and the factory that wraps it. A runtime that must drive any
  provider needs the source's own types, and gets them by adding the typed accessors then.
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
  the values of sensitive option keys.

## Not ported

Concrete formats; `ProjectableDecodingFormat`; `CatalogTable.fromProperties` and
`ResolvedCatalogTable.toProperties`; `DeserializationSchema`, `SerializationSchema` and the
`DeserializationFormatFactory` and `SerializationFormatFactory` subclasses; YAML and
configuration-file loading; rich-text descriptions; `ParallelismProvider`; readable and
writable metadata and the abilities interfaces; `TypeInformation`, `DataStructureConverter`
and `ProviderContext`; lookup, vector-search, input-format, output-format and
transformation providers; `ObjectPath` and `toObjectPath`; catalog, catalog-store,
module, model-provider and secret-store factories; `getEnrichmentOptions`; the batch
runtime-mode branch; Java serialization.
