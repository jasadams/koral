# CSV format

A port of Flink's `flink-csv` (`org.apache.flink.formats.csv`, pinned at
`apache/flink` `c48b1f1746dfd8d38858fd35468f5ab90797513d`) together with the part of
`jackson-dataformat-csv` 2.22.2 (with `jackson-core` and `jackson-databind` 2.22.2, the version
`flink-shaded-jackson` 2.22.2-22.0 carries) that Flink reads and writes CSV through. Flink's CSV
code is a thin layer over Jackson, so matching it means matching Jackson; the crate ports the
tokenizer, parser and `MappingIterator` for reading and the generator, encoder and UTF-8 writer
for writing, and checks them against the real library.

Dependencies: `koral-connector-api`, `koral-connector-files` (the stream-format interfaces and the
`BulkWriter` of the file sink) and
`koral-table-factory` (the row data types and the factory interfaces). Dev-dependencies:
`koral-types` and `arrow-schema` (the tests build table schemas), `tempfile`. No other external crate; in particular no CSV or
JSON crate.

## Flink classes

| Flink class | Rust | State |
|---|---|---|
| `CsvReaderFormat` | `CsvReaderFormat` (`reader_format.rs`), a `SimpleStreamFormat` | `forSchema` and `withIgnoreParseErrors` done; `forPojo` not ported (see deviations) |
| `CsvToRowDataConverters` | `CsvToRowDataConverters` (`converters.rs`) | Done |
| `CsvRowSchemaConverter` | `convert_row_type` | The `RowType` overload; the `RowTypeInfo` overload needs `TypeInformation`, which Koral does not have |
| `CsvRowDataDeserializationSchema` and its `Builder` | `CsvRowDataDeserializationSchema`, `CsvRowDataDeserializationSchemaBuilder` (`deserialization_schema.rs`) | Done, including `equals` over the explicitly set features |
| `CsvFormatOptions`, `CsvCommons` | `options` | Done, including the format-option validation and the `unescapeJava` of the field delimiter |
| `CsvFormatFactory` | `CsvFormatFactory`, `CsvDecodingFormat`, `CsvEncodingFormat` (`factory.rs`) | Done, both sides |
| `CsvFormatFactory` under the connector-neutral decoder and encoder types | `CsvRowFormatFactory` (`factory.rs`), with `RowDataDeserializationSchema` implemented for `CsvRowDataDeserializationSchema` and `RowDataSerializationSchema` for `CsvRowDataSerializationSchema` | Koral-only. A separate factory type that delegates to `CsvFormatFactory` and registers for `RowDeserializer`/`RowSerializer` (`koral-table-factory`), so a connector finds the format through the registry without depending on this crate and the typed registrations stay unambiguous. Same identifier, options, validation and formats; the schema reports no row for a null message |
| `CsvFileFormatFactory`, `CsvBulkDecodingFormat`, the encoding format | `CsvFileFormatFactory`, `CsvBulkDecodingFormat`, `CsvBulkEncodingFormat` (`factory.rs`) | Done, both sides (bulk format over `StreamFormatAdapter`, `ignore-first-line`, statistics; the bulk writer factory) |
| `CsvFormatStatisticsReportUtil` | `get_table_statistics` | Done; `TableStats` is an `Option<u64>` row count, `None` being `TableStats.UNKNOWN` |
| `AbstractCsvInputFormat`, `RowCsvInputFormat` | not ported | Deferred, see below |
| `RowDataToCsvConverters` | `create_row_converter` (`row_converters.rs`) | Done; the `JsonNode` tree it builds is `WriteNode` |
| `CsvRowDataSerializationSchema` and its `Builder` | `CsvRowDataSerializationSchema`, `CsvRowDataSerializationSchemaBuilder` (`serialization_schema.rs`) | Done, including `equals` |
| `CsvBulkWriter`, `CsvFileFormatFactory.createCsvBulkWriterFactory` | `CsvBulkWriter`, `CsvBulkWriterFactory` (`bulk_writer.rs`), a `BulkWriter` and `BulkWriterFactory` of the file sink | `forSchema` done; `forPojo` not ported (see deviations) |

Jackson classes ported (`src/jackson/`): `CsvSchema` (+ `Builder`, `Column`), `CsvParser`
(the token state machine, all `CsvParser.Feature`s Flink or a Flink `CsvMapper` can set),
`CsvDecoder`, `CsvParserBootstrapper` (BOM and UTF-8/16/32 detection), `UTF8Reader`,
`UTF32Reader`, the `JsonNode` tree the parser is read into (`JsonNodeDeserializer`) and
`MappingIterator` with its resynchronisation after a failed row. The schema builder has every
setting the parser reads, the any-property name included.

For writing, `CsvGenerator` and `CsvEncoder` (`src/jackson/generator.rs`) are ported for what
Flink drives: one root object per row whose fields are scalars or one-level arrays, written with
the default generator features (minimal quoting, no escaping of control characters, a line
terminator after every row), with the encoder's 4,000-character buffer and the 8,000-byte buffer
of `UTF8Writer` at their thresholds, because those decide when the stream receives bytes and so
what `getPos` and a size-based rolling policy see. The object mapper, POJO schema inference,
value decorators, the other generator features (`ALWAYS_QUOTE_*`, strict quoting, comments,
headers, `CharacterEscapes`), writing of nested objects, nested arrays and raw values, and the
`Reader`/`File`/`URL` entry points are not ported; Flink uses none of them.

Java library behaviour the converters rely on is in `src/java_text.rs`: `Integer.parseInt` and
the other integral parsers, `Float.parseFloat`/`Double.parseDouble` (including hex floats),
`java.sql.Date.valueOf(..).toLocalDate()` (with the lenient roll-over and the Julian/Gregorian
cut-over of the legacy `Date`), `LocalTime.parse`, `LocalDateTime.parse` with the SQL timestamp
formats, and Jackson's base64 decoding. For writing, `src/java_format.rs` has `Double.toString`
and `Float.toString`, the ISO local date and time formatters with `LocalDate.ofEpochDay`'s and
`LocalTime.ofNanoOfDay`'s range errors, the SQL timestamp formatters, `LocalDateTime.toString` and
Jackson's base64 encoding. `java.math.BigDecimal(String)`, `toString`, `toPlainString` and
`stripTrailingZeros` are in `koral-table-factory`.

## How the port is checked

Parity claims are backed by comparing with the real Java code on generated inputs; the
generators, the Java drivers and the results they produced are checked in under
`tests/fixtures/` so the comparison runs without a JVM.

| Fixture | Driver | Compared with | Cases |
|---|---|---|---|
| `jackson/tokenizer.txt` | `jackson/Run.java`, inputs from `jackson/gen_cases.py` | `jackson-dataformat-csv` 2.22.2 through `readerFor(JsonNode.class).with(schema).readValues(..)` exactly as `CsvReaderFormat` calls it: tokens, rows, errors with kind, line, column and message; byte-array and stream sources; streams that hand out 1, 2, 3, 5, 7 and many bytes per read; hand-written and seeded random inputs including malformed UTF-8 and UTF-16/32, wrapped documents, comment lines and any-property names | 9,066 |
| `flink/deserialization.txt` | `flink/DeserRun.java`, inputs from `flink/gen_deser_cases.py` | the real `CsvRowDataDeserializationSchema` of `flink-csv` 2.3.0: every type, every option, all dates of selected years around the 1582 cut-over, malformed numbers, times, timestamps and base64, with the whole exception chain (class and message) | 13,999 |
| `flink/unescape.txt` | `flink/UnescapeRun.java` | Apache Commons Text 1.13.0 `StringEscapeUtils.unescapeJava` | 4,032 |
| `flink/serialization.txt` | `flink/SerRun.java`, inputs from `flink/gen_ser_cases.py` | the real `CsvRowDataSerializationSchema.Builder` of `flink-csv` 2.3.0 (mode `S`) and the writer `CsvFileFormatFactory.createCsvBulkWriterFactory(..)` through `CsvBulkWriter` (mode `B`): every type and option, quoting edge cases, null literals, arrays, nested rows, rows of the wrong class or arity, unsupported types, a schema whose columns are not those of the row type, surrogate delimiters, strings and rows around the 4,000-character and 8,000-byte buffer boundaries, swept densely over the lengths where a buffer check decides what the stream has received. The result is the bytes, for the writer the stream position after every `addElement`, `flush` and `finish`, and for an error the whole exception chain | 19,009 |
| `flink/format.txt` | `flink/FormatRun.java`, inputs from `flink/gen_format_cases.py` | `Double.toString`, `Float.toString`, `DateTimeFormatter.ISO_LOCAL_DATE`/`ISO_LOCAL_TIME` over `LocalDate.ofEpochDay`/`LocalTime.ofNanoOfDay`, Flink's SQL timestamp formats over `TimestampData.toLocalDateTime`, `LocalDateTime.toString` and Jackson's `Base64Variants` encoding | about 34,000 |
| `../table-factory/tests/fixtures/decimal_strings.txt` | `BigDecimalStringRun.java` | `BigDecimal.toString`, `toPlainString` and `stripTrailingZeros` | 6,188 |
| `../table-factory/tests/fixtures/decimal.txt` | `DecimalRun.java`, inputs from `gen_decimal_cases.py` | `java.math.BigDecimal(String)` and Flink `DecimalData.fromBigDecimal` (value, precision and scale of the `DecimalData`, scale changes Java refuses) | 5,762 |
| `../table-factory/tests/fixtures/timestamp.txt` | `TimestampRun.java`, inputs from `gen_timestamp_cases.py` | `LocalDateTime.of` and Flink `TimestampData.fromLocalDateTime`, invalid fields included | 4,360 |

The Java is compiled and run on OpenJDK 25.0.3. The Flink classes are the released `flink-csv`
2.3.0, `flink-table-common` 2.3.0 and `flink-core` 2.3.0 jars; the pinned checkout itself was
not built.

## Differences from Flink

Every row has a reason that is Rust-forced or genuinely deferred.

| Difference | Reason |
|---|---|
| `forPojo` is not ported | It derives the schema from a Java class with `CsvMapper.schemaFor(Class)`, which reads the class's fields and annotations by reflection; Rust has no runtime reflection |
| `forSchema` takes a `CsvSchema`, the parser features and a converter from the parsed record, not a `CsvMapper` factory, a schema-generating function and a `TypeInformation` | A `CsvMapper` is Jackson's object mapper, which is not ported; the only mapper settings Flink's code ever applies to reading are the `CsvParser` features, which are `CsvParserFeatures`. `TypeInformation` does not exist in Koral (see the `connector-files` README); `getProducedType` is not ported with it |
| The parsed record is the `JsonNode` enum, which has only the kinds a CSV record produces (null, text, array, object) | Jackson's tree has numbers, booleans, binary and POJO nodes the CSV parser never creates |
| A Java `Throwable` is `JavaError`, a class name, a message and a cause chain; Flink's unchecked exceptions from the reader surface as `io::Error` | The `StreamFormatReader::read` contract returns `io::Result`, and the ported caller (`StreamFormatAdapter`, `do_with_cleanup_on_exception`) closes the stream on failure as Flink's `Utils.doWithCleanupOnException` does on any `Throwable`; Rust has no exception hierarchy to carry |
| A string that Java holds with a lone UTF-16 surrogate (invalid UTF-8 such as `ED A0 80` that Jackson accepts, or an error message that names a character by its first code unit) holds U+FFFD instead | A Rust `String` cannot contain a lone surrogate. The tokenizer and deserialization tests map the same units to U+FFFD in the expected messages and string values; the `unescapeJava` inputs contain none |
| The location text of an error from a stream source says `UNKNOWN` where Jackson prints the Java class name of the `InputStream` (for example `(org.apache.flink.api.common.io.InputStreamFSInputWrapper)`); line, column and message are Jackson's, and the text for a byte-array source (`CsvRowDataDeserializationSchema`) is Jackson's exactly, including the 500-byte truncation note, the escaping of control characters and the replacement of malformed UTF-8 (`decode_utf8_like_java` of `koral-connector-files`, compared with `new String(bytes, UTF_8)` on 18,722 byte sequences) | The class name of a Java object has no Rust counterpart |
| Jackson's row number after a CR LF inside a quoted field can be one too high; this port counts the pair once | Jackson counts the CR when it is the last character of the current text-buffer segment and then the LF again. The segment size is that of the thread-local recycled buffer, so it depends on what the thread parsed before: `tests/fixtures/jackson/RecyclerProbe.java` parses a quoted field of 199 characters followed by CR LF on a fresh thread (error reported on line 3) and after the same thread parsed one 200,000-character value (line 2), and a field of 65,535 characters the other way round (line 2, then 3). No fixed behaviour exists to port |
| `createRuntimeDecoder` takes the physical and the projected data type, not `int[][] projections` | `Projection` is not ported |
| A failure while creating a runtime decoder or encoder (an unsupported type, a TIME precision above 3, an empty `quote-character` or `escape-character` given to the file factory, which does not validate) is a panic with Flink's message; an `IllegalArgumentException` from `unescapeJava` while validating the options is a `ValidationException` with its message | Flink throws unchecked exceptions that nothing in the ported code catches, except `FactoryUtil`, which wraps any failure of a factory into a `ValidationException`; the factory method returns that type |
| The logical type read from an Arrow table schema is limited: `TIME` and `TIMESTAMP` precisions are 0, 3, 6 or 9, there is no `CHAR(n)`, `FixedSizeBinary(n)` is `BINARY` without its length, only a millisecond `Duration` is an interval and a `DECIMAL` scale is not negative | An Arrow schema expresses a time or timestamp only through `arrow_schema::TimeUnit`, which has exactly the four variants `Second`, `Millisecond`, `Microsecond` and `Nanosecond`; Arrow has no fixed-length string; `LogicalType` carries neither a binary length nor a duration unit. The converters take the logical type, not the Arrow type, and are compared with Flink for TIME precisions 0, 1, 2, 3, 5, 6 and 9 and TIMESTAMP precisions 0, 1, 3 and 9 |
| `CsvFormatStatisticsReportUtil` reads local files with `std::fs` | Koral has only the local file system (a Koral decision, see `docs/flink-port.md`) |
| `RowCsvInputFormat`, `AbstractCsvInputFormat` and their tests (`RowCsvInputFormatTest`, `RowCsvInputFormatSplitTest`) are not ported | They implement Flink's legacy `FileInputFormat<Row>` over `Row` and `TypeInformation`; Koral has neither, and its file source reads through `StreamFormat`, which `CsvReaderFormat` implements |
| `TableCsvFormatITCase`, `CsvFilesystem*ITCase`, `CsvFileCompactionITCase`, `CsvFormatFilesystemStatisticsReportTest` and the statistics tests that build a table are not ported | They run SQL through the table environment and planner (projection, filter, partition and watermark push-down, `INSERT`), which Koral does not have yet |
| The Java-serialization cases of `CsvReaderFormatTest` and the `InstantiationUtil` round trip of the schema in `CsvRowDataSerDeSchemaTest` are not ported | `InstantiationUtil` is Java object serialization; a Rust value is not shipped by serializing a closure. The schemas are `Clone`, `Send` and `Sync` |
| `CsvBulkWriter.forPojo` is not ported, and `CsvBulkWriterITCase` (which uses it, a `MiniCluster` and a `FileSink`) is ported as the same checks on a part file's writer: nothing reaches the file before `flush`, `finish` leaves the stream open, `closeForCommit` flushes and finishes | `forPojo` derives the schema from a Java class by reflection, which Rust does not have; the test environment needs the Flink runtime, which Koral does not have |
| `CsvBulkWriter.forSchema` takes the CSV schema, the row converter and the stream, not a `CsvMapper`, a `Converter` and its context | The mapper is Jackson's object mapper, not ported. The mapper settings the writer applies (the stream is not closed by the generator, no flush per value) are how the generator is built; the mapper `createCsvMapper` creates has `WRITE_BIGDECIMAL_AS_PLAIN` off, so the bulk writer writes a decimal in scientific notation, as Flink does |
| `BulkWriter.addElement` panics for an unchecked exception of the row converters (a value of the wrong class, an unsupported type, an out-of-range date); an `IOException` is returned, Jackson's `JsonGenerationException`, `JsonMappingException` and `CsvWriteException` included. The returned `io::Error` wraps the `JavaError`, whose `source()` is `getCause()`. `CsvBulkWriter::try_add_element` returns either as a `BulkWriteError` with the exception chain | The `BulkWriter` trait returns `io::Result` and no ported caller catches Flink's unchecked exceptions; the tests compare the chains through `try_add_element` |
| The `ClassCastException` of a value of the wrong class says `class X cannot be cast to class Y` with the Flink class names; the JVM adds module and class loader text | The JVM message is not reproducible. The wrapper `Fail to serialize at field: <name>.` and the exception class are compared; the message is not |
| `Could not serialize row '<row>'.` prints a `GenericArrayData` field as `org.apache.flink.table.data.GenericArrayData@0` | `GenericArrayData` has no `toString` and prints the identity hash of the object, which differs per run; all other fields print as `GenericRowData.toString` does |
| A column typed `INTEGER`, `DATE`, `TIME` or `INTERVAL YEAR TO MONTH` takes a `Value::Int`, `Value::Date` or `Value::Time` | These are all `Integer` in Flink's internal row; the Rust row has one variant for each, and the converters accept all three as Java accepts the one class |
| The writer's converters build a `WriteNode` (null, boolean, integer, long, float, double, decimal, text, binary, array) instead of Jackson's `JsonNode` tree, and the root object is the list of its fields | The generator only writes what the converters produce; the other node kinds cannot occur |
| `write-bigdecimal-in-scientific-notation` has the default `true`, but the serialization schema reads it with `getOptional`, which does not apply the default: unset, a decimal is written plainly, as the builder's own default (`false`) says | This is Flink's behaviour, ported as it is and covered by `serialization_without_the_notation_option_writes_a_plain_decimal`; it is listed so that nobody takes the declared default for the written format |

## Tests

| Flink test | Rust |
|---|---|
| `CsvRowDataSerDeSchemaTest` (deserialization half: every type, customized properties, parse error, unsupported null, null row, incomplete row, more columns than expected, comments, invalid nesting and type, disabled quote character, type mismatch) | `tests/flink_ported.rs` |
| `CsvRowDataSerDeSchemaTest` (serialization half: every type and the customized properties by writing the row that was read, serialization properties, nested types written and read back, type mismatch) | `tests/flink_ported.rs` |
| `CsvFormatFactoryTest` (encoding half: schema from options, disabled quote character and its exception, invalid character option, escaped field delimiter, invalid ignore-parse-errors, decimals with the scientific notation on and off) | `tests/flink_ported.rs` |
| `CsvBulkWriterITCase` (no data before the flush, the stream is not closed by `finish`) and the writer of `CsvFileFormatFactory` | `tests/flink_ported.rs` |
| `CsvFormatFactoryTest` (decoding half: schema from options, disabled quote character, its exception, invalid character option, escaped field delimiter, invalid ignore-parse-errors, projection, trim spaces, empty string as null, trailing comma, trailing unmappable, fail on missing columns, schema equality with features, bulk format with features, `ignore-first-line` on and off) | `tests/flink_ported.rs` |
| `CsvReaderFormatTest` (`testCreatedMapperPassedToSchemaFunction`: a reader is created from the schema) and `DataStreamCsvITCase` (`testCsvReaderFormatFromSchema`, `testCsvReaderFormatMalformed`) over a file | `tests/flink_ported.rs` |
| `CsvFormatStatisticsReportTest` (row count of one and of two files, more lines than the sample, no files) | `tests/flink_ported.rs` |
| The neutral factory against the typed one: every message of ten shapes under six option sets decodes to the same row or the same error text, the same rows encode to the same bytes, the options are the same, a null message is no row, a decoder type without a registration is found by neither name | `tests/row_schemas.rs` |
| Flink has no test of the Jackson behaviour it relies on | the differential suites above, `tests/deserialization_schema.rs`, `tests/serialization_schema.rs`, `tests/unescape.rs`, `src/java_format.rs`, `src/jackson/tests.rs` |
