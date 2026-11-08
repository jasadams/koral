# CSV format, read side

A port of the reading side of Flink's `flink-csv` (`org.apache.flink.formats.csv`, pinned at
`apache/flink` `c48b1f1746dfd8d38858fd35468f5ab90797513d`) together with the part of
`jackson-dataformat-csv` 2.22.2 (with `jackson-core` and `jackson-databind` 2.22.2, the version
`flink-shaded-jackson` 2.22.2-22.0 carries) that Flink reads CSV through. Flink's CSV code is
a thin layer over Jackson's tokenizer, so matching it means matching Jackson; the crate
ports the tokenizer, parser and `MappingIterator` and checks them against the real library.

The writer (`CsvBulkWriter`, `RowDataToCsvConverters`, `CsvRowDataSerializationSchema`, the
serialization options and the bulk writer factory) is not part of this slice: it needs the
`BulkWriter` contract of the file sink, which is not on the branch yet.

Dependencies: `koral-connector-api`, `koral-connector-files` (the stream-format interfaces) and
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
| `CsvFormatFactory` | `CsvFormatFactory`, `CsvDecodingFormat` (`factory.rs`) | Decoding side done; the encoding side waits for the writer slice |
| `CsvFileFormatFactory`, `CsvBulkDecodingFormat` | `CsvFileFormatFactory`, `CsvBulkDecodingFormat` (`factory.rs`) | Decoding side done (bulk format over `StreamFormatAdapter`, `ignore-first-line`, statistics); the encoding side waits for the writer slice |
| `CsvFormatStatisticsReportUtil` | `get_table_statistics` | Done; `TableStats` is an `Option<u64>` row count, `None` being `TableStats.UNKNOWN` |
| `AbstractCsvInputFormat`, `RowCsvInputFormat` | not ported | Deferred, see below |
| `CsvBulkWriter`, `RowDataToCsvConverters`, `CsvRowDataSerializationSchema` | not yet ported | The writer slice |

Jackson classes ported (`src/jackson/`): `CsvSchema` (+ `Builder`, `Column`), `CsvParser`
(the token state machine, all `CsvParser.Feature`s Flink or a Flink `CsvMapper` can set),
`CsvDecoder`, `CsvParserBootstrapper` (BOM and UTF-8/16/32 detection), `UTF8Reader`,
`UTF32Reader`, the `JsonNode` tree the parser is read into (`JsonNodeDeserializer`) and
`MappingIterator` with its resynchronisation after a failed row. The generator side, the
object mapper and POJO schema inference, value decorators and the `Reader`/`File`/`URL`
entry points are not ported; Flink uses none of them for reading. The schema builder has every
setting the parser reads, the any-property name included.

Java library behaviour the converters rely on is in `src/java_text.rs`: `Integer.parseInt` and
the other integral parsers, `Float.parseFloat`/`Double.parseDouble` (including hex floats),
`java.sql.Date.valueOf(..).toLocalDate()` (with the lenient roll-over and the Julian/Gregorian
cut-over of the legacy `Date`), `LocalTime.parse`, `LocalDateTime.parse` with the SQL timestamp
formats, and Jackson's base64 decoding; `java.math.BigDecimal(String)` is in
`koral-table-factory`.

## How the port is checked

Parity claims are backed by comparing with the real Java code on generated inputs; the
generators, the Java drivers and the results they produced are checked in under
`tests/fixtures/` so the comparison runs without a JVM.

| Fixture | Driver | Compared with | Cases |
|---|---|---|---|
| `jackson/tokenizer.txt` | `jackson/Run.java`, inputs from `jackson/gen_cases.py` | `jackson-dataformat-csv` 2.22.2 through `readerFor(JsonNode.class).with(schema).readValues(..)` exactly as `CsvReaderFormat` calls it: tokens, rows, errors with kind, line, column and message; byte-array and stream sources; streams that hand out 1, 2, 3, 5, 7 and many bytes per read; hand-written and seeded random inputs including malformed UTF-8 and UTF-16/32, wrapped documents, comment lines and any-property names | 9,066 |
| `flink/deserialization.txt` | `flink/DeserRun.java`, inputs from `flink/gen_deser_cases.py` | the real `CsvRowDataDeserializationSchema` of `flink-csv` 2.3.0: every type, every option, all dates of selected years around the 1582 cut-over, malformed numbers, times, timestamps and base64, with the whole exception chain (class and message) | 13,999 |
| `flink/unescape.txt` | `flink/UnescapeRun.java` | Apache Commons Text 1.13.0 `StringEscapeUtils.unescapeJava` | 4,032 |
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
| A failure while creating a runtime decoder (an unsupported type, a TIME precision above 3, an empty `quote-character` or `escape-character` given to the file factory, which does not validate) is a panic with Flink's message; an `IllegalArgumentException` from `unescapeJava` while validating the options is a `ValidationException` with its message | Flink throws unchecked exceptions that nothing in the ported code catches, except `FactoryUtil`, which wraps any failure of a factory into a `ValidationException`; the factory method returns that type |
| The logical type read from an Arrow table schema is limited: `TIME` and `TIMESTAMP` precisions are 0, 3, 6 or 9, there is no `CHAR(n)`, `FixedSizeBinary(n)` is `BINARY` without its length, only a millisecond `Duration` is an interval and a `DECIMAL` scale is not negative | An Arrow schema expresses a time or timestamp only through `arrow_schema::TimeUnit`, which has exactly the four variants `Second`, `Millisecond`, `Microsecond` and `Nanosecond`; Arrow has no fixed-length string; `LogicalType` carries neither a binary length nor a duration unit. The converters take the logical type, not the Arrow type, and are compared with Flink for TIME precisions 0, 1, 2, 3, 5, 6 and 9 and TIMESTAMP precisions 0, 1, 3 and 9 |
| `CsvFormatStatisticsReportUtil` reads local files with `std::fs` | Koral has only the local file system (a Koral decision, see `docs/flink-port.md`) |
| `RowCsvInputFormat`, `AbstractCsvInputFormat` and their tests (`RowCsvInputFormatTest`, `RowCsvInputFormatSplitTest`) are not ported | They implement Flink's legacy `FileInputFormat<Row>` over `Row` and `TypeInformation`; Koral has neither, and its file source reads through `StreamFormat`, which `CsvReaderFormat` implements |
| `TableCsvFormatITCase`, `CsvFilesystem*ITCase`, `CsvFileCompactionITCase`, `CsvFormatFilesystemStatisticsReportTest` and the statistics tests that build a table are not ported | They run SQL through the table environment and planner (projection, filter, partition and watermark push-down, `INSERT`), which Koral does not have yet |
| The Java-serialization cases of `CsvReaderFormatTest` and the serialization round trip in `CsvRowDataSerDeSchemaTest` are not ported | `InstantiationUtil` is Java object serialization; a Rust value is not shipped by serializing a closure |

## Tests

| Flink test | Rust |
|---|---|
| `CsvRowDataSerDeSchemaTest` (deserialization half: every type, customized properties, parse error, unsupported null, null row, incomplete row, more columns than expected, comments, invalid nesting and type, disabled quote character, type mismatch) | `tests/flink_ported.rs` |
| `CsvFormatFactoryTest` (decoding half: schema from options, disabled quote character, its exception, invalid character option, escaped field delimiter, invalid ignore-parse-errors, projection, trim spaces, empty string as null, trailing comma, trailing unmappable, fail on missing columns, schema equality with features, bulk format with features, `ignore-first-line` on and off) | `tests/flink_ported.rs` |
| `CsvReaderFormatTest` (`testCreatedMapperPassedToSchemaFunction`: a reader is created from the schema) and `DataStreamCsvITCase` (`testCsvReaderFormatFromSchema`, `testCsvReaderFormatMalformed`) over a file | `tests/flink_ported.rs` |
| `CsvFormatStatisticsReportTest` (row count of one and of two files, more lines than the sample, no files) | `tests/flink_ported.rs` |
| Flink has no test of the Jackson behaviour it relies on | the four differential suites above, `tests/deserialization_schema.rs`, `tests/unescape.rs`, `src/jackson/tests.rs` |
