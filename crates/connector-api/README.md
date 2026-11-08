# Connector contracts

Shared Flink-shaped contracts used by `koral-runtime`, `koral-table-factory` and connector implementations.

| Module | Flink unit | State |
|---|---|---|
| `config` | `flink-core` `configuration.{StructuredOptionsSplitter,ConfigOption,ConfigOptions,FallbackKey,Configuration,DelegatingConfiguration,ReadableConfig,ConfigurationUtils,GlobalConfiguration}` and `util.TimeUtils`; `flink-core-api` `configuration.MemorySize` | Done for the string-backed configuration model and the listed helpers; YAML/config-file loading, binary `IOReadableWritable` serialization, `byte[]` storage, `Properties`, file-writable/YAML output, rich-text descriptions and fallback logging are deferred |
| `io` | `core.io.{InputStatus,SimpleVersionedSerializer,SimpleVersionedSerialization}` | Done |
| `data` | `core.memory.{DataOutputSerializer,DataInputDeserializer}`, `types.StringValue` (`writeString`, `readString`), `util.StringUtils` (`writeNullableString`, `readNullableString`) | Done for the in-memory serializers and the `DataOutput` layout |
| `fs` | `core.fs.{Path,FileStatus,LocatedFileStatus,BlockLocation,FSDataInputStream,FSDataOutputStream,FileSystem,FileSystemFactory,FileSystemKind,RecoverableWriter,RecoverableFsDataOutputStream}`, `core.fs.local.*`, and the part of `java.net.URI` that `Path` uses | Done for the read side and the write side of the local file system: `create`, `delete`, `mkdirs`, `rename` and the recoverable writer; see below |
| `eventtime` | `api.common.eventtime.*` | Done |
| `sink` | `api.connector.sink2.*` | Done, with `SinkWriter.Context` and the processing time service of `WriterInitContext`; see below |
| `processing_time` | `api.common.operators.ProcessingTimeService` | Done; the runtime's `ProcessingTimeService` extends it |
| `source` | `api.connector.source.*` | Done |
| `types` | `types.RowKind` | Done |
| `util::clock` | `util.clock.{Clock,SystemClock}` | Done |

## Source reader context

`SourceReaderContext::configuration` is Flink's `getConfiguration`: the configuration of the
task the reader runs in. `metricGroup`, `getUserCodeClassLoader` and `getJobInfo` remain
absent.

## Data serializers

`DataOutputSerializer` and `DataInputDeserializer` write and read the layout of Flink's
`DataOutput`: big-endian primitives, `writeUTF` (modified UTF-8 behind an unsigned 16-bit
length, failing beyond 65535 bytes), `StringValue` strings (the length plus one and every UTF-16
code unit as a variable-length integer) and the nullable-string form built on them. The bytes
are compared in `tests/data.rs` with the output of the JDK's `DataOutputStream.writeUTF` and an
independent copy of `StringValue.writeString`; 1,432 byte streams (odd, non-canonical and
overflowing lengths) run through `StringValue.readString` give the same strings, null and
errors, with a negative length reported as `InvalidData` for Java's
`StringIndexOutOfBoundsException` (streams that declare more than 50 million units are left out: Java allocates the array before it reads the units, so its result there is an `OutOfMemoryError` or an end of file depending on the heap size, and a Rust read fails with end of file once the input is exhausted); 1,209 payloads (valid, truncated and malformed)
run through the logic of `DataInputDeserializer.readString` on OpenJDK 25 give the expected
strings and the exact `malformed input around byte N` messages. A Rust `String` cannot hold an unpaired
surrogate, so reading one fails with `InvalidData` where Java returns it. Flink's streaming
`DataOutputView` and `DataInputView` interfaces are not ported; nothing reads a stream.

## File systems

`Path` and `Uri` port `core.fs.Path` over the hierarchical subset of `java.net.URI` that it
uses: the five-argument constructor with its parser and error messages, `normalize` and
`resolve`. `tests/fs_path_corpus.rs` compares 2,218 inputs (1,846 strings and 372 parent/child pairs,
valid and invalid, with multi-byte characters and spaces) with the unmodified `Path` running on
OpenJDK 25's `URI`: schemes, authorities, user info, hosts, ports, `toString`, name, parent,
depth, absoluteness and every error message agree (a `NullPointerException` row is compared by
its class, since the JDK's helpful message names the Java variable). JDK 25 prints the input of
a `URISyntaxException` without leading and trailing spaces and with each run of spaces
collapsed to one; the error text does the same. `Uri::new` is `new URI(scheme, authority, path, null, null)` with its failures (for
example a relative path under a scheme), returning `PathError`, and `to_uri_string` is the text
Java's `toString` returns: the text parsed, or, when `normalize` changed the path, the text
rebuilt from the components (a server authority as user info, host and non-empty port). Where Java builds an opaque URI (a scheme containing a colon, or a path
that reads as `scheme:rest`) the construction fails, because a `Uri` always has a path. A parent with an authority and
no path (`s3://bucket`) resolves a relative child to an absolute path, as `URI.resolve` does.
`tests/fs_path.rs` is `PathTest`. A `Path` stores the decoded scheme, authority and path.
Opaque URIs cannot be represented, so `Path::from_parts` (the three-argument constructor, the
only one that can reach one: a scheme containing a colon, or a path that reads as
`scheme:rest`) fails where Java builds a `Path`; in Java `toString`, `toUri`, `hashCode` and
`equals` work on that `Path` and `getName`, `getParent`, `depth` and `isAbsolute` throw a
`NullPointerException`. Query and fragment do not exist for a `Path` and are not modelled. A scheme containing `?` or `#`
(from `Path::from_parts`, or the text before the first colon of a path string) makes Java's URI
parse one: the other getters agree, `to_uri_string` leaves it out of the text rebuilt after
normalization, and a join with such a parent can differ. `Path`'s constructors
return `PathError`, the `IllegalArgumentException` of Java, instead of panicking.
`Path::from_local_file` is `fromLocalFile` over `File.toURI`: repeated slashes collapse, a
trailing slash is dropped, a relative path is resolved against the working directory without
touching `.` and `..`, and the path of an existing directory ends with a slash.

`FileSystem` is the read side of Flink's class: `get_working_directory`, `get_home_directory`,
`get_uri`, `get_file_status`, `get_file_block_locations`, `open`, `open_with_buffer_size`,
`list_status`, `exists`, `is_distributed_fs`, `get_kind` and `get_default_block_size`. A missing file is
`ErrorKind::NotFound`, Java's `FileNotFoundException`; `list_status` returns `None` where Java
returns `null`. `FileSystem::get` resolves a URI: a path without a scheme is read as a local
path, a `file` URI with an authority is refused with Flink's hint, and the file systems are
looked up by scheme and authority in a cache filled from the registered `FileSystemFactory`s.
The `file` scheme is registered; `register_factory` and `unregister_factory` add others (the
replacement for the plugin loading of `FileSystem.initialize`). A scheme without a
registered factory fails with Flink's message: the plugin-listing message for `wasb`, `wasbs`,
`abfs`, `abfss`, `oss`, `s3`, `s3a`, `s3p` and `gs`, and the not-directly-supported message
for any other. `LocalFileSystem` and its
status, block location and input stream follow the Java classes; a local file is one block at
offset zero without hosts, opening a directory fails with `NotFound` and `(Is a directory)` as
`FileInputStream` does, and a modification time before 1970 is negative.

The write side of `FileSystem` is `create`, `delete`, `mkdirs`, `rename` and
`create_recoverable_writer`, which `LocalFileSystem` implements as Flink's does: `create` refuses
an existing file for `WriteMode::NoOverwrite` (`ErrorKind::AlreadyExists`) and makes the missing
parent directories, `delete` removes a directory only when it is empty or `recursive` is true and
reports `false` where a file or directory could not be removed, `mkdirs` fails with
`AlreadyExists` where a path component is a file, and `rename` replaces an existing target as
`Files.move(REPLACE_EXISTING)` does, making the destination's parents, and returns `false`
where the move fails for a missing source, no permission or a non-empty target directory. The
default `create_recoverable_writer` fails with `ErrorKind::Unsupported` and Flink's message,
`This file system does not support recoverable writers.`.

`RecoverableWriter`, `RecoverableFsDataOutputStream` and its committer (`RecoverableCommitter`:
the name `Committer` is the sink contract's) are Flink's interfaces with `ResumeRecoverable`,
`CommitRecoverable` and their serializers. A recoverable is an `Arc<dyn …>` that a writer
recognises with `as_any` (Java's `instanceof` and cast) and compares with `equals`; a recoverable
of another writer panics where Java throws `IllegalArgumentException`. `close` and
`close_for_commit` take the stream by value, so a write after either does not compile where Java
throws an `IOException` (`testExceptionWritingAfterCloseForCommit` is not ported for that
reason). `LocalRecoverableWriter` is the local implementation, over the injectable
`LocalFileOperations` (the `java.io.File` and `java.nio` calls under `LocalFileSystem`, with
`StdFileSystem` over `std::fs`); a test replaces the trait to fail one operation. The writer and
its serializer (`LocalRecoverableSerializer`, Flink's layout) keep their own `std::path` methods,
which `koral-runtime` calls for the checkpoint metadata file, and implement the traits on top of
them, converting the `Path`. `tests/fs_write.rs` is Flink's `AbstractRecoverableWriterTest`
(through `LocalFileSystemRecoverableWriterTest`) and the write cases of `LocalFileSystemTest`;
`tests/local_recoverable_writer.rs` and `tests/file_operations.rs` are the tests of the local
writer and its operations, with their fault-injection doubles.

`LocalFileOperations::rename_no_replace` never replaces an existing destination (a hard link,
then the removal of the source), where Flink's `LocalCommitter` calls `Files.move(ATOMIC_MOVE)`,
which on Linux replaces an existing target: the local committer refuses an existing target
instead of overwriting a published file.

Not ported from `core.fs`: `FileSystem.initialize` and the plugin manager, the
`fs.default-scheme` option, the Hadoop fallback and the loading of those plugins, `FileSystemSafetyNet`, the
limited-connections wrapper, entropy injection, `ByteBufferReadable` (`read(ByteBuffer)` and the
positional read), `InputStream.available` and `skip`, the deprecated `IOReadableWritable` form
of `Path`, the Windows branch of `LocalFileSystem` (the `Path` logic for drives is ported),
`createRecoverableWriter(Map)` and the `initOutPath` methods. `FSDataInputStream` is `Read` plus
`seek` and `get_pos`; a read of zero bytes is Java's `-1`. The
user name in the `FileNotFoundException` text comes from `USER` or `LOGNAME`.

`koral-runtime`'s checkpoint storage still calls `LocalFileOperations` with `std::path` paths
(it re-exports it as `core::fs::LocalFileSystem`), not `FileSystem` with `Path`, and the
runtime's `SnapshotPath` is not on `Path`. The two layers are Flink's `FileSystem` and the
operations under `LocalFileSystem`; rebuilding the checkpoint storage over `FileSystem` is the
first named next step in `docs/flink-port.md`.

## Sink writer context and processing time

`SinkWriter::write` takes Flink's `SinkWriter.Context` (`SinkWriterContext`: `current_watermark`,
`timestamp`), and `Sink::create_writer` takes the `ProcessingTimeService` of
`WriterInitContext.getProcessingTimeService`. The service (`current processing time`, one-shot
`register_timer`, `ProcessingTimeCallback`, `TimerHandle`) is the `flink-core` interface;
`koral-runtime`'s service extends it with the clock, the periodic schedules and `quiesce`, as in
Flink. It is single-threaded, like the mailbox it belongs to: it is shared with `Rc`, so it is
an argument of `create_writer` and not a field of `WriterInit`, and a `SinkWriter` is no longer
`Send`.

## Config utilities

`StructuredOptionsSplitter` keeps Flink's quote-aware splitting and single-quote escaping, including the illegal-quoting position and unclosed-quote errors. It uses Java's `String.trim` and `Character.isWhitespace` rules, so NUL, the U+001C..U+001F separators, non-breaking spaces and Unicode spaces behave as in Flink. Illegal positions are Java UTF-16 code-unit indexes, so an astral character counts twice.

`TimeUtils` parses the labelled duration units, milliseconds by default, and falls back to the full case-insensitive Java `Duration.parse` grammar: `[-+]?P(?:[-+]?[0-9]+D)?(?:T(?:[-+]?[0-9]+H)?(?:[-+]?[0-9]+M)?(?:[-+]?[0-9]+(?:[.,][0-9]{0,9})?S)?)?` with at least one component. A bare upper-case `T` is rejected, but Java's case-sensitive comparison accepts a lone lower-case `t` after a date component (`P1Dt` is valid; `P1DT` is not). Negative results return Flink's `negative duration is not supported` message. Unit and overflow messages match Flink's text exactly, including the precedence of an invalid unit over numeric overflow.

`MemorySize` parses byte/kibi/mebi/gibi/tebi sizes, supports a default unit, conversions, comparisons, Flink's exact `Display` and human-readable output, `ofMebiBytes`, and checked arithmetic. Parsing returns `ConfigError`; arithmetic panics with Flink's exception messages because no ported caller catches those failures. `multiply` computes the exact decimal product of `BigDecimal.valueOf` and truncates like `longValue`; non-finite multipliers use the Java 17 `BigDecimal` text.

## Configuration model

`ConfigOption`/`ConfigOptions` provide the typed builders, defaults, fallback keys and deprecated keys, in Flink's fallback-first order. `Configuration` stores canonical strings with an origin kind and the Java `toString` text of the original object, so typed set/get round-trips follow Flink's conversion rules; `get` returns `Result<Option<T>>`, `get_optional` omits the option default, `get_with_override_default` ignores it, and `set` returns a `Result`. `get_value` and the parse-error wrapper show the Java text of the value (`PT3H`, `[a, b]`, `{k=v}`). Prefix-map keys (`<map-key>.<entry>`) are used only when the exact map key is absent, and setting a map removes its prefix keys.

Lists and maps use the legacy `;` and `key:value,key:value` syntax. `set` quotes empty and edge-whitespace elements and map values containing `:`, quotes or edge whitespace, reads the result back (including each map in a list of maps), and returns an error whenever it differs: typically map keys that are empty, contain `,` or `:`, start with a quote or have edge whitespace, and map values containing `,`. U+00A0 and U+0085 are not edge whitespace for the splitter. `parse_map_to_string` applies the same check; `convert_to_string` does not. A duplicate map key is a parse error.

`ReadableConfig` is the object-safe core (`raw_value`, `contains_key`, `key_set`, `to_map`, `key_prefix`) and `ReadableConfigOptions` is the generic extension (`get`, `get_optional`, `get_value`, `get_enum`, `contains`). `DelegatingConfiguration` prefixes every key, including error keys and the sensitive-key check. `ConfigurationUtils` exposes the legacy conversion and redaction helpers, and `GlobalConfiguration` implements the built-in and additional sensitive-key substring rules. `Display` and `Debug` redact sensitive values.

Floats and doubles print the shortest round-trip digits that JDK 19+ produces for the values checked (for example `1e15f` is `1.0E15`); the Java 17 baseline prints different digits for a share of values, and the smallest `f32` subnormals can differ from JDK 25. This is a deliberate deviation. Floating-point parsing follows Java except that hexadecimal literals are rejected.

Not ported: YAML/config-file loading, rich-text descriptions, binary `IOReadableWritable` configuration serialization, `byte[]` storage and `setBytes`, `Properties` and file-writable/YAML output, fallback logging, negative `Duration` values (Rust `Duration` is unsigned), Java serialization and exact Java `hashCode`, hexadecimal float literals (Java accepts them), `ConfigOption` `equals`/`hashCode`/`toString`, and the `BigDecimal` type (its exact `multiply` product and truncation are implemented directly). `ConfigError` is the single Rust error type for parser failures.
