# File connector, source side

A port of the source side of Flink's `flink-connector-files`
(`org.apache.flink.connector.file.src`, pinned at
`apache/flink` `c48b1f1746dfd8d38858fd35468f5ab90797513d`): `FileSource` and its builder,
the splits and their serializers, the bounded and continuous split enumerators, the split
assigners, the file enumerators, the stream and bulk formats, `StreamFormatAdapter`, the
file source reader, and the line-text format. The sink (`sink/**`) and the table integration
(`table/**`) of the Flink module are not part of this crate: Koral has no file sink and no table runtime
(`koral-table-factory` holds only the factory interfaces), and the table classes need
`RowData`, the catalog and the planner.

The crate depends on `koral-connector-api` and `koral-connector-base` and on Tokio, whose
runtime handle the reader's fetcher tasks run on. It does not depend on `koral-runtime`.
The file system it reads through is the read side of Flink's `core.fs` that
`koral-connector-api::fs` ports, with `Path`, `FileStatus`, `BlockLocation`,
`FSDataInputStream` and the local file system.

What it proves, by tests that run the real runtime, is in
`crates/connector-conformance/tests/file_source_end_to_end.rs`: the source runs behind
`SourceOperator`, the real `SourceCoordinator` inside an `OperatorCoordinatorHolder` and the
`CheckpointCoordinator`; a checkpoint writes the enumerator's pending splits and the reader's
split positions to a `FileSystemCheckpointStorage` directory; and a second **operating-system
process** restores from the checkpoint pointer left by a first process that died by `abort`.
Every line is delivered exactly once across the two processes: the lines delivered before
the checkpoint plus the lines read after the restore, with the lines the first process read
after its checkpoint read again.

## Flink classes

| Flink class | Rust | State |
|---|---|---|
| `AbstractFileSource`, `AbstractFileSourceBuilder` | `AbstractFileSource`, `FileSourceBuilder` | Done, for `FileSourceSplit` only (see deviations) |
| `FileSource`, `FileSource.FileSourceBuilder` | `FileSource`, `FileSourceBuilder` | Done |
| `ContinuousEnumerationSettings` | `ContinuousEnumerationSettings` | Done |
| `FileSourceSplit` | `FileSourceSplit`, trait `AsFileSourceSplit` for Java's `SplitT extends FileSourceSplit` | Done |
| `FileSourceSplitSerializer` | `FileSourceSplitSerializer` | Done |
| `FileSourceSplitState` | `FileSourceSplitState` | Done |
| `PendingSplitsCheckpoint`, `PendingSplitsCheckpointSerializer` | `PendingSplitsCheckpoint`, `PendingSplitsCheckpointSerializer` | Done |
| `assigners.FileSplitAssigner` (+ `Provider`) | `FileSplitAssigner`, `FileSplitAssignerProvider` | Done |
| `assigners.SimpleSplitAssigner`, `LocalityAwareSplitAssigner` | same names | Done |
| `enumerate.FileEnumerator` (+ `Provider`) | `FileEnumerator`, `FileEnumeratorProvider` | Done |
| `enumerate.NonSplittingRecursiveEnumerator`, `BlockSplittingRecursiveEnumerator` | same names | Done |
| `enumerate.NonSplittingRecursiveAllDirEnumerator`, `BlockSplittingRecursiveAllDirEnumerator` | same names | Done for the constructors taking a filter; the path-pattern constructors are deferred |
| `enumerate.DefaultFileFilter` | `DefaultFileFilter` | Done |
| `enumerate.RegexFileFilter` | not ported | Deferred: no regular-expression engine in the workspace |
| `enumerate.DynamicFileEnumerator`, `impl.DynamicFileSplitEnumerator` | not ported | Deferred: they take `DynamicFilteringData` and `DynamicFilteringEvent` from the table layer |
| `compression.StandardDeCompressors` | `get_common_suffixes`, `get_decompressor_suffix_for_file_name` | The suffixes only; decompression is deferred |
| `impl.StaticFileSplitEnumerator` | `StaticFileSplitEnumerator` | Done |
| `impl.ContinuousFileSplitEnumerator` | `ContinuousFileSplitEnumerator` | Done |
| `impl.FileSourceReader` | `FileSourceReader` | Done |
| `impl.FileSourceRecordEmitter`, `impl.FileSourceSplitReader` | crate-private | Done |
| `impl.FileRecords` | `FileRecords` | Done |
| `impl.StreamFormatAdapter` (+ `Reader`, `TrackingFsDataInputStream`) | `StreamFormatAdapter` | Done |
| `reader.BulkFormat` (+ `Reader`, `RecordIterator`) | `BulkFormat`, `BulkFormatReader`, `RecordIterator` | Done |
| `reader.StreamFormat` (+ `Reader`, `FETCH_IO_SIZE`) | `StreamFormat`, `StreamFormatReader`, `FETCH_IO_SIZE` | Done |
| `reader.SimpleStreamFormat` | `SimpleStreamFormat`, with a blanket `StreamFormat` implementation | Done |
| `reader.TextLineInputFormat` (+ `Reader`) | `TextLineInputFormat`, `TextLineReader`; `decode_utf8_like_java` for `new String(bytes, UTF_8)` | Done for UTF-8, US-ASCII and ISO-8859-1 |
| `util.CheckpointedPosition` | `CheckpointedPosition` | Done |
| `util.RecordAndPosition`, `MutableRecordAndPosition` | same names | Done |
| `util.ArrayResultIterator`, `IteratorResultIterator`, `SingletonResultIterator` | same names; `RecyclableIterator` is folded into them | Done |
| `util.RecordMapperWrapperRecordIterator` | `RecordMapperWrapperRecordIterator`, `wrap_reader` | Done |
| `util.Pool` | `Pool`, `Recycler` | Done |
| `util.Utils` | `do_with_cleanup_on_exception`, `for_each_remaining`, trait `Closeable` | Done |

The Rust methods keep Flink's names in snake case. Getters Flink calls `getX` are `get_x`;
Flink's accessors without a prefix (`path()`, `offset()`, `length()`) keep it.

## Tests

The Flink tests are ported into `tests/`; every file starts with the Flink files it ports.

| Flink test | Rust |
|---|---|
| `FileSourceSplitTest` | `tests/split.rs` (the null-host case cannot occur with `Vec<String>`) |
| `FileSourceSplitSerializerTest`, `FileSourceSplitStateTest`, `PendingSplitsCheckpointSerializerTest` | `tests/split.rs`; the byte layouts are compared with the bytes Flink's serializers write |
| `LocalityAwareSplitAssignerTest` | `tests/assigners.rs` |
| `NonSplittingRecursiveEnumeratorTest`, `BlockSplittingRecursiveEnumeratorTest` | `tests/enumerate.rs` |
| `NonSplittingRecursiveAllDirEnumeratorTest`, `BlockSplittingRecursiveAllDirEnumeratorTest` | `tests/enumerate_all_dir.rs`, with each path pattern written as the function that accepts the same paths |
| `StaticFileSplitEnumeratorTest`, `ContinuousFileSplitEnumeratorTest` | `tests/enumerators.rs` |
| `FileRecordsTest`, `FileSourceReaderTest` | `tests/reader.rs`, which also reads, checkpoints and restores through the reader |
| `AdapterTestBase`, `StreamFormatAdapterTest`, `TestIntReader` | `tests/stream_format_adapter.rs` |
| `ArrayResultIteratorTest`, `IteratorResultIteratorTest`, `SingletonResultIteratorTest` | `tests/util.rs`, with tests for the other `util` classes |
| `FileSourceTextLinesITCase` (reading lines) | `tests/text_line.rs`; the mini-cluster job is replaced by `file_source_end_to_end.rs` |
| `DynamicFileSplitEnumeratorTest` | not ported with the class |
| `FileSourceHeavyThroughputTest` | not ported: a JVM throughput benchmark |

Flink's `testFileWithMultipleBlocks` for the block-splitting enumerators compares its expected
splits with themselves, so that it passes whatever the enumerator returns; the ports compare the
splits that were found. Flink's `TestingFileSystem.register` writes into the private cache of
`FileSystem`; here a scripted file system is registered as a factory under a scheme of its own.

## Deviations and deferrals

Every difference from Flink, with the reason.

| Difference | Reason |
|---|---|
| `AbstractFileSource` is not generic in its split type, and `AbstractFileSourceBuilder`'s self type is folded into `FileSourceBuilder` | No subclass with another split type is ported (Hive's overrides the creation of the enumerators, which Flink casts unchecked). `PendingSplitsCheckpoint`, its serializer, `BulkFormat`, `FileSourceReader` and `FileSourceSplitState` stay generic over the split type through `AsFileSourceSplit` |
| `FileSource` takes the Tokio runtime for the reader's fetcher tasks through `set_runtime_handle`, or uses the runtime of the thread that creates the reader | `SingleThreadMultiplexSourceReaderBase` runs its tasks on an injected runtime handle; Flink's creates its own thread |
| `ResultTypeQueryable`, `getProducedType` and `TypeInformation` are not part of `BulkFormat`, `StreamFormat` or the source | Koral has no `TypeInformation`; the record type is the type parameter |
| `DynamicParallelismInference` is not an interface; `FileSource::infer_parallelism` takes the upper bound | Koral has no such interface or context; the bound is the only value `inferParallelism` reads |
| Decompression is not ported; a file whose name ends in `deflate`, `gz`, `gzip`, `bz2` or `xz` fails to open with `Unsupported`, and those suffixes keep a file from being split by blocks as in Flink | It needs decoder dependencies (for example `flate2` for deflate and gzip, `bzip2`, `xz2` or `lzma-rs`) whose addition is an owner decision; none is in the workspace. Reading the compressed bytes as plain data would produce wrong records |
| `RegexFileFilter` and the path-pattern constructors of the all-directories enumerators are not ported | It needs a regular-expression dependency (for example `regex`) whose addition is an owner decision; none is in the workspace. The enumerators take a filter function |
| `DynamicFileEnumerator`, `DynamicFileSplitEnumerator` are not ported | They need the table layer's dynamic filtering data and event |
| `TextLineInputFormat` decodes UTF-8, US-ASCII and ISO-8859-1, under every name and alias OpenJDK 25's `Charset.forName` accepts for them (ASCII case-insensitive). Every other charset (UTF-16 and UTF-32, windows-125x, ISO-8859-2 to -16, the CJK sets and the rest of the JDK's) fails when the reader is created with an `InvalidInput` error whose message is the name, as Java's `UnsupportedEncodingException` does for an unknown name; a name Java supports but this crate does not fails the same way. Malformed UTF-8 is replaced by U+FFFD with the JDK decoder's rules (the tests compare 1,811 inputs with OpenJDK 25 output, whichever way the reads are cut); the stream is read 8192 bytes at a time | The other decoders are tables owned by the JDK; porting them is an owner decision on an `encoding_rs` dependency. The 8192-byte read is the buffer size of the Java decoder; the batch sizes of other charsets, and the exact bytes requested after a character that straddles two reads, are not reproduced |
| `FileSourceSplit`'s checks in `to_file_source_split` (a state whose split is not the one it was made from) cannot fail here | The state holds the split by type, so the case is unreachable |
| `FileSource::set_runtime_handle` falls back to the runtime of the creating thread, and starting an enumerator twice is a no-op | A convenience of the Tokio handle; Flink starts its enumerator once and owns its threads |
| `FileSourceSplit` implements `PartialEq` (every field but the serialization cache) and `Clone` | Java's class has neither and compares by reference; the runtime's source coordinator needs `PartialEq`, and Rust needs `Clone` to hand a split to the enumerator state and the reader |
| The serialized-form cache of `FileSourceSplit` and `PendingSplitsCheckpoint` is private; repeated serialization returns an equal `Vec<u8>`, not the same array | A returned `Vec<u8>` has no identity. The tests observe the cache through its effect (a split deserialized from non-canonical bytes serializes to those bytes) |
| A serialized split with a null path fails with `InvalidData`; Java substitutes an uninitialised `Path` | `Path` always holds a URI here |
| `RecordAndPosition`, `MutableRecordAndPosition` and the result iterators move the record to the caller; Java reuses one mutable instance | Ownership. The positions and skip counts are the same |
| `Pool::poll_entry` cannot be interrupted | A blocking wait on a condition variable has no `InterruptedException` |
| `do_with_cleanup_on_exception` closes the resource and continues unwinding on a panic; Java wraps an unchecked exception in an `IOException` | A panic is not an error value. The same-object form Java uses in `restoreReader` is written inline there |
| The unordered Java sets are ordered: the locality-aware assigner's unassigned splits and the continuous enumerator's processed paths keep insertion order | Java's iteration order is unspecified; a checkpoint should be deterministic |
| A directory that cannot be listed (`listStatus` returning null) fails the enumeration with an `io::Error`; Java dereferences null | The continuous enumerator's discovery catches throwables and carries on with the next one |
| An invalid fetch size or fetch size beyond `i32` is an `io::Error` from `create_reader` | Java throws `IllegalConfigurationException` and `IllegalArgumentException` there, uncaught; the fetcher reports an error either way |
| Log statements and metrics (`SimpleCounter` in the assigner) are not ported; the assigner keeps plain counters for `get_number_of_local_assignments` and `get_number_of_remote_assignments` | The workspace has no logging facade or metric groups |
| `SupportsBatchSnapshot` is not ported | A marker Koral does not use |
| `FileSourceSplitReader` answers a split removal with `Unsupported` | Java throws `UnsupportedOperationException` in the fetcher task |
| `PendingSplitsCheckpointSerializer` rejects negative counts and lengths with `InvalidData` | Java fails with `NegativeArraySizeException` or `IllegalArgumentException` |
| `FileSourceSplit::with_reader_position`, `CheckpointedPosition::new` and the other constructors panic on Java's `checkArgument` failures | The failures are programming errors in Flink too |
| `Path`'s constructors return `Result<_, PathError>` instead of panicking | They parse user-supplied strings; Flink's pinned `PathTest` asserts the exception |

The differences in the file system and serialization modules the crate relies on are in the
`koral-connector-api` README.
