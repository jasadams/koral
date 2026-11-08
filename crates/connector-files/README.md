# File connector

A port of Flink's `flink-connector-files` and `flink-file-sink-common`
(pinned at `apache/flink` `c48b1f1746dfd8d38858fd35468f5ab90797513d`).

The **source** side (`org.apache.flink.connector.file.src`): `FileSource` and its builder,
the splits and their serializers, the bounded and continuous split enumerators, the split
assigners, the file enumerators, the stream and bulk formats, `StreamFormatAdapter`, the
file source reader, and the line-text format.

The **sink** side (`sink::`, `org.apache.flink.connector.file.sink` and
`org.apache.flink.streaming.api.functions.sink.filesystem`): `FileSink` with its row format
(`Encoder`) and bulk format (`BulkWriter`) builders, the bucket assigners, the rolling policies,
the part file naming, the in-progress and pending file writers over the recoverable writer of
`koral-connector-api`, `FileWriter` with its buckets and their state, and `FileCommitter`
with `FileSinkCommittable`. Compaction is deferred (see below). The table integration
(`table/**`) of the Flink module is not part of this crate: the table classes need `RowData`,
the catalog and the planner (`koral-table-factory` holds only the factory interfaces).

The crate depends on `koral-connector-api`, `koral-connector-base` and `koral-types`, on Tokio,
whose runtime handle the reader's fetcher tasks run on, and on `jiff` for the time zones of
`DateTimeBucketAssigner` (see below). It does not depend on `koral-runtime`.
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

## Sink classes

| Flink class | Rust | State |
|---|---|---|
| `FileSink`, `RowFormatBuilder`, `DefaultRowFormatBuilder`, `BulkFormatBuilder`, `DefaultBulkFormatBuilder` | `FileSink<IN>`, `DefaultRowFormatBuilder`, `DefaultBulkFormatBuilder` (aliased `RowFormatBuilder`, `BulkFormatBuilder`) | Done without compaction. `FileSink<ChangeBatch>` implements the Koral `Sink` contract |
| `FileSinkCommittable`, `FileSinkCommittableSerializer` | same names | Done, with the compacted-file field; versions 1 and 2 are read, version 2 is written |
| `committer.FileCommitter` | `FileCommitter<IN>` | Done |
| `writer.FileWriter` | `FileWriter<IN>` | Done without metrics |
| `writer.FileWriterBucket`, `FileWriterBucketFactory`, `DefaultFileWriterBucketFactory` | same names | Done |
| `writer.FileWriterBucketState`, `FileWriterBucketStateSerializer` | same names | Done; versions 1, 2 and 3 are read, version 3 is written |
| `compactor.**`, `SupportsPreCommitTopology` | not ported | Deferred (see below) |
| `BucketAssigner` (+ `Context`) | `BucketAssigner`, `BucketAssignerContext` | Done |
| `BasePathBucketAssigner`, `DateTimeBucketAssigner` | same names | Done; the pattern letters whose output depends on the locale are deferred |
| `SimpleVersionedStringSerializer` | `SimpleVersionedStringSerializer` | Done |
| `RollingPolicy`, `CheckpointRollingPolicy`, `DefaultRollingPolicy`, `OnCheckpointRollingPolicy` | same names; `CheckpointRollingPolicy` is a trait and `RollOnEveryCheckpoint` makes a `RollingPolicy` of it | Done |
| `OutputFileConfig` (+ builder), `PartFileInfo` | same names | Done |
| `InProgressFileWriter` (+ `InProgressFileRecoverable`, `PendingFileRecoverable`), `BucketWriter` (+ `PendingFile`), `WriterProperties` | same names | Done |
| `AbstractPartFileWriter`, `OutputStreamBasedPartFileWriter` (+ the two recoverables, the two recoverable serializers, `OutputStreamBasedBucketWriter`, `OutputStreamBasedPendingFile`) | `OutputStreamBasedPartFileWriter`, `OutputStreamBasedPendingFileRecoverable`, `OutputStreamBasedInProgressFileRecoverable`, their serializers, `OutputStreamBasedBucketWriter` and the trait `PartWriterFactory` for its two abstract methods | Done without the compaction methods |
| `RowWisePartWriter`, `RowWiseBucketWriter` | same names | Done |
| `BulkPartWriter`, `BulkBucketWriter`, `BulkWriter` (+ `Factory`) | `BulkPartWriter`, `BulkBucketWriter`, `BulkWriter`, `BulkWriterFactory` | Done |
| `Encoder`, `SimpleStringEncoder` | same names | Done for UTF-8, US-ASCII and ISO-8859-1 |
| `CompactingFileWriter`, `OutputStreamBasedCompactingFileWriter`, `RecordWiseCompactingFileWriter` | not ported | Deferred with compaction |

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
| `DateTimeBucketAssignerTest` | `tests/date_time_bucket_assigner.rs`, with 10,432 generated cases (the pattern letters `F` and `g` included) compared with the Flink class and OpenJDK 25 (`ZoneId.of`, offsets and every locale-free pattern letter) |
| `FileWriterBucketTest`, `FileWriterTest` | `tests/sink_writer.rs` (`testTableRollingOnProcessingTime` tests the table sink's policy and is run with `DefaultRollingPolicy`'s intervals; `testNumberRecordsOutCounter` needs the metrics that are deferred) |
| `FileCommittableSerializerTest`, `FileWriterBucketStateSerializerTest`, `FileCommitterTest` | `tests/sink_serializers.rs` |
| `FileWriterBucketStateSerializerMigrationTest`, `FileSinkCommittableSerializerMigrationTest`, `OutputStreamBasedPartFileRecoverableMigrationTest` | `tests/sink_migration.rs`, on the snapshots that Flink wrote (`tests/fixtures/flink-sink-resources`) |
| (the serializers of the sink) | `tests/sink_serializers_differential.rs`: 738 generated recoverables, bucket states and committables of two seeds, serialized and read back, byte for byte against the pinned Flink sink classes on OpenJDK 25 (with `flink-core` 1.20.1 for `Path`, `DataOutputSerializer` and the local recoverable, since the pinned `flink-core` needs guava 33 to compile) |
| `FileSinkTest` | `tests/file_sink.rs`, which also runs the row and bulk formats on real files |
| (`SimpleVersionedStringSerializer`, `DefaultRollingPolicy`, `SimpleStringEncoder`) | `tests/sink_common.rs`, 2,567 generated cases against the Flink classes |
| `StreamingExecutionFileSinkITCase`, `BatchExecutionFileSinkITCase` | `crates/connector-conformance/tests/file_sink_end_to_end.rs`: the sink behind `SinkWriterOperator` and `CommitterOperator`, killed by `abort` between the write and the commit, between the commit and the notification and in the middle of a commit, and restored in a second process; every row is published once, in order, and no staging file is left; and the cleanup of an earlier checkpoint's in-progress file by the commit |
| `FileSinkMigrationITCase`, the compactor tests and ITCases, `FileSinkSpeculativeITCase` | not ported: savepoint migration between Flink versions, compaction (deferred) and speculative execution |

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

### Sink

| Difference | Reason |
|---|---|
| `with_bucket_factory` takes the factory by value, and `withNewBucketAssigner` refuses every factory whose type is not exactly `DefaultFileWriterBucketFactory` (`TypeId`), as Java compares the class; a factory held as `Arc<dyn FileWriterBucketFactory>` cannot be passed | The type must be known to be compared, and no other type can pass for the default |
| Compaction is not ported: `enableCompact`, `disableCompact`, `addPreCommitTopology`, the `compactor` package, `CompactingFileWriter` and its two subclasses, `asOutputStream`, `ensureWriteType`, `openNewCompactingFile`. `FileSinkCommittable` keeps its compacted-file field and the committer deletes that file | Deferred: compaction needs a pre-commit topology of the runtime that does not exist. The committable and its serializer stay compatible with the version Flink writes |
| `FileWriter` has no metric group and no `numRecordsOut` counter; `HDFS` options (`disableLocalWriting`) and `createRecoverableWriter(Map)` are absent | Deferred: there are no metric groups, and only the local file system is supported |
| `FileSink<IN>` is generic as in Flink, but only `FileSink<ChangeBatch>` implements the Koral `Sink`: its writer states and its committables are bytes, written with their serializer's version (`SimpleVersionedSerialization`). An `Encoder<ChangeBatch>` or a `BulkWriter` for a format is not part of this crate | The Koral sink contract carries bytes and `ChangeBatch` rows; the formats belong to the format crates |
| `FileWriter` is not `Send` and registers its bucket inspection timer with the shared, single-threaded processing time service. The timer holds the writer weakly; an `IOException` in the callback panics | Flink runs the writer on its task's mailbox. Rust cannot hand the writer to a callback that is stored in the service otherwise, and the callback has no way to return an error that Flink's service would handle |
| Exceptions: Flink's `IOException` is `io::Error`; a failed `checkArgument` or `checkState` (a bucket check interval that is not positive, a merge of two buckets with different paths, a recoverable of another writer, `persist` of a bulk part writer, `withNewBucketAssigner` after a customized bucket factory) panics with Java's message where Java has one (`checkState` has none: the merge of two buckets with different paths panics with the exception's name); a null that `checkNotNull` would refuse cannot occur | No ported caller catches them |
| `BulkWriter.Factory.create` receives a `PartOutputStream`, a shared handle to the part file's stream; the part writer and the bulk writer both use it | Java shares the stream object. After `closeForCommit` or `dispose` a write through it fails with an `io::Error` (`Stream closed.`) where Java's closed stream fails |
| The pending files that old bucket states keep per checkpoint are in an ordered map; the files of a restored bucket are therefore committed in checkpoint order | Java keeps them in a `HashMap`, whose iteration order is unspecified |
| `RecoverableFsDataOutputStream.closeForCommit` and `close` take the stream by value; `dispose` closes quietly and a part writer's write after `closeForCommit` fails | A write after either does not compile for the stream itself; the part writer holds the stream in an option |
| `NoOpRecoverableFsDataOutputStream.persist` and `NoOpCommitter.getRecoverable` of the sink tests return a `NoOpRecoverable` | Java returns `null`, which Rust cannot hold |
| A recoverable's `equals` is a method on `CommitRecoverable` and `PendingFileRecoverable`, and a recoverable's `hashCode` is not ported | Java compares recoverables with `Objects.equals`; nothing hashes them |
| `SimpleStringEncoder` encodes UTF-8, US-ASCII and ISO-8859-1 under every name OpenJDK 25 gives them; another character set (UTF-16 and UTF-32, windows-125x, ISO-8859-2 to -16, the CJK sets) fails at the first element with the `UnsupportedCharsetException` text | Deferred: the other encoders are tables or algorithms of their own. `IllegalCharsetNameException` is reproduced for names Java refuses as illegal |
| `DateTimeBucketAssigner` formats with `DateTimeFormatter.ofPattern(...).withZone(...)` as OpenJDK 25: every pattern letter whose output does not depend on the locale (`u y D M L Q q d F g H h K k m s S n N A V Z X x p`, quoting, optional sections, reserved characters and the `IllegalArgumentException` texts) is reproduced. The letters that print text or use a week definition (`G E a e c Y w W B z v O`, `Z`/`O` with four letters, and `M L Q q` with three or more letters) fail with a `PatternError::Unsupported` at the first element | Deferred: Java takes their text or week rules from the default locale and the CLDR data, which the workspace does not have |
| Time zones are those of `jiff` with its bundled database: `ZoneId::of` reads offsets, `Z`, `UTC`/`GMT`/`UT` with an offset and region ids as Java does, and rejects the ids of `jiff`'s database that Java's lacks (`EST`, `MST`, `HST`, `ROC`, `Factory`; `GMT+0` and `GMT-0` are read as offsets). `ZoneId::system_default` is the zone `jiff` finds for the host (`TZ`, `/etc/localtime`), `GMT` when it has no name. An instant after year 9999 takes the offset of the same moment 400 years earlier, a multiple of the calendar's cycle, as the rules after the last transition repeat in both libraries; one before year -9999 takes the first offset | A time zone database is needed and `jiff` is the one approved for the workspace. Its database is not the JDK's: see the next two rows |
| The 13 `SystemV/*` region ids that OpenJDK 25 knows (`SystemV/AST4`, `SystemV/AST4ADT`, `SystemV/CST6`, `SystemV/CST6CDT`, `SystemV/EST5`, `SystemV/EST5EDT`, `SystemV/HST10`, `SystemV/MST7`, `SystemV/MST7MDT`, `SystemV/PST8`, `SystemV/PST8PDT`, `SystemV/YST9`, `SystemV/YST9YDT`) fail with the unknown time-zone text | `jiff`'s database has no such ids and no rules for them are written here |
| The rules of `jiff-tzdb` 0.1.9 (tzdata 2026e) differ from OpenJDK 25.0.3's (tzdata 2026a) in 15 zones. The list of differences holds 43 distinct zone and instant pairs (54 case rows, since a pair is checked with more than one pattern; the inputs check many more instants of the same zones): `Africa/Casablanca` at 17 instants, the first on 2026-11-18 and 2026-12-23, then from 2028 (Java's offset is one hour later), and `Africa/El_Aaiun` at one instant in the year-9999 cycle; `America/Edmonton`, `America/Vancouver` and `America/Winnipeg` at 5 instants each from 2026-11-18 to the year-9999 cycle, and `America/Rainy_River`, `America/Inuvik`, `America/Yellowknife`, `Canada/Central`, `Canada/Mountain` and `Canada/Pacific` at the one instant of the year-9999 cycle: `jiff` keeps their summer offset in winter; `CST6CDT`, `EST5EDT`, `MST7MDT` and `PST8PDT` before their first transition (checked in 1874: Java gives the mean time of the city they link to). `America/Toronto` and `Europe/Paris` agree at the same instants | A bundled database is a snapshot of tzdata, and the snapshots differ. The list in `tests/fixtures/date_time_bucket_assigner_differences.txt` is the differences of the checked inputs, and no more than that: other instants of the same zones differ too, and no other zone differed in the checks made. The test compares the list with the differences it finds, so that a database update that fixes one fails it until the list is updated |

The differences in the file system and serialization modules the crate relies on are in the
`koral-connector-api` README.
