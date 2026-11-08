These files were written by Apache Flink (flink-connector-files, commit
c48b1f1746dfd8d38858fd35468f5ab90797513d, src/test/resources) with the serializers of that
version. They hold the bucket states (versions 1 and 2) and committables (version 1) that the
migration tests of `FileWriterBucketStateSerializer` and `FileSinkCommittableSerializer` read.
The snapshots name their files relative to the working directory, as
`src/test/resources/...`; `tests/sink_migration.rs` copies this tree to a temporary directory
and runs there.
