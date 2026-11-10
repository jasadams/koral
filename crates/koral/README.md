# koral

The composition root: a library and a thin CLI. It reads a SQL script, binds it through
`koral-sql` into the `koral-plan` operator graph, translates it (`koral-sql`) into the runtime's
executable graph of operator factories, and runs the job in this process at parallelism one.
Only this crate knows which connectors exist; the runner has no connector-specific branch.

| Module | Contents |
|---|---|
| `engine` | `EngineBuilder` / `Engine`: the factory registry and connector definitions, frozen before any job runs; `Engine::run_script` |
| `runner` | `run`, `JobConfig`, `StopHandle`, `JobReport`: composition of one job: the threads, the checkpoint coordinator, the `Task`, the supervisor |
| `job_dir` | `JobDirectory`, `JobIdentity`: durable job identity, generation and the exclusive lock |
| `source_runtime` | `SourceRuntime`: the head operator's coordinator (created by its factory, on the coordinator thread), the event transport to and from the task's mailbox, and the creation of the stream task of the chain on the task thread |
| `threads` | `ExecutorThread`: one real thread implementing the runtime's executor, timer and scheduled-executor traits; the job starts five of them and joins them |
| `translators` | The translators of the operators the root owns (`CalcTranslator`: the plan's Calc node into a Calc operator factory of `koral-table-runtime`, emitting under the schema of the sink that reads it) |
| `cli` | Argument parsing and exit codes for `koral run` |
| `builtin_engine` (`lib.rs`) | The connectors this build links: Kafka with the CSV format |

## The built-in engine

`builtin_engine()` registers the Kafka table factory as a source and a sink, the CSV row format as a
decoder and an encoder of rows (the connector finds it through the registry and names no format),
and one definition: connector `kafka`, serving both roles. The change modes are not declared: the
created source and sink answer them and the plan infers them (the only format linked is CSV, which
carries no row kinds, so a Kafka job is insert-only). The Kafka readers need a Tokio runtime: the engine builds one
(two worker threads, timers on), gives its handle to the table factory, keeps it for its lifetime
(`EngineBuilder::runtime`) and **enters it for the duration of a job**, because the task thread polls
a source's availability future and that future's timers need a runtime context.
Dropping an engine drops the runtime after the jobs it ran; a job that panics while its Kafka source
is open can take up to the source's 30 s close bound to unwind.

```text
CREATE TEMPORARY TABLE source (id BIGINT NOT NULL, attr_1 STRING, attr_2 STRING, attr_3 STRING)
  WITH ('connector' = 'kafka', 'topic' = 'in', 'format' = 'csv',
        'properties.bootstrap.servers' = '127.0.0.1:9092', 'properties.group.id' = 'g',
        'scan.startup.mode' = 'earliest-offset');          -- add 'scan.bounded.mode' = 'latest-offset' to end
CREATE TEMPORARY TABLE sink (attr_1 STRING, attr_2 STRING)
  WITH ('connector' = 'kafka', 'topic' = 'out', 'format' = 'csv',
        'properties.bootstrap.servers' = '127.0.0.1:9092',
        'sink.delivery-guarantee' = 'exactly-once', 'sink.transactional-id-prefix' = 'job-1');
INSERT INTO sink SELECT attr_1, attr_2 FROM source;
```

What the first real query guarantees, and how it is proved (`tests/kafka_passthrough.rs`, against an
Apache Kafka 4.0.0 broker in podman): the sink topic holds the projected columns of every source
record exactly once; records written between two checkpoints sit in an open transaction and a
read-committed consumer sees them only after the checkpoint that contains them completes; a
process killed with SIGKILL in that window and restarted with `--restore latest` resumes from the
restored offsets, aborts the dead attempt's transaction and commits the same records once. Keep
the `sink.transactional-id-prefix` the same across restarts of one job and different between jobs.
The value of a sink record is one CSV row **without** a line terminator (Flink's CSV serialization
schema); the record has no key unless `key.format` and `key.fields` define one.

**RowKind.** Insert-only: every source record is an `INSERT` and every sink record an `INSERT`; a
`-U`/`-D` never reaches a CSV sink. The connector's own round-trip rule for changelog formats
(`-U` written as `-D`, `+U` as `+I`) is in its README and is not reachable through this engine yet.

## Registering a connector

```text
let mut builder = EngineBuilder::new();
builder.factories().register_source_factory(..);    // the Flink table factories
builder.factories().register_sink_factory(..);
builder.define(ConnectorDefinition::source(id, versions).with_sink())?;
let engine = builder.freeze()?;
```

That is all a connector needs. A source runs through `SourceProvider` and `ErasedSource::erased`,
which presents the source with its split and enumerator checkpoint types erased
(`ErasedSplit`, `ErasedEnumCheckpoint`; the conversion to the connector's own types is at the
boundary), so the source operator factory and the source coordinator take any connector's source.
A sink runs through `SinkV2Provider`; the translation expands it into a writer and, when
`Sink::as_supports_committer` says it has a committer (Flink's `instanceof SupportsCommitter`), a
committer. A created source that is not a scan source, a source without a `SourceProvider` and a
sink without a `SinkV2Provider` each fail the job with `RunError::Binding` before it reads or
writes anything.

## Identity and restore

An operator's identity is Flink's: the translation builds `Transformation`s, the runtime's
`StreamGraphHasherV2` gives each operator an id from its place in the graph (and a `uid`, if the
plan gives one), and a checkpoint stores each operator's state under that id. A restore matches
state to operators by identity (`OperatorIDPair`).

- A job restores a checkpoint whose operators have the same ids: the same graph, whatever the
  connector options, aliases or paths. A changed source topic, schema or table option is not
  detected: the state is applied to the operator with the same id, as in Flink.
- State that no operator of the job maps to fails the restore with Flink's message (`Cannot map
  checkpoint/savepoint state for operator ... --allowNonRestoredState`) unless
  `JobConfig::allow_non_restored_state` (CLI `--allow-non-restored-state`) is set, which skips it for
  the whole job. An operator added to the job has no state and does not invalidate the others.
- Changing the topology of a job (an operator added in front of or chained to another) changes the
  ids of the operators it touches, as in Flink without `uid`s.
- Checkpoints of the engine that used fixed operator ids 1 to 4 and a plan fingerprint are not
  restorable: their state maps to no operator.

## The job

The task runs on the calling thread; the source coordinator, the source workers, the checkpoint
coordinator, the timers and the asynchronous snapshots each run on a thread the runner owns and
joins; a supervisor thread starts the periodic checkpoints and answers a stop request.

1. The script is parsed and bound (`RunError::Script` on failure; nothing exists yet).
2. The job directory is acquired: the lock, then the next generation, durably (below).
3. The plan is translated into the job graph (one vertex: the chain of the job; an edge that does
   not chain would need the network, which is not ported, and fails the job). The source runtime
   (coordinator) and the `Task` are built from it, and the checkpoint coordinator
   over `FileSystemCheckpointStorage` in `<job-dir>/checkpoints/gen-<n>`. A storage that cannot be
   prepared fails the job.
4. With `restore_from`, the coordinator restores that checkpoint on its thread (`NoClaim`: the run
   never deletes it) and hands the task its state. The source coordinator starts, then the task
   runs: it creates the chain from the head's `StreamConfig` (by default source, calc, writer,
   committer), initializes
   and opens the operators from the last to the first, in Flink's order: **the committer commits
   everything up to the restored checkpoint**, then the writer, the calc and the source
   operator; only then does input flow.
5. The task's mailbox loop reads the source; what it emits goes through the chain in the same call.
   Checkpoints, completion notifications, timers and the coordinator's events are mails.

A checkpoint is the runtime's, not a runner invention. The checkpoint coordinator triggers it; the
chain takes it in Flink's order (the task thread takes it between two records, so the reader position, the
writer's state and the committables are one cut): the operators' pre-barrier hooks from the source
to the committer (the writer flushes and emits its committables to the committer), the barrier
to the chain's non-chained outputs (none in one task), then `snapshotState` from the committer to
the source and the coordinator's acknowledgement; the operator states and the source
coordinator's enumerator state are written through the file-system storage; the coordinator
completes the checkpoint and tells the task, and the chain notifies its operators, the committer
first. **Only that completion notification commits the
checkpoint's committables.** A write, completion or commit failure fails the job
(`RunError::Failed`, with the cause); a prepared committable is not aborted, so the next
run's restore resolves it.

**Bounded input.** At the end of input the chain finishes its operators: the writer ends its input,
which hands the committer the final committables under the next checkpoint id; the job then
triggers the final checkpoint (`SchedulerBase.notifyEndOfData`) and the task waits for it (FLIP-147); the commit happens on its completion, never at end of input
itself. The task refuses to finish if the committer still holds a
checkpoint after the final one completed, which is what the writer assigning an id other than the
coordinator's would leave.

**Failures.** A failure of an operator, a checkpoint (write, completion, commit) or a coordinator
fails the task, which is cancelled; the job reports it as `RunError::Failed` with the cause chain
(the connector's own error, wrapped by each chaining output it passes, Flink's
`ExceptionInChainedOperatorException`). Nothing says which side of a sink failed. A restore of the
checkpoint that cannot be read or does not match the operators is `RunError::Restore`.

**Stop.** `StopHandle::request_stop` holds the source back (the chain is unavailable), takes a
checkpoint at once, waits until it is committed, cancels the task and returns `Outcome::Stopped`
without draining the input. Restoring from it continues the input.

**Signals.** The binary calls `cli::run_until_signalled`, which registers SIGINT and SIGTERM with
`signal-hook` (`=0.3.18`; only its `flag` module and signal constants are used, so the handlers merely
set the stop flag and our code stays free of `unsafe`). The task sees the flag after each step and
stops reading input, then takes the final checkpoint and commits it only once the coordinator
reports it durable, exactly as on the end-of-input path, closes the operators, releases the job
lock and exits 0 with a `stopped:` line. A second signal only sets the same flag, so it cannot
interrupt the final checkpoint or the commit; the default terminating action is replaced for the
life of the process. How soon the stop is seen: the loop checks the flag between steps and an idle
source wait is capped at 20 ms, but a source step or sink write that blocks delays it for as long
as it blocks, and the final checkpoint itself waits at most 30 s for the coordinator. Exit codes:
0 for finished or stopped, 1 for a failed job, 2 for a usage error; a panic exits 101 and
SIGKILL or any other fatal signal ends the process without a final checkpoint (the next restore
resolves what was prepared). Restore semantics are unchanged: the next run restores that checkpoint.

**No hidden state between runs.** An `Engine` holds registrations only. Every run builds a new
session, operators, executors, coordinator and checkpoint counter. A run without `restore_from`
reads nothing an earlier run wrote: its checkpoints go to its own generation directory.

## Job identity and ownership

```text
<job-dir>/lock                  advisory exclusive lock, held for the life of the owner
<job-dir>/identity              koral-job 1 / id= / generation=
<job-dir>/checkpoints/gen-<n>/  checkpoint storage of generation n
```

Persistence sequence (`job_dir.rs`): take the lock without blocking (a crashed owner releases it);
remove a leftover `identity.tmp` (only the lock holder writes it); read `identity`, refusing a
file that does not parse instead of regenerating it; compute the next identity (same id,
generation + 1, or a new id and generation 1); write it to `identity.tmp`, sync, rename over
`identity`, sync the directory. The generation is durable before the attempt does anything else,
so a crash leaves the old identity or the new one, never a mixture, and a generation is never
reused. A restore names a published checkpoint of this job under `<job-dir>/checkpoints/` (`ForeignCheckpoint`
or `NoCheckpoint` otherwise, before a generation is taken); whether its state fits the job is
decided by the runtime's restore, by operator identity. A failed bind or start after the generation was taken still
burns it. Generation directories are never deleted by the runner; each keeps at most
`retained_checkpoints` checkpoints.

A local lock is advisory (unreliable on network file systems), is not a distributed lease and does not fence a remote writer; external effects are
fenced by each connector's own protocol.

## Notes

- The sink context given to a sink factory reports whether the plan's source is bounded (the
  source's scan provider says so).
- A checkpoint step waits at most 30 s for the coordinator's future; the steps are synchronous on
  this thread, so an incomplete future fails the job instead of hanging it.
- A failed run returns only its error. `JobDirectory::latest_checkpoint` finds the newest
  published checkpoint (highest generation, then id; a checkpoint counts once its `_metadata` is
  published), the CLI prints it on failure, and `--restore latest` resumes from it.
- Event time: the source output drops watermarks and watermark status and the reader's record
  timestamps are not forwarded, so a table without a `WATERMARK` gives the sink writer no timestamp
  and `i64::MIN` as the current watermark (`tests/job.rs`). A table with `WATERMARK FOR` gets a
  watermark assigner operator after its source (`WatermarkAssignerTranslator`), and the writer sees
  its watermarks in band; a Calc emits records without a timestamp, as Flink's does.
- The checkpoint coordinator is shut down when the job closes, which aborts a pending checkpoint
  and disposes its partial files. Generation directories and their retained checkpoints are
  never reclaimed across runs.
- A restore never panics on a bad checkpoint: the runtime's panics on unmapped operator state,
  parallelism mismatches and undecodable coordinator state are turned into `RunError::Restore`
  with the runtime's own message.
- A sink without a committer is valid: it has no committer state in a checkpoint.
- Reader-to-coordinator events are delivered before each checkpoint, so the coordinator's
  snapshot and the reader's snapshot are one cut.
- The job directory must be given as valid UTF-8 and is resolved to an absolute path; an empty
  path is a configuration error. `retained_checkpoints` must be at least 1. Reports keep at most
  the last 1024 checkpoint ids and a total count.
- `koral-connector-base` is not linked: it is connector-side reader machinery; the runtime
  drives the reader through `SourceOperator`.
- The `threads` and `source_runtime` wiring is the production counterpart of what the
  conformance end-to-end tests hand-build; conformance may not depend on `koral`, so the two
  stay separate while those tests hand-build the same wiring.

## Benchmark

`tests/kafka_benchmark.rs` runs the passthrough job above, Kafka to Kafka with the exactly-once sink,
on a fresh broker container (log flush left to the operating system) and prints two measurements.
Every run ends with a check that the sink holds exactly what was produced, once and in order, so a
fast run that lost or duplicated records fails instead of reporting a number. Needs podman and the
`apache/kafka:4.0.0` image; the containers are labelled `koral-connector-kafka-tests=1` and removed
when the test ends.

```text
scripts/check test --release -p koral --test kafka_benchmark -- --ignored --nocapture --test-threads=1
```

| Variable | Default | Meaning |
|---|---|---|
| `KORAL_BENCH_RECORDS` | 200000 | throughput: records read by the bounded job (one source partition, 85-byte CSV values) |
| `KORAL_BENCH_LATENCY_RECORDS` | 3000 | latency: records produced into the running job |
| `KORAL_BENCH_LATENCY_RATE` | 500 | latency: records produced per second |
| `KORAL_BENCH_CHECKPOINT_MS` | 1000 | latency: the job's checkpoint interval |

* **Throughput** produces the records first, then times `Engine::run_script` of the bounded job
  (job startup, source and sink creation, every record, the final checkpoint and its commit); the
  job takes one checkpoint (default interval 10 s), so this is the engine without periodic
  checkpoint cost. It reports records per second and megabytes of source payload per second.
* **Latency** produces records at a fixed rate into a running job and reports, from the wall-clock
  time the record was handed to the producer to the time a consumer received it from the sink topic:
  the `read_uncommitted` consumer (the pipeline before the commit) and the `read_committed` consumer
  (what an exactly-once reader sees, which includes waiting for the checkpoint that commits the
  record). mean/p50/p90/p99/max over all records.

Baseline on the development machine (Intel Core i5-8259U, 4 cores/8 threads, 31 GB, Fedora, podman
5.8.2, Kafka 4.0.0 broker in a host-network container on the same machine as the job and the
producer, release build, rustc 1.96.0), four runs of the defaults, other work on the machine:

| Measurement | Result |
|---|---|
| Throughput, 200 000 records (17.1 MB payload) | 30 700 to 33 800 records/s (5.9 to 6.5 s), 2.6 to 2.9 MB/s |
| Latency, read-uncommitted, 500 records/s | p50 80 to 310 ms, p90 1.3 to 2.2 s, p99 1.8 to 2.7 s |
| Latency, read-committed, checkpoint every 1 s | p50 1.5 to 1.8 s, p90 2.8 to 3.8 s, p99 3.3 to 4.3 s, max 3.4 to 4.4 s |

Reading the numbers: the engine passes one record per element (a Kafka record is one `Change`, the
stream element), so throughput is per-record cost on one thread. The commit-visible latency is the
checkpoint interval plus the time a checkpoint takes with this sink (a new transactional producer
and `init_transactions` per checkpoint, and a statistics report every 100 ms: the connector README
lists these costs); a checkpoint round was seen to take about 1.7 s with a 1 s interval, so the
checkpoint cadence, not the interval setting, bounds the commit latency here. The numbers vary
between runs; compare changes against several runs, not one.

The element is one `Change` per record and the engine adds no batching: four runs of the defaults
gave 32 100 to 35 600 records/s (5.6 to 6.2 s), read-uncommitted p50 63 to 329 ms, p90 1.2 to 2.2 s,
p99 1.7 to 2.7 s, and read-committed p50 1.36 to 1.87 s, p90 2.4 to 3.4 s, p99 3.0 to 4.0 s. Throughput is
not lower than the baseline above; latency overlaps it.

Through the operator chain (records flow source, calc, writer, committer by chaining outputs
in one call), the passthrough query measured 38 712 records/s and the same job through a Calc with
a filter and `UPPER` (`throughput_through_a_calc`) 38 616 records/s, on 200 000 records.
Read-committed p50 was 1.0 and 1.5 s for the passthrough and 1.2 and 1.2 s for the Calc in two
runs each (`end_to_end_latency_through_a_calc`): the runs differ more from each other than the
variants do.

## Running the passthrough job and measuring it

`scripts/kafka-demo` is the one-command demo: it builds the release `koral` binary
(`scripts/check build --release -p koral --locked`, the canonical shared target), starts one Kafka
broker in podman, runs the passthrough job of the section above against it at a fixed rate and prints
throughput, CPU, memory and latency. The generator is Apache Kafka's own
`kafka-producer-perf-test.sh` (run inside the broker container, `--throughput` is the rate), so
nothing is built for it; the sampler is `scripts/kafka_demo_monitor.py`, which reads `/proc` and
`podman stats`. Needs podman, python3 and the `docker.io/apache/kafka:4.0.0` image (pulled when
absent); it stops with a message when podman or the release binary is missing.

```text
scripts/kafka-demo                                   # 10 000 records/s for 30 s
scripts/kafka-demo --rate 40000 --duration 60
scripts/kafka-demo --sweep 5000,10000,20000,40000,80000
scripts/kafka-demo --mode bounded --rate 20000       # write 20000*30 records, then time a bounded job
scripts/kafka-demo --query calc --delivery at-least-once --checkpoint-interval-ms 5000
scripts/kafka-demo -h                                # every option and its default
```

Each rate of a sweep gets a fresh broker. Everything started (the broker container, the engine, the
generator, the probe producer and the consumer) belongs to the run and is removed when the script
ends, on success, on failure and on Ctrl-C, SIGTERM or SIGHUP. Containers carry the labels
`koral-kafka-demo=1` and `koral-kafka-demo-run=<run id>`; the cleanup removes only containers (with
their anonymous volumes) that carry the run's own id and never prunes anything else. The kept
output is `--out-dir` (default `<repository target>/kafka-demo/<run id>`): `summary.txt`, and per
rate `summary.json`, `samples.csv` (one row per sample: time, phase `warmup`/`load`/`drain`, engine
CPU seconds and percent of one core, RSS, peak RSS, threads, disk I/O of the process, committed
records in the sink, and the CPU percent and memory `podman stats` reports for the broker container;
that container also runs the generator, the probe producer and the sink consumer, and podman's CPU
window is not the sample interval, so treat those two columns as context, not a measurement) and `engine.log`.

The sink is read with a `read_committed` consumer, so what is measured is what an exactly-once
reader sees. The generator sends rows of the source schema (`id,attr_1,attr_2,attr_3`, padded to
`--record-size`) from a payload file. Latency comes from probe records, a few per second
(`--probe-rate`) written to the source topic through a console producer, carrying their creation
time in `attr_1`; their latency is the time until the read-committed consumer receives them from
the sink (host clock; the consumer's own polling and the read of one line add a few milliseconds).
Probes are included in `in` and `out`; the percentiles use those created from the moment the
generator process starts (its JVM startup, a second or two, is in that window) until it exits. Probes
are periodic, so under an exactly-once sink many of them share a position within the checkpoint
interval: `lat_n` overstates the independent samples. The sink consumer (a console consumer piped
through `awk`) shares the machine with everything else and has no measured ceiling of its own.

| Column | Meaning |
|---|---|
| `target/s` | the requested rate (`--rate`, or the rate of the sweep step). In `bounded` mode it only sizes the input (`target/s` times `--duration` records) |
| `gen/s` | records per second the generator reported having sent; below 95% of the target the row is `generator-limited` and says nothing about the engine. In `bounded` mode the rate at which the input was written |
| `out/s` | non-probe records committed to the sink divided by the generator's own run time plus `drain_s`: the end-to-end rate including the wait for the last commit. It is therefore below `gen/s` even for a pipeline that keeps up, by roughly the commit latency over the run length (a second or two on a 1 s checkpoint interval, about one checkpoint interval otherwise), and changes with `--duration`; compare it between runs of equal settings. `-` when the run did not drain. In `bounded` mode, records divided by the engine's run time (startup, all records, final checkpoint), timed to within a quarter second |
| `cpu%avg` | engine CPU (user plus system) between the first and last sample of the generation phase, as a percent of one core (100 is one core busy; the engine runs several threads). The phase starts when the generator process starts, so the generator's JVM startup (a second or two) is in it. The drain phase is in `samples.csv`, not here. In `bounded` mode it covers the whole run |
| `cpu%max` | highest one-sample value of the same |
| `rss_MB` | mean resident set size of the engine during generation |
| `peak_MB` | peak resident set size of the engine over the run (`VmHWM`) |
| `thr` | highest thread count of the engine |
| `p50_ms`, `p99_ms` | probe latency, producer to read-committed consumer, for probes created while the generator ran; `-` when the run did not drain (the slowest probes are missing then) |
| `lat_n` | how many probes the percentiles rest on (`--probe-rate` per second of generation, so a short run has a coarse p99) |
| `drain_s` | time from the end of generation until the sink had committed every record; grows with the backlog |
| `in`, `out` | records produced (generator plus probes) and records the read-committed consumer received; unequal counts after the drain limit (the larger of 60 s and twice `--duration`) make the row `INCOMPLETE` or `DUPLICATES` and the exit status non-zero |
| `verdict` | `keeps up`: complete and `drain_s` at most 3 s plus one and a half checkpoint intervals; `falls behind`: complete but the drain is longer; `generator-limited`; `INCOMPLETE` (fewer records out than in); `DUPLICATES` (more out than in, possible with at-least-once); `complete` (bounded mode) |

The verdict describes the whole pipeline on this machine (broker, generator and consumer share its
cores with the engine; the topics have one partition), not the engine alone, and it depends on
`--duration`: a backlog grows with the run, so a short run hides a shortfall that a longer one shows.
Use 30 s or more. A sweep prints the rates it tried grouped by verdict. To compare runs, keep the
checkpoint interval, record size, query, delivery guarantee and machine load the same and compare
the rows of the same target rate. With an exactly-once sink the checkpoint interval matters twice: a
record is visible only at the checkpoint that commits it (`p50_ms` and `p99_ms` follow the interval),
and short intervals lower the rate the job sustains (consistent with a per-checkpoint cost in the
sink; the runs here do not isolate the mechanism); `--delivery at-least-once` removes both. Numbers on a shared machine
vary from run to run. The broker's configuration is the test harness's (single node, KRaft, log
flush left to the operating system), kept in step with `crates/connector-kafka/src/test_utils` by
hand. The `out/s` count of an incomplete run can be stale by up to a thousand records.

The pulled image and the output directory stay behind; nothing else does. A run killed with
SIGKILL cannot clean up: remove its containers with
`podman rm -f -v $(podman ps -a -q --filter label=koral-kafka-demo-run=<run id>)`.

## Not covered

- **Other connectors.** Only Kafka with CSV is linked. The file connector has no table factory
  registered here, and no format that carries updates or deletes is linked, so a Kafka table is
  insert-only. The runner is proved against test-only connector models in `tests/support` and, for
  Kafka with CSV on one query, against a real broker (`tests/kafka_passthrough.rs`). The
  exactly-once claim is the Kafka connector's, qualified for plaintext clusters (its README).
- **Retention and readiness.** Retention across generations and readiness reporting are not
  implemented.
- **Parallelism, state backends, operators.** Parallelism one; no RocksDB state; the only
  operators are source, calc and sink.
- **Periodic discovery** by a source's enumerator runs from the loop, not on a timer thread.
