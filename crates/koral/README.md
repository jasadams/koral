# koral

The composition root: a library and a thin CLI. It reads a SQL script, binds it through
`koral-sql` into the `koral-plan` graph, constructs the source and sink the plan names through
the frozen connector registrations, and runs the job in this process at parallelism one.
Only this crate knows which connectors exist; the runner has no connector-specific branch.

| Module | Contents |
|---|---|
| `engine` | `EngineBuilder` / `Engine`: the factory registry, connector definitions and per-connector source runtimes, frozen before any job runs; `Engine::run_script` |
| `runner` | `run`, `JobConfig`, `StopHandle`, `JobReport`: the job loop and the checkpoint step |
| `job_dir` | `JobDirectory`, `JobIdentity`: durable job identity, generation and the exclusive lock |
| `source_stage` | `SourceStage`, `TypedSourceStage`: a source, its split coordinator and reader operator, and their event plumbing, generic over the source's split and enumerator checkpoint types |
| `sink_stage` | The sink writer and committer operators over one sink |
| `task`, `time`, `block` | The one-task checkpoint participant, and the loop-driven executors, timer and processing-time service the runtime expects to be injected |
| `adapt` | The projection edge: selected columns presented under the sink schema |
| `cli` | Argument parsing and exit codes for `koral run` |

## Registering a connector

```text
let mut builder = EngineBuilder::new();
builder.factories().register_source_factory(..);    // the Flink table factories
builder.factories().register_sink_factory(..);
builder.define(ConnectorDefinition::source(id, versions, mode).with_sink(mode))?;
builder.source_runtime::<MySource>(id);             // how the typed source is recovered
let engine = builder.freeze()?;
```

`source_runtime::<S>` is the seam for a real connector. `ErasedSource` hides the source's split
and enumerator checkpoint types, so the composition root recovers the concrete `S: Source<Record =
ChangeBatch> + Clone` with `ErasedSource::as_any` (the use the table factory README describes) and
the generic `TypedSourceStage<S>` drives it. A created source that is not an `S`, a connector with
no registered runtime and a sink without a `SinkV2Provider` each fail the job with
`RunError::Binding` before it reads or writes anything. Sinks need no registration: the created
`Sink` is already the object the writer and committer operators drive.

## The job

One thread runs everything.

1. The script is parsed and bound (`RunError::Script` on failure; nothing exists yet).
2. The job directory is acquired: the lock, then the next generation, durably (below).
3. The source and sink are built from the plan; the checkpoint coordinator is built over
   `FileSystemCheckpointStorage` in `<job-dir>/checkpoints/gen-<n>`. A storage that cannot be
   prepared fails the job.
4. With `restore_from`, the coordinator restores that checkpoint (`NoClaim`: the run never deletes
   it). Then, in Flink's order for a chain, **the committer opens first and commits everything up
   to the restored checkpoint**, then the writer, then the reader; only then does the source start
   and input flow.
5. The loop pulls the source, runs each batch through the projection into the sink writer, and at
   each interval takes a checkpoint.

A checkpoint is the runtime's, not a runner invention. The checkpoint coordinator triggers it; the
barrier passes the chain in one step (the loop is single-threaded, so the reader position, the
writer's state and the committables are one cut); the three operator states and the source
coordinator's enumerator state are written through the file-system storage; the coordinator
completes the checkpoint and tells the task. **Only that completion notification commits the
checkpoint's committables.** A write, completion or commit failure fails the job
(`RunError::Checkpoint`, `RunError::Commit`); a prepared committable is not aborted, so the next
run's restore resolves it.

**Bounded input.** At the end of input the writer is ended, which hands the committer the final
committables under the next checkpoint id, and a final checkpoint is taken and completed; the
commit happens on its completion, never at end of input itself. (The runtime README records that
the ported operators do not make a finite task wait for that checkpoint; the runner does.) The
runner refuses to continue if the id the writer assigned is not the id the coordinator assigned.

**Stop.** `StopHandle::request_stop` takes a final checkpoint, commits it and returns
`Outcome::Stopped` without draining the input. Restoring from it continues the input.

**Signals.** The binary calls `cli::run_until_signalled`, which registers SIGINT and SIGTERM with
`signal-hook` (`=0.3.18`; only its `flag` module and signal constants are used, so the handlers merely
set the stop flag and our code stays free of `unsafe`). The loop sees the flag between steps and
stops acquiring input, then takes the final checkpoint and commits it only once the coordinator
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
<job-dir>/identity              koral-job 1 / id= / generation= / plan=
<job-dir>/checkpoints/gen-<n>/  checkpoint storage of generation n
```

Persistence sequence (`job_dir.rs`): take the lock without blocking (a crashed owner releases it);
remove a leftover `identity.tmp` (only the lock holder writes it); read `identity`, refusing a
file that does not parse instead of regenerating it; compute the next identity (same id,
generation + 1, or a new id and generation 1); write it to `identity.tmp`, sync, rename over
`identity`, sync the directory. The generation is durable before the attempt does anything else,
so a crash leaves the old identity or the new one, never a mixture, and a generation is never
reused. Each generation also records its plan fingerprint (explicit length-prefixed fields of both
binding identities and the projection, FNV-1a; no `Debug` text) beside its checkpoints in
`checkpoints/gen-<n>/plan`. A restore reads the record of the generation whose directory contains
the named checkpoint and is refused (`PlanChanged`) if it differs from the plan to run; a checkpoint
outside `<job-dir>/checkpoints/` has no record and is refused (`ForeignCheckpoint`). Both refusals
happen before a generation is taken. A failed bind or start after the generation was taken still
burns it. Generation directories are never deleted by the runner; each keeps at most
`retained_checkpoints` checkpoints.

A local lock is advisory (unreliable on network file systems), is not a distributed lease and does not fence a remote writer; external effects are
fenced by each connector's own protocol.

## Notes

- The sink context given to a sink factory reports whether the plan's source is bounded (the
  source's scan provider says so).
- `source_runtime::<S>` needs `S: Clone`, because `ErasedSource` yields only `&S`; the typed
  provider accessor removes that bound once the table factory offers it.
- A checkpoint step waits at most 30 s for the coordinator's future; the steps are synchronous on
  this thread, so an incomplete future fails the job instead of hanging it.
- A failed run returns only its error. `JobDirectory::latest_checkpoint` finds the newest
  published checkpoint (highest generation, then id; a checkpoint counts once its `_metadata` is
  published), the CLI prints it on failure, and `--restore latest` resumes from it.
- Event time: a linear job has no event-time operator. The source output drops watermarks and
  watermark status, the reader's record timestamps are not forwarded, and the sink writer sees no
  timestamp and `i64::MIN` as the current watermark (`tests/job.rs`, the seam test records this).
- The checkpoint coordinator is shut down when the job closes, which aborts a pending checkpoint
  and disposes its partial files. Generation directories and their retained checkpoints are
  never reclaimed across runs.
- A restore never panics on a bad checkpoint: the runtime's panics on unmapped operator state,
  parallelism mismatches and undecodable coordinator state are turned into `RunError::Restore`,
  and the plan record also covers the engine's operator ids and a state-layout version.
- A sink without a committer is valid: it has no committer state in a checkpoint.
- Reader-to-coordinator events are delivered before each checkpoint, so the coordinator's
  snapshot and the reader's snapshot are one cut.
- The job directory must be given as valid UTF-8 and is resolved to an absolute path; an empty
  path is a configuration error. `retained_checkpoints` must be at least 1. Reports keep at most
  the last 1024 checkpoint ids and a total count.
- `koral-connector-base` is not linked: it is connector-side reader machinery; the runtime
  drives the reader through `SourceOperator`.
- The `time`, `task` and `source_stage` wiring is the production counterpart of what the
  conformance end-to-end tests hand-build; conformance may not depend on `koral`, so the two
  stay separate while those tests hand-build the same wiring.

## Not covered

- **Concrete connectors.** No file or Kafka table factory exists yet, so the CLI's built-in engine
  links no connector and every script fails binding. Kafka table factories, a bytes to
  `ChangeBatch` value format and the typed provider accessor are not implemented; the registrations
  above are where they plug in. The runner is proved against test-only connector models in
  `tests/support`, which say nothing about any real connector's delivery guarantee.
- **Retention and readiness.** Retention across generations and readiness reporting are not
  implemented.
- **Parallelism, state backends, operators.** Parallelism one; no RocksDB state; the only
  operators are source, projection and sink.
- **Periodic discovery** by a source's enumerator runs from the loop, not on a timer thread.
