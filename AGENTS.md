# Working on Koral

Koral is a simple, SQL-native streaming engine. Read [README.md](README.md) for what it
is and what runs today, and [SQL.md](SQL.md) for the language contract.

## Principles

- SQL.md is the owner's design. Do not change the language or its semantics without the
  owner's approval; update status lines when an implementation lands.
- Keep it simple. DataFusion does parsing, planning and expression evaluation; Koral adds
  only the streaming parts. Prefer plain code over frameworks, and do not port another
  engine's internals.
- Never pretend. Anything not implemented is refused with a clear error before a job runs.
  Never silently ignore an option or a clause.
- Never lose data: a checkpoint must not record input whose output was not acknowledged.
- All state lives in fjall; process memory holds fjall's caches, capacity-bounded operator
  caches, changes since the last checkpoint and the current step/chunk. A structure sized by
  total keys, windows or members is a defect. Not yet met: a step takes all the due work of one
  result key at once, however many windows or due keys feed it; a stage held together by a state
  table used on both sides of a keyed operator takes all the rows an UNNEST makes in one
  message; an aggregate over changes that gathers its values (ARRAY_AGG, STRING_AGG, DISTINCT,
  exact percentiles) holds as much as its group; and a one-batch step takes all its due work at
  once.
- Prove features end to end: every feature has a test that runs a real job against a real
  broker. Behaviour comes from SQL.md, not from any one application: Arcstream is a demo
  workload, useful as an example, never the definition of what is correct.

## Build and test

```sh
cargo fmt --all
cargo clippy --all-targets -- -D warnings
KORAL_TEST_BROKER=localhost:9092 cargo test
```

## Tracking

Tickets live in the KOR team in Trakkt: https://trakkt.app/teams/kor/issues
