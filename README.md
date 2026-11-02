# Koral

A headless Rust streaming SQL engine with RocksDB state and file/Kafka I/O.

Koral is being built as a modular engine library and thin CLI, with one crate
per cohesive responsibility, not per SQL function. Standard aggregates share an
implementation crate; connectors and operator families have their own boundaries.

## Project contracts

- [Architecture](ARCHITECTURE.md): boundaries, ownership and dependency rules.
- [SQL](SQL.md): current approved language and semantic contract.
- [Support matrix](docs/support-matrix.md): actual implementation status.
- [Contributing](CONTRIBUTING.md): development and extension requirements.
- [Agent instructions](AGENTS.md): working rules.

**Status:** tooling and an initial bounded file/SQL/COUNT/SUM/RocksDB runner are
implemented. Native qualification is tracked in the [support matrix](docs/support-matrix.md);
this is not the complete SQL target. No UI or management platform is planned.

## File SQL runner

The library entrypoint is `koral::run(Job)`; the thin CLI accepts one JSON job
configuration. Paths must be absolute, their parent directories must exist, and
the initial output must not exist. Use a new empty job directory. The native
helper mounts the checkout read-only and the canonical repository's `target`
directory read-write; host `/tmp` paths are not shared with the container.
Create this self-contained example under the mounted target directory:

```sh
common=$(git rev-parse --path-format=absolute --git-common-dir)
target="$(dirname -- "$common")/target"
mkdir -p "$target"
example=$(mktemp -d "$target/koral-example.XXXXXX")
python3 - "$example" <<'PY'
import json
import sys
from pathlib import Path

directory = Path(sys.argv[1])
records = [{"category": "alpha", "amount": 3},
           {"category": "alpha", "amount": None},
           {"category": None, "amount": -2}]
(directory / "input.ndjson").write_text(
    "".join(json.dumps(record) + "\n" for record in records))
job = {
    "sql": "SELECT category, COUNT(*) AS rows, COUNT(amount) AS present, SUM(amount) AS total FROM input GROUP BY category",
    "files": {
        "input": str(directory / "input.ndjson"),
        "output": str(directory / "changes.ndjson"),
        "relation": "input",
        "schema": [{"name": "category", "kind": "Varchar", "nullable": True},
                   {"name": "amount", "kind": "BigInt", "nullable": True}],
    },
    "directory": str(directory / "job"),
    "checkpoint_every": 2,
}
(directory / "job.json").write_text(json.dumps(job))
PY
scripts/native cargo run -p koral -- "$example/job.json"
```

The example's immutable input is strict NDJSON. Inspect its typed changes and
run the same configuration again to verify completed-job restart:

```sh
cat "$example/changes.ndjson"
scripts/native cargo run -p koral -- "$example/job.json"
```

Re-run the identical job config to restore the published checkpoint. Completed
jobs validate recovery and produce no further changes. Output is a versioned
typed **change stream**, with projection-ordered `old`/`new` rows, key bytes,
column types and stable logical IDs—not a final sorted table. Uncheckpointed
output may be truncated on restart; this is not transactional external visibility.

Supported syntax and exact NULL/overflow/input rules are in
[SQL](SQL.md#first-executable-subset); the durable ownership/publication protocol
is in [architecture](ARCHITECTURE.md#file-runner-recovery-protocol). Default byte
limits are 64 KiB per input record, 16 KiB per group key, 64 KiB per group state
and 256 KiB per encoded change. Configurable limits are positive and at most
16 MiB; there are at most 128 schema/projection/group columns. SQL text is at most
64 KiB and job metadata/configuration at most 1 MiB. Default native budgets are
8 MiB block cache, 8 MiB shared write buffers (two memtables), 64 open files,
two background jobs, and 128 KiB per state request. No whole-process RSS or
state-larger-than-RAM qualification is claimed.

## Development

Install the pinned Rust 1.96.0 host toolchain with Rustfmt and Clippy, Python 3,
Git, Bash and `flock` (util-linux). Run the native-free tooling check:

```sh
scripts/dev
```

For the explicit Linux x86_64 native source-build gate, install Docker or Podman
and run `scripts/dev --native` (or `scripts/native`). This uses the pinned Koral
Rust 1.96.0/Bookworm/Clang image, not host archives. `scripts/native cargo check
--workspace --all-targets` is a focused, queued helper, not the full gate.

Both paths share the canonical repository target and build queue. A build wrapper
is not evidence of engine/recovery support. See
[contributing](CONTRIBUTING.md#supported-tooling-checks) for the native profile,
validation requirements and queue/cache handling, and
[architecture](ARCHITECTURE.md#executable-policy) for the guard.
