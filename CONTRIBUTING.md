# Contributing

## Read the contracts

Read [architecture](ARCHITECTURE.md), [SQL](SQL.md) and the
[support matrix](docs/support-matrix.md). The workspace includes the architecture
guard, development tooling and a narrow file/SQL/RocksDB engine library and CLI.
The support matrix distinguishes tested engine behavior from full-gate status;
focused engine tests do not replace the architecture and native acceptance gates.

Do not create dozens of empty crates. Land real capabilities in independently
reviewed, tested increments. Retain executable file/SQL/RocksDB recovery and
independent aggregate-extension tests as contracts evolve. Kafka must prove its
own broker/transaction recovery through the actual executable before support is
claimed.

## Extending the engine

- Use one crate per cohesive responsibility with a classified role and allowed
  inward dependencies, not one crate per SQL function. Standard COUNT, SUM, AVG
  and MIN/MAX belong in `koral-aggregates` internal modules with shared helpers.
  Separate specialist aggregate crates only when independent state, dependencies
  or evolution justify it. Connectors own their crates; do not add empty packages
  or `basic`/`advanced` dumping grounds.
- Supply its definition, capabilities, state/protocol identity where relevant,
  construction-time registration and conformance cases.
- Reuse generic operators, state interfaces and checkpoint machinery. Do not add
  concrete-function/connector switches in core or copy SQL behavior per backend.
- Each aggregate must own actual-expression eligibility and state-layout bounds,
  not only an arithmetic function. A connector must state exact delivery assumptions.
- Keep application schemas, enrichment policies and external fixtures outside
  Koral. The shared harness accepts caller-supplied input and expected output.

## Changes and verification

Fetch the remote default branch and create an isolated task branch/worktree from
that fetched commit before implementation. Preserve unrelated local work. Read
the applicable instructions there. Obtain independent review before every commit.

Write a failing regression before repairing a bug. Preserve exact values, types,
change identities, time/order semantics, resource ownership and recovery. Obtain
owner approval before changing observable semantics or public contracts; a test
failure alone does not authorize another feature or policy.

## Supported tooling checks

Install Rust **1.96.0** with `rustfmt` and `clippy` (the pinned minimal host
toolchain), Python 3, Git, Bash and util-linux `flock`. From the checkout root:

```sh
scripts/dev
```

This entrypoint runs script orchestration tests, workspace formatting, locked
`xtask`/all-target compilation, Clippy with warnings denied, nonzero tooling
tests and `cargo xtask architecture`. The committed lockfile and exact direct
tooling pins are required. Only `xtask` is compiled by this native-free gate;
adding engine workspace members must not turn it into a native build. The audit
uses locked, offline Cargo metadata with all features and no platform filter;
`cargo fetch --locked` first populates the ordinary root workspace registry
metadata without compiling native dependencies. Both full gates then run
`cargo xtask architecture` strictly offline against that fetched lockfile and
stop before the audit if root fetch fails. The guard checks the actual resolved
workspace graph with all workspace features/targets and all local declarations;
there is no supplemental artifact, generator, separate fetch command or audit of
an unused external optional-dependency universe. It does not compile fixture
workspaces.

Architecture fixtures default to uniquely owned temporary directories
under the absolute canonical `CARGO_TARGET_DIR`, and clean up only their own
directory on drop. These are test inputs, not alternate compiled-artifact caches;
the maintained gates do not add a second scratch-directory manager.

The script uses the machine `rust-build` queue when installed, otherwise a
repository-local `flock`. All linked worktrees use the main repository's `target`
directory and lock. Do not bypass the queue, create per-ticket target caches or
discard shared caches. On a checkout-path switch, the script refreshes source
input mtimes under the lock to avoid stale sibling artifacts; it does not delete
cached outputs. Invoke standalone Cargo commands under the same machine queue;
the maintained script is the full verification gate.

### Native source checks (Linux x86_64)

Install Docker or Podman, plus the host Python/Git/Bash/flock prerequisites above.
Host Rust/Clang is not required for this path. Run:

```sh
scripts/dev --native
# Equivalent full gate:
scripts/native
# Focused iteration only (not a replacement for the full gate):
scripts/native cargo check --workspace --all-targets
scripts/native cargo test --workspace --all-targets
```

This builds `Dockerfile.native` locally and runs workspace formatting, locked
workspace/all-target check, warnings-denied Clippy, and the architecture audit.
It separately discovers `cargo test --locked -p koral --test recovery -- --list`
and its ignored-only list, requires at least one **nonignored** `process_`/`crash_`
recovery acceptance test, and executes that integration target before the full
nonzero workspace suite (including ignored tests). Architecture/xtask tests
cannot satisfy the recovery selection requirement.
Failures stop the gate. The Koral-owned image pins official Rust **1.96.0**
Bookworm Linux/amd64 by manifest digest and Debian packages by the **20260624**
snapshot. It installs Clang/libclang 14, CMake, pkg-config, build-essential and
LZ4 development headers. The source-build dependency contract is `rocksdb =
"=0.24.0"` with default features disabled and `bindgen-runtime,lz4` enabled;
the lockfile must resolve `librocksdb-sys 0.17.3+10.4.2`. Before making a native-mode
claim, the gate checks the actual backend/workspace manifests, normalized locked
Cargo metadata, production reachability and exact resolved RocksDB/sys feature
sets (static linkage, runtime bindgen and LZ4 only).

The only supported native mode is **source compilation**: bundled RocksDB and
LZ4 sources, Clang, standard Cargo dev/test profiles with debug information off,
and two build jobs. No prebuilt native archive mode or donor repository is used.
Host archive hints/compiler flags are not forwarded; the container also clears
RocksDB/compression archive environment variables before invoking Cargo. Cargo
configuration may not reintroduce archive/compiler/target/profile overrides. A cached
image from another project is not an alternative supported build receipt.

Native checks and focused `cargo check|clippy|test|build|run|fetch` helpers enter the
same machine queue/repository lock and mount the same canonical `target` and Cargo
registry/git caches. Helpers add `--locked`; target-directory, manifest, Cargo
configuration and profile overrides (including `-r`/combined release aliases) are
rejected. Internal invocation checks the canonical target and lock descriptor's
device/inode and acquires/reenters that flock; an unrelated fd9 is not a reservation.
Do not run a second build to
bypass a queued build. No broad cache deletion or signalling other jobs is needed.
Podman is preferred automatically; set `KORAL_CONTAINER_ENGINE=docker` or `podman`
to select explicitly. Native output records source commit/input digest, actual
image ID, mode/profile and queue/image/check/test timings. Retain run output
outside the documentation tree when attaching acceptance evidence.

For the owned local **Podman build container only**, SELinux label separation is
disabled with `--security-opt label=disable` so existing shared bind mounts remain
accessible on enforcing hosts. This trades container-level SELinux label isolation
for access to the shared checkout/target/caches; it does not mutate host file
labels (`:z`/`:Z` are not used) or host SELinux policy. The Podman source mount is
read-only, with the canonical target separately writable. Existing user-namespace,
capability, PID and network isolation is unchanged; no privileged or host-PID mode
is used. Docker behavior is unchanged.

The queued Python supervisor owns one unique container name and retains the
machine command reservation and repository lock through container stop, confirmed
not-running state, wait and removal. INT/TERM cancellation during creation never
starts native work; cancellation during execution or SIGKILL of the **attached
OCI client** triggers the same cleanup before the supervisor returns. If the
daemon cannot confirm shutdown, the supervisor retains the reservation rather
than permit overlapping native work. Do not forcibly kill the supervisor or its
entire process tree: SIGKILL of the supervisor itself, host loss and daemon failure
cannot be made safe by a signal handler, and are not claimed as wrapper guarantees.

Under the same lock, a changed image/compiler/configuration/profile identity
invalidates only `librocksdb-sys` and `lz4-sys` through package-scoped Cargo clean.
The rest of the canonical target remains intact. This prevents Cargo reusing C++
outputs when a compiler or image changes at the same path.

The wrapper and CI path alone do not establish native engine, recovery, Kafka or
SASL availability. Only an executed native gate against implemented engine tests
establishes the corresponding validation; see the support matrix.

Required gates are architecture policy, formatting, affected compilation/Clippy
and contract tests with expected nonzero selection. Relevant state/broker/resource
changes also need their real fault/recovery gates. The GitHub `Checks` workflow
runs both entrypoints on every push and PR. `Tooling and architecture` and
`Native source and recovery` must both be required in branch protection. The latter
must not be skipped or replaced by tooling-only tests. Relevant runtime fault
and recovery acceptance remains required beyond wrapper orchestration tests.
Never present prepared/ignored/unrun cases as passes.

## Documentation

Keep current decisions at HEAD. Update the owning canonical document and tests
in the same change; remove superseded wording. Do not add historical audits,
dated plans, decision diaries, amendment files or duplicate specifications.
Use Git/PR history for chronology and external storage for raw evidence.

Update the support matrix only with actual implementation/validation. An agreed
SQL contract or a parser test does not establish end-to-end execution support.
