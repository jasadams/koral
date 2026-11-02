# Koral agent instructions

Read `ARCHITECTURE.md`, `SQL.md`, `docs/support-matrix.md` and `CONTRIBUTING.md`
before implementation. They are the current authorities; do not reconstruct
requirements from donor history or archived plans.

- Implement native SQL. Do not replace engine capabilities with opaque
  application state machines, client-side computation or application UDFs.
- Use one crate per cohesive responsibility, not per SQL function. Standard
  aggregates share `koral-aggregates`; specialist aggregate crates need independent
  state, dependencies or evolution to justify separation. Connectors own their
  crates. Dependencies point inward to contracts; only the composition root links
  implementations.
- Keep application schemas and business rules outside Koral.
- Preserve exact SQL values, types, ordering, clocks, CDC, resource ownership and
  recovery. Obtain owner approval before changing observable semantics or public
  contracts. Contract-preserving repairs do not require inventing new behavior.
- Use one operator implementation across state adapters. No silent RAM fallback,
  extra admission pools, alternate legacy engine or backend-specific SQL.
- Preserve unrelated work. Fetch the default branch before new implementation
  work and use an isolated task branch/worktree from the fetched commit.
- Keep current decisions at HEAD. Update canonical text and tests together;
  remove superseded text. No historical audits, amendment chains or dated plans
  in the documentation tree. Use Git/PR history and external evidence storage.
- Test first for bug repairs. Run applicable checks and obtain independent review
  before every commit. Never claim unexecuted checks passed.
- Do not publish, deploy or alter external data without authorization.

The workspace includes a narrow file/SQL/RocksDB engine slice. Use `scripts/dev`
for native-free tooling checks and `scripts/dev --native` for the full native
gate; `cargo xtask architecture` audits the dependency policy. Focused engine
test passes do not establish a full-gate pass. See `docs/support-matrix.md` for
current support and validation limits, and `CONTRIBUTING.md` for pinned tooling
and shared cache rules.
