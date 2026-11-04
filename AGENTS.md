# Koral agent instructions

Read `ARCHITECTURE.md`, `CONTRACTS.md`, `SQL.md`, `docs/support-matrix.md`,
`docs/flink-port.md` and `CONTRIBUTING.md` before implementation. They are the current authorities; do not reconstruct
requirements from donor history or archived plans.

- Implement native SQL. Do not replace engine capabilities with opaque
  application state machines, client-side computation or application UDFs.
- Use one crate per cohesive responsibility, not per SQL function. Standard
  aggregates share `koral-aggregates`; specialist aggregate crates need independent
  state, dependencies or evolution to justify separation. Connectors own their
  crates. Dependencies point inward to contracts; only the composition root links
  implementations.
- Keep application schemas and business rules outside Koral.
- Satisfy the interface obligations and substitution requirements in `CONTRACTS.md`
  before accepting an engine boundary. Concrete connector/backend recovery state
  must not become common engine fields or connector-specific coordinator logic.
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

The repository implements connector contracts and test-only models, not an engine.
Use `scripts/check` for the maintained Rust-only checks. Do not invent executable,
native backend, production connector or SQL runtime commands.
