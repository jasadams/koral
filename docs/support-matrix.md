# Current implementation support

The repository contains executable shared connector contracts and test-only
conformance models. **Every runtime capability below is not implemented in Koral.**
There is a Cargo workspace, architecture checker, CI workflow and runnable contract
suite, but no engine executable or production connector/backend. The architecture
and SQL documents, together with `CONTRACTS.md`, define the approved production
target; model conformance is not production delivery evidence.

Each requirement must acquire an owning component, concrete test/fixture IDs and
source-bound validation before its status changes. Parsing alone is insufficient.

## Implemented contract evidence

Run `RUSTC_WRAPPER= scripts/check`; the public-port suite is
`crates/connector-conformance/tests/contracts.rs`. Each paired `file_*`/`kafka_*`
test uses independently implemented models with different recovery representations,
not actual filesystem or broker I/O. Persistent simulated external state survives
participant/decision reconstruction. No conformance dependency enters a core crate.

| ID | Implemented surface | Executable evidence |
|---|---|---|
| CT1 | Immutable typed schemas/coherent changes and row ownership | `exact_arrow_values_and_coherent_multiple_replacements`, `schema_config_and_nested_null_invariants_are_checked`, `row_credit_release_wakes_and_never_splits_complete_changes` |
| CT2 | Bounded versioned typed recovery envelopes | `envelopes_validate_kind_identity_version_digest_and_preallocation_bounds` |
| CT3 | Deterministic config/schema/profile binding, frozen registration and discovery | `file_binding_and_restore_rejections`, `kafka_binding_and_restore_rejections` |
| CT4 | Source accepted cuts, fragmentation/cold restore, bounded End versus unbounded idle | `file_source_contract`, `kafka_source_contract` |
| CT5 | Zero-credit controls, explicit progress and real wake registration | `file_progress_and_credit_wakers`, `kafka_progress_and_credit_wakers` |
| CT6 | Writer/committable separation, repeated epochs and cold lost-ack resolution | `file_writer_epochs_and_cold_commit`, `kafka_writer_epochs_and_cold_commit` |
| CT7 | Ambiguous publication, fencing and exclusive authorization/abandonment | paired `*_ambiguous_publication_and_fencing`, `*_abandonment_excludes_publication`; `durable_decisions_are_scoped_repeatable_and_exclusive_by_preparation`, `mismatched_store_receipt_cannot_issue_authorization`; private-authorization Rustdoc compile-fail test |
| CT8 | Cancel/drop resource ownership, partial-effect poison and authorized pending commitment | paired `*_cancellation_ownership`, `*_cancelled_authorized_commit`, `*_partial_effect_poison_and_stale_callbacks`, `*_stale_committer_callback_is_not_fresh_completion` |
| CT9 | Reusable incremental format ports and encoding continuation | `format_fragment_multirecord_restore_bounds_and_encoder_cursor`, `format_preserves_signed_extremes_and_refuses_without_partial_output`, plus both source and writer model suites |
| CT10 | Classified inward dependencies, selected closures and test-only isolation | `scripts/architecture.py`, offline fixture regressions in `scripts/tests/test_architecture.py` |
| CT11 | Complete bounded durable manifests, frontier discovery and historical commit recovery | `review01_*`, `review02_*`, `review03_*` in `crates/connector-conformance/tests/support/review_regressions.rs`; fresh instances reconstruct only from persisted manifest bytes |
| CT12 | Selected-cut reconciliation, atomic prepare fencing and completion/ownership lifecycle | paired `review04_*`, `review05_*`, `review06_*`, `review07_*`, `review08_*` in that same public-port target |
| CT13 | Visible decimal precision, bounded encoding continuation/refusal and Arrow metadata validity | `review09_*`, paired `review10_*`, `review11_*`, `review12_*`, and `review13_*` in that same target |
| CT14 | Actor-scoped native completions/close, outstanding tickets and independent failure/close latches | paired `review14_*`, `review15_*`, paired `review16_*` |
| CT15 | One-time restore bootstrap and current fenced authority before reconciliation | paired `review17_*`, `review17_restore_leases_consult_live_frontier_and_owner` |
| CT16 | Synchronous decision ambiguity, private token validation, safe codec failure and corruption-safe retention | `review18_*`, paired `review19_*` Commit/Abandon unknown/malformed/artifact matrix, paired `review20_*` restore/live failures with distinct wakers, `review21_*` |
| CT17 | Actor-local source output wakeup on Resume/capture release, independent notices and exhausted-credit suspension | paired `review22_*` distinct-waker tests assert wake before repoll and reject credit-blocked busy loops |
| CT18 | Idempotent abandonment after lost completion/cold external-store reconstruction, bounded terminal evidence without eviction | paired `review23_*` lost-notification/cold-restart and 32-entry capacity-refusal/retry tests |
| CT19 | Bounded public offered profiles, generic selection, explicit prerequisites and sealed configuration policy | `foundation_profiles_are_public_bounded_and_provenance_checked`, `foundation_keyed_profile_byte_boundaries` |
| CT20 | Exact attempt versus connector-declared durable identity; compatible source/writer restore and historical commit rotation | `foundation_identity_golden_vectors`, `foundation_operational_config_does_not_change_recovery_identity`, paired `foundation_*_compatible_restore`, paired `foundation_*_historical_commit_rotation` |
| CT21 | Bounded connector-authored safe diagnostics with independent machine classifications and setup context | `foundation_failure_keeps_actionable_context` |

The checkpoint implementation here is bounded DTO/decision/storage-port logic,
not a production coordinator, bootstrap, physical artifact store or durability
qualification. FILEMODEL's marker is recoverable nontransactional completion;
KAFKAMODEL's simulated transaction behavior does not qualify any Kafka client.
Production file modes and Kafka native prepare/resume prerequisites remain unselected.

## SQL runtime requirements

| ID | Required capability | Intended owner | Status |
|---|---|---|---|
| SC1 | Conditions, arithmetic, CASE, casts and NULL expressions | SQL/native expressions | Not implemented |
| SC2 | String expressions in projection and bounded state updates | Native expressions/state owner | Not implemented |
| SC3 | LIKE_REGEX | SQL/native regex feature | Not implemented |
| AR1 | Typed arrays, cardinality and concatenation | SQL/native array feature | Not implemented |
| JS1 | SQL/JSON extraction and paths | Native SQL/JSON feature | Not implemented |
| JS2 | JSON_OBJECT construction | Native SQL/JSON feature | Not implemented |
| JS3 | JSON_OBJECTAGG | Aggregate JSON-object feature | Not implemented |
| JS4 | Typed JSON_TABLE expansion | Native rowset feature | Not implemented |
| LQ1 | Correlated finite UNNEST | SQL/local-query | Not implemented |
| LQ2 | ARRAY query construction | SQL/local-query | Not implemented |
| LQ3 | Correlated EXISTS/scalar queries | SQL/local-query | Not implemented |
| LQ4 | Finite sets, joins, sorting, VALUES and WITH | SQL/local-query | Not implemented |
| AG1 | Scalar GROUP BY and FILTER | Aggregate features/execution | Not implemented |
| AG2 | Grouped ordered FIRST_VALUE/LAST_VALUE | Selector feature | Not implemented |
| AG3 | Event-time ordering, ties and coherent selectors | Selector feature/clock binding | Not implemented |
| TM1 | UTC date and interval expressions | Native time expressions | Not implemented |
| TM2 | WATERMARK FOR/AS and time lineage | SQL/plan/watermark operator | Not implemented |
| TM3 | EVENT_DATE/EVENT_TIMESTAMP | SQL/trigger-clock expressions | Not implemented |
| TM4 | Maintained calendar FILTER | Calendar/aggregate lifecycle | Not implemented |
| TM5 | Watermark-driven quiet-key updates | Calendar/aggregate lifecycle | Not implemented |
| TM6 | Indefinite retention | Retention/state owner | Not implemented |
| RL1 | Views, CTEs and declared aliases | SQL | Not implemented |
| RL2 | Typed state tables and primary keys | State-table operator/state API | Not implemented |
| RL3 | Keyed lookups, MERGE and captured changes | Serial state owner | Not implemented |
| RL4 | Bounded expressions/local queries inside state updates | Serial state owner/local-query | Not implemented |
| RL5 | Coherent accepted-event result application | Shared change contracts/state owner | Not implemented |
| RL6 | Maintained joins and bounded fanout | Join operator/indexes | Not implemented |
| ST1 | Durable string arrays | Typed state codecs | Not implemented |
| IN1 | Stable CDC and retractions | Input/change contracts/operators | Not implemented |
| AP1 | Externally supplied typed scalar enrichment | Expression registration | Not implemented |

## Additional engine requirements

File/Kafka I/O, TUMBLE/HOP/SESSION lifecycle, bounded backend resources,
RocksDB capture/restore, checkpoint publication/fencing/retention, actual process
and Kafka recovery, and state larger than RAM are also **not implemented or
validated**. Executable architecture enforcement exists for the populated contract
workspace only. Feature-level checks do not replace
composed-query or actual-executable qualification. Application-specific acceptance
remains external and does not define engine business rules.
