# Current implementation support

The repository contains executable shared connector contracts, test-only
conformance models, bounded handover, split-fetcher helpers and a serialized committer
operator driver. **End-to-end SQL job execution is not implemented in Koral.**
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
The `authoring_*` cases additionally register an independent immutable snapshot/page
model and run all three through one public-only discovery/selection/binding and
execution/restore driver. Snapshot pages preserve caller-supplied typed changes;
its immediate sink has no committer, no recoverable writer and process-only,
nontransactional visibility. This is not a third production transport.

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
| CT22 | Independent third connector and public-only generic source/sink binding, execution and opaque recovery | `authoring_public_registry_driver_runs_three_distinct_protocols`, `authoring_public_restore_driver_runs_three_opaque_representations`, `authoring_snapshot_*`, `authoring_review_*`, `authoring_driver_and_third_model_import_only_public_contracts` |

The checkpoint implementation here is bounded DTO/decision/storage-port logic,
not a production coordinator, bootstrap, physical artifact store or durability
qualification. FILEMODEL's marker is recoverable nontransactional completion;
KAFKAMODEL's simulated transaction behavior does not qualify any Kafka client.
Production file modes and Kafka native prepare/resume prerequisites remain unselected.

## Implemented connector infrastructure

The focused Flink port includes handover, native split-fetcher lifecycle, the
source-reader base, source-coordination contexts and a serialized committer
driver plus the coordinator's executor notifier. These helpers are not a
complete graph runtime or production connector. The
[connector-base mapping](../crates/connector-base/README.md) identifies the pinned
source/test files and the owner-approved mappings; the
[runtime mapping](../crates/runtime/README.md) covers the committer and notifier.

| ID | Implemented slice | Executable evidence |
|---|---|---|
| CI1 | Bounded reader/fetcher data handover, persistent availability snapshots, targeted sticky producer wakeup and producer-state reclamation without a registration ceiling | `crates/connector-base/tests/handover.rs`: `flink_37663_woken_putter_does_not_strand_another_putter`, `release_refused_while_parked_and_after_signal_before_resume`, `producer_churn_drops_state_and_does_not_retain_history`, `producer_registration_has_no_fixed_ceiling_but_data_remains_bounded`; callback-reentry unit tests in `src/handover_tests.rs` |
| CI2 | Serialized committer driver with bounded authorized admission, checkpoint ordering, explicit retries and owning acknowledgement handoff | `crates/runtime/tests/committer.rs`: `flink_emit_complete_batches_in_checkpoint_order_and_handoff_ack_obligation`, `flink_all_material_must_arrive_before_effect_and_authorizations_must_match`, `flink_recovery_orders_historical_material_and_cold_lost_ack_rechecks_terminal_evidence`, `flink_retry_exhaustion_stops_and_retains_obligations_instead_of_dropping_checkpoint`; both independent fake committer protocols run in each case |
| CI3 | Direct split-fetcher port: native wakeup, retained fetched batches, explicit recycling, retirement/replacement and owned timeout/join | `crates/connector-base/tests/fetcher.rs`: `flink_full_put_wake_preserves_exact_batch_and_finishes_only_after_enqueue`, `flink_idle_shutdown_requires_final_batch_recycle_not_drop_or_empty_poll`, `flink_close_continues_draining_after_native_batch_recycle_failure`, `flink_replacement_fetcher_starts_while_retired_reader_still_owns_producer`, `flink_close_timeout_keeps_tasks_and_real_native_termination_is_joined` |
| CI4 | Direct source-reader-base port: per-split state, record iteration, finish/recycle ordering, availability/End, snapshot, per-split watermarks and rate limiting | `crates/connector-base/tests/reader.rs`: `flink_reads_multiple_splits_and_transitions_once`, `flink_finished_split_is_released_and_recycled_exactly_once`, `flink_no_more_splits_ends_after_queued_data`, `flink_per_split_watermarks_do_not_pass_a_slow_split`, `flink_gated_rate_limiter_wakes_a_real_awaiting_task_on_checkpoint`, `flink_eof_evaluator_removes_split_and_suppresses_marker` |
| CI5 | Direct source-coordination API and executor-notifier port: reader/enumerator contexts, registration/assignment data, object-safe typed async registration and worker-to-mailbox callback handoff | `crates/connector-base/tests/context.rs`: `reader_context_routes_split_requests_and_source_events`, `enumerator_assign_split_delegates_to_assign_splits`, `typed_call_async_delivers_success_and_error`, `typed_call_async_periodic_delivers_each_result_in_order`, `source_events_are_send_across_the_boundary`; `crates/connector-base/tests/reader.rs`: `flink_reader_context_is_shared_with_the_start_hook`; `crates/runtime/tests/executor_notifier.rs`: `flink_basic_result_runs_callable_on_worker_and_handler_on_notify`, `flink_handler_panic_while_handling_an_error_reaches_the_notify_executor`, `flink_periodic_ticks_deliver_one_result_in_order`, `flink_zero_period_is_rejected_before_registration` |

Run `RUSTC_WRAPPER= scripts/check test -p koral-connector-base --locked` for this
handover slice; use `RUSTC_WRAPPER= scripts/check test -p koral-runtime --locked`
for the committer driver. Its [mapping](../crates/runtime/README.md) records the
upstream scenarios, adaptations and ownership requirements. Tests use trusted
serialized-store fixtures, not a production checkpoint store. Driver completion
transfers the material and durable-acknowledgement obligation to the coordinator;
it is neither a durable acknowledgement nor writer epoch release. Retry triggers,
full actor-scoped participant construction and native task supervision remain
integration responsibilities.

Fetcher tests use mock readers and actual native task execution. The supplied
Tokio runtime and manager must remain alive until tasks are joined; helper
`close(timeout)` may return while tasks remain and is not participant Closed.

Graph-facing reader/coordinator execution, row-credit adaptation, runtime-owned
graph supervision, writer drivers and checkpoint/bootstrap integration are not
implemented; the reader base and coordination contexts are helpers inside
connector-base, and the executor notifier is a runtime helper, not a graph
participant. No runtime reader/enumerator context implementation is claimed yet.
Queue capacity bounds elements, not producer count, batch bytes or whole-process
RSS, and queue emptiness does not signal bounded End.

## Kafka client feasibility

Recoverable Kafka sink commitment is **unsupported through the inspected public
APIs and remains unqualified**. The inspected baseline is rust-rdkafka 0.39.0 /
rdkafka-sys 4.10.0+2.12.1 / bundled librdkafka 2.12.1; librdkafka 2.16.0 was also
inspected. These APIs expose ordinary transactions, but no supported public
export/import/resume lifecycle for fresh-process commitment of an authorized
pending transaction without row replay. Ordinary initialization aborts a previous
in-progress transaction; it can await completion if commit had already begun,
which does not close the publication-before-first-commit crash window.

Primary API evidence:

- [Rust producer lifecycle](https://github.com/fede1024/rust-rdkafka/blob/598ac4ba1f714852bdf4e5685fe10cf5a66e947c/src/producer/mod.rs#L313-L442).
- [Bundled initialization semantics](https://github.com/confluentinc/librdkafka/blob/e1db7eaa517f0a6438bc846a9c49ede73b9ea211/src/rdkafka.h#L10354-L10370).
- [Newer public C lifecycle](https://github.com/confluentinc/librdkafka/blob/c6c9973cf1b25394c58e0cade13a36f386856f77/src/rdkafka.h#L11340-L11723).
- [Flink's private Java-client recovery technique](https://github.com/apache/flink-connector-kafka/blob/2960af0eb26dfac3e224f5edf1db6f867888c62f/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/sink/internal/FlinkKafkaInternalProducer.java#L249-L339)
  is not a supported public Rust recovery API.

This is source/API evidence, not an executed broker/process qualification. The
pinned Rust pair is a research candidate, not an adopted dependency or solution.
KAFKAMODEL qualifies no native client. Any client extension or native qualification
work requires owner approval; the required recovery guarantee is not weakened.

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
