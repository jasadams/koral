# Graph Report - flink-connector-runtime  (2026-11-03)

## Corpus Check
- 54 files · ~69,142 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 7 file(s) not represented in the graph (top: (none) 6, .toml 1)

## Summary
- 2016 nodes · 4601 edges · 112 communities (73 shown, 39 thin omitted)
- Extraction: 89% EXTRACTED · 11% INFERRED · 0% AMBIGUOUS · INFERRED: 509 edges (avg confidence: 0.77)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `c6f7e04f`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- checkpoint/src/lib.rs
- ChangeMode
- Owner
- contracts.rs
- ArchitectureTests
- Lines
- Fixture
- Disk
- Submit
- ValidatedConfig
- Invalid
- Decision
- WriterInit
- Invalid
- Store
- types/src/lib.rs
- FailureClass
- owner
- FileModel
- .insert
- Refusal
- steps
- connector-api/src/lib.rs
- Definition
- KafkaModel
- ChangeBatch
- Interface contracts
- ActorClaims
- Invalid
- Invalid
- profiles.rs
- Broker
- SourceOutput
- CommitKey
- Operation
- Notice
- source_profile
- Definition
- operator-api/src/lib.rs
- Koral SQL contract
- Publication
- Koral architecture
- StoreRequest
- config_policy_identity
- SourceCommand
- Lifecycle
- foundation.rs
- AcceptedChange
- review_regressions.rs
- README.md
- Life
- FailureCause
- mod.rs
- Factory
- Resolution
- Contributing
- tests/handover.rs
- .close
- Factory
- CommitResolution
- InvalidCode
- 4. Connectors and the engine
- schema_identity.rs
- super
- Current implementation support
- koral-checkpoint
- Koral
- koral-connector-conformance
- Contextual
- src/handover.rs
- src/committer.rs
- SourceRequirements
- snapshot.rs
- Diagnostic
- authoring.rs
- inline
- ActorId
- Invalid
- Fingerprint
- Handover<T>
- resolve_one
- Reader
- RowCredit
- Life
- Writer
- authenticate
- handover_tests.rs
- sink_profile
- SinkBuilder
- WriterCommand
- ProducerControl
- Probe
- Connector-base handover
- Signal
- koral-connector-base
- tests/committer.rs
- public_driver.rs
- runtime/tests/support/mod.rs
- decision
- runtime/tests/support/mod.rs
- decision
- .unwrap_ready
- model_config_schema
- Runtime committer driver

## God Nodes (most connected - your core abstractions)
1. `Fixture` - 70 edges
2. `owner()` - 61 edges
3. `task()` - 51 edges
4. `ready()` - 39 edges
5. `rig()` - 34 edges
6. `publish()` - 32 edges
7. `prepare()` - 31 edges
8. `FileModel` - 30 edges
9. `KafkaModel` - 30 edges
10. `driver()` - 30 edges

## Surprising Connections (you probably didn't know these)
- `changes()` --references--> `ChangeMode`  [INFERRED]
  crates/connector-api/src/identity.rs → crates/connector-api/src/lib.rs
- `representation()` --references--> `RecoveryRepresentation`  [INFERRED]
  crates/connector-api/src/identity.rs → crates/connector-api/src/lib.rs
- `prerequisites()` --references--> `Requirement`  [INFERRED]
  crates/connector-api/src/identity.rs → crates/connector-api/src/lib.rs
- `bounds()` --references--> `ChangeMode`  [INFERRED]
  crates/connector-api/src/profiles.rs → crates/connector-api/src/lib.rs
- `SourceRequirements` --references--> `ChangeMode`  [INFERRED]
  crates/connector-api/src/profiles.rs → crates/connector-api/src/lib.rs

## Import Cycles
- None detected.

## Communities (112 total, 39 thin omitted)

### Community 0 - "checkpoint/src/lib.rs"
Cohesion: 0.13
Nodes (14): ActorRole, Committer, Source, Writer, ArtifactRef, kinds!, Recovery, RecoveryKind (+6 more)

### Community 2 - "ChangeMode"
Cohesion: 0.09
Nodes (20): ChangeMode, Append, CompleteReplace, KeyedUpsert, Commitment, None, RecoverableMarker, RecoverableTransaction (+12 more)

### Community 3 - "Owner"
Cohesion: 0.22
Nodes (5): AbandonAuthorization, AuthorizedCommit, CommitAuthorization, Committable, Owner

### Community 4 - "contracts.rs"
Cohesion: 0.07
Nodes (46): abandonment_suite(), accepted(), AcceptedQueue, binding_suite(), cancel_suite(), cancelled_commit_suite(), committer_callback_suite(), decisions_suite() (+38 more)

### Community 5 - "ArchitectureTests"
Cohesion: 0.08
Nodes (4): audit(), check(), ArchitectureTests, CheckLauncherTests

### Community 6 - "Lines"
Cohesion: 0.13
Nodes (8): budget(), captured_tail(), decoded(), LineFormat, Lines, scalar(), ScalarText, validate_encoding()

### Community 7 - "Fixture"
Cohesion: 0.07
Nodes (12): default_config(), Fixture, owner(), malformed_restore_decoder(), omitted(), review02_file_omitted_commit_cannot_release(), review02_kafka_omitted_commit_cannot_release(), review20_file_inconsistent_decoder_restore_rejected_before_ready() (+4 more)

### Community 8 - "Disk"
Cohesion: 0.12
Nodes (7): check_state(), Disk, KIND, Marker, PREPARATION_CAPACITY, Reader, Writer

### Community 9 - "Submit"
Cohesion: 0.21
Nodes (6): ResolutionRequest, SinkWriter, Submit, Accepted, Busy, Refused

### Community 10 - "ValidatedConfig"
Cohesion: 0.15
Nodes (12): BindingDescriptor, BindingDescriptor<P>, BindingIdentity, BoundSink, descriptor(), Requirement, SinkBinding, SinkBindRequest (+4 more)

### Community 11 - "Invalid"
Cohesion: 0.16
Nodes (11): encode_key(), Payload, Artifacts, Inline, Reader, Reader<'a>, Recovery<K>, RecoveryIdentity (+3 more)

### Community 12 - "Decision"
Cohesion: 0.09
Nodes (22): CheckpointStore, Decision, Abandoned, Acknowledged, Missing, Published, Recovered, publish_decision() (+14 more)

### Community 13 - "WriterInit"
Cohesion: 0.14
Nodes (4): CommitterInit, SinkFactory, SourceInit, WriterInit

### Community 15 - "Store"
Cohesion: 0.11
Nodes (6): Authority, Persistent, PreparationIdentity, reclaim(), validate_claim(), validate_inventory()

### Community 17 - "FailureClass"
Cohesion: 0.08
Nodes (24): AttemptFailure, CommitResolution, FailureClass, Cancelled, Closed, Fatal, Invalid, PossibleEffects (+16 more)

### Community 18 - "owner"
Cohesion: 0.11
Nodes (23): prepare(), publish(), restore_permit(), accepted(), cold_boot(), recover(), retained_committer_completion(), review01_file_restart_from_only_durable_bytes() (+15 more)

### Community 21 - "Refusal"
Cohesion: 0.11
Nodes (15): AttemptFailure, Cancelled, Closed, Diagnosed, Invalid, PossibleEffects, StaleFence, Refusal (+7 more)

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "connector-api/src/lib.rs"
Cohesion: 0.12
Nodes (12): BoundSource, ConnectorDefinition, DefinitionDescriptor, Discovery, DiscoveryRequest, FrozenConnectors, InputBoundary, Fragment (+4 more)

### Community 24 - "Definition"
Cohesion: 0.10
Nodes (5): Definition, digest(), foundation_identity_golden_vectors(), foundation_keyed_profile_byte_boundaries(), bind_identity()

### Community 26 - "ChangeBatch"
Cohesion: 0.23
Nodes (4): BoundSchema, ChangeBatch, check_nulls(), Limits

### Community 28 - "Interface contracts"
Cohesion: 0.13
Nodes (15): 10. Checkpoint protocol and artifact storage, 11. Applications, composition and cross-cutting services, 12. Required proof of the boundaries, 13. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 5. Record formats and connector transport (+7 more)

### Community 29 - "ActorClaims"
Cohesion: 0.21
Nodes (3): ActorClaims, binding(), identity()

### Community 32 - "Invalid"
Cohesion: 0.14
Nodes (15): charge(), Invalid, Bounds, Change, Diagnosed, Identity, Integrity, Nullability (+7 more)

### Community 33 - "Invalid"
Cohesion: 0.13
Nodes (12): check_keys(), Decoder, DecodeStep, Encoder, EncodeStep, FormatBudget, FormatFactory, FormatState (+4 more)

### Community 34 - "profiles.rs"
Cohesion: 0.12
Nodes (13): bounds(), CapabilityProfile, MAX_PROFILE_BYTES, MAX_PROFILES, offered_contains(), OfferedProfile, OfferedProfile<P>, OfferedProfiles (+5 more)

### Community 36 - "Broker"
Cohesion: 0.12
Nodes (9): Broker, CommitterModel, KIND, Partition, PartitionCursor, Reader, Transaction, TRANSACTION_CAPACITY (+1 more)

### Community 37 - "SourceOutput"
Cohesion: 0.22
Nodes (7): Barrier, SourceCaptured, SourceOutput, Data, End, Progress, WriteInput

### Community 39 - "Operation"
Cohesion: 0.11
Nodes (18): Operation, Abandon, Acquire, BindSink, BindSource, Capture, Close, Commit (+10 more)

### Community 40 - "Notice"
Cohesion: 0.18
Nodes (9): Notice, Controlled, Prepared, Ready, Resolved, SourceCaptured, WriterCaptured, Written (+1 more)

### Community 43 - "operator-api/src/lib.rs"
Cohesion: 0.23
Nodes (7): CancelReason, Requested, SupervisionFailure, CloseReport, Committer, Participant, SourceReader

### Community 44 - "Koral SQL contract"
Cohesion: 0.18
Nodes (11): Calendar maintenance, expiry and retention, Event time and progress, External enrichment and acceptance, Grouped first and last values, Koral SQL contract, Language scope, Relations, changes and native aggregation, Scalar values and predicates (+3 more)

### Community 45 - "Publication"
Cohesion: 0.15
Nodes (11): CommitAcknowledgement, EpochRelease, ManifestLimits, ParticipantRecord, Source, Writer, Publication, PublicationProof (+3 more)

### Community 46 - "Koral architecture"
Cohesion: 0.20
Nodes (10): Aggregate extensions, Connectors and delivery, Current documentation, Enforcement and completion, Expression and local-query boundaries, Koral architecture, Module model, Product boundary (+2 more)

### Community 47 - "StoreRequest"
Cohesion: 0.18
Nodes (9): Decisions, Decisions<S>, RecoveryBounds, StoreRequest, Abandon, Acknowledge, Publish, Recover (+1 more)

### Community 48 - "config_policy_identity"
Cohesion: 0.13
Nodes (16): changes(), config_policy_identity(), config_values_identity(), prerequisites(), representation(), text(), ConfigField, ConfigSchema (+8 more)

### Community 49 - "SourceCommand"
Cohesion: 0.18
Nodes (9): CaptureRelease, Failed, Published, SourceCommand, Capture, Finish, Pause, Release (+1 more)

### Community 50 - "Lifecycle"
Cohesion: 0.18
Nodes (10): Lifecycle, Capturing, Closed, Closing, Ended, Paused, Poisoned, Prepared (+2 more)

### Community 51 - "foundation.rs"
Cohesion: 0.18
Nodes (12): assert_source_row(), config_for(), foundation_failure_keeps_actionable_context(), foundation_file_compatible_restore(), foundation_file_historical_commit_rotation(), foundation_kafka_compatible_restore(), foundation_kafka_historical_commit_rotation(), foundation_operational_config_does_not_change_recovery_identity() (+4 more)

### Community 52 - "AcceptedChange"
Cohesion: 0.14
Nodes (10): AcceptedChange, EventClock, Progress, RowImage, RowRef, RowTransition, TriggerContext, Ambiguous (+2 more)

### Community 53 - "review_regressions.rs"
Cohesion: 0.05
Nodes (70): ready(), abandon_retry(), artifacts(), cancel_chunked(), checked_array(), chunks(), close_after_failure(), close_committer_after_failure() (+62 more)

### Community 56 - "FailureCause"
Cohesion: 0.18
Nodes (11): FailureCause, Authentication, IncompatibleState, Integrity, Internal, InvalidInput, Permission, ResourceLimit (+3 more)

### Community 57 - "mod.rs"
Cohesion: 0.12
Nodes (6): Counter, LIMITS, MANIFEST, RECOVERY, RESTART, Signal

### Community 59 - "Resolution"
Cohesion: 0.33
Nodes (3): Resolution, Abandon, Commit

### Community 60 - "Contributing"
Cohesion: 0.29
Nodes (7): Changes and verification, Connector authoring proof, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "tests/handover.rs"
Cohesion: 0.16
Nodes (18): after_wake(), all_consumers_are_notified_but_availability_is_not_a_reservation(), availability_snapshots_survive_drain_and_late_subscription(), basics_fifo_capacity_and_empty_poll(), cancellation_returns_registration_and_drops_only_unqueued_owned_item(), cancelled_parked_or_signalled_putter_does_not_strand_another(), concurrent_empty_poll_subscription_race_never_loses_a_wake(), concurrent_producers_and_consumers_deliver_every_value_once() (+10 more)

### Community 64 - "CommitResolution"
Cohesion: 0.25
Nodes (7): CommitResolution, AlreadyCommitted, Committed, Diagnosed, Fatal, InDoubt, Retryable

### Community 65 - "InvalidCode"
Cohesion: 0.18
Nodes (11): InvalidCode, Bounds, Change, Identity, Integrity, Nullability, Reference, Schema (+3 more)

### Community 67 - "4. Connectors and the engine"
Cohesion: 0.50
Nodes (4): 4. Connectors and the engine, Binding and capabilities, Sink execution, preparation and commit, Source execution and recovery

### Community 68 - "schema_identity.rs"
Cohesion: 0.33
Nodes (6): canonical_metadata(), text(), data_type(), field(), supported_arrow_identity_byte_vectors(), unit()

### Community 70 - "Current implementation support"
Cohesion: 0.33
Nodes (6): Additional engine requirements, Current implementation support, Implemented connector infrastructure, Implemented contract evidence, Kafka client feasibility, SQL runtime requirements

### Community 71 - "koral-checkpoint"
Cohesion: 0.90
Nodes (5): koral-checkpoint, koral-connector-api, koral-operator-api, koral-runtime, koral-types

### Community 72 - "Koral"
Cohesion: 0.67
Nodes (3): Check the contracts, Koral, Project contracts

### Community 75 - "Contextual"
Cohesion: 0.27
Nodes (3): Contextual, Contextual<C>, Invalid

### Community 76 - "src/handover.rs"
Cohesion: 0.16
Nodes (7): ActivePut, Availability, Available, Inner, Lifecycle, ProducerState, QueueState

### Community 77 - "src/committer.rs"
Cohesion: 0.07
Nodes (24): Admission, Accepted, Busy, Refused, Bounds, CommitterOperator, CommitterOperator<C>, Completion (+16 more)

### Community 78 - "SourceRequirements"
Cohesion: 0.10
Nodes (19): Boundedness, Bounded, Unbounded, ClockSupport, None, PreservedTrigger, PreservedTriggerAndProgress, IdentitySupport (+11 more)

### Community 79 - "snapshot.rs"
Cohesion: 0.13
Nodes (6): BeforeWrite, KIND, Page, RECOVERY, Shared, Snapshot

### Community 81 - "authoring.rs"
Cohesion: 0.13
Nodes (22): authoring_public_registry_driver_runs_three_distinct_protocols(), authoring_public_restore_driver_runs_three_opaque_representations(), authoring_review_close_preserves_accepted_write_capture_and_control_notices(), authoring_review_failed_capture_survives_cancellation_before_and_after_failure(), authoring_review_fence_between_admission_and_effect_refuses_unchanged(), authoring_review_readiness_wakes_distinct_output_without_pending_self_wakes(), authoring_snapshot_accepts_caller_schema_not_application_field_names(), authoring_snapshot_bounded_sink_refuses_unchanged_input_and_drains() (+14 more)

### Community 84 - "Invalid"
Cohesion: 0.14
Nodes (4): Definition, identity(), sink_profile(), source_profile()

### Community 86 - "Handover<T>"
Cohesion: 0.18
Nodes (6): Handover, Handover<T>, Producer, PutError, Interrupted, Released

### Community 87 - "resolve_one"
Cohesion: 0.10
Nodes (7): abandon_authorization(), AmbiguousSubmit, ready_life(), resolve_one(), resolve_with(), review08_control_memory_and_duplicate_tracking_bounded(), Store

### Community 89 - "RowCredit"
Cohesion: 0.16
Nodes (3): LeasedBatch, RowCredit, RowLease

### Community 92 - "authenticate"
Cohesion: 0.22
Nodes (3): authenticate(), diagnostic(), SourceBuilder

### Community 96 - "WriterCommand"
Cohesion: 0.25
Nodes (7): CaptureRequest, WriterCommand, Capture, FailCapture, Finish, Prepare, Release

### Community 99 - "Connector-base handover"
Cohesion: 0.40
Nodes (5): API and ownership, Connector-base handover, Integration gaps, Pinned upstream and adaptations, Upstream test mapping

### Community 100 - "Signal"
Cohesion: 0.09
Nodes (6): Effect, Mail, Port, resolution(), Signal, Work

### Community 103 - "tests/committer.rs"
Cohesion: 0.21
Nodes (41): Batch, accepted(), admission_checks_full_actor_binding_and_stale_authorization(), bounded_admission_counts_unread_completions_and_returns_unchanged_busy_input(), bounds(), busy_and_diagnosed_refusal_preserve_obligations_without_busy_spin(), cancellation_finish_and_drop_never_dispatch_or_abandon_queued_obligations(), complete() (+33 more)

### Community 104 - "public_driver.rs"
Cohesion: 0.12
Nodes (12): assert_batch(), bind(), Case, decide(), exercise(), exercise_restore(), Harness, recover() (+4 more)

### Community 106 - "decision"
Cohesion: 0.11
Nodes (5): Recovered, decision(), NoRestore, Once, Store

### Community 107 - "runtime/tests/support/mod.rs"
Cohesion: 0.11
Nodes (13): binding(), External, Marker, Transaction, identity(), limits(), participant!, manifest_limits() (+5 more)

### Community 108 - "decision"
Cohesion: 0.17
Nodes (5): capture(), decision(), release_source(), WrongReceipt, review17_restore_leases_consult_live_frontier_and_owner()

### Community 112 - "Runtime committer driver"
Cohesion: 0.50
Nodes (4): Ownership and integration, Runtime committer driver, Translated tests, Upstream mapping and adaptations

## Knowledge Gaps
- **194 isolated node(s):** `Source`, `Writer`, `Committer`, `Publish`, `Recover` (+189 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 592 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **39 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Fixture` connect `Fixture` to `contracts.rs`, `source_profile`, `authoring.rs`, `owner`, `FileModel`, `foundation.rs`, `review_regressions.rs`, `resolve_one`, `KafkaModel`, `sink_profile`, `mod.rs`?**
  _High betweenness centrality (0.056) - this node is a cross-community bridge._
- **Are the 45 inferred relationships involving `Fixture` (e.g. with `abandonment_suite()` and `binding_suite()`) actually correct?**
  _`Fixture` has 45 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Source`, `Writer`, `Committer` to the rest of the system?**
  _194 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `checkpoint/src/lib.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.13 - nodes in this community are weakly interconnected._
- **Why does `Invalid` connect `Invalid` to `InvalidCode`, `schema_identity.rs`, `Contextual`, `Diagnostic`, `types/src/lib.rs`, `ChangeBatch`?**
  _High betweenness centrality (0.040) - this node is a cross-community bridge._
- **Are the 51 inferred relationships involving `owner()` (e.g. with `abandonment_suite()` and `binding_suite()`) actually correct?**
  _`owner()` has 51 INFERRED edges - model-reasoned connections that need verification._
- **Should `ChangeMode` be split into smaller, more focused modules?**
  _Cohesion score 0.09090909090909091 - nodes in this community are weakly interconnected._