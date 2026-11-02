# Graph Report - foundation-tightening  (2026-11-03)

## Corpus Check
- 41 files · ~55,370 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 3 file(s) not represented in the graph (top: (none) 2, .toml 1)

## Summary
- 1682 nodes · 3738 edges · 96 communities (62 shown, 34 thin omitted)
- Extraction: 88% EXTRACTED · 12% INFERRED · 0% AMBIGUOUS · INFERRED: 436 edges (avg confidence: 0.77)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `637e7f60`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- checkpoint/src/lib.rs
- inline
- connector-api/src/lib.rs
- Owner
- contracts.rs
- ArchitectureTests
- Lines
- Fixture
- Disk
- Submit
- ValidatedConfig
- Recovery<K>
- Decision
- WriterInit
- Store
- types/src/lib.rs
- FailureClass
- rig
- FileModel
- .insert
- Refusal
- steps
- connector-api/src/lib.rs
- Definition
- KafkaModel
- ChangeBatch
- Interface contracts
- identity
- Invalid
- FormatState
- profiles.rs
- Invalid
- Broker
- operator-api/src/lib.rs
- CommitKey
- Operation
- Notice
- source_profile
- Definition
- Participant
- Koral SQL contract
- Publication
- Koral architecture
- StoreRequest
- ConfigSchema
- WriterCommand
- Lifecycle
- schema
- TriggerContext
- review_regressions.rs
- README.md
- Life
- FailureCause
- mod.rs
- setup_auth
- Resolution
- Contributing
- mismatched_store_receipt_cannot_issue_authorization
- Life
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
- public_driver.rs
- ChangeMode
- snapshot.rs
- Diagnostic
- authoring.rs
- ActorId
- Invalid
- BoundSchema
- AmbiguousSubmit
- model_config_schema
- Life
- RowCredit
- .poll_output
- Writer
- .create
- CancelReason
- sink_profile
- SinkBuilder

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
10. `schema()` - 29 edges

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

## Communities (96 total, 34 thin omitted)

### Community 0 - "checkpoint/src/lib.rs"
Cohesion: 0.13
Nodes (14): ActorRole, Committer, Source, Writer, ArtifactRef, kinds!, Recovery, RecoveryKind (+6 more)

### Community 2 - "connector-api/src/lib.rs"
Cohesion: 0.09
Nodes (20): ChangeMode, Append, CompleteReplace, KeyedUpsert, Commitment, None, RecoverableMarker, RecoverableTransaction (+12 more)

### Community 3 - "Owner"
Cohesion: 0.22
Nodes (5): AbandonAuthorization, AuthorizedCommit, CommitAuthorization, Committable, Owner

### Community 4 - "contracts.rs"
Cohesion: 0.07
Nodes (44): abandonment_suite(), accepted(), AcceptedQueue, binding_suite(), cancel_suite(), cancelled_commit_suite(), capture(), committer_callback_suite() (+36 more)

### Community 5 - "ArchitectureTests"
Cohesion: 0.09
Nodes (4): audit(), check(), ArchitectureTests, CheckLauncherTests

### Community 6 - "Lines"
Cohesion: 0.13
Nodes (8): budget(), captured_tail(), decoded(), LineFormat, Lines, scalar(), ScalarText, validate_encoding()

### Community 7 - "Fixture"
Cohesion: 0.08
Nodes (9): default_config(), Fixture, owner(), component_scope(), omitted(), review02_file_omitted_commit_cannot_release(), review02_kafka_omitted_commit_cannot_release(), review04_file_recovery_target_is_component_owned() (+1 more)

### Community 8 - "Disk"
Cohesion: 0.13
Nodes (6): Disk, KIND, Marker, PREPARATION_CAPACITY, Reader, Writer

### Community 9 - "Submit"
Cohesion: 0.21
Nodes (7): Committer, ResolutionRequest, SinkWriter, Submit, Accepted, Busy, Refused

### Community 10 - "ValidatedConfig"
Cohesion: 0.15
Nodes (12): BindingDescriptor, BindingDescriptor<P>, BindingIdentity, BoundSink, descriptor(), Requirement, SinkBinding, SinkBindRequest (+4 more)

### Community 11 - "Recovery<K>"
Cohesion: 0.16
Nodes (11): encode_key(), Payload, Artifacts, Inline, Reader, Reader<'a>, Recovery<K>, RecoveryIdentity (+3 more)

### Community 12 - "Decision"
Cohesion: 0.09
Nodes (22): CheckpointStore, Decision, Abandoned, Acknowledged, Missing, Published, Recovered, publish_decision() (+14 more)

### Community 13 - "WriterInit"
Cohesion: 0.14
Nodes (4): CommitterInit, SinkFactory, SourceInit, WriterInit

### Community 15 - "Store"
Cohesion: 0.10
Nodes (6): Authority, Persistent, PreparationIdentity, reclaim(), validate_claim(), validate_inventory()

### Community 16 - "types/src/lib.rs"
Cohesion: 0.12
Nodes (7): EventClock, ids!, Progress, RowImage, RowRef, RowTransition, validate_type()

### Community 17 - "FailureClass"
Cohesion: 0.08
Nodes (24): AttemptFailure, CommitResolution, FailureClass, Cancelled, Closed, Fatal, Invalid, PossibleEffects (+16 more)

### Community 18 - "rig"
Cohesion: 0.08
Nodes (36): decision(), prepare(), publish(), release_source(), restore_permit(), accepted(), abandon_authorization(), close_committer_after_failure() (+28 more)

### Community 21 - "Refusal"
Cohesion: 0.11
Nodes (15): AttemptFailure, Cancelled, Closed, Diagnosed, Invalid, PossibleEffects, StaleFence, Refusal (+7 more)

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "connector-api/src/lib.rs"
Cohesion: 0.12
Nodes (12): BoundSource, ConnectorDefinition, DefinitionDescriptor, Discovery, DiscoveryRequest, FrozenConnectors, InputBoundary, Fragment (+4 more)

### Community 26 - "ChangeBatch"
Cohesion: 0.27
Nodes (4): AcceptedChange, ChangeBatch, check_nulls(), Limits

### Community 28 - "Interface contracts"
Cohesion: 0.13
Nodes (15): 10. Checkpoint protocol and artifact storage, 11. Applications, composition and cross-cutting services, 12. Required proof of the boundaries, 13. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 5. Record formats and connector transport (+7 more)

### Community 29 - "identity"
Cohesion: 0.21
Nodes (3): ActorClaims, binding(), identity()

### Community 32 - "Invalid"
Cohesion: 0.13
Nodes (15): charge(), Invalid, Bounds, Change, Diagnosed, Identity, Integrity, Nullability (+7 more)

### Community 33 - "FormatState"
Cohesion: 0.13
Nodes (12): check_keys(), Decoder, DecodeStep, Encoder, EncodeStep, FormatBudget, FormatFactory, FormatState (+4 more)

### Community 34 - "profiles.rs"
Cohesion: 0.12
Nodes (13): bounds(), CapabilityProfile, MAX_PROFILE_BYTES, MAX_PROFILES, offered_contains(), OfferedProfile, OfferedProfile<P>, OfferedProfiles (+5 more)

### Community 36 - "Broker"
Cohesion: 0.10
Nodes (10): Broker, CommitterModel, Factory, KIND, Partition, PartitionCursor, Reader, Transaction (+2 more)

### Community 37 - "operator-api/src/lib.rs"
Cohesion: 0.19
Nodes (7): Barrier, SourceCaptured, SourceOutput, Data, End, Progress, WriteInput

### Community 39 - "Operation"
Cohesion: 0.11
Nodes (18): Operation, Abandon, Acquire, BindSink, BindSource, Capture, Close, Commit (+10 more)

### Community 40 - "Notice"
Cohesion: 0.18
Nodes (9): Notice, Controlled, Prepared, Ready, Resolved, SourceCaptured, WriterCaptured, Written (+1 more)

### Community 42 - "Definition"
Cohesion: 0.10
Nodes (5): digest(), foundation_identity_golden_vectors(), foundation_keyed_profile_byte_boundaries(), Definition, bind_identity()

### Community 43 - "Participant"
Cohesion: 0.25
Nodes (3): CloseReport, Participant, SourceReader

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

### Community 48 - "ConfigSchema"
Cohesion: 0.13
Nodes (16): changes(), config_policy_identity(), config_values_identity(), prerequisites(), representation(), text(), ConfigField, ConfigSchema (+8 more)

### Community 49 - "WriterCommand"
Cohesion: 0.12
Nodes (16): CaptureRelease, Failed, Published, CaptureRequest, SourceCommand, Capture, Finish, Pause (+8 more)

### Community 50 - "Lifecycle"
Cohesion: 0.20
Nodes (10): Lifecycle, Capturing, Closed, Closing, Ended, Paused, Poisoned, Prepared (+2 more)

### Community 51 - "schema"
Cohesion: 0.17
Nodes (13): assert_source_row(), config_for(), foundation_failure_keeps_actionable_context(), foundation_file_compatible_restore(), foundation_file_historical_commit_rotation(), foundation_kafka_compatible_restore(), foundation_kafka_historical_commit_rotation(), foundation_operational_config_does_not_change_recovery_identity() (+5 more)

### Community 52 - "TriggerContext"
Cohesion: 0.40
Nodes (4): TriggerContext, Ambiguous, None, Single

### Community 53 - "review_regressions.rs"
Cohesion: 0.05
Nodes (70): task(), ready(), abandon_retry(), artifacts(), cancel_chunked(), checked_array(), chunks(), close_after_failure() (+62 more)

### Community 56 - "FailureCause"
Cohesion: 0.18
Nodes (11): FailureCause, Authentication, IncompatibleState, Integrity, Internal, InvalidInput, Permission, ResourceLimit (+3 more)

### Community 57 - "mod.rs"
Cohesion: 0.11
Nodes (6): Counter, LIMITS, MANIFEST, RECOVERY, RESTART, Signal

### Community 59 - "Resolution"
Cohesion: 0.33
Nodes (3): Resolution, Abandon, Commit

### Community 60 - "Contributing"
Cohesion: 0.29
Nodes (7): Changes and verification, Connector authoring proof, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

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
Cohesion: 0.40
Nodes (5): Additional engine requirements, Current implementation support, Implemented contract evidence, Kafka client feasibility, SQL runtime requirements

### Community 71 - "koral-checkpoint"
Cohesion: 1.00
Nodes (4): koral-checkpoint, koral-connector-api, koral-operator-api, koral-types

### Community 72 - "Koral"
Cohesion: 0.67
Nodes (3): Check the contracts, Koral, Project contracts

### Community 75 - "Contextual"
Cohesion: 0.27
Nodes (3): Contextual, Contextual<C>, Invalid

### Community 77 - "public_driver.rs"
Cohesion: 0.12
Nodes (12): assert_batch(), bind(), Case, decide(), exercise(), exercise_restore(), Harness, recover() (+4 more)

### Community 78 - "ChangeMode"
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

### Community 89 - "RowCredit"
Cohesion: 0.15
Nodes (3): LeasedBatch, RowCredit, RowLease

### Community 92 - ".create"
Cohesion: 0.22
Nodes (3): authenticate(), diagnostic(), SourceBuilder

### Community 93 - "CancelReason"
Cohesion: 0.50
Nodes (3): CancelReason, Requested, SupervisionFailure

## Knowledge Gaps
- **188 isolated node(s):** `Source`, `Writer`, `Committer`, `Publish`, `Recover` (+183 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 526 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **34 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Fixture` connect `Fixture` to `contracts.rs`, `source_profile`, `authoring.rs`, `rig`, `FileModel`, `schema`, `review_regressions.rs`, `KafkaModel`, `sink_profile`, `mod.rs`?**
  _High betweenness centrality (0.074) - this node is a cross-community bridge._
- **Are the 45 inferred relationships involving `Fixture` (e.g. with `abandonment_suite()` and `binding_suite()`) actually correct?**
  _`Fixture` has 45 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Source`, `Writer`, `Committer` to the rest of the system?**
  _188 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `checkpoint/src/lib.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.13 - nodes in this community are weakly interconnected._
- **Why does `Invalid` connect `Invalid` to `InvalidCode`, `schema_identity.rs`, `Contextual`, `Diagnostic`, `types/src/lib.rs`, `BoundSchema`, `ChangeBatch`?**
  _High betweenness centrality (0.049) - this node is a cross-community bridge._
- **Are the 51 inferred relationships involving `owner()` (e.g. with `abandonment_suite()` and `binding_suite()`) actually correct?**
  _`owner()` has 51 INFERRED edges - model-reasoned connections that need verification._
- **Should `inline` be split into smaller, more focused modules?**
  _Cohesion score 0.1380952380952381 - nodes in this community are weakly interconnected._