# Graph Report - connector-contracts  (2026-11-03)

## Corpus Check
- 31 files · ~41,776 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 3 file(s) not represented in the graph (top: (none) 2, .toml 1)

## Summary
- 1264 nodes · 2844 edges · 85 communities (59 shown, 26 thin omitted)
- Extraction: 86% EXTRACTED · 14% INFERRED · 0% AMBIGUOUS · INFERRED: 389 edges (avg confidence: 0.79)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `50ef8577`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- checkpoint/src/lib.rs
- connector-api/src/lib.rs
- Publication
- contracts.rs
- ArchitectureTests
- Lines
- Fixture
- Disk
- Submit
- BoundSchema
- Recovery<K>
- Decision
- WriterInit
- Invalid
- Store
- types/src/lib.rs
- Commitment
- publish
- FileModel
- .insert
- Refusal
- steps
- ConnectorDefinition
- Definition
- KafkaModel
- BoundSchema
- Interface contracts
- ActorClaims
- Invalid
- Fingerprint
- InputBoundary
- Broker
- SourceOutput
- .inspect
- omitted
- Notice
- .drop
- Definition
- Participant
- Koral SQL contract
- Publication
- Koral architecture
- StoreRequest
- ValidatedConfig
- SourceCommand
- Lifecycle
- ChangeBatch
- AcceptedChange
- review_regressions.rs
- README.md
- Life
- Broker
- mod.rs
- Resolution
- Contributing
- stale_restore_release
- .close
- inline
- CommitResolution
- descriptor
- 4. Connectors and the engine
- .new
- identity
- Current implementation support
- koral-checkpoint
- Koral
- koral-connector-conformance
- BoundSource
- sink_profile
- ClockSupport
- Durability
- IdentitySupport
- Replay
- ActorId
- checked_array

## God Nodes (most connected - your core abstractions)
1. `Fixture` - 66 edges
2. `owner()` - 59 edges
3. `task()` - 50 edges
4. `ready()` - 46 edges
5. `rig()` - 34 edges
6. `publish()` - 30 edges
7. `accepted()` - 29 edges
8. `prepare()` - 29 edges
9. `FileModel` - 28 edges
10. `KafkaModel` - 28 edges

## Surprising Connections (you probably didn't know these)
- `cold_boot()` --calls--> `ready()`  [INFERRED]
  crates/connector-conformance/tests/support/review_regressions.rs → crates/connector-conformance/tests/contracts.rs
- `control_reopens_output()` --calls--> `ready()`  [INFERRED]
  crates/connector-conformance/tests/support/review_regressions.rs → crates/connector-conformance/tests/contracts.rs
- `omitted()` --calls--> `ready()`  [INFERRED]
  crates/connector-conformance/tests/support/review_regressions.rs → crates/connector-conformance/tests/contracts.rs
- `oversized_writer()` --calls--> `ready()`  [INFERRED]
  crates/connector-conformance/tests/support/review_regressions.rs → crates/connector-conformance/tests/contracts.rs
- `resolve_one()` --calls--> `ready()`  [INFERRED]
  crates/connector-conformance/tests/support/review_regressions.rs → crates/connector-conformance/tests/contracts.rs

## Import Cycles
- None detected.

## Communities (85 total, 26 thin omitted)

### Community 0 - "checkpoint/src/lib.rs"
Cohesion: 0.13
Nodes (14): ActorRole, Committer, Source, Writer, ArtifactRef, kinds!, Recovery, RecoveryKind (+6 more)

### Community 2 - "connector-api/src/lib.rs"
Cohesion: 0.09
Nodes (20): Boundedness, Bounded, Unbounded, BoundSink, DecodeStep, Discovery, DiscoveryRequest, EncodeStep (+12 more)

### Community 3 - "Publication"
Cohesion: 0.22
Nodes (5): AbandonAuthorization, AuthorizedCommit, CommitAuthorization, Committable, Owner

### Community 4 - "contracts.rs"
Cohesion: 0.09
Nodes (36): abandonment_suite(), accepted(), binding_suite(), cancel_suite(), cancelled_commit_suite(), capture(), committer_callback_suite(), decisions_suite() (+28 more)

### Community 5 - "ArchitectureTests"
Cohesion: 0.09
Nodes (4): audit(), check(), ArchitectureTests, CheckLauncherTests

### Community 6 - "Lines"
Cohesion: 0.12
Nodes (9): PartitionCursor, budget(), captured_tail(), decoded(), LineFormat, Lines, scalar(), ScalarText (+1 more)

### Community 7 - "Fixture"
Cohesion: 0.10
Nodes (4): Fixture, review23_file_terminal_capacity_refuses_before_effect_without_evicting_retry_evidence(), review23_kafka_terminal_capacity_refuses_before_effect_without_evicting_retry_evidence(), terminal_capacity()

### Community 8 - "Disk"
Cohesion: 0.09
Nodes (8): check_state(), Disk, Factory, KIND, Marker, PREPARATION_CAPACITY, Reader, Writer

### Community 9 - "Submit"
Cohesion: 0.18
Nodes (8): Committer, ResolutionRequest, SinkWriter, Submit, Accepted, Busy, Refused, WriteInput

### Community 10 - "BoundSchema"
Cohesion: 0.17
Nodes (13): ChangeMode, Append, CompleteReplace, KeyedUpsert, check_keys(), RecoveryRepresentation, InlineOnly, InlineOrArtifacts (+5 more)

### Community 11 - "Recovery<K>"
Cohesion: 0.16
Nodes (8): encode_key(), Payload, Artifacts, Inline, Recovery<K>, RecoveryLimits, validate_payload(), WriterRecovery

### Community 12 - "Decision"
Cohesion: 0.11
Nodes (22): CheckpointStore, Decision, Abandoned, Acknowledged, Missing, Published, Recovered, publish_decision() (+14 more)

### Community 13 - "WriterInit"
Cohesion: 0.17
Nodes (3): CommitterInit, SourceInit, WriterInit

### Community 15 - "Store"
Cohesion: 0.08
Nodes (8): AmbiguousSubmit, Authority, Persistent, PreparationIdentity, reclaim(), Store, validate_claim(), validate_inventory()

### Community 16 - "types/src/lib.rs"
Cohesion: 0.13
Nodes (4): ids!, RowCredit, RowLease, validate_type()

### Community 17 - "Commitment"
Cohesion: 0.50
Nodes (4): Commitment, None, RecoverableMarker, RecoverableTransaction

### Community 18 - "publish"
Cohesion: 0.10
Nodes (14): AcceptedQueue, decision(), file_source_contract(), kafka_source_contract(), publish(), release_source(), source_suite(), WrongReceipt (+6 more)

### Community 21 - "Refusal"
Cohesion: 0.12
Nodes (13): AttemptFailure, Cancelled, Closed, Invalid, PossibleEffects, StaleFence, Refusal, Closed (+5 more)

### Community 22 - "steps"
Cohesion: 0.12
Nodes (16): runs-on, steps, RUSTC_WRAPPER, jobs, contracts, name, on, pull_request (+8 more)

### Community 23 - "ConnectorDefinition"
Cohesion: 0.36
Nodes (3): ConnectorDefinition, DefinitionDescriptor, FrozenConnectors

### Community 26 - "BoundSchema"
Cohesion: 0.20
Nodes (3): BoundSchema, check_nulls(), Fingerprint

### Community 28 - "Interface contracts"
Cohesion: 0.13
Nodes (15): 10. Checkpoint protocol and artifact storage, 11. Applications, composition and cross-cutting services, 12. Required proof of the boundaries, 13. Reference interfaces, 1. Placement and dependency rules, 2. Required contents of every contract, 3. Shared values and execution control, 5. Record formats and connector transport (+7 more)

### Community 32 - "Invalid"
Cohesion: 0.13
Nodes (12): Invalid, Bounds, Change, Identity, Integrity, Nullability, Reference, Schema (+4 more)

### Community 33 - "Fingerprint"
Cohesion: 0.22
Nodes (5): Decoder, Encoder, FormatBudget, FormatFactory, FormatState

### Community 34 - "InputBoundary"
Cohesion: 0.50
Nodes (4): InputBoundary, Fragment, MessageEnd, StreamEnd

### Community 36 - "Broker"
Cohesion: 0.16
Nodes (3): CommitterModel, Reader, Writer

### Community 37 - "SourceOutput"
Cohesion: 0.25
Nodes (6): Barrier, SourceCaptured, SourceOutput, Data, End, Progress

### Community 38 - ".inspect"
Cohesion: 0.21
Nodes (5): CommitKey, fingerprint(), Reader, Reader<'a>, RecoveryIdentity

### Community 39 - "omitted"
Cohesion: 0.25
Nodes (7): config(), component_scope(), omitted(), review02_file_omitted_commit_cannot_release(), review02_kafka_omitted_commit_cannot_release(), review04_file_recovery_target_is_component_owned(), review04_kafka_recovery_target_is_component_owned()

### Community 40 - "Notice"
Cohesion: 0.17
Nodes (9): Notice, Controlled, Prepared, Ready, Resolved, SourceCaptured, WriterCaptured, Written (+1 more)

### Community 41 - ".drop"
Cohesion: 0.12
Nodes (19): format_fragment_multirecord_restore_bounds_and_encoder_cursor(), format_preserves_signed_extremes_and_refuses_without_partial_output(), row_credit_release_wakes_and_never_splits_complete_changes(), schema_config_and_nested_null_invariants_are_checked(), batch(), schema(), values(), control_reopens_output() (+11 more)

### Community 43 - "Participant"
Cohesion: 0.17
Nodes (6): CancelReason, Requested, SupervisionFailure, CloseReport, Participant, SourceReader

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

### Community 48 - "ValidatedConfig"
Cohesion: 0.14
Nodes (11): ConfigField, ConfigSchema, ConfigType, Boolean, Integer, Text, ConfigValue, Boolean (+3 more)

### Community 49 - "SourceCommand"
Cohesion: 0.12
Nodes (16): CaptureRelease, Failed, Published, CaptureRequest, SourceCommand, Capture, Finish, Pause (+8 more)

### Community 50 - "Lifecycle"
Cohesion: 0.20
Nodes (10): Lifecycle, Capturing, Closed, Closing, Ended, Paused, Poisoned, Prepared (+2 more)

### Community 52 - "AcceptedChange"
Cohesion: 0.14
Nodes (10): AcceptedChange, EventClock, Progress, RowImage, RowRef, RowTransition, TriggerContext, Ambiguous (+2 more)

### Community 53 - "review_regressions.rs"
Cohesion: 0.07
Nodes (67): ready(), task(), abandon_retry(), artifacts(), cancel_chunked(), chunks(), close_after_failure(), close_committer_after_failure() (+59 more)

### Community 56 - "Broker"
Cohesion: 0.19
Nodes (6): Broker, Factory, KIND, Partition, Transaction, TRANSACTION_CAPACITY

### Community 57 - "mod.rs"
Cohesion: 0.10
Nodes (7): config_schema(), Counter, LIMITS, MANIFEST, RECOVERY, RESTART, Signal

### Community 59 - "Resolution"
Cohesion: 0.40
Nodes (3): Resolution, Abandon, Commit

### Community 60 - "Contributing"
Cohesion: 0.33
Nodes (6): Changes and verification, Contributing, Documentation, Extending the engine, Read the contracts, Supported contract checks

### Community 61 - "stale_restore_release"
Cohesion: 0.15
Nodes (10): abandon_authorization(), recover(), resolve_one(), resolve_with(), review04_file_unpublished_tail_reconciled(), review04_kafka_unpublished_tail_reconciled(), review17_file_pending_restore_revalidates_before_reconciliation(), review17_kafka_pending_restore_revalidates_before_reconciliation() (+2 more)

### Community 64 - "CommitResolution"
Cohesion: 0.33
Nodes (6): CommitResolution, AlreadyCommitted, Committed, Fatal, InDoubt, Retryable

### Community 65 - "descriptor"
Cohesion: 0.33
Nodes (4): BindingDescriptor, BindingDescriptor<P>, BindingIdentity, descriptor()

### Community 67 - "4. Connectors and the engine"
Cohesion: 0.50
Nodes (4): 4. Connectors and the engine, Binding and capabilities, Sink execution, preparation and commit, Source execution and recovery

### Community 68 - ".new"
Cohesion: 0.46
Nodes (6): canonical_field(), canonical_metadata(), charge(), measure_field(), measure_metadata(), text()

### Community 69 - "identity"
Cohesion: 0.20
Nodes (3): bind_identity(), binding(), identity()

### Community 70 - "Current implementation support"
Cohesion: 0.50
Nodes (4): Additional engine requirements, Current implementation support, Implemented contract evidence, SQL runtime requirements

### Community 71 - "koral-checkpoint"
Cohesion: 1.00
Nodes (4): koral-checkpoint, koral-connector-api, koral-operator-api, koral-types

### Community 72 - "Koral"
Cohesion: 0.67
Nodes (3): Check the contracts, Koral, Project contracts

### Community 76 - "BoundSource"
Cohesion: 0.33
Nodes (3): BoundSource, SourceBinding, SourceFactory

### Community 78 - "ClockSupport"
Cohesion: 0.50
Nodes (4): ClockSupport, None, PreservedTrigger, PreservedTriggerAndProgress

### Community 79 - "Durability"
Cohesion: 0.50
Nodes (4): Durability, Host, Process, SharedExternal

### Community 80 - "IdentitySupport"
Cohesion: 0.50
Nodes (4): IdentitySupport, AttemptLocal, PreservedExternal, ReplayStableGenerated

### Community 81 - "Replay"
Cohesion: 0.50
Nodes (4): Replay, None, RetainedLogRequired, StableInputRequired

## Knowledge Gaps
- **128 isolated node(s):** `Source`, `Writer`, `Committer`, `Publish`, `Recover` (+123 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 396 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **26 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Fixture` connect `Fixture` to `contracts.rs`, `omitted`, `.drop`, `.writer_with_permit`, `sink_profile`, `publish`, `FileModel`, `review_regressions.rs`, `Definition`, `KafkaModel`, `stale_restore_release`, `mod.rs`?**
  _High betweenness centrality (0.078) - this node is a cross-community bridge._
- **Are the 43 inferred relationships involving `Fixture` (e.g. with `abandonment_suite()` and `binding_suite()`) actually correct?**
  _`Fixture` has 43 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Source`, `Writer`, `Committer` to the rest of the system?**
  _128 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `checkpoint/src/lib.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.13 - nodes in this community are weakly interconnected._
- **Why does `schema()` connect `.drop` to `Invalid`, `contracts.rs`, `Lines`, `omitted`, `Definition`, `sink_profile`, `Invalid`, `review_regressions.rs`, `Definition`, `mod.rs`, `.close`?**
  _High betweenness centrality (0.061) - this node is a cross-community bridge._
- **Are the 49 inferred relationships involving `owner()` (e.g. with `abandonment_suite()` and `binding_suite()`) actually correct?**
  _`owner()` has 49 INFERRED edges - model-reasoned connections that need verification._
- **Should `connector-api/src/lib.rs` be split into smaller, more focused modules?**
  _Cohesion score 0.08994708994708994 - nodes in this community are weakly interconnected._