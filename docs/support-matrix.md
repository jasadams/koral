# Current implementation support

The Rust tooling workspace, architecture guard and push/PR tooling CI are
implemented. `scripts/dev` runs the supported tooling checks; the integration
fixtures in `xtask/tests/architecture.rs` exercise Cargo metadata and the CLI,
and `scripts/tests/test_dev.py` verifies check orchestration.
**Every one of the 30 runtime capabilities below is not implemented in Koral.**
There is no SQL engine executable or runtime contract suite. The architecture and
SQL documents define the approved target, not runtime implementation evidence.

Each requirement must acquire an owning component, concrete test/fixture IDs and
source-bound validation before its status changes. Parsing alone is insufficient.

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
and Kafka recovery, and state larger than RAM
are also **not implemented or validated**. Feature-level checks do not replace
composed-query or actual-executable qualification. Application-specific acceptance
remains external and does not define engine business rules.
