# Connector contracts

Shared Flink-shaped contracts used by `koral-runtime` and connector implementations.

| Module | Flink unit | State |
|---|---|---|
| `config` | `flink-core` `configuration.StructuredOptionsSplitter` and `util.TimeUtils`; `flink-core-api` `configuration.MemorySize` | Parsing and formatting utilities ported; `ConfigOption`, `Configuration`, fallback keys, delegating/readable configuration, `ConfigurationUtils` and the sensitive-key `GlobalConfiguration` part are deferred to the configuration-model work |
| `io` | `core.io.{InputStatus,SimpleVersionedSerializer,SimpleVersionedSerialization}` | Done |
| `eventtime` | `api.common.eventtime.*` | Done |
| `sink` | `api.connector.sink2.*` | Done |
| `source` | `api.connector.source.*` | Done |
| `util::clock` | `util.clock.{Clock,SystemClock}` | Done |

## Config utilities

`StructuredOptionsSplitter` keeps Flink's quote-aware splitting and single-quote escaping, including the illegal-quoting position and unclosed-quote errors. It uses Java's `String.trim` and `Character.isWhitespace` rules, so NUL, the U+001C..U+001F separators, non-breaking spaces and Unicode spaces behave as in Flink. Illegal positions count Unicode scalar values rather than Java UTF-16 code units, which only differs before an astral character.

`TimeUtils` parses the labelled duration units, milliseconds by default, and falls back to the full case-insensitive Java `Duration.parse` grammar: `[-+]?P(?:[-+]?[0-9]+D)?(?:T(?:[-+]?[0-9]+H)?(?:[-+]?[0-9]+M)?(?:[-+]?[0-9]+(?:[.,][0-9]{0,9})?S)?)?` with at least one component. A bare upper-case `T` is rejected, but Java's case-sensitive comparison accepts a lone lower-case `t` after a date component (`P1Dt` is valid; `P1DT` is not). Negative results return Flink's `negative duration is not supported` message. Unit and overflow messages match Flink's text exactly, including the precedence of an invalid unit over numeric overflow.

`MemorySize` parses byte/kibi/mebi/gibi/tebi sizes, supports a default unit, conversions, comparisons, Flink's exact `Display` and human-readable output, `ofMebiBytes`, and checked arithmetic. Parsing returns `ConfigError`; arithmetic panics with Flink's exception messages because no ported caller catches those failures. `multiply` computes the exact decimal product of `BigDecimal.valueOf` and truncates like `longValue`; non-finite multipliers use the Java 17 `BigDecimal` text.

Not ported: YAML/config-file loading, rich-text descriptions, negative `Duration` values (Rust `Duration` is unsigned), Java serialization and exact Java `hashCode`, and the `BigDecimal` type (its exact `multiply` product and truncation are implemented directly). `ConfigError` is the single Rust error type for parser failures.
