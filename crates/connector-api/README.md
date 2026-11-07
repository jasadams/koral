# Connector contracts

Shared Flink-shaped contracts used by `koral-runtime`, `koral-table-factory` and connector implementations.

| Module | Flink unit | State |
|---|---|---|
| `config` | `flink-core` `configuration.{StructuredOptionsSplitter,ConfigOption,ConfigOptions,FallbackKey,Configuration,DelegatingConfiguration,ReadableConfig,ConfigurationUtils,GlobalConfiguration}` and `util.TimeUtils`; `flink-core-api` `configuration.MemorySize` | Done for the string-backed configuration model and the listed helpers; YAML/config-file loading, binary `IOReadableWritable` serialization, `byte[]` storage, `Properties`, file-writable/YAML output, rich-text descriptions and fallback logging are deferred |
| `io` | `core.io.{InputStatus,SimpleVersionedSerializer,SimpleVersionedSerialization}` | Done |
| `eventtime` | `api.common.eventtime.*` | Done |
| `sink` | `api.connector.sink2.*` | Done |
| `source` | `api.connector.source.*` | Done |
| `types` | `types.RowKind` | Done |
| `util::clock` | `util.clock.{Clock,SystemClock}` | Done |

## Config utilities

`StructuredOptionsSplitter` keeps Flink's quote-aware splitting and single-quote escaping, including the illegal-quoting position and unclosed-quote errors. It uses Java's `String.trim` and `Character.isWhitespace` rules, so NUL, the U+001C..U+001F separators, non-breaking spaces and Unicode spaces behave as in Flink. Illegal positions count Unicode scalar values rather than Java UTF-16 code units, which only differs before an astral character.

`TimeUtils` parses the labelled duration units, milliseconds by default, and falls back to the full case-insensitive Java `Duration.parse` grammar: `[-+]?P(?:[-+]?[0-9]+D)?(?:T(?:[-+]?[0-9]+H)?(?:[-+]?[0-9]+M)?(?:[-+]?[0-9]+(?:[.,][0-9]{0,9})?S)?)?` with at least one component. A bare upper-case `T` is rejected, but Java's case-sensitive comparison accepts a lone lower-case `t` after a date component (`P1Dt` is valid; `P1DT` is not). Negative results return Flink's `negative duration is not supported` message. Unit and overflow messages match Flink's text exactly, including the precedence of an invalid unit over numeric overflow.

`MemorySize` parses byte/kibi/mebi/gibi/tebi sizes, supports a default unit, conversions, comparisons, Flink's exact `Display` and human-readable output, `ofMebiBytes`, and checked arithmetic. Parsing returns `ConfigError`; arithmetic panics with Flink's exception messages because no ported caller catches those failures. `multiply` computes the exact decimal product of `BigDecimal.valueOf` and truncates like `longValue`; non-finite multipliers use the Java 17 `BigDecimal` text.

## Configuration model

`ConfigOption`/`ConfigOptions` provide the typed builders, defaults, fallback keys and deprecated keys, in Flink's fallback-first order. `Configuration` stores canonical strings with an origin kind and the Java `toString` text of the original object, so typed set/get round-trips follow Flink's conversion rules; `get` returns `Result<Option<T>>`, `get_optional` omits the option default, `get_with_override_default` ignores it, and `set` returns a `Result`. `get_value` and the parse-error wrapper show the Java text of the value (`PT3H`, `[a, b]`, `{k=v}`). Prefix-map keys (`<map-key>.<entry>`) are used only when the exact map key is absent, and setting a map removes its prefix keys.

Lists and maps use the legacy `;` and `key:value,key:value` syntax. `set` quotes empty and edge-whitespace elements and map values containing `:`, quotes or edge whitespace, reads the result back (including each map in a list of maps), and returns an error whenever it differs: typically map keys that are empty, contain `,` or `:`, start with a quote or have edge whitespace, and map values containing `,`. U+00A0 and U+0085 are not edge whitespace for the splitter. `parse_map_to_string` applies the same check; `convert_to_string` does not. A duplicate map key is a parse error.

`ReadableConfig` is the object-safe core (`raw_value`, `contains_key`, `key_set`, `to_map`, `key_prefix`) and `ReadableConfigOptions` is the generic extension (`get`, `get_optional`, `get_value`, `get_enum`, `contains`). `DelegatingConfiguration` prefixes every key, including error keys and the sensitive-key check. `ConfigurationUtils` exposes the legacy conversion and redaction helpers, and `GlobalConfiguration` implements the built-in and additional sensitive-key substring rules. `Display` and `Debug` redact sensitive values.

Floats and doubles print the shortest round-trip digits that JDK 19+ produces for the values checked (for example `1e15f` is `1.0E15`); the Java 17 baseline prints different digits for a share of values, and the smallest `f32` subnormals can differ from JDK 25. This is a deliberate deviation. Floating-point parsing follows Java except that hexadecimal literals are rejected.

Not ported: YAML/config-file loading, rich-text descriptions, binary `IOReadableWritable` configuration serialization, `byte[]` storage and `setBytes`, `Properties` and file-writable/YAML output, fallback logging, negative `Duration` values (Rust `Duration` is unsigned), Java serialization and exact Java `hashCode`, hexadecimal float literals (Java accepts them), `ConfigOption` `equals`/`hashCode`/`toString`, and the `BigDecimal` type (its exact `multiply` product and truncation are implemented directly). `ConfigError` is the single Rust error type for parser failures.
