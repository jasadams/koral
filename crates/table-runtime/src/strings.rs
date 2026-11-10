//! String functions: `LOWER`, `UPPER`, `TRIM`, `||` and `LIKE`, as Flink's `StringCallGen`,
//! `BinaryStringData`, `BinaryStringDataUtil`, `LikeCallGen` and `SqlLikeUtils` compute them.
//!
//! - `LOWER` and `UPPER` convert ASCII bytes directly and every other string with Java's
//!   `BinaryStringData.toLowerCase()`/`toUpperCase()`, whose result for a non-ASCII string depends on the JVM's
//!   default locale (Turkish `I`). Rust's `str::to_lowercase` and `to_uppercase` use the root
//!   locale's Unicode rules (`ß` is `SS`, `İ` is `i` and a combining dot, a final sigma is `ς`), the
//!   same as Java's `Locale.ROOT`. There is no default locale to take: Java-only, so the root locale.
//! - `TRIM` removes the characters of its trim string from the chosen end(s); a trim string of
//!   exactly one space removes spaces only. `BinaryStringDataUtil.isSpaceString` tests equality with
//!   `" "` for a string that holds a Java `String` and only the first byte for one that holds
//!   binary data, so `TRIM(BOTH ' x' FROM s)` removes spaces only in the second case. Java-only
//!   (the two representations): the port takes the equality, the reading that does not depend on
//!   how the string was built.
//! - `LIKE` with a literal pattern is decided at translation as `LikeCallGen` decides it (see
//!   [`static_like`]); every other `LIKE` is `SqlLikeUtils.sqlToRegexLike` and `Pattern.matches`:
//!   `%` is any string, `_` any one character except a line terminator, and the escape (a
//!   backslash when none is given) quotes `%`, `_` and itself.

use crate::eval::EvalError;

pub(crate) fn lower(text: &str) -> String {
    text.to_lowercase()
}

pub(crate) fn upper(text: &str) -> String {
    text.to_uppercase()
}

/// Which ends `TRIM` removes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Ends {
    pub leading: bool,
    pub trailing: bool,
}

/// `BinaryStringDataUtil.trim(str, leading, trailing, seek)`.
pub(crate) fn trim<'a>(ends: Ends, seek: &str, input: &'a str) -> &'a str {
    // `isSpaceString`: the trim string is one space.
    let spaces_only = seek == " ";
    let removable = |c: char| {
        if spaces_only {
            c == ' '
        } else {
            seek.contains(c)
        }
    };
    let mut text = input;
    if ends.leading {
        text = text.trim_start_matches(removable);
    }
    if ends.trailing {
        text = text.trim_end_matches(removable);
    }
    text
}

// ---- LIKE ----------------------------------------------------------------------------------

/// One element of a translated pattern.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Piece {
    Literal(char),
    /// `_`: one character that is not a line terminator.
    One,
    /// `%`: any string, line terminators included (`(?s:.*)`).
    Many,
}

fn runtime(message: String) -> EvalError {
    EvalError::Runtime(message)
}

/// `SqlLikeUtils.sqlToRegexLike` as a list of pieces. `escape` is the `ESCAPE` string, or `None`
/// for the default backslash.
fn translate(pattern: &str, escape: Option<&str>) -> Result<Vec<Piece>, EvalError> {
    let escape_char = match escape {
        Some(text) => {
            let mut chars = text.chars();
            match (chars.next(), chars.next()) {
                (Some(c), None) if c.len_utf16() == 1 => c,
                _ => return Err(runtime(format!("Invalid escape character '{text}'"))),
            }
        }
        None => '\\',
    };
    let chars: Vec<char> = pattern.chars().collect();
    let invalid = |at: usize| runtime(format!("Invalid escape sequence '{pattern}', {at}"));
    let mut pieces = Vec::with_capacity(chars.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == escape_char {
            let Some(&next) = chars.get(i + 1) else {
                return Err(invalid(i));
            };
            if next == '_' || next == '%' || next == escape_char {
                pieces.push(Piece::Literal(next));
                i += 1;
            } else {
                return Err(invalid(i));
            }
        } else if c == '_' {
            pieces.push(Piece::One);
        } else if c == '%' {
            pieces.push(Piece::Many);
        } else {
            pieces.push(Piece::Literal(c));
        }
        i += 1;
    }
    Ok(pieces)
}

/// Java's `.`: any character but a line terminator.
fn is_line_terminator(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

/// `Pattern.matches(regex, text)` for the pieces.
pub(crate) fn matches_pieces(pieces: &[Piece], text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let (mut p, mut t) = (0usize, 0usize);
    // The position after the last `%` and the text position it currently covers up to.
    let mut star: Option<(usize, usize)> = None;
    while t < chars.len() {
        let step = match pieces.get(p) {
            Some(Piece::Literal(c)) => *c == chars[t],
            Some(Piece::One) => !is_line_terminator(chars[t]),
            Some(Piece::Many) => {
                star = Some((p + 1, t));
                p += 1;
                continue;
            }
            None => false,
        };
        if step {
            p += 1;
            t += 1;
        } else if let Some((after, covered)) = star {
            // Let the last `%` take one more character.
            star = Some((after, covered + 1));
            p = after;
            t = covered + 1;
        } else {
            return false;
        }
    }
    pieces[p..].iter().all(|piece| *piece == Piece::Many)
}

/// The quick path of a literal pattern with no `_` and no `ESCAPE` (`LikeCallGen`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Quick {
    Equals(String),
    StartsWith(String),
    EndsWith(String),
    Contains(String),
    Chain(Chain),
}

/// `SqlLikeChainChecker`: the chunks between the `%`s, the first anchored at the start and the
/// last at the end unless the pattern starts or ends with `%`, the others found in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Chain {
    begin: Option<String>,
    end: Option<String>,
    middle: Vec<String>,
    minimum: usize,
}

impl Quick {
    /// `LikeCallGen`'s choice for `pattern`, which is in the escaped domain: the text of a Java
    /// string literal. Each constant is put between quotes in the generated source, so it is
    /// read back as Java reads it; `None` when the generated code would not compile.
    pub(crate) fn of_new(pattern: &str) -> Option<Self> {
        let no_percent = !pattern.contains('%') && !pattern.is_empty();
        if no_percent {
            return Some(Self::Equals(java_lex(pattern)?));
        }
        // `([^%]+)%`, `%([^%]+)`, `%([^%]+)%`: one chunk and the percent signs around it.
        let trimmed = pattern.trim_matches('%');
        let single_chunk = !trimmed.is_empty() && !trimmed.contains('%');
        let (leading, trailing) = (pattern.starts_with('%'), pattern.ends_with('%'));
        let percents_ok =
            pattern.len() - trimmed.len() == usize::from(leading) + usize::from(trailing);
        if single_chunk && percents_ok {
            let chunk = java_lex(trimmed)?;
            return Some(match (leading, trailing) {
                (false, true) => Self::StartsWith(chunk),
                (true, false) => Self::EndsWith(chunk),
                (true, true) => Self::Contains(chunk),
                (false, false) => Self::Equals(chunk),
            });
        }
        Some(Self::Chain(Chain::new(&java_lex(pattern)?)))
    }

    pub(crate) fn check(&self, text: &str) -> bool {
        match self {
            Self::Equals(p) => text == p,
            Self::StartsWith(p) => text.starts_with(p.as_str()),
            Self::EndsWith(p) => text.ends_with(p.as_str()),
            Self::Contains(p) => text.contains(p.as_str()),
            Self::Chain(chain) => chain.check(text),
        }
    }
}

impl Chain {
    fn new(pattern: &str) -> Self {
        let left_anchor = !pattern.starts_with('%');
        let right_anchor = !pattern.ends_with('%');
        // `StringTokenizer(pattern, "%")` skips the empty chunks.
        let tokens: Vec<&str> = pattern.split('%').filter(|t| !t.is_empty()).collect();
        let (mut begin, mut end, mut middle, mut minimum) = (None, None, Vec::new(), 0);
        for (i, chunk) in tokens.iter().enumerate() {
            minimum += chunk.len();
            if left_anchor && i == 0 {
                begin = Some((*chunk).to_owned());
            } else if right_anchor && i + 1 == tokens.len() {
                end = Some((*chunk).to_owned());
            } else {
                middle.push((*chunk).to_owned());
            }
        }
        Self {
            begin,
            end,
            middle,
            minimum,
        }
    }

    fn check(&self, text: &str) -> bool {
        let bytes = text.as_bytes();
        if bytes.len() < self.minimum {
            return false;
        }
        let (mut position, mut mark) = (0usize, bytes.len());
        if let Some(begin) = &self.begin {
            if mark < begin.len() || &bytes[..begin.len()] != begin.as_bytes() {
                return false;
            }
            position += begin.len();
            mark -= begin.len();
        }
        if let Some(end) = &self.end {
            if mark < end.len()
                || &bytes[position + mark - end.len()..position + mark] != end.as_bytes()
            {
                return false;
            }
            mark -= end.len();
        }
        for chunk in &self.middle {
            let window = &bytes[position..position + mark];
            let Some(at) = find(window, chunk.as_bytes()) else {
                return false;
            };
            mark -= at + chunk.len();
            position += at + chunk.len();
        }
        true
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// What a `LIKE` with a literal pattern (and a literal or no `ESCAPE`) becomes, as
/// `LikeCallGen.generate` decides at code generation.
#[derive(Debug)]
pub(crate) enum StaticLike {
    Quick(Quick),
    Pieces(Vec<Piece>),
}

/// Commons Lang's `StringEscapeUtils.ESCAPE_JAVA`, which Flink's code generator applies to a
/// string literal (`GeneratedExpression.literalValue`): a quote and a backslash are escaped,
/// `\b \n \t \f \r` are named, and every other control or non-ASCII character is `\uXXXX`
/// (a surrogate pair is two).
fn escape_java(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            ' '..='\u{7f}' => out.push(c),
            other => {
                let mut units = [0u16; 2];
                for unit in other.encode_utf16(&mut units) {
                    out.push_str(&format!("\\u{unit:04X}"));
                }
            }
        }
    }
    out
}

/// The value of the text of a Java string literal, as the compiler of the generated code reads it
/// between quotes. `None` when it does not compile: a bare quote, a line break, or an escape
/// that Java does not have.
fn java_lex(text: &str) -> Option<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut units: Vec<u16> = Vec::with_capacity(chars.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            '"' | '\n' | '\r' => return None,
            '\\' => {
                i += 1;
                let e = *chars.get(i)?;
                match e {
                    'b' => units.push(8),
                    't' => units.push(9),
                    'n' => units.push(10),
                    'f' => units.push(12),
                    'r' => units.push(13),
                    '"' => units.push(34),
                    '\'' => units.push(39),
                    '\\' => units.push(92),
                    'u' => {
                        while chars.get(i + 1) == Some(&'u') {
                            i += 1;
                        }
                        let hex: String = chars.get(i + 1..i + 5)?.iter().collect();
                        units.push(u16::from_str_radix(&hex, 16).ok()?);
                        i += 4;
                    }
                    '0'..='7' => {
                        // Octal: up to three digits, three only when the first is 0 to 3.
                        let max = if e <= '3' { 3 } else { 2 };
                        let mut value = e.to_digit(8)?;
                        let mut taken = 1;
                        while taken < max {
                            match chars.get(i + 1).and_then(|d| d.to_digit(8)) {
                                Some(d) => {
                                    value = value * 8 + d;
                                    i += 1;
                                    taken += 1;
                                }
                                None => break,
                            }
                        }
                        units.push(value as u16);
                    }
                    _ => return None,
                }
            }
            other => {
                let mut buffer = [0u16; 2];
                units.extend_from_slice(other.encode_utf16(&mut buffer));
            }
        }
        i += 1;
    }
    Some(String::from_utf16_lossy(&units))
}

/// `LikeCallGen.generate` for a literal pattern (and a literal or no escape), decided when the
/// plan is translated. A literal reaches the generator escaped (`escape_java`), so the
/// escape-processing loop below runs on the escaped text, as Flink's does: a backslash of the
/// escaped form is skipped, which is why a non-ASCII pattern with an `ESCAPE` never matches in
/// Flink either. `Err` is a job that Flink cannot compile or run.
pub(crate) fn static_like(pattern: &str, escape: Option<&str>) -> Result<StaticLike, String> {
    let fails =
        |what: &str| format!("Flink's generated code for this LIKE does not compile: {what}");
    let escaped = escape_java(pattern);
    let (allow_quick, new_pattern) = match escape {
        None => (!pattern.contains('_'), escaped),
        Some(escape) => {
            let escape = escape_java(escape);
            let length = escape.encode_utf16().count();
            if length == 0 || length > 2 || (length == 2 && !escape.starts_with('\\')) {
                return Err(fails("invalid escape character"));
            }
            let escape_char = escape.chars().last().ok_or_else(|| fails("escape"))?;
            let chars: Vec<char> = escaped.chars().collect();
            let mut builder = String::new();
            let mut matched = true;
            let mut i = 0;
            while i < chars.len() && matched {
                let mut c = chars[i];
                if c == '\\' {
                    i += 1;
                    c = *chars.get(i).ok_or_else(|| fails("a trailing backslash"))?;
                }
                if c == escape_char {
                    if i == chars.len() - 1 {
                        return Err(fails("invalid escape sequence"));
                    }
                    let next = chars[i + 1];
                    if next == '%' {
                        matched = false;
                    } else if next == '_' || next == escape_char {
                        builder.push(next);
                        i += 1;
                    } else {
                        return Err(fails("invalid escape sequence"));
                    }
                } else if c == '_' {
                    matched = false;
                } else {
                    builder.push(c);
                }
                i += 1;
            }
            (matched, if matched { builder } else { escaped })
        }
    };
    if allow_quick {
        return Quick::of_new(&new_pattern)
            .map(StaticLike::Quick)
            .ok_or_else(|| fails("a pattern that is not a Java string literal"));
    }
    // The regular-expression path splices the escaped pattern and escape into the source, so the
    // compiled code holds the originals.
    translate(pattern, escape)
        .map(StaticLike::Pieces)
        .map_err(|error| error.to_string())
}

/// `SqlLikeUtils.like(text, pattern[, escape])`.
pub(crate) fn like_regex(
    text: &str,
    pattern: &str,
    escape: Option<&str>,
) -> Result<bool, EvalError> {
    Ok(matches_pieces(&translate(pattern, escape)?, text))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_removes_the_trim_strings_characters_or_only_spaces() {
        let both = Ends {
            leading: true,
            trailing: true,
        };
        assert_eq!(trim(both, " ", "  a "), "a");
        assert_eq!(trim(both, "x", "xxaxx"), "a");
        assert_eq!(trim(both, "xa", "xaaxbxa"), "b");
        // A trim string of exactly one space trims spaces only; another one is a set of characters.
        assert_eq!(trim(both, " x", " x x "), "");
        assert_eq!(trim(both, "  ", "x  x"), "x  x");
        assert_eq!(
            trim(
                Ends {
                    leading: true,
                    trailing: false
                },
                " ",
                "  a "
            ),
            "a "
        );
        assert_eq!(
            trim(
                Ends {
                    leading: false,
                    trailing: true
                },
                "",
                "  a "
            ),
            "  a "
        );
    }

    #[test]
    fn like_translates_percent_underscore_and_escape() {
        let like = |t: &str, p: &str| like_regex(t, p, None).unwrap();
        assert!(like("abc", "a%"));
        assert!(like("abc", "%c"));
        assert!(like("abc", "a_c"));
        assert!(!like("abc", "a_"));
        assert!(like("", "%"));
        assert!(like("a\nb", "a%b"));
        // `_` does not match a line terminator.
        assert!(!like("a\nb", "a_b"));
        // The default escape is a backslash.
        assert!(like("a%b", "a\\%b"));
        assert!(!like("axb", "a\\%b"));
        assert!(like("a\\b", "a\\\\b"));
        assert!(like_regex("a%b", "a!%b", Some("!")).unwrap());
        assert!(like_regex("a_", "a!_", Some("!")).unwrap());
        // Regex specials are literals.
        assert!(like("a.c", "a.c") && !like("abc", "a.c"));
        assert!(like("[a]x", "[a]%"));
        // Errors.
        assert!(like_regex("a", "a\\", None).is_err());
        assert!(like_regex("a", "a\\x", None).is_err());
        assert!(like_regex("a", "a", Some("ab")).is_err());
    }

    #[test]
    fn the_quick_paths_and_the_generated_code_s_java_literals() {
        let quick = |p: &str| match static_like(p, None).unwrap() {
            StaticLike::Quick(q) => q,
            other => panic!("{other:?}"),
        };
        assert_eq!(quick("abc"), Quick::Equals("abc".into()));
        assert_eq!(quick("ab%"), Quick::StartsWith("ab".into()));
        assert_eq!(quick("%ab"), Quick::EndsWith("ab".into()));
        assert_eq!(quick("%ab%"), Quick::Contains("ab".into()));
        assert!(matches!(
            static_like("a_c", None).unwrap(),
            StaticLike::Pieces(_)
        ));
        // An empty pattern matches every string.
        assert!(quick("").check("anything"));
        assert!(quick("a%b%c").check("a--b--c"));
        assert!(!quick("a%b%c").check("a--c--b"));
        assert!(quick("%a%b").check("xaxb"));
        assert!(!quick("a%b").check("b"));
        // A literal reaches the generator escaped, so a backslash is an ordinary character here.
        assert!(quick("a\\b%c").check("a\\b--c"));
        assert!(!quick("a\\b%c").check("a--c"));
        // With an ESCAPE the loop runs on the escaped text and its result is read back as Java
        // reads a literal: `a\b` ends as `a` and a backspace, and `a\%b`, `a"b` and `a\` do not
        // compile (all measured against Flink 2.1.0).
        assert!(
            matches!(static_like("a\\b", Some("!")).unwrap(), StaticLike::Quick(Quick::Equals(p)) if p == "a\u{8}")
        );
        assert!(static_like("a\\%b", Some("!")).is_err());
        assert!(static_like("a\"b", Some("!")).is_err());
        assert!(static_like("a\\", Some("!")).is_err());
        assert!(static_like("a!", Some("!")).is_err());
        assert!(static_like("a!x", Some("!")).is_err());
        assert!(static_like("a", Some("ab")).is_err());
        // A non-ASCII pattern is `\uXXXX` when escaped, and the loop skips the backslash.
        assert!(
            matches!(static_like("\u{df}", Some("!")).unwrap(), StaticLike::Quick(Quick::Equals(p)) if p == "u00DF")
        );
    }
}
