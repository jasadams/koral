// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// Modified for Koral from flink-csv CsvFormatOptions.java and CsvCommons.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The options of the CSV format and their validation.

use crate::java_text::JavaError;
use koral_connector_api::config::{
    ConfigOption, ConfigOptions, ReadableConfig, ReadableConfigOptions,
};
use koral_table_factory::OptionRef;
use koral_table_factory::ValidationException;
use koral_table_factory::erase;
use std::sync::LazyLock;

/// The identifier of the format: `csv`.
pub const IDENTIFIER: &str = "csv";

macro_rules! string_option {
    ($name:ident, $key:literal, default $default:literal) => {
        /// The option `$key`.
        pub static $name: LazyLock<ConfigOption<String>> = LazyLock::new(|| {
            ConfigOptions::key($key)
                .string_type()
                .default_value($default.to_owned())
        });
    };
    ($name:ident, $key:literal) => {
        /// The option `$key`.
        pub static $name: LazyLock<ConfigOption<String>> =
            LazyLock::new(|| ConfigOptions::key($key).string_type().no_default_value());
    };
}

macro_rules! bool_option {
    ($name:ident, $key:literal, $default:literal) => {
        /// The option `$key`.
        pub static $name: LazyLock<ConfigOption<bool>> = LazyLock::new(|| {
            ConfigOptions::key($key)
                .boolean_type()
                .default_value($default)
        });
    };
}

string_option!(FIELD_DELIMITER, "field-delimiter", default ",");
bool_option!(DISABLE_QUOTE_CHARACTER, "disable-quote-character", false);
string_option!(QUOTE_CHARACTER, "quote-character", default "\"");
bool_option!(ALLOW_COMMENTS, "allow-comments", false);
bool_option!(IGNORE_PARSE_ERRORS, "ignore-parse-errors", false);
string_option!(ARRAY_ELEMENT_DELIMITER, "array-element-delimiter", default ";");
string_option!(ESCAPE_CHARACTER, "escape-character");
string_option!(NULL_LITERAL, "null-literal");
bool_option!(
    WRITE_BIGDECIMAL_IN_SCIENTIFIC_NOTATION,
    "write-bigdecimal-in-scientific-notation",
    true
);
bool_option!(TRIM_SPACES, "trim-spaces", false);
bool_option!(
    IGNORE_TRAILING_UNMAPPABLE,
    "ignore-trailing-unmappable",
    false
);
bool_option!(ALLOW_TRAILING_COMMA, "allow-trailing-comma", true);
bool_option!(FAIL_ON_MISSING_COLUMNS, "fail-on-missing-columns", false);
bool_option!(EMPTY_STRING_AS_NULL, "empty-string-as-null", false);
bool_option!(IGNORE_FIRST_LINE, "ignore-first-line", false);

/// `CsvCommons.optionalOptions`, in the order Flink adds them.
pub fn optional_options() -> Vec<OptionRef> {
    vec![
        erase(FIELD_DELIMITER.clone()),
        erase(DISABLE_QUOTE_CHARACTER.clone()),
        erase(QUOTE_CHARACTER.clone()),
        erase(ALLOW_COMMENTS.clone()),
        erase(IGNORE_PARSE_ERRORS.clone()),
        erase(ARRAY_ELEMENT_DELIMITER.clone()),
        erase(ESCAPE_CHARACTER.clone()),
        erase(NULL_LITERAL.clone()),
        erase(WRITE_BIGDECIMAL_IN_SCIENTIFIC_NOTATION.clone()),
        erase(TRIM_SPACES.clone()),
        erase(IGNORE_TRAILING_UNMAPPABLE.clone()),
        erase(ALLOW_TRAILING_COMMA.clone()),
        erase(FAIL_ON_MISSING_COLUMNS.clone()),
        erase(EMPTY_STRING_AS_NULL.clone()),
    ]
}

/// `CsvCommons.forwardOptions`.
pub fn forward_options() -> Vec<OptionRef> {
    vec![
        erase(FIELD_DELIMITER.clone()),
        erase(DISABLE_QUOTE_CHARACTER.clone()),
        erase(QUOTE_CHARACTER.clone()),
        erase(ALLOW_COMMENTS.clone()),
        erase(ARRAY_ELEMENT_DELIMITER.clone()),
        erase(ESCAPE_CHARACTER.clone()),
        erase(NULL_LITERAL.clone()),
        erase(WRITE_BIGDECIMAL_IN_SCIENTIFIC_NOTATION.clone()),
        erase(TRIM_SPACES.clone()),
        erase(IGNORE_TRAILING_UNMAPPABLE.clone()),
        erase(ALLOW_TRAILING_COMMA.clone()),
        erase(FAIL_ON_MISSING_COLUMNS.clone()),
        erase(EMPTY_STRING_AS_NULL.clone()),
    ]
}

/// A value of the option, or its default.
pub(crate) fn get<T: Clone>(
    options: &dyn ReadableConfig,
    option: &ConfigOption<T>,
) -> Result<T, ValidationException> {
    options
        .get(option)
        .map_err(|e| ValidationException::new(e.to_string()))?
        .ok_or_else(|| ValidationException::new(format!("Missing option '{}'.", option.key())))
}

/// The option when it is set (`getOptional`).
pub(crate) fn get_optional<T>(
    options: &dyn ReadableConfig,
    option: &ConfigOption<T>,
) -> Result<Option<T>, ValidationException> {
    options
        .get_optional(option)
        .map_err(|e| ValidationException::new(e.to_string()))
}

/// `CsvCommons.validateFormatOptions`.
pub fn validate_format_options(
    table_options: &dyn ReadableConfig,
) -> Result<(), ValidationException> {
    let has_quote = get_optional(table_options, &QUOTE_CHARACTER)?.is_some();
    let disabled_quote = get(table_options, &DISABLE_QUOTE_CHARACTER)?;
    if disabled_quote && has_quote {
        return Err(ValidationException::new(
            "Format cannot define a quote character and disabled quote character at the same time.",
        ));
    }
    validate_character_val(table_options, &FIELD_DELIMITER, true)?;
    validate_character_val(table_options, &ARRAY_ELEMENT_DELIMITER, false)?;
    validate_character_val(table_options, &QUOTE_CHARACTER, false)?;
    validate_character_val(table_options, &ESCAPE_CHARACTER, false)?;
    Ok(())
}

fn validate_character_val(
    table_options: &dyn ReadableConfig,
    option: &ConfigOption<String>,
    unescape: bool,
) -> Result<(), ValidationException> {
    let Some(raw) = get_optional(table_options, option)? else {
        return Ok(());
    };
    let value = if unescape {
        crate::unescape::unescape_java(&raw)
            .map_err(|e| ValidationException::new(e.message.unwrap_or_default()))?
    } else {
        raw.clone()
    };
    if value.encode_utf16().count() != 1 {
        return Err(ValidationException::new(format!(
            "Option '{IDENTIFIER}.{}' must be a string with single character, but was: {raw}",
            option.key()
        )));
    }
    Ok(())
}

/// `StringEscapeUtils.unescapeJava(s).charAt(0)`.
pub(crate) fn first_unit_unescaped(s: &str) -> Result<u16, JavaError> {
    let unescaped = crate::unescape::unescape_java(s)?;
    Ok(unescaped
        .encode_utf16()
        .next()
        .unwrap_or_else(|| index_out_of_bounds()))
}

/// `s.charAt(0)`.
pub(crate) fn first_unit(s: &str) -> u16 {
    s.encode_utf16()
        .next()
        .unwrap_or_else(|| index_out_of_bounds())
}

/// `String.charAt(0)` on an empty option value: an uncaught `StringIndexOutOfBoundsException`
/// in Flink, reachable through the file format factory, which does not validate its options.
fn index_out_of_bounds() -> ! {
    panic!("Index 0 out of bounds for length 0")
}
