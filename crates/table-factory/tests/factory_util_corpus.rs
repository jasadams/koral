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
// Modified for Koral from the pure helpers of flink-table-common
// table/factories/FactoryUtil.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// The cases below are a stratified sample of 22,500 generated inputs whose expected
// outputs were produced by running the pinned Java helpers (`stringifyOption`,
// `getFormatPrefix`, `validateUnconsumedKeys`, the discovery messages and the
// missing-required-option message) on a JDK, with "classpath" spelled "factory
// registry". Keys and identifiers include quotes, dots, hyphens, case variants of
// sensitive words, astral characters and BMP characters above the surrogate range, which
// sort differently in UTF-8 and UTF-16.
//
// Argument layout per kind (each argument is a list of strings):
//   S: [key], [value], additional sensitive keys
//   P: [format option key], [format identifier]
//   U: [factory identifier], all keys, consumed keys, deprecated keys
//   D: [requested identifier], candidates as "identifier\u{fdd0}registered name"
//   M: required option keys (none of them set)

use koral_connector_api::config::{ConfigOptions, Configuration};
use koral_table_factory::erase;
use koral_table_factory::factory_util::{
    discover_among, get_format_prefix, stringify_option, validate_factory_options_with_option_sets,
    validate_unconsumed_keys_with_deprecated_option_keys,
};
use std::collections::HashSet;

/// Runs one case and renders the result in the form of the Java run.
pub fn run_case(kind: char, args: &[Vec<String>]) -> String {
    match kind {
        'S' => stringify_option(&args[0][0], &args[1][0], &args[2]),
        'P' => {
            let option = ConfigOptions::key(args[0][0].clone())
                .string_type()
                .no_default_value();
            match get_format_prefix(&option, &args[1][0]) {
                Ok(prefix) => format!("OK|{prefix}"),
                Err(error) => format!("ERR|{error}"),
            }
        }
        'U' => {
            let to_set = |list: &Vec<String>| list.iter().cloned().collect::<HashSet<_>>();
            match validate_unconsumed_keys_with_deprecated_option_keys(
                &args[0][0],
                &to_set(&args[1]),
                &to_set(&args[2]),
                &to_set(&args[3]),
            ) {
                Ok(()) => "OK".to_owned(),
                Err(error) => error.to_string(),
            }
        }
        'D' => {
            let found = args[1]
                .iter()
                .map(|pair| {
                    let (identifier, name) = pair.split_once('\u{fdd0}').unwrap();
                    let name: &'static str = Box::leak(name.to_owned().into_boxed_str());
                    (identifier.to_owned(), name, name)
                })
                .collect();
            match discover_among("IFACE", &args[0][0], found) {
                Ok(name) => format!("OK|{name}"),
                Err(error) => error.to_string(),
            }
        }
        'M' => {
            let required: Vec<_> = args[0]
                .iter()
                .map(|key| {
                    erase(
                        ConfigOptions::key(key.clone())
                            .string_type()
                            .no_default_value(),
                    )
                })
                .collect();
            match validate_factory_options_with_option_sets(&required, &[], &Configuration::new()) {
                Ok(()) => "OK".to_owned(),
                Err(error) => error.to_string(),
            }
        }
        other => panic!("unknown case kind {other}"),
    }
}

fn args_of(args: &[&[&str]]) -> Vec<Vec<String>> {
    args.iter()
        .map(|list| list.iter().map(|item| (*item).to_owned()).collect())
        .collect()
}

#[test]
fn regression_rows_agree_with_the_pinned_java() {
    assert!(REGRESSION_CASES.len() > 100);
    for (kind, args, expected) in REGRESSION_CASES {
        let args = args_of(args);
        assert_eq!(&run_case(*kind, &args), expected, "{kind} {args:?}");
    }
}

/// A 1 MB key, value or identifier neither panics nor allocates more than a small
/// multiple of its size; quotes double and a sensitive key hides the value.
#[test]
fn megabyte_inputs_are_handled() {
    let big = "x'".repeat(512 * 1024);
    let shown = run_case('S', &args_of(&[&["k"], &[big.as_str()], &[]]));
    assert_eq!(shown.len(), "'k'=''".len() + 3 * (big.len() / 2));
    let hidden = run_case('S', &args_of(&[&["token"], &[big.as_str()], &[]]));
    assert_eq!(hidden, "'token'='******'");
    let key = "a".repeat(1 << 20);
    let option_key = format!("{key}.format");
    assert_eq!(
        run_case('P', &args_of(&[&[option_key.as_str()], &["id"]])),
        format!("OK|{key}.id.")
    );
    let missing = run_case('M', &args_of(&[&[key.as_str()]]));
    assert!(missing.ends_with(&key) && missing.len() > key.len());
    let unconsumed = run_case('U', &args_of(&[&["f"], &[key.as_str()], &[], &[]]));
    assert!(unconsumed.contains(&key));
    let found = run_case('D', &args_of(&[&[key.as_str()], &[]]));
    assert!(found.starts_with("Could not find any factories"));
}

#[test]
fn helpers_agree_with_the_pinned_java() {
    let mut per_kind = std::collections::BTreeMap::new();
    for (kind, args, expected) in CASES {
        let args: Vec<Vec<String>> = args
            .iter()
            .map(|list| list.iter().map(|item| (*item).to_owned()).collect())
            .collect();
        assert_eq!(&run_case(*kind, &args), expected, "{kind} {args:?}");
        *per_kind.entry(*kind).or_insert(0) += 1;
    }
    assert_eq!(
        per_kind.into_iter().collect::<Vec<_>>(),
        [('D', 405), ('M', 90), ('P', 90), ('S', 90), ('U', 135)]
    );
}

const CASES: &[(char, &[&[&str]], &str)] = &[
    (
        'S',
        &[&["api-key\u{e9}kafka"], &["formatZ"], &["\u{1c5}"]],
        "'api-key\u{e9}kafka'='******'",
    ),
    ('S', &[&[""], &[""], &["", ""]], "''='******'"),
    (
        'S',
        &[&["\u{1c5}\u{1f600}PASSWORD"], &["test\u{e9}"], &[]],
        "'\u{1c5}\u{1f600}PASSWORD'='******'",
    ),
    (
        'S',
        &[&["testAUTH-PARAMS-"], &["."], &[".format"]],
        "'testAUTH-PARAMS-'='******'",
    ),
    (
        'S',
        &[&["b\u{e9}"], &["value"], &["", ""]],
        "'b\u{e9}'='******'",
    ),
    (
        'S',
        &[
            &["\u{130}\u{1f600}#"],
            &["_AUTH-PARAMS\u{ffff}"],
            &["x", "\u{130}"],
        ],
        "'\u{130}\u{1f600}#'='******'",
    ),
    (
        'S',
        &[&[""], &["AUTH-PARAMS0key#"], &["", "-Z"]],
        "''='******'",
    ),
    (
        'S',
        &[
            &["kafkaSecretkey."],
            &["formatapi-key\u{1f600}Z"],
            &["token"],
        ],
        "'kafkaSecretkey.'='******'",
    ),
    (
        'S',
        &[&["bkafkaSecret\u{1f600}"], &["format"], &["", ""]],
        "'bkafkaSecret\u{1f600}'='******'",
    ),
    (
        'S',
        &[
            &["token#_Z"],
            &["token_AUTH-PARAMSmy.password.x\u{a0}"],
            &[],
        ],
        "'token#_Z'='******'",
    ),
    (
        'S',
        &[&["'-#"], &["'\u{1f600}AUTH-PARAMS"], &["", "\u{130}"]],
        "'''-#'='******'",
    ),
    (
        'S',
        &[&["_AUTH-PARAMS"], &["PASSWORD\u{1f600}"], &["test\u{e9}"]],
        "'_AUTH-PARAMS'='******'",
    ),
    (
        'S',
        &[&["\u{df}.''"], &["kafka"], &[""]],
        "'\u{df}.'''''='******'",
    ),
    (
        'S',
        &[&["token"], &["\u{1f600}\u{1c5}kafka\u{ffff}kafka"], &[]],
        "'token'='******'",
    ),
    (
        'S',
        &[&["\u{1c5}b"], &["test\u{1c5}"], &[""]],
        "'\u{1c5}b'='******'",
    ),
    (
        'S',
        &[&["a.format.format"], &["0"], &["AUTH-PARAMS", ""]],
        "'a.format.format'='******'",
    ),
    (
        'S',
        &[
            &["api-key\u{ffff}Z"],
            &["valueformatAUTH-PARAMSAUTH-PARAMS"],
            &[],
        ],
        "'api-key\u{ffff}Z'='******'",
    ),
    (
        'S',
        &[
            &["AUTH-PARAMS\u{1f600}\u{df}"],
            &[".#\u{ffff}PASSWORD\u{130}"],
            &["_x"],
        ],
        "'AUTH-PARAMS\u{1f600}\u{df}'='******'",
    ),
    (
        'S',
        &[&["PASSWORD\u{ffff}"], &["PASSWORD\u{e9}"], &[]],
        "'PASSWORD\u{ffff}'='******'",
    ),
    (
        'S',
        &[&["0formattokena"], &[".atoken\u{a0}api-key"], &[]],
        "'0formattokena'='******'",
    ),
    (
        'S',
        &[&["#kafkaSecret"], &["xZ"], &[]],
        "'#kafkaSecret'='******'",
    ),
    (
        'S',
        &[&["\u{e9}my.password.x\u{df}\u{e9}"], &["'\u{e9}Ztest"], &[]],
        "'\u{e9}my.password.x\u{df}\u{e9}'='******'",
    ),
    (
        'S',
        &[&["_Zapi-key"], &["format\u{a0}kafka"], &[]],
        "'_Zapi-key'='******'",
    ),
    (
        'S',
        &[
            &["aSecretmy.password.x\u{ffff}"],
            &["-\u{e000}b\u{1c5}"],
            &["'b"],
        ],
        "'aSecretmy.password.x\u{ffff}'='******'",
    ),
    (
        'S',
        &[&["token\u{ffff}PASSWORD\u{e9}"], &[""], &["\u{1c5}key"]],
        "'token\u{ffff}PASSWORD\u{e9}'='******'",
    ),
    (
        'S',
        &[&["formatAUTH-PARAMS"], &["\u{df}#"], &["PASSWORD"]],
        "'formatAUTH-PARAMS'='******'",
    ),
    (
        'S',
        &[&["Secretapi-key"], &["\u{e9}\u{e000}\u{ffff}b''"], &[]],
        "'Secretapi-key'='******'",
    ),
    ('S', &[&[""], &["test"], &[""]], "''='******'"),
    (
        'S',
        &[&["\u{1c5}.Secret\u{e9}"], &["value0"], &["a"]],
        "'\u{1c5}.Secret\u{e9}'='******'",
    ),
    (
        'S',
        &[
            &["btestapi-keykey"],
            &["kafkakafka'valuemy.password.x"],
            &[],
        ],
        "'btestapi-keykey'='******'",
    ),
    (
        'S',
        &[&["bformatx"], &["xPASSWORD''key."], &["my.password.x.", ""]],
        "'bformatx'='******'",
    ),
    (
        'S',
        &[&["Secret\u{a0}\u{1c5}\u{e000}"], &["a_"], &[]],
        "'Secret\u{a0}\u{1c5}\u{e000}'='******'",
    ),
    (
        'S',
        &[&["tokenvalue"], &["x"], &[]],
        "'tokenvalue'='******'",
    ),
    (
        'S',
        &[&["key\u{1f600}Secret\u{1c5}"], &[""], &["b\u{1c5}"]],
        "'key\u{1f600}Secret\u{1c5}'='******'",
    ),
    (
        'S',
        &[&["\u{ffff}\u{130}keyapi-key"], &["\u{130}"], &[]],
        "'\u{ffff}\u{130}keyapi-key'='******'",
    ),
    (
        'S',
        &[&["api-keykey"], &["\u{1f600}"], &["", "."]],
        "'api-keykey'='******'",
    ),
    (
        'S',
        &[&["a\u{e000}"], &[""], &["", "api-key"]],
        "'a\u{e000}'='******'",
    ),
    (
        'S',
        &[&["value'AUTH-PARAMS"], &["\u{a0}xAUTH-PARAMS0\u{df}"], &[]],
        "'value''AUTH-PARAMS'='******'",
    ),
    (
        'S',
        &[&["''\u{e9}Secret\u{1f600}"], &["kafka"], &[]],
        "'''''\u{e9}Secret\u{1f600}'='******'",
    ),
    (
        'S',
        &[&["-my.password.x"], &[""], &["a'", "x0"]],
        "'-my.password.x'='******'",
    ),
    (
        'S',
        &[
            &["token#\u{1f600}AUTH-PARAMS"],
            &["\u{1f600}\u{130}testtoken"],
            &["\u{ffff}PASSWORD", "api-key\u{ffff}"],
        ],
        "'token#\u{1f600}AUTH-PARAMS'='******'",
    ),
    ('S', &[&[""], &["key#_"], &["", ""]], "''='******'"),
    (
        'S',
        &[&["''\u{df}."], &["-"], &["\u{1f600}Z", ""]],
        "'''''\u{df}.'='******'",
    ),
    (
        'S',
        &[&["\u{e000}api-keyb"], &["bvalue\u{e9}\u{df}."], &["", "x"]],
        "'\u{e000}api-keyb'='******'",
    ),
    (
        'S',
        &[&["_"], &["tokenbSecret\u{1f600}''"], &["", "kafka"]],
        "'_'='******'",
    ),
    (
        'S',
        &[&["b"], &["-\u{e000}\u{1f600}\u{ffff}"], &[]],
        "'b'='-\u{e000}\u{1f600}\u{ffff}'",
    ),
    (
        'S',
        &[&["kafkatest\u{130}"], &["#"], &[]],
        "'kafkatest\u{130}'='#'",
    ),
    (
        'S',
        &[&["\u{e9}_\u{ffff}"], &["\u{e9}"], &["\u{e000}"]],
        "'\u{e9}_\u{ffff}'='\u{e9}'",
    ),
    ('S', &[&["\u{a0}"], &[""], &[]], "'\u{a0}'=''"),
    (
        'S',
        &[&["."], &["AUTH-PARAMStoken'"], &[]],
        "'.'='AUTH-PARAMStoken'''",
    ),
    ('S', &[&["value.format"], &[""], &[]], "'value.format'=''"),
    (
        'S',
        &[&[""], &["a\u{ffff}'"], &["value"]],
        "''='a\u{ffff}'''",
    ),
    (
        'S',
        &[&["."], &["Z\u{e000}Z'"], &["Secret", "'"]],
        "'.'='Z\u{e000}Z'''",
    ),
    ('S', &[&[""], &["keya"], &[]], "''='keya'"),
    (
        'S',
        &[&["\u{1f600}"], &["api-key"], &["kafka\u{df}"]],
        "'\u{1f600}'='api-key'",
    ),
    (
        'S',
        &[&["\u{ffff}\u{ffff}b"], &["_"], &[]],
        "'\u{ffff}\u{ffff}b'='_'",
    ),
    (
        'S',
        &[&[""], &["PASSWORD#\u{130}my.password.x"], &["kafkax"]],
        "''='PASSWORD#\u{130}my.password.x'",
    ),
    (
        'S',
        &[&[""], &["\u{1f600}\u{e9}"], &["''"]],
        "''='\u{1f600}\u{e9}'",
    ),
    (
        'S',
        &[&[""], &["\u{130}PASSWORD''-'"], &["."]],
        "''='\u{130}PASSWORD''''-'''",
    ),
    ('S', &[&[""], &[""], &["\u{1c5}\u{130}"]], "''=''"),
    (
        'S',
        &[&["\u{a0}\u{130}"], &["testkafka#bx"], &[]],
        "'\u{a0}\u{130}'='testkafka#bx'",
    ),
    (
        'S',
        &[&["b"], &["0'#kafka"], &["my.password.x", "aSecret"]],
        "'b'='0''#kafka'",
    ),
    (
        'S',
        &[&["\u{e9}0"], &["'.."], &["\u{130}", "''value"]],
        "'\u{e9}0'='''..'",
    ),
    (
        'S',
        &[&["b''"], &["\u{e9}keyvalue\u{e9}"], &["test"]],
        "'b'''''='\u{e9}keyvalue\u{e9}'",
    ),
    ('S', &[&["#"], &["0'\u{130}x"], &[]], "'#'='0''\u{130}x'"),
    ('S', &[&[""], &[""], &["\u{ffff}PASSWORD"]], "''=''"),
    (
        'S',
        &[&["value.format"], &["\u{1f600}aSecret"], &["\u{1f600}"]],
        "'value.format'='\u{1f600}aSecret'",
    ),
    ('S', &[&[""], &["''._"], &[]], "''='''''._'"),
    ('S', &[&["x\u{e000}"], &[""], &[]], "'x\u{e000}'=''"),
    (
        'S',
        &[&["value.format"], &["\u{130}api-key"], &[]],
        "'value.format'='\u{130}api-key'",
    ),
    ('S', &[&["format"], &[""], &[]], "'format'=''"),
    ('S', &[&["\u{1c5}"], &["Zkey"], &[]], "'\u{1c5}'='Zkey'"),
    (
        'S',
        &[&[""], &["\u{ffff}0\u{e000}my.password.x\u{ffff}"], &[]],
        "''='\u{ffff}0\u{e000}my.password.x\u{ffff}'",
    ),
    (
        'S',
        &[&[""], &["0.my.password.x\u{1c5}\u{e000}"], &[]],
        "''='0.my.password.x\u{1c5}\u{e000}'",
    ),
    (
        'S',
        &[
            &[""],
            &["\u{a0}\u{1f600}token\u{1c5}my.password.x"],
            &["Secret0"],
        ],
        "''='\u{a0}\u{1f600}token\u{1c5}my.password.x'",
    ),
    (
        'S',
        &[&["\u{1c5}0"], &["a\u{1c5}formatAUTH-PARAMS"], &[]],
        "'\u{1c5}0'='a\u{1c5}formatAUTH-PARAMS'",
    ),
    ('S', &[&[""], &[""], &[]], "''=''"),
    (
        'S',
        &[&["testZ"], &["'\u{e9}''."], &[]],
        "'testZ'='''\u{e9}''''.'",
    ),
    (
        'S',
        &[&["x#."], &["test\u{1c5}"], &["AUTH-PARAMSPASSWORD"]],
        "'x#.'='test\u{1c5}'",
    ),
    (
        'S',
        &[&[""], &["#\u{e000}Ztoken"], &[]],
        "''='#\u{e000}Ztoken'",
    ),
    (
        'S',
        &[&["Z"], &["\u{e9}\u{a0}key"], &[]],
        "'Z'='\u{e9}\u{a0}key'",
    ),
    (
        'S',
        &[&[""], &["\u{e000}\u{df}"], &["\u{1c5}"]],
        "''='\u{e000}\u{df}'",
    ),
    (
        'S',
        &[&[""], &["\u{df}\u{e000}_Secretvalue"], &["\u{130}"]],
        "''='\u{df}\u{e000}_Secretvalue'",
    ),
    ('S', &[&["_"], &[".kafka_"], &["valuex"]], "'_'='.kafka_'"),
    (
        'S',
        &[
            &["test'\u{1c5}test"],
            &["token\u{130}#"],
            &["\u{1c5}\u{1f600}"],
        ],
        "'test''\u{1c5}test'='token\u{130}#'",
    ),
    (
        'S',
        &[&["format\u{ffff}xZ"], &["AUTH-PARAMS\u{e000}"], &[]],
        "'format\u{ffff}xZ'='AUTH-PARAMS\u{e000}'",
    ),
    (
        'S',
        &[
            &["0value"],
            &["ZAUTH-PARAMSkafkamy.password.x"],
            &["#'", "aSecret"],
        ],
        "'0value'='ZAUTH-PARAMSkafkamy.password.x'",
    ),
    (
        'S',
        &[
            &["a.format.format"],
            &["\u{df}testapi-key"],
            &["kafkamy.password.x", "\u{130}-"],
        ],
        "'a.format.format'='\u{df}testapi-key'",
    ),
    (
        'S',
        &[&["_#0"], &["\u{e000}\u{a0}api-key-"], &[]],
        "'_#0'='\u{e000}\u{a0}api-key-'",
    ),
    (
        'S',
        &[&["'0\u{130}"], &["\u{1f600}''"], &[]],
        "'''0\u{130}'='\u{1f600}'''''",
    ),
    (
        'P',
        &[&["format\u{ffff}b"], &["\u{1f600}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'format\u{ffff}b'.",
    ),
    (
        'P',
        &[&["00"], &["0'"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '00'.",
    ),
    (
        'P',
        &[&["\u{e000}\u{130}"], &["\u{1f600}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{e000}\u{130}'.",
    ),
    (
        'P',
        &[&["xb"], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'xb'.",
    ),
    (
        'P',
        &[&["\u{e000}"], &["-\u{e000}-"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{e000}'.",
    ),
    (
        'P',
        &[&["AUTH-PARAMS\u{e000}"], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'AUTH-PARAMS\u{e000}'.",
    ),
    (
        'P',
        &[&[""], &["Z"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key ''.",
    ),
    (
        'P',
        &[&["\u{ffff}kafkaapi-key#"], &["0"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{ffff}kafkaapi-key#'.",
    ),
    (
        'P',
        &[&["\u{1f600}key\u{130}"], &["api-keyPASSWORD"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{1f600}key\u{130}'.",
    ),
    (
        'P',
        &[&["_xSecrettest"], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '_xSecrettest'.",
    ),
    (
        'P',
        &[&["FORMAT"], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'FORMAT'.",
    ),
    (
        'P',
        &[&["kformat"], &["\u{ffff}Z"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'kformat'.",
    ),
    (
        'P',
        &[&["\u{ffff}xvalue"], &["Zmy.password.xkey"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{ffff}xvalue'.",
    ),
    (
        'P',
        &[&["-"], &["0\u{a0}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '-'.",
    ),
    (
        'P',
        &[&["a\u{df}\u{df}"], &["''"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'a\u{df}\u{df}'.",
    ),
    (
        'P',
        &[&["PASSWORD#"], &["AUTH-PARAMS'"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'PASSWORD#'.",
    ),
    (
        'P',
        &[&["my.password.x\u{e000}"], &["\u{ffff}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'my.password.x\u{e000}'.",
    ),
    (
        'P',
        &[&["kformat"], &["#"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'kformat'.",
    ),
    (
        'P',
        &[&["tokenvalue#"], &["\u{e9}Z"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'tokenvalue#'.",
    ),
    (
        'P',
        &[&[""], &["\u{1f600}\u{1f600}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key ''.",
    ),
    (
        'P',
        &[&["\u{df}"], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{df}'.",
    ),
    (
        'P',
        &[&["-api-key\u{130}"], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '-api-key\u{130}'.",
    ),
    (
        'P',
        &[&["token\u{e9}keyPASSWORD"], &["keya'"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'token\u{e9}keyPASSWORD'.",
    ),
    (
        'P',
        &[&["''"], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key ''''.",
    ),
    (
        'P',
        &[&["kafkaPASSWORD\u{a0}value"], &["'key"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'kafkaPASSWORD\u{a0}value'.",
    ),
    (
        'P',
        &[&["xtestPASSWORD\u{1c5}"], &["'api-key\u{130}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'xtestPASSWORD\u{1c5}'.",
    ),
    (
        'P',
        &[&["-a_"], &["PASSWORD"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '-a_'.",
    ),
    (
        'P',
        &[&["SecretSecret\u{1c5}\u{e9}"], &["\u{1c5}my.password.x"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'SecretSecret\u{1c5}\u{e9}'.",
    ),
    (
        'P',
        &[&["AUTH-PARAMS"], &["\u{130}''."]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'AUTH-PARAMS'.",
    ),
    (
        'P',
        &[&["\u{1f600}x\u{e9}\u{e9}"], &["PASSWORDPASSWORD."]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{1f600}x\u{e9}\u{e9}'.",
    ),
    (
        'P',
        &[&["-"], &["'my.password.x'"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '-'.",
    ),
    (
        'P',
        &[&["\u{1c5}-b"], &["_b"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{1c5}-b'.",
    ),
    (
        'P',
        &[&["test\u{1f600}x_"], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'test\u{1f600}x_'.",
    ),
    (
        'P',
        &[&["token"], &["xvalueSecret"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'token'.",
    ),
    (
        'P',
        &[&["kafkakafka"], &["''x"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'kafkakafka'.",
    ),
    (
        'P',
        &[&["\u{1c5}"], &["\u{130}my.password.x"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{1c5}'.",
    ),
    (
        'P',
        &[&["\u{1c5}"], &["x\u{a0}\u{df}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{1c5}'.",
    ),
    (
        'P',
        &[&["''"], &["bvalue"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key ''''.",
    ),
    (
        'P',
        &[&["FORMAT"], &["Z"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'FORMAT'.",
    ),
    (
        'P',
        &[&["._my.password.x"], &["kafka-\u{e000}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '._my.password.x'.",
    ),
    (
        'P',
        &[&["-"], &["."]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '-'.",
    ),
    (
        'P',
        &[&["\u{1c5}x_"], &["x"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{1c5}x_'.",
    ),
    (
        'P',
        &[&["'\u{1c5}a\u{1f600}"], &["_\u{e9}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key ''\u{1c5}a\u{1f600}'.",
    ),
    (
        'P',
        &[&[""], &[""]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key ''.",
    ),
    (
        'P',
        &[&["0token"], &["_"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '0token'.",
    ),
    (
        'P',
        &[&["key.format"], &["\u{df}value"]],
        "OK|key.\u{df}value.",
    ),
    (
        'P',
        &[&["key.format"], &["kafka\u{ffff}\u{e000}"]],
        "OK|key.kafka\u{ffff}\u{e000}.",
    ),
    ('P', &[&["\u{a0}value.format"], &[""]], "OK|\u{a0}value.."),
    ('P', &[&["a.format.format"], &["'"]], "OK|a.format.'."),
    (
        'P',
        &[&["key.format"], &["\u{ffff}\u{df}token"]],
        "OK|key.\u{ffff}\u{df}token.",
    ),
    (
        'P',
        &[&["key.format"], &["\u{130}format"]],
        "OK|key.\u{130}format.",
    ),
    ('P', &[&["format"], &[""]], "OK|."),
    ('P', &[&["format"], &["x"]], "OK|x."),
    (
        'P',
        &[&["a.format.format"], &["\u{1c5}\u{e000}"]],
        "OK|a.format.\u{1c5}\u{e000}.",
    ),
    ('P', &[&["key.format"], &["_value"]], "OK|key._value."),
    (
        'P',
        &[&["a.format.format"], &["\u{1f600}a"]],
        "OK|a.format.\u{1f600}a.",
    ),
    ('P', &[&["format"], &["''"]], "OK|''."),
    ('P', &[&["a..format"], &[".formatb"]], "OK|a...formatb."),
    ('P', &[&[".format"], &[""]], "OK|.."),
    ('P', &[&[".format"], &["x"]], "OK|.x."),
    (
        'P',
        &[&["value.format"], &["\u{130}ba"]],
        "OK|value.\u{130}ba.",
    ),
    ('P', &[&["a..format"], &[""]], "OK|a..."),
    ('P', &[&["value.format"], &["test"]], "OK|value.test."),
    ('P', &[&["key.format"], &["\u{e9}"]], "OK|key.\u{e9}."),
    ('P', &[&["value.format"], &[""]], "OK|value.."),
    ('P', &[&["format"], &["a\u{1c5}"]], "OK|a\u{1c5}."),
    ('P', &[&["value.format"], &[""]], "OK|value.."),
    (
        'P',
        &[&["value.format"], &["key\u{a0}\u{e9}"]],
        "OK|value.key\u{a0}\u{e9}.",
    ),
    ('P', &[&["a..format"], &["\u{df}"]], "OK|a..\u{df}."),
    ('P', &[&["key.format"], &[""]], "OK|key.."),
    (
        'P',
        &[&["key.format"], &["Secrettest."]],
        "OK|key.Secrettest..",
    ),
    ('P', &[&["a..format"], &[""]], "OK|a..."),
    (
        'P',
        &[&["a.format.format"], &["atoken."]],
        "OK|a.format.atoken..",
    ),
    (
        'P',
        &[&["a..format"], &["\u{e000}key"]],
        "OK|a..\u{e000}key.",
    ),
    ('P', &[&["format"], &[""]], "OK|."),
    (
        'P',
        &[&["format"], &["valueapi-key\u{e000}"]],
        "OK|valueapi-key\u{e000}.",
    ),
    ('P', &[&["a..format"], &["\u{e9}"]], "OK|a..\u{e9}."),
    ('P', &[&["a..format"], &["format'"]], "OK|a..format'."),
    ('P', &[&["format"], &["0"]], "OK|0."),
    (
        'P',
        &[&["a..format"], &["PASSWORDAUTH-PARAMS."]],
        "OK|a..PASSWORDAUTH-PARAMS..",
    ),
    (
        'P',
        &[&["format"], &["key\u{1f600}my.password.x"]],
        "OK|key\u{1f600}my.password.x.",
    ),
    ('P', &[&["a..format"], &["''"]], "OK|a..''."),
    ('P', &[&["value.format"], &["key"]], "OK|value.key."),
    ('P', &[&["key.format"], &["'"]], "OK|key.'."),
    ('P', &[&["value.format"], &[""]], "OK|value.."),
    ('P', &[&["format"], &[""]], "OK|."),
    ('P', &[&[".format"], &["\u{ffff}"]], "OK|.\u{ffff}."),
    ('P', &[&["key.format"], &[""]], "OK|key.."),
    ('P', &[&["key.format"], &[""]], "OK|key.."),
    ('P', &[&["a.format.format"], &["a"]], "OK|a.format.a."),
    (
        'U',
        &[
            &["\u{130}\u{ffff}"],
            &[""],
            &["", "test#\u{130}", "", ""],
            &[""],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["\u{1c5}"],
            &[""],
            &["", "testmy.password.x"],
            &["kafka", "x"],
        ],
        "OK",
    ),
    (
        'U',
        &[&["\u{ffff}'"], &[], &["testmy.password.x"], &[]],
        "OK",
    ),
    (
        'U',
        &[
            &["my.password.x"],
            &[],
            &["kafka\u{130}", "0format", "test#\u{130}", "", "#"],
            &["x-api-key", "0format", "", "test#\u{130}", "kafka\u{130}"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["amy.password.x\u{ffff}"],
            &[],
            &["x-api-key", "", "test#\u{130}"],
            &[""],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["b\u{a0}"],
            &[],
            &["x-api-key", "", "\u{e000}api-key''", "test#\u{130}", "x"],
            &["test#\u{130}", ""],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["api-key"],
            &[],
            &[
                "testmy.password.x",
                "",
                "kafka\u{130}",
                "",
                "\u{e000}api-key''",
            ],
            &["x"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["."],
            &["", "#", "0format"],
            &["x-api-key", "testmy.password.x", "0format", "#", ""],
            &["x-api-key"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["PASSWORD\u{ffff}kafka"],
            &[],
            &["x"],
            &["x-api-key", "kafka"],
        ],
        "OK",
    ),
    ('U', &[&[""], &[], &[], &[]], "OK"),
    (
        'U',
        &[
            &["AUTH-PARAMSSecrettoken"],
            &[],
            &["\u{e000}api-key''", "test#\u{130}", ""],
            &["kafka\u{130}", "", "kafka"],
        ],
        "OK",
    ),
    (
        'U',
        &[&["kafka"], &[], &["kafka", "", "x-api-key"], &[]],
        "OK",
    ),
    (
        'U',
        &[
            &[""],
            &[],
            &[],
            &["\u{e000}api-key''", "testmy.password.x", "test#\u{130}"],
        ],
        "OK",
    ),
    (
        'U',
        &[&["\u{a0}"], &[], &["x", "kafka\u{130}", ""], &[]],
        "OK",
    ),
    ('U', &[&[""], &[], &["test#\u{130}", "0format"], &[]], "OK"),
    ('U', &[&["\u{1c5}"], &[], &[], &[]], "OK"),
    ('U', &[&["\u{a0}"], &[], &[], &[]], "OK"),
    (
        'U',
        &[
            &["-token"],
            &[],
            &["", "", "#"],
            &["#", "0format", "kafka\u{130}", "x"],
        ],
        "OK",
    ),
    ('U', &[&[""], &[""], &[""], &[]], "OK"),
    (
        'U',
        &[
            &["kafka0"],
            &[],
            &["", "", "test#\u{130}", "testmy.password.x"],
            &["kafka"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["\u{df}format\u{e000}"],
            &[],
            &["testmy.password.x", "#"],
            &["", "kafka\u{130}", "x", "", "#"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["token"],
            &[],
            &["x", "x-api-key", "kafka", "test#\u{130}"],
            &["#"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["kafka\u{df}\u{130}"],
            &["kafka"],
            &[
                "\u{e000}api-key''",
                "x-api-key",
                "test#\u{130}",
                "#",
                "kafka",
            ],
            &["x-api-key"],
        ],
        "OK",
    ),
    ('U', &[&[""], &[], &["kafka", "", "", "#"], &[]], "OK"),
    (
        'U',
        &[
            &["\u{e000}"],
            &["x-api-key", "", "\u{e000}api-key''"],
            &["\u{e000}api-key''", "", "x-api-key"],
            &["x", "x-api-key", ""],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &[""],
            &[],
            &["", "kafka\u{130}"],
            &["\u{e000}api-key''", "0format"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &[""],
            &["x-api-key", ""],
            &["", "x-api-key"],
            &["kafka\u{130}", "", "", "x"],
        ],
        "OK",
    ),
    ('U', &[&[""], &[], &["", "#", "kafka\u{130}"], &["x"]], "OK"),
    (
        'U',
        &[
            &[""],
            &[],
            &[],
            &["testmy.password.x", "", "\u{e000}api-key''", ""],
        ],
        "OK",
    ),
    ('U', &[&["kafkaZ-"], &[], &[], &["x"]], "OK"),
    (
        'U',
        &[&[""], &[], &[], &["#", "kafka", "testmy.password.x", "x"]],
        "OK",
    ),
    (
        'U',
        &[
            &["my.password.x"],
            &[""],
            &["x", "testmy.password.x", "", "", "#"],
            &[],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["''"],
            &[""],
            &["", "kafka"],
            &["kafka", "0format", "x-api-key", "#", ""],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["Secret0\u{df}"],
            &[],
            &[],
            &["testmy.password.x", "", "x"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["\u{130}"],
            &[],
            &["x-api-key"],
            &["kafka", "#", "0format", "", "\u{e000}api-key''"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["Secret_"],
            &[],
            &["0format", "testmy.password.x"],
            &["#", "x-api-key"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["token_#"],
            &["\u{e000}api-key''"],
            &["\u{e000}api-key''", "testmy.password.x"],
            &[],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["format\u{ffff}"],
            &[],
            &["#", "kafka\u{130}", "testmy.password.x"],
            &["", "", "\u{e000}api-key''", "kafka"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["'AUTH-PARAMS"],
            &["", "", "kafka\u{130}"],
            &["", "kafka\u{130}", ""],
            &["0format", "x-api-key", "x"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &["my.password.xapi-key"],
            &[],
            &["\u{e000}api-key''", "", "", "#"],
            &["test#\u{130}", "", "x-api-key"],
        ],
        "OK",
    ),
    (
        'U',
        &[
            &[""],
            &["x", ""],
            &["testmy.password.x", "kafka\u{130}", "", "#", "x"],
            &["", "x-api-key", "", "0format"],
        ],
        "OK",
    ),
    ('U', &[&["-b"], &[], &["x", "0format", "#"], &[]], "OK"),
    (
        'U',
        &[
            &["''x"],
            &[],
            &["\u{e000}api-key''", "x-api-key", "test#\u{130}"],
            &["x-api-key", "#", "", "", "kafka"],
        ],
        "OK",
    ),
    (
        'U',
        &[&["aZ"], &[], &["test#\u{130}", "x", "x-api-key", ""], &[]],
        "OK",
    ),
    ('U', &[&[""], &[], &["x", "#", "kafka"], &[]], "OK"),
    (
        'U',
        &[
            &[""],
            &["", "", "0format", "test#\u{130}"],
            &["kafka\u{130}"],
            &["", "x", "x-api-key"],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}0format\u{a}test#\u{130}\u{a}\u{a}Supported options:\u{a}\u{a}kafka\u{130}",
    ),
    (
        'U',
        &[
            &["''my.password.x"],
            &["0format", "", "x", "", "test#\u{130}"],
            &[],
            &["kafka\u{130}", "", "x", "test#\u{130}", "\u{e000}api-key''"],
        ],
        "Unsupported options found for '''my.password.x'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}0format\u{a}test#\u{130}\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["testvaluekey"],
            &["kafka", "#", "\u{e000}api-key''"],
            &["test#\u{130}", "kafka\u{130}"],
            &[],
        ],
        "Unsupported options found for 'testvaluekey'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}kafka\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}kafka\u{130}\u{a}test#\u{130}",
    ),
    (
        'U',
        &[
            &["\u{1c5}"],
            &["x", "test#\u{130}"],
            &[],
            &[
                "kafka",
                "testmy.password.x",
                "kafka\u{130}",
                "\u{e000}api-key''",
                "",
            ],
        ],
        "Unsupported options found for '\u{1c5}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}test#\u{130}\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &[""],
            &["#"],
            &["kafka\u{130}", "test#\u{130}"],
            &["", "x-api-key", ""],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}\u{a}Supported options:\u{a}\u{a}kafka\u{130}\u{a}test#\u{130}",
    ),
    (
        'U',
        &[
            &["keytoken"],
            &[
                "0format",
                "testmy.password.x",
                "test#\u{130}",
                "x-api-key",
                "kafka",
            ],
            &["x", "kafka\u{130}", "0format", "kafka", ""],
            &[],
        ],
        "Unsupported options found for 'keytoken'.\u{a}\u{a}Unsupported options:\u{a}\u{a}test#\u{130}\u{a}testmy.password.x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}0format\u{a}kafka\u{a}kafka\u{130}\u{a}x",
    ),
    (
        'U',
        &[
            &["a\u{ffff}"],
            &["x-api-key", "kafka", "testmy.password.x"],
            &[],
            &[],
        ],
        "Unsupported options found for 'a\u{ffff}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}testmy.password.x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{a0}"],
            &["kafka", "", "", "", "test#\u{130}"],
            &[],
            &[
                "0format",
                "testmy.password.x",
                "\u{e000}api-key''",
                "kafka\u{130}",
            ],
        ],
        "Unsupported options found for '\u{a0}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}kafka\u{a}test#\u{130}\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[&["\u{130}"], &["kafka", ""], &[""], &[]],
        "Unsupported options found for '\u{130}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{e000}_"],
            &["", "x-api-key", "testmy.password.x", "0format"],
            &[],
            &["", "#", "kafka", "test#\u{130}"],
        ],
        "Unsupported options found for '\u{e000}_'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}0format\u{a}testmy.password.x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{df}"],
            &["", "x-api-key", "testmy.password.x", "#", "test#\u{130}"],
            &["", "x-api-key"],
            &["kafka\u{130}", "test#\u{130}"],
        ],
        "Unsupported options found for '\u{df}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}test#\u{130}\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["."],
            &["x", "#", "\u{e000}api-key''", "0format", "x-api-key"],
            &[],
            &["kafka"],
        ],
        "Unsupported options found for '.'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}0format\u{a}x\u{a}x-api-key\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{df}"],
            &["", "0format"],
            &[],
            &[
                "x-api-key",
                "",
                "\u{e000}api-key''",
                "testmy.password.x",
                "kafka",
            ],
        ],
        "Unsupported options found for '\u{df}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}0format\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["value"],
            &["x-api-key", "testmy.password.x", "#", "kafka\u{130}", ""],
            &["0format"],
            &[],
        ],
        "Unsupported options found for 'value'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}#\u{a}kafka\u{130}\u{a}testmy.password.x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}0format",
    ),
    (
        'U',
        &[
            &["api-key"],
            &["#", "", "x", "kafka", "\u{e000}api-key''"],
            &["#"],
            &["test#\u{130}", "", "0format"],
        ],
        "Unsupported options found for 'api-key'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}kafka\u{a}x\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}#",
    ),
    (
        'U',
        &[
            &["my.password.x"],
            &["#", "0format", "testmy.password.x"],
            &["testmy.password.x", "x-api-key", "", "0format"],
            &[],
        ],
        "Unsupported options found for 'my.password.x'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}0format\u{a}testmy.password.x\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &[".\u{1c5}'"],
            &["x", "", "", "kafka"],
            &[
                "#",
                "\u{e000}api-key''",
                "x",
                "test#\u{130}",
                "kafka\u{130}",
            ],
            &[""],
        ],
        "Unsupported options found for '.\u{1c5}''.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}kafka\u{a}\u{a}Supported options:\u{a}\u{a}#\u{a}kafka\u{130}\u{a}test#\u{130}\u{a}x\u{a}\u{e000}api-key''",
    ),
    (
        'U',
        &[
            &[".AUTH-PARAMS"],
            &["", "", "\u{e000}api-key''"],
            &["", "#"],
            &["kafka\u{130}"],
        ],
        "Unsupported options found for '.AUTH-PARAMS'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}#",
    ),
    (
        'U',
        &[
            &["#AUTH-PARAMS"],
            &["", "kafka\u{130}", "testmy.password.x", ""],
            &["0format", "\u{e000}api-key''", "", ""],
            &["kafka"],
        ],
        "Unsupported options found for '#AUTH-PARAMS'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{130}\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}0format\u{a}\u{e000}api-key''",
    ),
    (
        'U',
        &[
            &["PASSWORD"],
            &["x-api-key", "testmy.password.x"],
            &["x", "kafka", "0format"],
            &[],
        ],
        "Unsupported options found for 'PASSWORD'.\u{a}\u{a}Unsupported options:\u{a}\u{a}testmy.password.x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}0format\u{a}kafka\u{a}x",
    ),
    (
        'U',
        &[
            &["Secret-"],
            &[
                "\u{e000}api-key''",
                "testmy.password.x",
                "kafka\u{130}",
                "",
                "test#\u{130}",
            ],
            &[],
            &["kafka", "kafka\u{130}"],
        ],
        "Unsupported options found for 'Secret-'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}kafka\u{130}\u{a}test#\u{130}\u{a}testmy.password.x\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &[""],
            &["kafka", "", "kafka\u{130}", "", "x"],
            &[""],
            &[
                "\u{e000}api-key''",
                "test#\u{130}",
                "testmy.password.x",
                "x",
                "kafka",
            ],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}kafka\u{130}\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{a0}"],
            &["testmy.password.x"],
            &[],
            &["#", "", "test#\u{130}"],
        ],
        "Unsupported options found for '\u{a0}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[&["Za"], &["x-api-key"], &[], &["#", ""]],
        "Unsupported options found for 'Za'.\u{a}\u{a}Unsupported options:\u{a}\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["."],
            &["\u{e000}api-key''", "x"],
            &[],
            &[
                "testmy.password.x",
                "test#\u{130}",
                "\u{e000}api-key''",
                "kafka",
            ],
        ],
        "Unsupported options found for '.'.\u{a}\u{a}Unsupported options:\u{a}\u{a}x\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[&[""], &["x", "x-api-key", "\u{e000}api-key''"], &[], &[]],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}x\u{a}x-api-key\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["''"],
            &["x-api-key"],
            &["#", "0format", "", "kafka", "test#\u{130}"],
            &[],
        ],
        "Unsupported options found for ''''.\u{a}\u{a}Unsupported options:\u{a}\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}#\u{a}0format\u{a}kafka\u{a}test#\u{130}",
    ),
    (
        'U',
        &[&["\u{130}"], &[""], &[], &["0format"]],
        "Unsupported options found for '\u{130}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{1f600}."],
            &[""],
            &["kafka", "testmy.password.x", "0format"],
            &["kafka\u{130}"],
        ],
        "Unsupported options found for '\u{1f600}.'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}\u{a}Supported options:\u{a}\u{a}0format\u{a}kafka\u{a}testmy.password.x",
    ),
    (
        'U',
        &[
            &["\u{130}"],
            &["x", "", "kafka\u{130}", "x-api-key", "kafka"],
            &["x-api-key"],
            &[],
        ],
        "Unsupported options found for '\u{130}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}kafka\u{a}kafka\u{130}\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["my.password.x\u{a0}_"],
            &["", "#"],
            &["x"],
            &["kafka", "#"],
        ],
        "Unsupported options found for 'my.password.x\u{a0}_'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}#\u{a}\u{a}Supported options:\u{a}\u{a}x",
    ),
    (
        'U',
        &[
            &[""],
            &["x"],
            &["", "test#\u{130}", "kafka\u{130}"],
            &["kafka", "testmy.password.x", "x-api-key"],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}kafka\u{130}\u{a}test#\u{130}",
    ),
    (
        'U',
        &[
            &[""],
            &["kafka\u{130}"],
            &[],
            &["\u{e000}api-key''", "", "kafka\u{130}", "0format"],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{130}\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[&[""], &["testmy.password.x"], &[], &[]],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["_\u{1f600}"],
            &["0format", "", "testmy.password.x", ""],
            &[],
            &["0format", "#", "test#\u{130}"],
        ],
        "Unsupported options found for '_\u{1f600}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}0format\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["formatformat"],
            &["x", "x-api-key"],
            &["kafka", "", "", "test#\u{130}"],
            &[],
        ],
        "Unsupported options found for 'formatformat'.\u{a}\u{a}Unsupported options:\u{a}\u{a}x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}kafka\u{a}test#\u{130}",
    ),
    (
        'U',
        &[&[""], &["x-api-key"], &[], &["0format", ""]],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{df}\u{df}"],
            &[""],
            &["kafka", "\u{e000}api-key''", "testmy.password.x"],
            &["#"],
        ],
        "Unsupported options found for '\u{df}\u{df}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}\u{a}Supported options:\u{a}\u{a}kafka\u{a}testmy.password.x\u{a}\u{e000}api-key''",
    ),
    (
        'U',
        &[&["\u{e9}a"], &["kafka"], &[], &[]],
        "Unsupported options found for '\u{e9}a'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{df}'key"],
            &["x-api-key", "", "", "x", "0format"],
            &["0format", "test#\u{130}"],
            &[],
        ],
        "Unsupported options found for '\u{df}'key'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}0format\u{a}test#\u{130}",
    ),
    (
        'U',
        &[
            &[""],
            &["x", "testmy.password.x"],
            &["test#\u{130}", "0format", "kafka", "\u{e000}api-key''"],
            &[""],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}testmy.password.x\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}0format\u{a}kafka\u{a}test#\u{130}\u{a}\u{e000}api-key''",
    ),
    (
        'U',
        &[
            &["api-key"],
            &["testmy.password.x", "", "#"],
            &["0format"],
            &["", "#", "kafka\u{130}"],
        ],
        "Unsupported options found for 'api-key'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}#\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a}0format",
    ),
    (
        'U',
        &[
            &["\u{1f600}_"],
            &[
                "kafka\u{130}",
                "x-api-key",
                "0format",
                "",
                "\u{e000}api-key''",
            ],
            &[""],
            &["0format", "kafka\u{130}"],
        ],
        "Unsupported options found for '\u{1f600}_'.\u{a}\u{a}Unsupported options:\u{a}\u{a}0format\u{a}kafka\u{130}\u{a}x-api-key\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}",
    ),
    (
        'U',
        &[
            &["\u{1f600}"],
            &["x", "#", "test#\u{130}", "kafka", "0format"],
            &["x"],
            &["0format", "kafka\u{130}", "", "", "test#\u{130}"],
        ],
        "Unsupported options found for '\u{1f600}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}0format\u{a}kafka\u{a}test#\u{130}\u{a}\u{a}Supported options:\u{a}\u{a}x",
    ),
    (
        'U',
        &[
            &[""],
            &[
                "test#\u{130}",
                "0format",
                "x-api-key",
                "x",
                "testmy.password.x",
            ],
            &["", "testmy.password.x", "test#\u{130}"],
            &[],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}0format\u{a}x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}test#\u{130}\u{a}testmy.password.x",
    ),
    (
        'U',
        &[&["valueformat"], &["0format"], &["kafka", "#", "x"], &["x"]],
        "Unsupported options found for 'valueformat'.\u{a}\u{a}Unsupported options:\u{a}\u{a}0format\u{a}\u{a}Supported options:\u{a}\u{a}#\u{a}kafka\u{a}x (deprecated)",
    ),
    (
        'U',
        &[
            &[""],
            &[
                "kafka\u{130}",
                "",
                "testmy.password.x",
                "\u{e000}api-key''",
                "",
            ],
            &[
                "x-api-key",
                "test#\u{130}",
                "testmy.password.x",
                "#",
                "0format",
            ],
            &["#", "testmy.password.x"],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}kafka\u{130}\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}# (deprecated)\u{a}0format\u{a}test#\u{130}\u{a}testmy.password.x (deprecated)\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["value"],
            &["test#\u{130}", "", "testmy.password.x", "x-api-key", ""],
            &["#", "kafka", "test#\u{130}", ""],
            &["", "kafka\u{130}", "", "x", "0format"],
        ],
        "Unsupported options found for 'value'.\u{a}\u{a}Unsupported options:\u{a}\u{a}testmy.password.x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}#\u{a}kafka\u{a}test#\u{130}",
    ),
    (
        'U',
        &[
            &["\u{e000}b"],
            &["testmy.password.x", "", "", "0format", "#"],
            &[
                "testmy.password.x",
                "x-api-key",
                "0format",
                "\u{e000}api-key''",
            ],
            &["testmy.password.x", "kafka", "", ""],
        ],
        "Unsupported options found for '\u{e000}b'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}#\u{a}\u{a}Supported options:\u{a}\u{a}0format\u{a}testmy.password.x (deprecated)\u{a}x-api-key\u{a}\u{e000}api-key''",
    ),
    (
        'U',
        &[
            &["formatkeytoken"],
            &["0format", "x", "x-api-key", ""],
            &["test#\u{130}", "testmy.password.x"],
            &["testmy.password.x", "x", "", "0format", "kafka"],
        ],
        "Unsupported options found for 'formatkeytoken'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}0format\u{a}x\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}test#\u{130}\u{a}testmy.password.x (deprecated)",
    ),
    (
        'U',
        &[
            &["test\u{1c5}#"],
            &["testmy.password.x", "", "#"],
            &["0format", "", "kafka"],
            &["x-api-key", "", "test#\u{130}"],
        ],
        "Unsupported options found for 'test\u{1c5}#'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}0format\u{a}kafka",
    ),
    (
        'U',
        &[
            &[""],
            &["kafka\u{130}", "kafka", "", "0format", "x"],
            &["", "0format", "testmy.password.x", "x"],
            &["testmy.password.x", "x"],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}kafka\u{130}\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}0format\u{a}testmy.password.x (deprecated)\u{a}x (deprecated)",
    ),
    (
        'U',
        &[
            &["b"],
            &["kafka\u{130}", "", "", "#"],
            &["#", "", ""],
            &["", "", "kafka\u{130}", "\u{e000}api-key''"],
        ],
        "Unsupported options found for 'b'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{130}\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}#",
    ),
    (
        'U',
        &[
            &["''Secret"],
            &["test#\u{130}"],
            &["", "x", "x-api-key", "testmy.password.x", "#"],
            &[""],
        ],
        "Unsupported options found for '''Secret'.\u{a}\u{a}Unsupported options:\u{a}\u{a}test#\u{130}\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}#\u{a}testmy.password.x\u{a}x\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &[""],
            &["x", "", "", "0format"],
            &["", "0format"],
            &["kafka", "\u{e000}api-key''", "", ""],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}0format",
    ),
    (
        'U',
        &[
            &["\u{1c5}"],
            &["test#\u{130}", "", "", "x-api-key"],
            &["0format", ""],
            &["#", "testmy.password.x", "0format"],
        ],
        "Unsupported options found for '\u{1c5}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}test#\u{130}\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}0format (deprecated)",
    ),
    (
        'U',
        &[
            &["\u{a0}"],
            &["kafka\u{130}", "\u{e000}api-key''", "#"],
            &["x", "testmy.password.x", "x-api-key"],
            &["", "x", "#"],
        ],
        "Unsupported options found for '\u{a0}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}kafka\u{130}\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}testmy.password.x\u{a}x (deprecated)\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["0kafka#"],
            &["\u{e000}api-key''", "kafka", "#"],
            &["test#\u{130}"],
            &["test#\u{130}", "0format", "x", "kafka"],
        ],
        "Unsupported options found for '0kafka#'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}kafka\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}test#\u{130} (deprecated)",
    ),
    (
        'U',
        &[
            &[".testtoken"],
            &[
                "",
                "\u{e000}api-key''",
                "x-api-key",
                "0format",
                "kafka\u{130}",
            ],
            &["kafka\u{130}", "", "", "x-api-key"],
            &["kafka\u{130}"],
        ],
        "Unsupported options found for '.testtoken'.\u{a}\u{a}Unsupported options:\u{a}\u{a}0format\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}kafka\u{130} (deprecated)\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["my.password.x"],
            &["", "x-api-key", "x", "test#\u{130}", "#"],
            &[
                "test#\u{130}",
                "kafka",
                "testmy.password.x",
                "kafka\u{130}",
                "x-api-key",
            ],
            &["kafka\u{130}", "#", "0format", "", "test#\u{130}"],
        ],
        "Unsupported options found for 'my.password.x'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}#\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}kafka\u{a}kafka\u{130} (deprecated)\u{a}test#\u{130} (deprecated)\u{a}testmy.password.x\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["keyAUTH-PARAMS"],
            &["kafka\u{130}", "kafka", "0format"],
            &["test#\u{130}", "", "\u{e000}api-key''", "0format", "#"],
            &[
                "\u{e000}api-key''",
                "test#\u{130}",
                "x-api-key",
                "testmy.password.x",
                "",
            ],
        ],
        "Unsupported options found for 'keyAUTH-PARAMS'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}kafka\u{130}\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}#\u{a}0format\u{a}test#\u{130} (deprecated)\u{a}\u{e000}api-key'' (deprecated)",
    ),
    (
        'U',
        &[
            &["0'\u{e000}"],
            &["kafka\u{130}", "#", "", "", "x-api-key"],
            &["testmy.password.x", ""],
            &["", "", "kafka"],
        ],
        "Unsupported options found for '0'\u{e000}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}kafka\u{130}\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}testmy.password.x",
    ),
    (
        'U',
        &[
            &["Secret"],
            &["0format"],
            &["testmy.password.x", "", "", ""],
            &["0format", "", "", "kafka", "#"],
        ],
        "Unsupported options found for 'Secret'.\u{a}\u{a}Unsupported options:\u{a}\u{a}0format\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}testmy.password.x",
    ),
    (
        'U',
        &[
            &[""],
            &["testmy.password.x"],
            &["kafka", "", "x-api-key", "0format"],
            &["testmy.password.x", "x-api-key", "0format"],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}0format (deprecated)\u{a}kafka\u{a}x-api-key (deprecated)",
    ),
    (
        'U',
        &[
            &["value"],
            &["#", "\u{e000}api-key''"],
            &["0format", "x", "kafka", "x-api-key", ""],
            &["", "#"],
        ],
        "Unsupported options found for 'value'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}0format\u{a}kafka\u{a}x\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["'test0"],
            &["x-api-key"],
            &["", "", "#"],
            &["x", "kafka", "", ""],
        ],
        "Unsupported options found for ''test0'.\u{a}\u{a}Unsupported options:\u{a}\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}#",
    ),
    (
        'U',
        &[
            &["-Z"],
            &["x-api-key", "0format", "", "testmy.password.x"],
            &["test#\u{130}", "x", "x-api-key"],
            &["", "x", "testmy.password.x", "kafka"],
        ],
        "Unsupported options found for '-Z'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}0format\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a}test#\u{130}\u{a}x (deprecated)\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["a"],
            &[
                "",
                "kafka\u{130}",
                "0format",
                "test#\u{130}",
                "\u{e000}api-key''",
            ],
            &["", "", "x", "kafka\u{130}"],
            &["0format", "kafka", "x", "", "x-api-key"],
        ],
        "Unsupported options found for 'a'.\u{a}\u{a}Unsupported options:\u{a}\u{a}0format\u{a}test#\u{130}\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}kafka\u{130}\u{a}x (deprecated)",
    ),
    (
        'U',
        &[
            &[""],
            &["\u{e000}api-key''", "", "testmy.password.x"],
            &["", "#"],
            &["test#\u{130}", "x", "kafka", ""],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}testmy.password.x\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}#",
    ),
    (
        'U',
        &[
            &["-"],
            &["\u{e000}api-key''", "", "test#\u{130}"],
            &["kafka\u{130}", ""],
            &["", "", "#"],
        ],
        "Unsupported options found for '-'.\u{a}\u{a}Unsupported options:\u{a}\u{a}test#\u{130}\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}kafka\u{130}",
    ),
    (
        'U',
        &[
            &["a"],
            &["x-api-key", "#", "", "kafka\u{130}", "\u{e000}api-key''"],
            &["kafka"],
            &["x", "kafka\u{130}", "", "kafka"],
        ],
        "Unsupported options found for 'a'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}#\u{a}kafka\u{130}\u{a}x-api-key\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}kafka (deprecated)",
    ),
    (
        'U',
        &[
            &["Z"],
            &["", "x-api-key", "kafka"],
            &["#", "", "test#\u{130}", "testmy.password.x"],
            &["testmy.password.x", "0format", "kafka", "#", "x"],
        ],
        "Unsupported options found for 'Z'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}x-api-key\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}# (deprecated)\u{a}test#\u{130}\u{a}testmy.password.x (deprecated)",
    ),
    (
        'U',
        &[
            &["PASSWORDSecret"],
            &["x-api-key", "", "#", "kafka", "0format"],
            &["", "x-api-key", "kafka\u{130}", "0format", "x"],
            &[
                "x",
                "0format",
                "testmy.password.x",
                "x-api-key",
                "test#\u{130}",
            ],
        ],
        "Unsupported options found for 'PASSWORDSecret'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}kafka\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}0format (deprecated)\u{a}kafka\u{130}\u{a}x (deprecated)\u{a}x-api-key (deprecated)",
    ),
    (
        'U',
        &[
            &["_testkey"],
            &["0format"],
            &["#", "\u{e000}api-key''"],
            &["0format", "x", "#", "", "\u{e000}api-key''"],
        ],
        "Unsupported options found for '_testkey'.\u{a}\u{a}Unsupported options:\u{a}\u{a}0format\u{a}\u{a}Supported options:\u{a}\u{a}# (deprecated)\u{a}\u{e000}api-key'' (deprecated)",
    ),
    (
        'U',
        &[
            &[""],
            &["", "0format", "#"],
            &["\u{e000}api-key''"],
            &["x", "x-api-key", "kafka", "\u{e000}api-key''"],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}#\u{a}0format\u{a}\u{a}Supported options:\u{a}\u{a}\u{e000}api-key'' (deprecated)",
    ),
    (
        'U',
        &[
            &["test"],
            &["test#\u{130}", "#", "0format"],
            &[""],
            &["test#\u{130}", "#", "testmy.password.x", "", "x-api-key"],
        ],
        "Unsupported options found for 'test'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}0format\u{a}test#\u{130}\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)",
    ),
    (
        'U',
        &[
            &["_"],
            &[
                "",
                "test#\u{130}",
                "\u{e000}api-key''",
                "testmy.password.x",
                "0format",
            ],
            &["kafka\u{130}", "kafka", ""],
            &["#", "", "kafka"],
        ],
        "Unsupported options found for '_'.\u{a}\u{a}Unsupported options:\u{a}\u{a}0format\u{a}test#\u{130}\u{a}testmy.password.x\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}kafka (deprecated)\u{a}kafka\u{130}",
    ),
    (
        'U',
        &[
            &["\u{1f600}"],
            &["x", "x-api-key", "", "test#\u{130}"],
            &["testmy.password.x", "x-api-key", "kafka\u{130}", "", ""],
            &["x-api-key"],
        ],
        "Unsupported options found for '\u{1f600}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}test#\u{130}\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}kafka\u{130}\u{a}testmy.password.x\u{a}x-api-key (deprecated)",
    ),
    (
        'U',
        &[
            &[""],
            &["kafka"],
            &["x", "#"],
            &["test#\u{130}", "", "x", "testmy.password.x"],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}\u{a}Supported options:\u{a}\u{a}#\u{a}x (deprecated)",
    ),
    (
        'U',
        &[
            &["value#"],
            &["", "\u{e000}api-key''"],
            &["kafka", "kafka\u{130}", "test#\u{130}", "#", "x-api-key"],
            &["0format", "kafka\u{130}"],
        ],
        "Unsupported options found for 'value#'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}#\u{a}kafka\u{a}kafka\u{130} (deprecated)\u{a}test#\u{130}\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["Z"],
            &["0format", "#", "", "", "test#\u{130}"],
            &["", "x-api-key"],
            &[
                "#",
                "x-api-key",
                "testmy.password.x",
                "kafka\u{130}",
                "\u{e000}api-key''",
            ],
        ],
        "Unsupported options found for 'Z'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}0format\u{a}test#\u{130}\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}x-api-key (deprecated)",
    ),
    (
        'U',
        &[
            &[""],
            &[
                "",
                "x",
                "testmy.password.x",
                "kafka\u{130}",
                "\u{e000}api-key''",
            ],
            &["x-api-key", "kafka", "0format", ""],
            &[""],
        ],
        "Unsupported options found for ''.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{130}\u{a}testmy.password.x\u{a}x\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}0format\u{a}kafka\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["AUTH-PARAMSvalue#"],
            &["testmy.password.x", "kafka", ""],
            &["x-api-key", "kafka", ""],
            &["\u{e000}api-key''", ""],
        ],
        "Unsupported options found for 'AUTH-PARAMSvalue#'.\u{a}\u{a}Unsupported options:\u{a}\u{a}testmy.password.x\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}kafka\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["#format"],
            &["kafka"],
            &["#", "test#\u{130}", "x-api-key", "0format"],
            &["\u{e000}api-key''", "kafka", "#", "x", "test#\u{130}"],
        ],
        "Unsupported options found for '#format'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}\u{a}Supported options:\u{a}\u{a}# (deprecated)\u{a}0format\u{a}test#\u{130} (deprecated)\u{a}x-api-key",
    ),
    (
        'U',
        &[
            &["Z"],
            &["kafka", ""],
            &["test#\u{130}"],
            &["test#\u{130}", "x"],
        ],
        "Unsupported options found for 'Z'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}kafka\u{a}\u{a}Supported options:\u{a}\u{a}test#\u{130} (deprecated)",
    ),
    (
        'U',
        &[
            &["api-keyformatSecret"],
            &["", "x", "test#\u{130}", "kafka", "x-api-key"],
            &["", "x-api-key", "kafka\u{130}"],
            &["x-api-key", "kafka", "test#\u{130}", "kafka\u{130}", "#"],
        ],
        "Unsupported options found for 'api-keyformatSecret'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{a}test#\u{130}\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}kafka\u{130} (deprecated)\u{a}x-api-key (deprecated)",
    ),
    (
        'U',
        &[
            &["test"],
            &["", "#", "", "", "x"],
            &["testmy.password.x", "0format", "", "kafka\u{130}"],
            &["x", "", "", "kafka", ""],
        ],
        "Unsupported options found for 'test'.\u{a}\u{a}Unsupported options:\u{a}\u{a}#\u{a}x\u{a}\u{a}Supported options:\u{a}\u{a} (deprecated)\u{a}0format\u{a}kafka\u{130}\u{a}testmy.password.x",
    ),
    (
        'U',
        &[
            &["a"],
            &[""],
            &["testmy.password.x", "x", "kafka", "kafka\u{130}"],
            &["testmy.password.x", "test#\u{130}", "#", "x", ""],
        ],
        "Unsupported options found for 'a'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{a}\u{a}Supported options:\u{a}\u{a}kafka\u{a}kafka\u{130}\u{a}testmy.password.x (deprecated)\u{a}x (deprecated)",
    ),
    (
        'U',
        &[
            &["formatZ"],
            &["", "kafka\u{130}", "#", "test#\u{130}"],
            &["", "x-api-key", "#", "\u{e000}api-key''"],
            &["#", "kafka", "testmy.password.x", "kafka\u{130}"],
        ],
        "Unsupported options found for 'formatZ'.\u{a}\u{a}Unsupported options:\u{a}\u{a}kafka\u{130}\u{a}test#\u{130}\u{a}\u{a}Supported options:\u{a}\u{a}\u{a}# (deprecated)\u{a}x-api-key\u{a}\u{e000}api-key''",
    ),
    (
        'U',
        &[
            &["value\u{1f600}\u{df}"],
            &["x-api-key", "\u{e000}api-key''"],
            &["x", "0format", "#", "kafka"],
            &["", "kafka", "testmy.password.x"],
        ],
        "Unsupported options found for 'value\u{1f600}\u{df}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}x-api-key\u{a}\u{e000}api-key''\u{a}\u{a}Supported options:\u{a}\u{a}#\u{a}0format\u{a}kafka (deprecated)\u{a}x",
    ),
    (
        'D',
        &[
            &["zz"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}a.B",
                "#\u{fdd0}c2",
            ],
        ],
        "Could not find any factory for identifier 'zz' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}#\u{a}kafka\u{130}\u{a}x-api-key",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[&[""], &["x\u{fdd0}a.B"]],
        "Could not find any factory for identifier '' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}x",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &["x"],
            &["#\u{fdd0}a.B", "\u{fdd0}\u{e9}.C", "x-api-key\u{fdd0}A.b"],
        ],
        "Could not find any factory for identifier 'x' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}#\u{a}x-api-key",
    ),
    (
        'D',
        &[&["x-api-key"], &["x\u{fdd0}a.B"]],
        "Could not find any factory for identifier 'x-api-key' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}x",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}c1",
                "x-api-key\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}c1",
                "x\u{fdd0}a.B",
            ],
        ],
        "Could not find any factory for identifier '' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}kafka\u{130}\u{a}x\u{a}x-api-key",
    ),
    (
        'D',
        &[&[""], &["x-api-key\u{fdd0}c2"]],
        "Could not find any factory for identifier '' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}x-api-key",
    ),
    (
        'D',
        &[&[""], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[&[""], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[&["x-api-key"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &["zz"],
            &[
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Could not find any factory for identifier 'zz' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}kafka\u{130}\u{a}x\u{a}x-api-key",
    ),
    (
        'D',
        &[&["x"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &["x"],
            &["x-api-key\u{fdd0}\u{e9}.C", "kafka\u{130}\u{fdd0}c2"],
        ],
        "Could not find any factory for identifier 'x' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}kafka\u{130}\u{a}x-api-key",
    ),
    (
        'D',
        &[&["x"], &["\u{fdd0}a.B", "x-api-key\u{fdd0}c2"]],
        "Could not find any factory for identifier 'x' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}x-api-key",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &["#\u{fdd0}c2"]],
        "Could not find any factory for identifier 'kafka\u{130}' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}#",
    ),
    (
        'D',
        &[
            &["zz"],
            &[
                "\u{fdd0}\u{1f600}.C",
                "\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
                "\u{fdd0}c2",
            ],
        ],
        "Could not find any factory for identifier 'zz' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}#\u{a}x-api-key",
    ),
    (
        'D',
        &[&["x-api-key"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[&[""], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[&["zz"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}A.b",
            ],
        ],
        "Could not find any factory for identifier '#' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}kafka\u{130}\u{a}x-api-key",
    ),
    (
        'D',
        &[&["zz"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &["x"],
            &["\u{fdd0}\u{1f600}.C", "kafka\u{130}\u{fdd0}\u{e9}.C"],
        ],
        "Could not find any factory for identifier 'x' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}kafka\u{130}",
    ),
    (
        'D',
        &[&["zz"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}A.b",
            ],
        ],
        "Could not find any factory for identifier 'x' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}#\u{a}kafka\u{130}",
    ),
    (
        'D',
        &[&["x-api-key"], &["kafka\u{130}\u{fdd0}a.B"]],
        "Could not find any factory for identifier 'x-api-key' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}kafka\u{130}",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}a.B",
                "x\u{fdd0}c1",
                "x-api-key\u{fdd0}c2",
                "x-api-key\u{fdd0}c2",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "Could not find any factory for identifier '' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}x\u{a}x-api-key",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "Could not find any factory for identifier '#' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}x\u{a}x-api-key",
    ),
    (
        'D',
        &[&["#"], &["x\u{fdd0}c2"]],
        "Could not find any factory for identifier '#' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}x",
    ),
    (
        'D',
        &[
            &["zz"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}c1",
                "#\u{fdd0}c1",
            ],
        ],
        "Could not find any factory for identifier 'zz' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}#\u{a}kafka\u{130}\u{a}x-api-key",
    ),
    (
        'D',
        &[&[""], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}c1",
            ],
        ],
        "Could not find any factory for identifier 'x-api-key' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}#\u{a}kafka\u{130}",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}A.b",
                "#\u{fdd0}A.b",
            ],
        ],
        "Could not find any factory for identifier 'x' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}#\u{a}kafka\u{130}",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["x\u{fdd0}c1", "\u{fdd0}A.b", "#\u{fdd0}c2"],
        ],
        "Could not find any factory for identifier 'kafka\u{130}' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}#\u{a}x",
    ),
    (
        'D',
        &[
            &[""],
            &["kafka\u{130}\u{fdd0}a.B", "x-api-key\u{fdd0}\u{ffff}.C"],
        ],
        "Could not find any factory for identifier '' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}kafka\u{130}\u{a}x-api-key",
    ),
    (
        'D',
        &[&["zz"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["\u{fdd0}c2", "#\u{fdd0}c1", "\u{fdd0}\u{ffff}.C"],
        ],
        "Could not find any factory for identifier 'kafka\u{130}' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}#",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[&["#"], &["x\u{fdd0}c1"]],
        "Could not find any factory for identifier '#' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}x",
    ),
    (
        'D',
        &[&[""], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[&["x"], &["x-api-key\u{fdd0}A.b", "x-api-key\u{fdd0}c2"]],
        "Could not find any factory for identifier 'x' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}x-api-key",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["\u{fdd0}\u{e9}.C", "x\u{fdd0}\u{e9}.C"],
        ],
        "Could not find any factory for identifier 'kafka\u{130}' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}x",
    ),
    (
        'D',
        &[&["zz"], &["x-api-key\u{fdd0}\u{1f600}.C", "\u{fdd0}c2"]],
        "Could not find any factory for identifier 'zz' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}\u{a}x-api-key",
    ),
    (
        'D',
        &[
            &["zz"],
            &["x-api-key\u{fdd0}\u{ffff}.C", "x-api-key\u{fdd0}c1"],
        ],
        "Could not find any factory for identifier 'zz' that implements 'IFACE' in the factory registry.\u{a}\u{a}Available factory identifiers are:\u{a}\u{a}x-api-key",
    ),
    (
        'D',
        &[&["x-api-key"], &[]],
        "Could not find any factories that implement 'IFACE' in the factory registry.",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c2",
                "\u{fdd0}a.B",
                "x\u{fdd0}c1",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}c2",
                "#\u{fdd0}c2",
                "x\u{fdd0}a.B",
            ],
        ],
        "OK|a.B",
    ),
    ('D', &[&[""], &["\u{fdd0}a.B"]], "OK|a.B"),
    (
        'D',
        &[&[""], &["\u{fdd0}a.B", "x\u{fdd0}\u{e9}.C"]],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "\u{fdd0}c2",
                "\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}a.B",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c2",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &["x\u{fdd0}a.B", "#\u{fdd0}\u{e9}.C", "#\u{fdd0}A.b"],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x-api-key\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x\u{fdd0}a.B",
                "#\u{fdd0}a.B",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}a.B",
                "\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}a.B",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["\u{fdd0}\u{1f600}.C", "x-api-key\u{fdd0}a.B"],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}a.B",
                "#\u{fdd0}a.B",
                "\u{fdd0}a.B",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}a.B",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}\u{e9}.C",
                "x\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[&[""], &["kafka\u{130}\u{fdd0}\u{1f600}.C", "\u{fdd0}a.B"]],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}a.B",
                "x-api-key\u{fdd0}A.b",
                "\u{fdd0}a.B",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[&[""], &["x-api-key\u{fdd0}\u{e9}.C", "\u{fdd0}a.B"]],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x-api-key\u{fdd0}a.B", "\u{fdd0}\u{1f600}.C", "\u{fdd0}a.B"],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "#\u{fdd0}c1",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}a.B",
                "\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[&[""], &["\u{fdd0}a.B", "#\u{fdd0}\u{e9}.C"]],
        "OK|a.B",
    ),
    (
        'D',
        &[&[""], &["kafka\u{130}\u{fdd0}\u{e9}.C", "\u{fdd0}a.B"]],
        "OK|a.B",
    ),
    (
        'D',
        &[&[""], &["\u{fdd0}a.B", "x-api-key\u{fdd0}\u{e9}.C"]],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}c1",
                "x\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}a.B",
                "#\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}c2",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &["x\u{fdd0}a.B", "#\u{fdd0}\u{e9}.C", "\u{fdd0}\u{ffff}.C"],
        ],
        "OK|a.B",
    ),
    ('D', &[&[""], &["\u{fdd0}a.B"]], "OK|a.B"),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}a.B",
                "x\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{e9}.C",
                "x\u{fdd0}a.B",
                "#\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}A.b",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[&[""], &["\u{fdd0}a.B", "#\u{fdd0}c2", "x\u{fdd0}c2"]],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{1f600}.C",
                "\u{fdd0}a.B",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|a.B",
    ),
    ('D', &[&["x"], &["x\u{fdd0}a.B"]], "OK|a.B"),
    (
        'D',
        &[&["x"], &["x\u{fdd0}a.B", "x-api-key\u{fdd0}A.b"]],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{ffff}.C",
                "\u{fdd0}a.B",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &["x-api-key\u{fdd0}A.b", "\u{fdd0}a.B", "x-api-key\u{fdd0}c1"],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}a.B",
                "x\u{fdd0}A.b",
                "#\u{fdd0}c2",
                "\u{fdd0}c1",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x-api-key\u{fdd0}c2",
                "x\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}A.b",
                "\u{fdd0}c1",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}a.B",
                "x-api-key\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[&["x"], &["x\u{fdd0}a.B", "kafka\u{130}\u{fdd0}\u{e9}.C"]],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}a.B",
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}c1",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}a.B",
                "x-api-key\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{e9}.C",
                "#\u{fdd0}A.b",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}a.B",
                "\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}a.B",
                "#\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &["#\u{fdd0}a.B", "kafka\u{130}\u{fdd0}c1", "x\u{fdd0}c1"],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c1",
                "#\u{fdd0}a.B",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}a.B",
                "x\u{fdd0}A.b",
                "\u{fdd0}\u{1f600}.C",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[&[""], &["x\u{fdd0}\u{1f600}.C", "\u{fdd0}a.B"]],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}a.B",
                "\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}c1",
            ],
        ],
        "OK|a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}c1",
                "#\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c2\u{a}\u{e9}.C\u{a}\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{e9}.C",
                "#\u{fdd0}c1",
                "\u{fdd0}a.B",
                "\u{fdd0}A.b",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}a.B\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "Multiple factories for identifier 'kafka\u{130}' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}\u{e9}.C\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}A.b",
            ],
        ],
        "Multiple factories for identifier 'x-api-key' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}\u{1f600}.C\u{a}\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}a.B",
                "#\u{fdd0}A.b",
                "#\u{fdd0}c1",
                "\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}c1\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}c2",
                "#\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}c2",
                "\u{fdd0}a.B",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}a.B\u{a}c2",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}c2",
                "#\u{fdd0}A.b",
                "\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}A.b",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c2\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}A.b",
                "x-api-key\u{fdd0}A.b",
                "x-api-key\u{fdd0}c1",
                "x\u{fdd0}c1",
            ],
        ],
        "Multiple factories for identifier 'x-api-key' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}c1",
    ),
    (
        'D',
        &[
            &["x"],
            &["x\u{fdd0}\u{1f600}.C", "\u{fdd0}a.B", "x\u{fdd0}A.b"],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}a.B",
            ],
        ],
        "Multiple factories for identifier 'kafka\u{130}' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}a.B\u{a}c1",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}c2",
                "x\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c2\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{1f600}.C",
                "\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}A.b",
                "#\u{fdd0}c1",
                "\u{fdd0}A.b",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c1\u{a}\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c2",
                "x\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c2\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c2",
                "\u{fdd0}A.b",
                "x\u{fdd0}c2",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "#\u{fdd0}A.b",
                "x\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}a.B",
                "x\u{fdd0}c1",
                "\u{fdd0}\u{e9}.C",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c1\u{a}c2",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}c2",
                "x\u{fdd0}a.B",
                "x\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}a.B",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "\u{fdd0}a.B",
                "\u{fdd0}A.b",
                "#\u{fdd0}a.B",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}\u{e9}.C\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}a.B",
                "#\u{fdd0}a.B",
                "#\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}a.B\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}c2",
                "x\u{fdd0}c2",
                "x\u{fdd0}A.b",
                "#\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}c2",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}c1",
                "x-api-key\u{fdd0}a.B",
                "x\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "\u{fdd0}A.b",
            ],
        ],
        "Multiple factories for identifier 'x-api-key' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}a.B\u{a}c1\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}a.B",
                "#\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}A.b",
                "#\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c2\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}a.B",
                "x-api-key\u{fdd0}c2",
                "\u{fdd0}\u{1f600}.C",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}\u{1f600}.C\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}a.B",
                "x\u{fdd0}\u{e9}.C",
                "\u{fdd0}A.b",
                "#\u{fdd0}a.B",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}A.b",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "#\u{fdd0}A.b",
                "x\u{fdd0}A.b",
                "#\u{fdd0}c2",
                "\u{fdd0}A.b",
                "\u{fdd0}a.B",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}a.B",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{e9}.C",
                "#\u{fdd0}a.B",
                "#\u{fdd0}c1",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}a.B\u{a}c1",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}a.B",
                "x\u{fdd0}c1",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}a.B\u{a}c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}c2",
                "x\u{fdd0}A.b",
                "\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}A.b",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c2\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &["\u{fdd0}\u{ffff}.C", "\u{fdd0}\u{1f600}.C", "\u{fdd0}c1"],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c1\u{a}\u{1f600}.C\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}A.b",
                "#\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}c2",
            ],
        ],
        "Multiple factories for identifier 'kafka\u{130}' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[&["#"], &["#\u{fdd0}c2", "#\u{fdd0}\u{e9}.C", "#\u{fdd0}c1"]],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c1\u{a}c2\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}A.b",
                "\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "\u{fdd0}c2",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c2\u{a}c2",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{e9}.C",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}\u{e9}.C\u{a}\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}c2",
                "\u{fdd0}\u{e9}.C",
                "\u{fdd0}A.b",
                "x\u{fdd0}c1",
                "#\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x-api-key\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c1",
                "x\u{fdd0}\u{e9}.C",
                "\u{fdd0}a.B",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c1\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &["#\u{fdd0}a.B", "\u{fdd0}\u{e9}.C", "#\u{fdd0}a.B"],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}a.B\u{a}a.B",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}a.B",
                "x\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "Multiple factories for identifier 'x' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}a.B\u{a}c2\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}\u{e9}.C",
                "#\u{fdd0}A.b",
                "\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "Multiple factories for identifier '' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}\u{e9}.C\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x\u{fdd0}a.B",
                "#\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{e9}.C",
                "\u{fdd0}c1",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}\u{e9}.C\u{a}\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}A.b",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}\u{e9}.C\u{a}\u{1f600}.C\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}A.b",
                "\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}a.B",
            ],
        ],
        "Multiple factories for identifier 'kafka\u{130}' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}a.B\u{a}\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}A.b",
            ],
        ],
        "Multiple factories for identifier 'x-api-key' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}\u{1f600}.C\u{a}\u{1f600}.C",
    ),
    (
        'D',
        &[&["#"], &["#\u{fdd0}\u{e9}.C", "#\u{fdd0}c1"]],
        "Multiple factories for identifier '#' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}c1\u{a}\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}A.b",
                "x-api-key\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "Multiple factories for identifier 'x-api-key' that implement 'IFACE' found in the factory registry.\u{a}\u{a}Ambiguous factory classes are:\u{a}\u{a}A.b\u{a}A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}A.b",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|A.b",
    ),
    ('D', &[&["x"], &["x\u{fdd0}A.b"]], "OK|A.b"),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}A.b",
                "\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[&[""], &["kafka\u{130}\u{fdd0}A.b", "\u{fdd0}A.b"]],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}c2",
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}A.b",
                "\u{fdd0}\u{1f600}.C",
                "\u{fdd0}a.B",
            ],
        ],
        "OK|A.b",
    ),
    ('D', &[&[""], &["\u{fdd0}A.b"]], "OK|A.b"),
    (
        'D',
        &[
            &[""],
            &["#\u{fdd0}\u{1f600}.C", "\u{fdd0}A.b", "x\u{fdd0}c1"],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}A.b",
                "#\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x-api-key\u{fdd0}\u{ffff}.C",
                "\u{fdd0}A.b",
                "#\u{fdd0}A.b",
                "\u{fdd0}c1",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x\u{fdd0}\u{e9}.C", "x\u{fdd0}A.b", "x-api-key\u{fdd0}A.b"],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "x\u{fdd0}A.b",
                "\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}a.B",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[&["x"], &["x\u{fdd0}A.b", "kafka\u{130}\u{fdd0}\u{ffff}.C"]],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["#"],
            &["\u{fdd0}\u{ffff}.C", "#\u{fdd0}A.b", "\u{fdd0}A.b"],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["kafka\u{130}\u{fdd0}A.b", "\u{fdd0}c2", "\u{fdd0}\u{e9}.C"],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}A.b",
                "#\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}A.b",
                "\u{fdd0}c2",
                "#\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "#\u{fdd0}c2",
                "\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "#\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}A.b",
                "#\u{fdd0}c1",
                "\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "#\u{fdd0}c1",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}a.B",
                "x\u{fdd0}\u{1f600}.C",
                "\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}A.b",
                "x\u{fdd0}a.B",
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    ('D', &[&[""], &["\u{fdd0}A.b"]], "OK|A.b"),
    (
        'D',
        &[&[""], &["\u{fdd0}A.b", "kafka\u{130}\u{fdd0}\u{ffff}.C"]],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}\u{e9}.C",
                "\u{fdd0}A.b",
                "x\u{fdd0}c2",
                "#\u{fdd0}c2",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "\u{fdd0}c2",
                "x\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[&["#"], &["#\u{fdd0}A.b", "kafka\u{130}\u{fdd0}\u{e9}.C"]],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}A.b",
                "x-api-key\u{fdd0}c2",
                "x-api-key\u{fdd0}c1",
                "x\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x-api-key\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c2",
                "\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["#\u{fdd0}A.b", "x-api-key\u{fdd0}A.b", "#\u{fdd0}c1"],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x\u{fdd0}c1", "x\u{fdd0}c2", "x-api-key\u{fdd0}A.b"],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}c2",
                "x\u{fdd0}c1",
                "\u{fdd0}A.b",
                "#\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x-api-key\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}A.b",
                "\u{fdd0}a.B",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x-api-key\u{fdd0}a.B",
                "x\u{fdd0}A.b",
                "x-api-key\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}A.b",
                "\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "\u{fdd0}A.b",
                "#\u{fdd0}a.B",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c1",
                "#\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["#"],
            &["#\u{fdd0}A.b", "\u{fdd0}c1", "x-api-key\u{fdd0}a.B"],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x\u{fdd0}a.B",
                "x-api-key\u{fdd0}A.b",
                "#\u{fdd0}\u{e9}.C",
                "#\u{fdd0}a.B",
                "#\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &[""],
            &["#\u{fdd0}\u{ffff}.C", "\u{fdd0}A.b", "#\u{fdd0}c2"],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "\u{fdd0}A.b",
                "x\u{fdd0}c1",
                "x-api-key\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}A.b",
            ],
        ],
        "OK|A.b",
    ),
    (
        'D',
        &[&["x"], &["x\u{fdd0}A.b", "kafka\u{130}\u{fdd0}c1"]],
        "OK|A.b",
    ),
    ('D', &[&["x"], &["x\u{fdd0}A.b"]], "OK|A.b"),
    (
        'D',
        &[&["x"], &["kafka\u{130}\u{fdd0}a.B", "x\u{fdd0}A.b"]],
        "OK|A.b",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x\u{fdd0}c2",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}A.b",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x-api-key\u{fdd0}c2",
                "x\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}A.b",
                "x\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&["x-api-key"], &["x-api-key\u{fdd0}\u{ffff}.C"]],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}a.B",
                "\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "#\u{fdd0}c2",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &["kafka\u{130}\u{fdd0}\u{ffff}.C"]],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}c2",
                "\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&["x"], &["x\u{fdd0}\u{ffff}.C", "#\u{fdd0}c1"]],
        "OK|\u{ffff}.C",
    ),
    ('D', &[&[""], &["\u{fdd0}\u{ffff}.C"]], "OK|\u{ffff}.C"),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}A.b",
                "x\u{fdd0}\u{ffff}.C",
                "\u{fdd0}a.B",
                "#\u{fdd0}c2",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}c2",
                "x-api-key\u{fdd0}a.B",
                "x\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "\u{fdd0}A.b",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}a.B",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "#\u{fdd0}a.B",
                "x\u{fdd0}A.b",
                "#\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "#\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}c1",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &["x\u{fdd0}\u{1f600}.C", "x\u{fdd0}c2", "\u{fdd0}\u{ffff}.C"],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["x-api-key\u{fdd0}A.b", "kafka\u{130}\u{fdd0}\u{ffff}.C"],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x-api-key\u{fdd0}\u{ffff}.C", "x\u{fdd0}c2"],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "\u{fdd0}\u{1f600}.C",
                "\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}A.b",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    ('D', &[&[""], &["\u{fdd0}\u{ffff}.C"]], "OK|\u{ffff}.C"),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "#\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "\u{fdd0}a.B",
                "x-api-key\u{fdd0}c2",
                "\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&["x"], &["x\u{fdd0}\u{ffff}.C", "#\u{fdd0}A.b"]],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &["kafka\u{130}\u{fdd0}\u{e9}.C", "\u{fdd0}\u{ffff}.C"],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c1",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}a.B",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}A.b",
                "#\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}c2",
                "x\u{fdd0}A.b",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c1",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c2",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "#\u{fdd0}a.B",
                "\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{ffff}.C",
                "\u{fdd0}c2",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}c1",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&[""], &["\u{fdd0}\u{ffff}.C", "#\u{fdd0}A.b"]],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&[""], &["x-api-key\u{fdd0}c2", "\u{fdd0}\u{ffff}.C"]],
        "OK|\u{ffff}.C",
    ),
    ('D', &[&[""], &["\u{fdd0}\u{ffff}.C"]], "OK|\u{ffff}.C"),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}c1",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}c2",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&["#"], &["#\u{fdd0}\u{ffff}.C", "x-api-key\u{fdd0}c2"]],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}a.B",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x-api-key\u{fdd0}\u{ffff}.C", "\u{fdd0}a.B"],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&["#"], &["\u{fdd0}\u{e9}.C", "#\u{fdd0}\u{ffff}.C"]],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&[""], &["#\u{fdd0}a.B", "\u{fdd0}\u{ffff}.C"]],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}c2",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    ('D', &[&[""], &["\u{fdd0}\u{ffff}.C"]], "OK|\u{ffff}.C"),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}A.b",
                "\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}a.B",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}A.b",
                "\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "\u{fdd0}c2",
                "\u{fdd0}c2",
            ],
        ],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[&["x"], &["kafka\u{130}\u{fdd0}a.B", "x\u{fdd0}\u{ffff}.C"]],
        "OK|\u{ffff}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "#\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x-api-key\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}A.b",
                "x\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}c1",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[&["x"], &["kafka\u{130}\u{fdd0}c2", "x\u{fdd0}\u{1f600}.C"]],
        "OK|\u{1f600}.C",
    ),
    ('D', &[&[""], &["\u{fdd0}\u{1f600}.C"]], "OK|\u{1f600}.C"),
    (
        'D',
        &[
            &[""],
            &["\u{fdd0}\u{1f600}.C", "x\u{fdd0}c2", "x\u{fdd0}c1"],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c1",
                "#\u{fdd0}A.b",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &["x\u{fdd0}A.b", "#\u{fdd0}\u{1f600}.C", "\u{fdd0}\u{e9}.C"],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    ('D', &[&[""], &["\u{fdd0}\u{1f600}.C"]], "OK|\u{1f600}.C"),
    ('D', &[&[""], &["\u{fdd0}\u{1f600}.C"]], "OK|\u{1f600}.C"),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}c1",
                "#\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
                "#\u{fdd0}c1",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x-api-key\u{fdd0}a.B",
                "x\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "#\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}a.B",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &["kafka\u{130}\u{fdd0}\u{1f600}.C"]],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["x-api-key\u{fdd0}a.B", "kafka\u{130}\u{fdd0}\u{1f600}.C"],
        ],
        "OK|\u{1f600}.C",
    ),
    ('D', &[&[""], &["\u{fdd0}\u{1f600}.C"]], "OK|\u{1f600}.C"),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c2",
                "x\u{fdd0}A.b",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}A.b",
                "\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x-api-key\u{fdd0}\u{1f600}.C", "x\u{fdd0}a.B"],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}a.B",
                "\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}a.B",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}a.B",
                "x-api-key\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}c1",
                "\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}c1",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}c2",
                "\u{fdd0}a.B",
                "#\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}c1",
                "#\u{fdd0}\u{1f600}.C",
                "\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x-api-key\u{fdd0}\u{1f600}.C", "#\u{fdd0}c1"],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}a.B",
                "\u{fdd0}a.B",
                "x\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}a.B",
                "\u{fdd0}a.B",
                "x\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}A.b",
                "#\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}a.B",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &["x-api-key\u{fdd0}\u{1f600}.C", "\u{fdd0}\u{1f600}.C"],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["kafka\u{130}\u{fdd0}\u{1f600}.C", "\u{fdd0}A.b"],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[&[""], &["#\u{fdd0}\u{ffff}.C", "\u{fdd0}\u{1f600}.C"]],
        "OK|\u{1f600}.C",
    ),
    ('D', &[&["#"], &["#\u{fdd0}\u{1f600}.C"]], "OK|\u{1f600}.C"),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
                "x-api-key\u{fdd0}a.B",
                "#\u{fdd0}A.b",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c1",
                "#\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}c1",
                "#\u{fdd0}a.B",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "\u{fdd0}c1",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "kafka\u{130}\u{fdd0}A.b",
                "x\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}c2",
                "\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "#\u{fdd0}c2",
                "\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}c1",
            ],
        ],
        "OK|\u{1f600}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}c2",
                "x-api-key\u{fdd0}c1",
                "\u{fdd0}c1",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["#\u{fdd0}c1", "kafka\u{130}\u{fdd0}c1", "#\u{fdd0}a.B"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}c1",
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}c1",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x"],
            &["#\u{fdd0}\u{ffff}.C", "x\u{fdd0}c1", "#\u{fdd0}A.b"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["x-api-key\u{fdd0}c1", "kafka\u{130}\u{fdd0}c1"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["#"],
            &["x\u{fdd0}\u{ffff}.C", "\u{fdd0}\u{1f600}.C", "#\u{fdd0}c1"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}c1",
                "x\u{fdd0}A.b",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["#\u{fdd0}c2", "\u{fdd0}c2", "x-api-key\u{fdd0}c1"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}c1",
                "#\u{fdd0}A.b",
                "\u{fdd0}c1",
                "#\u{fdd0}c1",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}c2",
                "\u{fdd0}c1",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}c2",
                "x\u{fdd0}c1",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}a.B",
                "\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}c1",
                "#\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}c1",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|c1",
    ),
    ('D', &[&["x-api-key"], &["x-api-key\u{fdd0}c1"]], "OK|c1"),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}a.B",
                "x-api-key\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}c2",
                "x\u{fdd0}c2",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}c1",
                "\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c1",
                "\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["kafka\u{130}\u{fdd0}c1", "x-api-key\u{fdd0}a.B"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}c1",
                "x\u{fdd0}c2",
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c2",
                "\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}\u{ffff}.C",
                "\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[&["#"], &["#\u{fdd0}c1", "kafka\u{130}\u{fdd0}a.B"]],
        "OK|c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}a.B",
                "x\u{fdd0}c2",
                "\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}A.b",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}A.b",
                "#\u{fdd0}\u{ffff}.C",
                "\u{fdd0}A.b",
                "x-api-key\u{fdd0}c1",
                "x\u{fdd0}c1",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "\u{fdd0}\u{e9}.C",
                "x\u{fdd0}A.b",
                "#\u{fdd0}a.B",
                "x-api-key\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}c1",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &["kafka\u{130}\u{fdd0}c1"]],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["\u{fdd0}\u{ffff}.C", "#\u{fdd0}c1", "x-api-key\u{fdd0}c1"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "x\u{fdd0}a.B",
                "#\u{fdd0}\u{e9}.C",
                "#\u{fdd0}A.b",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x-api-key\u{fdd0}c1", "x\u{fdd0}c2", "x\u{fdd0}\u{1f600}.C"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "x\u{fdd0}a.B",
                "x\u{fdd0}a.B",
                "\u{fdd0}c1",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "\u{fdd0}c1",
                "x-api-key\u{fdd0}A.b",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "#\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c1",
                "x-api-key\u{fdd0}c2",
                "x-api-key\u{fdd0}c2",
                "\u{fdd0}c1",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x\u{fdd0}a.B",
                "x-api-key\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}a.B",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}c1",
                "x-api-key\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}c1",
                "\u{fdd0}c1",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}\u{e9}.C",
                "\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x"],
            &["x\u{fdd0}c1", "\u{fdd0}\u{1f600}.C", "\u{fdd0}a.B"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}c2",
                "x\u{fdd0}c1",
                "\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c1",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["kafka\u{130}\u{fdd0}c1", "x-api-key\u{fdd0}c1"],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["kafka\u{130}\u{fdd0}a.B", "x-api-key\u{fdd0}c1"],
        ],
        "OK|c1",
    ),
    ('D', &[&[""], &["\u{fdd0}c1"]], "OK|c1"),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}c1",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}a.B",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}c1",
                "\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c1",
    ),
    (
        'D',
        &[&["x"], &["x\u{fdd0}c1", "#\u{fdd0}\u{e9}.C"]],
        "OK|c1",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x-api-key\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c1",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x-api-key\u{fdd0}\u{e9}.C", "x\u{fdd0}c2"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c1",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{e9}.C",
                "x\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{e9}.C",
                "\u{fdd0}a.B",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
                "\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{1f600}.C",
                "\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}A.b",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &["x\u{fdd0}\u{e9}.C", "#\u{fdd0}\u{ffff}.C", "#\u{fdd0}c1"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c2",
                "\u{fdd0}\u{ffff}.C",
                "\u{fdd0}c2",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[&["x-api-key"], &["x-api-key\u{fdd0}\u{e9}.C"]],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x\u{fdd0}A.b",
                "#\u{fdd0}a.B",
                "\u{fdd0}a.B",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c1",
                "\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c2",
                "x-api-key\u{fdd0}A.b",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[&[""], &["x\u{fdd0}A.b", "\u{fdd0}\u{e9}.C"]],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}c1",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[&["x"], &["\u{fdd0}A.b", "x\u{fdd0}\u{e9}.C"]],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["kafka\u{130}\u{fdd0}\u{e9}.C", "\u{fdd0}\u{e9}.C"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}a.B",
                "\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[&["x"], &["\u{fdd0}\u{e9}.C", "x\u{fdd0}\u{e9}.C"]],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c1",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["kafka\u{130}\u{fdd0}\u{e9}.C", "x\u{fdd0}\u{e9}.C"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[&[""], &["#\u{fdd0}c2", "\u{fdd0}\u{e9}.C"]],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{e9}.C",
                "x\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &["#\u{fdd0}a.B", "x\u{fdd0}\u{e9}.C", "\u{fdd0}A.b"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &["#\u{fdd0}\u{e9}.C", "kafka\u{130}\u{fdd0}c1", "\u{fdd0}A.b"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}a.B",
                "x\u{fdd0}A.b",
                "x-api-key\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c1",
                "#\u{fdd0}a.B",
                "x-api-key\u{fdd0}c1",
                "#\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "#\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}c2",
                "\u{fdd0}\u{e9}.C",
                "x\u{fdd0}a.B",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{e9}.C",
                "x\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}a.B",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}c2",
                "#\u{fdd0}c1",
                "\u{fdd0}\u{e9}.C",
                "x\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &["x-api-key\u{fdd0}\u{e9}.C", "x\u{fdd0}\u{1f600}.C"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[&["x-api-key"], &["x-api-key\u{fdd0}\u{e9}.C"]],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}a.B",
                "\u{fdd0}a.B",
                "x\u{fdd0}A.b",
                "\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &["x\u{fdd0}c1", "\u{fdd0}\u{e9}.C", "x-api-key\u{fdd0}c1"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x-api-key\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &["kafka\u{130}\u{fdd0}\u{e9}.C", "x\u{fdd0}\u{e9}.C"],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}\u{e9}.C",
                "#\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}A.b",
                "x\u{fdd0}A.b",
                "x\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &["kafka\u{130}\u{fdd0}\u{e9}.C"]],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &["kafka\u{130}\u{fdd0}\u{e9}.C"]],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "#\u{fdd0}c2",
                "x\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
                "#\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "#\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}a.B",
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "#\u{fdd0}A.b",
                "#\u{fdd0}A.b",
                "\u{fdd0}a.B",
                "x-api-key\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|\u{e9}.C",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "\u{fdd0}c2",
                "#\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}a.B",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}c1",
                "\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[&["x"], &["x\u{fdd0}c2", "kafka\u{130}\u{fdd0}\u{1f600}.C"]],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[&["x"], &["x\u{fdd0}c2", "\u{fdd0}\u{e9}.C"]],
        "OK|c2",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}c1",
                "#\u{fdd0}c2",
                "#\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "#\u{fdd0}c2",
                "\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[&[""], &["\u{fdd0}c2", "x\u{fdd0}\u{e9}.C", "x\u{fdd0}c1"]],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}A.b",
                "#\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x\u{fdd0}c2",
                "\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c2",
                "#\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    ('D', &[&[""], &["\u{fdd0}c2"]], "OK|c2"),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c2",
                "x\u{fdd0}a.B",
                "x-api-key\u{fdd0}c2",
                "x\u{fdd0}a.B",
            ],
        ],
        "OK|c2",
    ),
    ('D', &[&[""], &["\u{fdd0}c2"]], "OK|c2"),
    ('D', &[&["x"], &["x\u{fdd0}c2"]], "OK|c2"),
    (
        'D',
        &[
            &["x"],
            &[
                "\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c1",
                "\u{fdd0}c2",
                "x\u{fdd0}c2",
                "\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x-api-key\u{fdd0}\u{ffff}.C",
                "#\u{fdd0}\u{ffff}.C",
                "kafka\u{130}\u{fdd0}c2",
                "\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[&["#"], &["\u{fdd0}\u{e9}.C", "x\u{fdd0}c2", "#\u{fdd0}c2"]],
        "OK|c2",
    ),
    (
        'D',
        &[&["kafka\u{130}"], &["kafka\u{130}\u{fdd0}c2", "\u{fdd0}c1"]],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "x-api-key\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}\u{ffff}.C",
                "x\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c2",
    ),
    ('D', &[&["#"], &["#\u{fdd0}c2"]], "OK|c2"),
    (
        'D',
        &[
            &[""],
            &[
                "#\u{fdd0}a.B",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c2",
                "x\u{fdd0}\u{1f600}.C",
                "x\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}c2",
                "\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c2",
                "\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    ('D', &[&["x"], &["x\u{fdd0}c2", "\u{fdd0}a.B"]], "OK|c2"),
    (
        'D',
        &[&["#"], &["\u{fdd0}\u{e9}.C", "#\u{fdd0}c2"]],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}c2",
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{1f600}.C",
                "\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    ('D', &[&["x-api-key"], &["x-api-key\u{fdd0}c2"]], "OK|c2"),
    ('D', &[&[""], &["\u{fdd0}c2"]], "OK|c2"),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &["kafka\u{130}\u{fdd0}c2", "\u{fdd0}A.b"],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "kafka\u{130}\u{fdd0}c2",
                "x\u{fdd0}a.B",
                "\u{fdd0}\u{e9}.C",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "#\u{fdd0}\u{1f600}.C",
                "kafka\u{130}\u{fdd0}A.b",
                "\u{fdd0}A.b",
                "x-api-key\u{fdd0}c2",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["#"],
            &["x\u{fdd0}c2", "#\u{fdd0}c2", "x-api-key\u{fdd0}a.B"],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}\u{1f600}.C",
                "\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["kafka\u{130}"],
            &[
                "x-api-key\u{fdd0}A.b",
                "\u{fdd0}c1",
                "x-api-key\u{fdd0}c2",
                "\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}c2",
            ],
        ],
        "OK|c2",
    ),
    ('D', &[&["#"], &["#\u{fdd0}c2"]], "OK|c2"),
    (
        'D',
        &[
            &["#"],
            &[
                "x\u{fdd0}\u{1f600}.C",
                "#\u{fdd0}c2",
                "x\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}c2",
                "x-api-key\u{fdd0}\u{1f600}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[&["#"], &["x\u{fdd0}A.b", "#\u{fdd0}c2", "x\u{fdd0}c1"]],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}c2",
                "x\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}c1",
                "\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    ('D', &[&[""], &["x\u{fdd0}a.B", "\u{fdd0}c2"]], "OK|c2"),
    (
        'D',
        &[
            &["x-api-key"],
            &[
                "x-api-key\u{fdd0}c2",
                "#\u{fdd0}\u{e9}.C",
                "\u{fdd0}\u{e9}.C",
                "kafka\u{130}\u{fdd0}a.B",
                "x\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "kafka\u{130}\u{fdd0}c2",
                "kafka\u{130}\u{fdd0}c1",
                "x\u{fdd0}c2",
                "x-api-key\u{fdd0}c1",
                "#\u{fdd0}c1",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["#"],
            &[
                "#\u{fdd0}c2",
                "x\u{fdd0}\u{1f600}.C",
                "\u{fdd0}A.b",
                "kafka\u{130}\u{fdd0}\u{e9}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &["x"],
            &[
                "#\u{fdd0}c2",
                "x\u{fdd0}c2",
                "x-api-key\u{fdd0}c2",
                "#\u{fdd0}A.b",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "\u{fdd0}c2",
                "x\u{fdd0}\u{ffff}.C",
                "x-api-key\u{fdd0}\u{ffff}.C",
            ],
        ],
        "OK|c2",
    ),
    (
        'D',
        &[
            &[""],
            &[
                "x-api-key\u{fdd0}\u{1f600}.C",
                "x-api-key\u{fdd0}\u{e9}.C",
                "\u{fdd0}c2",
                "x\u{fdd0}c2",
            ],
        ],
        "OK|c2",
    ),
    ('M', &[&["#"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["#"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["a#", "fields.#.min"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["a#"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["a#"]], "OK"),
    ('M', &[&["test#\u{130}"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["a#"]], "OK"),
    ('M', &[&["test#\u{130}"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["a#", "fields.#.min"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["fields.#.min"]], "OK"),
    ('M', &[&["fields.#.min"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["#"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["test#\u{130}", "#"]], "OK"),
    ('M', &[&["fields.#.min", "a#", "test#\u{130}", "#"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["a#", "#"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["#"]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&[]], "OK"),
    ('M', &[&["test#\u{130}"]], "OK"),
    ('M', &[&["a#", "#", "#", "#"]], "OK"),
    (
        'M',
        &[&[
            "test#\u{130}",
            "x",
            "fields.#.min",
            "x-api-key",
            "test#\u{130}",
        ]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}x\u{a}x-api-key",
    ),
    (
        'M',
        &[&[
            "",
            "test#\u{130}",
            "\u{e000}api-key''",
            "fields.#.min",
            "x-api-key",
        ]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}x-api-key\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&[
            "0format",
            "testmy.password.x",
            "\u{e000}api-key''",
            "test#\u{130}",
        ]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}0format\u{a}testmy.password.x\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&[""]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}",
    ),
    (
        'M',
        &[&["x", "kafka\u{130}", "", "kafka\u{130}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}kafka\u{130}\u{a}kafka\u{130}\u{a}x",
    ),
    (
        'M',
        &[&["x-api-key", "a#", "x", "fields.#.min", "\u{e000}api-key''"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}x\u{a}x-api-key\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&["kafka\u{130}", "x"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{130}\u{a}x",
    ),
    (
        'M',
        &[&["0format", "x-api-key", "kafka\u{130}", "fields.#.min", ""]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}0format\u{a}kafka\u{130}\u{a}x-api-key",
    ),
    (
        'M',
        &[&["", "kafka"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}kafka",
    ),
    (
        'M',
        &[&["kafka\u{130}", "0format", ""]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}0format\u{a}kafka\u{130}",
    ),
    (
        'M',
        &[&["kafka\u{130}", "#", "", "", "kafka"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}\u{a}kafka\u{a}kafka\u{130}",
    ),
    (
        'M',
        &[&["", "kafka\u{130}", "#", "x"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}kafka\u{130}\u{a}x",
    ),
    (
        'M',
        &[&["kafka\u{130}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{130}",
    ),
    (
        'M',
        &[&["kafka", "kafka", "test#\u{130}", "fields.#.min"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{a}kafka",
    ),
    (
        'M',
        &[&["test#\u{130}", "kafka", "x"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{a}x",
    ),
    (
        'M',
        &[&["testmy.password.x"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}testmy.password.x",
    ),
    (
        'M',
        &[&["x-api-key", "testmy.password.x", "kafka"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{a}testmy.password.x\u{a}x-api-key",
    ),
    (
        'M',
        &[&["0format"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}0format",
    ),
    (
        'M',
        &[&["kafka", "testmy.password.x", "#"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{a}testmy.password.x",
    ),
    (
        'M',
        &[&["x", "testmy.password.x", "#", "x-api-key"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}testmy.password.x\u{a}x\u{a}x-api-key",
    ),
    (
        'M',
        &[&[
            "testmy.password.x",
            "kafka",
            "testmy.password.x",
            "testmy.password.x",
            "",
        ]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}kafka\u{a}testmy.password.x\u{a}testmy.password.x\u{a}testmy.password.x",
    ),
    (
        'M',
        &[&["x"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}x",
    ),
    (
        'M',
        &[&["kafka\u{130}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{130}",
    ),
    (
        'M',
        &[&["", "kafka\u{130}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}kafka\u{130}",
    ),
    (
        'M',
        &[&["\u{e000}api-key''", "a#", "x", "x"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}x\u{a}x\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&[""]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}",
    ),
    (
        'M',
        &[&[""]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}",
    ),
    (
        'M',
        &[&[
            "x-api-key",
            "testmy.password.x",
            "x-api-key",
            "x",
            "test#\u{130}",
        ]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}testmy.password.x\u{a}x\u{a}x-api-key\u{a}x-api-key",
    ),
    (
        'M',
        &[&["kafka\u{130}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{130}",
    ),
    (
        'M',
        &[&["\u{e000}api-key''", "", "\u{e000}api-key''"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}\u{e000}api-key''\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&[
            "fields.#.min",
            "a#",
            "\u{e000}api-key''",
            "",
            "\u{e000}api-key''",
        ]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}\u{e000}api-key''\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&["", "#", "fields.#.min", "testmy.password.x", "test#\u{130}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}testmy.password.x",
    ),
    (
        'M',
        &[&["x-api-key", "kafka", "#", "kafka", "\u{e000}api-key''"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{a}kafka\u{a}x-api-key\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&["0format"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}0format",
    ),
    (
        'M',
        &[&["x", "\u{e000}api-key''", "testmy.password.x", "0format"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}0format\u{a}testmy.password.x\u{a}x\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&["x-api-key"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}x-api-key",
    ),
    (
        'M',
        &[&["test#\u{130}", "\u{e000}api-key''", "kafka"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}kafka\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&["x"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}x",
    ),
    (
        'M',
        &[&["\u{e000}api-key''"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&["0format"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}0format",
    ),
    (
        'M',
        &[&["#", "", "testmy.password.x", "0format", "a#"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}0format\u{a}testmy.password.x",
    ),
    (
        'M',
        &[&["", "#", "\u{e000}api-key''", "#"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&["", "", "a#", "test#\u{130}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}",
    ),
    (
        'M',
        &[&["a#", "\u{e000}api-key''"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{e000}api-key''",
    ),
    (
        'M',
        &[&["x-api-key", "#", "fields.#.min", "", "x"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{a}x\u{a}x-api-key",
    ),
];
/// Regression rows run on the pinned Java helpers: every built-in sensitive key in
/// several spellings (including the `access-key`, `access.key` and `accesskey` forms)
/// and NUL and other control characters in every position.
const REGRESSION_CASES: &[(char, &[&[&str]], &str)] = &[
    ('S', &[&["password"], &["v'1"], &[]], "'password'='******'"),
    ('S', &[&["PASSWORD"], &["v'1"], &[]], "'PASSWORD'='******'"),
    (
        'S',
        &[&["x.password.y"], &["v'1"], &[]],
        "'x.password.y'='******'",
    ),
    ('S', &[&["passwor"], &["v'1"], &[]], "'passwor'='v''1'"),
    ('S', &[&["password"], &["v'1"], &[]], "'password'='******'"),
    ('S', &[&["secret"], &["v'1"], &[]], "'secret'='******'"),
    ('S', &[&["SECRET"], &["v'1"], &[]], "'SECRET'='******'"),
    (
        'S',
        &[&["x.secret.y"], &["v'1"], &[]],
        "'x.secret.y'='******'",
    ),
    ('S', &[&["secre"], &["v'1"], &[]], "'secre'='v''1'"),
    ('S', &[&["secret"], &["v'1"], &[]], "'secret'='******'"),
    (
        'S',
        &[&["fs.azure.account.key"], &["v'1"], &[]],
        "'fs.azure.account.key'='******'",
    ),
    (
        'S',
        &[&["FS.AZURE.ACCOUNT.KEY"], &["v'1"], &[]],
        "'FS.AZURE.ACCOUNT.KEY'='******'",
    ),
    (
        'S',
        &[&["x.fs.azure.account.key.y"], &["v'1"], &[]],
        "'x.fs.azure.account.key.y'='******'",
    ),
    (
        'S',
        &[&["fs.azure.account.ke"], &["v'1"], &[]],
        "'fs.azure.account.ke'='v''1'",
    ),
    (
        'S',
        &[&["fs.azure.account.key"], &["v'1"], &[]],
        "'fs.azure.account.key'='******'",
    ),
    ('S', &[&["apikey"], &["v'1"], &[]], "'apikey'='******'"),
    ('S', &[&["APIKEY"], &["v'1"], &[]], "'APIKEY'='******'"),
    (
        'S',
        &[&["x.apikey.y"], &["v'1"], &[]],
        "'x.apikey.y'='******'",
    ),
    ('S', &[&["apike"], &["v'1"], &[]], "'apike'='v''1'"),
    ('S', &[&["apikey"], &["v'1"], &[]], "'apikey'='******'"),
    ('S', &[&["api-key"], &["v'1"], &[]], "'api-key'='******'"),
    ('S', &[&["API-KEY"], &["v'1"], &[]], "'API-KEY'='******'"),
    (
        'S',
        &[&["x.api-key.y"], &["v'1"], &[]],
        "'x.api-key.y'='******'",
    ),
    ('S', &[&["api-ke"], &["v'1"], &[]], "'api-ke'='v''1'"),
    ('S', &[&["api_key"], &["v'1"], &[]], "'api_key'='v''1'"),
    (
        'S',
        &[&["auth-params"], &["v'1"], &[]],
        "'auth-params'='******'",
    ),
    (
        'S',
        &[&["AUTH-PARAMS"], &["v'1"], &[]],
        "'AUTH-PARAMS'='******'",
    ),
    (
        'S',
        &[&["x.auth-params.y"], &["v'1"], &[]],
        "'x.auth-params.y'='******'",
    ),
    (
        'S',
        &[&["auth-param"], &["v'1"], &[]],
        "'auth-param'='v''1'",
    ),
    (
        'S',
        &[&["auth_params"], &["v'1"], &[]],
        "'auth_params'='v''1'",
    ),
    (
        'S',
        &[&["service-key"], &["v'1"], &[]],
        "'service-key'='******'",
    ),
    (
        'S',
        &[&["SERVICE-KEY"], &["v'1"], &[]],
        "'SERVICE-KEY'='******'",
    ),
    (
        'S',
        &[&["x.service-key.y"], &["v'1"], &[]],
        "'x.service-key.y'='******'",
    ),
    (
        'S',
        &[&["service-ke"], &["v'1"], &[]],
        "'service-ke'='v''1'",
    ),
    (
        'S',
        &[&["service_key"], &["v'1"], &[]],
        "'service_key'='v''1'",
    ),
    ('S', &[&["token"], &["v'1"], &[]], "'token'='******'"),
    ('S', &[&["TOKEN"], &["v'1"], &[]], "'TOKEN'='******'"),
    (
        'S',
        &[&["x.token.y"], &["v'1"], &[]],
        "'x.token.y'='******'",
    ),
    ('S', &[&["toke"], &["v'1"], &[]], "'toke'='v''1'"),
    ('S', &[&["token"], &["v'1"], &[]], "'token'='******'"),
    (
        'S',
        &[&["basic-auth"], &["v'1"], &[]],
        "'basic-auth'='******'",
    ),
    (
        'S',
        &[&["BASIC-AUTH"], &["v'1"], &[]],
        "'BASIC-AUTH'='******'",
    ),
    (
        'S',
        &[&["x.basic-auth.y"], &["v'1"], &[]],
        "'x.basic-auth.y'='******'",
    ),
    ('S', &[&["basic-aut"], &["v'1"], &[]], "'basic-aut'='v''1'"),
    (
        'S',
        &[&["basic_auth"], &["v'1"], &[]],
        "'basic_auth'='v''1'",
    ),
    (
        'S',
        &[&["jaas.config"], &["v'1"], &[]],
        "'jaas.config'='******'",
    ),
    (
        'S',
        &[&["JAAS.CONFIG"], &["v'1"], &[]],
        "'JAAS.CONFIG'='******'",
    ),
    (
        'S',
        &[&["x.jaas.config.y"], &["v'1"], &[]],
        "'x.jaas.config.y'='******'",
    ),
    (
        'S',
        &[&["jaas.confi"], &["v'1"], &[]],
        "'jaas.confi'='v''1'",
    ),
    (
        'S',
        &[&["jaas.config"], &["v'1"], &[]],
        "'jaas.config'='******'",
    ),
    (
        'S',
        &[&["http-headers"], &["v'1"], &[]],
        "'http-headers'='******'",
    ),
    (
        'S',
        &[&["HTTP-HEADERS"], &["v'1"], &[]],
        "'HTTP-HEADERS'='******'",
    ),
    (
        'S',
        &[&["x.http-headers.y"], &["v'1"], &[]],
        "'x.http-headers.y'='******'",
    ),
    (
        'S',
        &[&["http-header"], &["v'1"], &[]],
        "'http-header'='v''1'",
    ),
    (
        'S',
        &[&["http_headers"], &["v'1"], &[]],
        "'http_headers'='v''1'",
    ),
    (
        'S',
        &[&["access-key"], &["v'1"], &[]],
        "'access-key'='******'",
    ),
    (
        'S',
        &[&["ACCESS-KEY"], &["v'1"], &[]],
        "'ACCESS-KEY'='******'",
    ),
    (
        'S',
        &[&["x.access-key.y"], &["v'1"], &[]],
        "'x.access-key.y'='******'",
    ),
    ('S', &[&["access-ke"], &["v'1"], &[]], "'access-ke'='v''1'"),
    (
        'S',
        &[&["access_key"], &["v'1"], &[]],
        "'access_key'='v''1'",
    ),
    (
        'S',
        &[&["access.key"], &["v'1"], &[]],
        "'access.key'='******'",
    ),
    (
        'S',
        &[&["ACCESS.KEY"], &["v'1"], &[]],
        "'ACCESS.KEY'='******'",
    ),
    (
        'S',
        &[&["x.access.key.y"], &["v'1"], &[]],
        "'x.access.key.y'='******'",
    ),
    ('S', &[&["access.ke"], &["v'1"], &[]], "'access.ke'='v''1'"),
    (
        'S',
        &[&["access.key"], &["v'1"], &[]],
        "'access.key'='******'",
    ),
    (
        'S',
        &[&["accesskey"], &["v'1"], &[]],
        "'accesskey'='******'",
    ),
    (
        'S',
        &[&["ACCESSKEY"], &["v'1"], &[]],
        "'ACCESSKEY'='******'",
    ),
    (
        'S',
        &[&["x.accesskey.y"], &["v'1"], &[]],
        "'x.accesskey.y'='******'",
    ),
    ('S', &[&["accesske"], &["v'1"], &[]], "'accesske'='v''1'"),
    (
        'S',
        &[&["accesskey"], &["v'1"], &[]],
        "'accesskey'='******'",
    ),
    (
        'S',
        &[&["my.access-key"], &["v"], &[]],
        "'my.access-key'='******'",
    ),
    (
        'S',
        &[&["access"], &["v"], &["ACCESS"]],
        "'access'='******'",
    ),
    (
        'S',
        &[&["\u{0}"], &["\u{0}"], &["\u{0}"]],
        "'\u{0}'='******'",
    ),
    (
        'S',
        &[&["token\u{0}"], &["\u{0}"], &[]],
        "'token\u{0}'='******'",
    ),
    (
        'P',
        &[&["\u{0}format"], &["\u{0}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{0}format'.",
    ),
    ('P', &[&["key.format"], &["\u{0}"]], "OK|key.\u{0}."),
    (
        'U',
        &[&["\u{0}"], &["\u{0}", "a"], &["a"], &["\u{0}"]],
        "Unsupported options found for '\u{0}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{0}\u{a}\u{a}Supported options:\u{a}\u{a}a",
    ),
    (
        'D',
        &[&["\u{0}"], &["\u{0}\u{fdd0}x", "a\u{0}\u{fdd0}y"]],
        "OK|x",
    ),
    (
        'M',
        &[&["\u{0}", "b\u{0}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{0}\u{a}b\u{0}",
    ),
    (
        'S',
        &[&["\u{1}a"], &["\u{1}a"], &["\u{1}a"]],
        "'\u{1}a'='******'",
    ),
    (
        'S',
        &[&["token\u{1}a"], &["\u{1}a"], &[]],
        "'token\u{1}a'='******'",
    ),
    (
        'P',
        &[&["\u{1}aformat"], &["\u{1}a"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{1}aformat'.",
    ),
    ('P', &[&["key.format"], &["\u{1}a"]], "OK|key.\u{1}a."),
    (
        'U',
        &[&["\u{1}a"], &["\u{1}a", "a"], &["a"], &["\u{1}a"]],
        "Unsupported options found for '\u{1}a'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{1}a\u{a}\u{a}Supported options:\u{a}\u{a}a",
    ),
    (
        'D',
        &[&["\u{1}a"], &["\u{1}a\u{fdd0}x", "a\u{1}a\u{fdd0}y"]],
        "OK|x",
    ),
    (
        'M',
        &[&["\u{1}a", "b\u{1}a"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{1}a\u{a}b\u{1}a",
    ),
    (
        'S',
        &[&["a\u{1f}"], &["a\u{1f}"], &["a\u{1f}"]],
        "'a\u{1f}'='******'",
    ),
    (
        'S',
        &[&["tokena\u{1f}"], &["a\u{1f}"], &[]],
        "'tokena\u{1f}'='******'",
    ),
    (
        'P',
        &[&["a\u{1f}format"], &["a\u{1f}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'a\u{1f}format'.",
    ),
    ('P', &[&["key.format"], &["a\u{1f}"]], "OK|key.a\u{1f}."),
    (
        'U',
        &[&["a\u{1f}"], &["a\u{1f}", "a"], &["a"], &["a\u{1f}"]],
        "Unsupported options found for 'a\u{1f}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}a\u{1f}\u{a}\u{a}Supported options:\u{a}\u{a}a",
    ),
    (
        'D',
        &[&["a\u{1f}"], &["a\u{1f}\u{fdd0}x", "aa\u{1f}\u{fdd0}y"]],
        "OK|x",
    ),
    (
        'M',
        &[&["a\u{1f}", "ba\u{1f}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}a\u{1f}\u{a}ba\u{1f}",
    ),
    (
        'S',
        &[&["\u{7f}"], &["\u{7f}"], &["\u{7f}"]],
        "'\u{7f}'='******'",
    ),
    (
        'S',
        &[&["token\u{7f}"], &["\u{7f}"], &[]],
        "'token\u{7f}'='******'",
    ),
    (
        'P',
        &[&["\u{7f}format"], &["\u{7f}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{7f}format'.",
    ),
    ('P', &[&["key.format"], &["\u{7f}"]], "OK|key.\u{7f}."),
    (
        'U',
        &[&["\u{7f}"], &["\u{7f}", "a"], &["a"], &["\u{7f}"]],
        "Unsupported options found for '\u{7f}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{7f}\u{a}\u{a}Supported options:\u{a}\u{a}a",
    ),
    (
        'D',
        &[&["\u{7f}"], &["\u{7f}\u{fdd0}x", "a\u{7f}\u{fdd0}y"]],
        "OK|x",
    ),
    (
        'M',
        &[&["\u{7f}", "b\u{7f}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}b\u{7f}\u{a}\u{7f}",
    ),
    (
        'S',
        &[&["\u{0}\u{0}"], &["\u{0}\u{0}"], &["\u{0}\u{0}"]],
        "'\u{0}\u{0}'='******'",
    ),
    (
        'S',
        &[&["token\u{0}\u{0}"], &["\u{0}\u{0}"], &[]],
        "'token\u{0}\u{0}'='******'",
    ),
    (
        'P',
        &[&["\u{0}\u{0}format"], &["\u{0}\u{0}"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key '\u{0}\u{0}format'.",
    ),
    (
        'P',
        &[&["key.format"], &["\u{0}\u{0}"]],
        "OK|key.\u{0}\u{0}.",
    ),
    (
        'U',
        &[
            &["\u{0}\u{0}"],
            &["\u{0}\u{0}", "a"],
            &["a"],
            &["\u{0}\u{0}"],
        ],
        "Unsupported options found for '\u{0}\u{0}'.\u{a}\u{a}Unsupported options:\u{a}\u{a}\u{0}\u{0}\u{a}\u{a}Supported options:\u{a}\u{a}a",
    ),
    (
        'D',
        &[
            &["\u{0}\u{0}"],
            &["\u{0}\u{0}\u{fdd0}x", "a\u{0}\u{0}\u{fdd0}y"],
        ],
        "OK|x",
    ),
    (
        'M',
        &[&["\u{0}\u{0}", "b\u{0}\u{0}"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}\u{0}\u{0}\u{a}b\u{0}\u{0}",
    ),
    (
        'S',
        &[&["a\u{0}b"], &["a\u{0}b"], &["a\u{0}b"]],
        "'a\u{0}b'='******'",
    ),
    (
        'S',
        &[&["tokena\u{0}b"], &["a\u{0}b"], &[]],
        "'tokena\u{0}b'='******'",
    ),
    (
        'P',
        &[&["a\u{0}bformat"], &["a\u{0}b"]],
        "ERR|Format identifier key should be 'format' or suffix with '.format', don't support format identifier key 'a\u{0}bformat'.",
    ),
    ('P', &[&["key.format"], &["a\u{0}b"]], "OK|key.a\u{0}b."),
    (
        'U',
        &[&["a\u{0}b"], &["a\u{0}b", "a"], &["a"], &["a\u{0}b"]],
        "Unsupported options found for 'a\u{0}b'.\u{a}\u{a}Unsupported options:\u{a}\u{a}a\u{0}b\u{a}\u{a}Supported options:\u{a}\u{a}a",
    ),
    (
        'D',
        &[&["a\u{0}b"], &["a\u{0}b\u{fdd0}x", "aa\u{0}b\u{fdd0}y"]],
        "OK|x",
    ),
    (
        'M',
        &[&["a\u{0}b", "ba\u{0}b"]],
        "One or more required options are missing.\u{a}\u{a}Missing required options are:\u{a}\u{a}a\u{0}b\u{a}ba\u{0}b",
    ),
];
