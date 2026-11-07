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
// limitations under the License.

//! `Path` against the behaviour of Flink's unmodified `Path` over `java.net.URI` (OpenJDK 25):
//! `tests/fixtures/path_corpus.txt` holds the result of every input, one `S` line
//! (the string handed to `new Path(String)`) or `J` line (parent and child handed to
//! `new Path(Path, Path)`) followed by the outcome: `OK` and the scheme, authority,
//! path, user info, host, port, `toString`, name, parent, depth and absoluteness, or
//! `ERR` and the exception message. `<null>` stands for a null and `<NUL>` for U+0000.

use koral_connector_api::fs::Path;

/// The inputs in the fixture: 1,846 strings and 372 parent/child pairs.
const CORPUS_INPUTS: usize = 2218;

const CORPUS: &str = include_str!("fixtures/path_corpus.txt");

fn text(value: Option<&str>) -> String {
    value.map_or_else(|| "<null>".to_owned(), str::to_owned)
}

fn describe(path: &Path) -> String {
    let uri = path.to_uri();
    let parent = match path.get_parent() {
        Ok(Some(parent)) => parent.to_string(),
        Ok(None) => "<null>".to_owned(),
        Err(error) => format!("ERR:{error}"),
    };
    [
        text(uri.get_scheme()),
        text(uri.get_authority()),
        uri.get_path().to_owned(),
        text(uri.get_user_info()),
        text(uri.get_host()),
        uri.get_port().to_string(),
        path.to_string(),
        path.get_name().to_owned(),
        parent,
        path.depth().to_string(),
        path.is_absolute().to_string(),
    ]
    .join("\t")
}

fn outcome(result: Result<Path, koral_connector_api::fs::PathError>) -> String {
    match result {
        Ok(path) => format!("OK\t{}", describe(&path)),
        Err(error) => format!("ERR\t{error}"),
    }
}

#[test]
fn every_corpus_input_matches_the_reference() {
    let mut lines = CORPUS.lines();
    let mut checked = 0;
    let mut failures = Vec::new();
    while let Some(header) = lines.next() {
        let expected = lines.next().expect("an outcome follows each input");
        let fields: Vec<&str> = header.split('\t').collect();
        let (label, actual) = match fields[0] {
            "S" => {
                let input = fields[1].replace("\\\\", "\\").replace("<NUL>", "\0");
                (input.clone(), outcome(Path::new(&input)))
            }
            "J" => {
                let joined = Path::new(&fields[1].replace("<NUL>", "\0")).and_then(|parent| {
                    Path::new(&fields[2].replace("<NUL>", "\0"))
                        .and_then(|child| Path::join(&parent, &child))
                });
                (format!("{} + {}", fields[1], fields[2]), outcome(joined))
            }
            other => panic!("unknown corpus record {other}"),
        };
        let actual = actual.replace('\0', "<NUL>");
        checked += 1;
        // A reference NullPointerException (an opaque URI) is an error here too.
        let matches = if expected.starts_with("ERR\tjava.lang.NullPointerException") {
            actual.starts_with("ERR\tjava.lang.NullPointerException")
        } else {
            actual == expected
        };
        if !matches {
            failures.push(format!(
                "{label:?}\n  expected {expected:?}\n  actual   {actual:?}"
            ));
        }
    }
    assert_eq!(checked, CORPUS_INPUTS, "the corpus was read in full");
    assert!(
        failures.is_empty(),
        "{} of {checked} inputs differ:\n{}",
        failures.len(),
        failures
            .iter()
            .take(15)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}
