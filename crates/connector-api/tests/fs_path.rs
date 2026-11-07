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
// Modified for Koral from flink-core core/fs/{FileStatus,LocatedFileStatus,BlockLocation}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
// Ported from flink-core core/fs/PathTest.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d. A `null` string argument is not
// representable for a `&str`. The Windows cases run unchanged, as in Java.

use koral_connector_api::fs::{FileSystem, Path};

fn path(text: &str) -> Path {
    Path::new(text).unwrap()
}

#[test]
fn path_from_string() {
    let p = path("/my/path");
    assert_eq!(p.get_path(), "/my/path");
    assert_eq!(p.get_scheme(), None);

    for (text, expected) in [
        ("/my/path/", "/my/path"),
        ("/my//path/", "/my/path"),
        ("/my//path//a///", "/my/path/a"),
        ("\\my\\path\\\\a\\\\\\", "/my/path/a"),
    ] {
        let p = path(text);
        assert_eq!(p.get_path(), expected, "{text}");
        assert_eq!(p.get_scheme(), None, "{text}");
    }
    for (text, scheme, expected) in [
        ("hdfs:///my/path", "hdfs", "/my/path"),
        ("hdfs:///my/path/", "hdfs", "/my/path"),
        ("file:///my/path", "file", "/my/path"),
    ] {
        let p = path(text);
        assert_eq!(p.get_path(), expected, "{text}");
        assert_eq!(p.get_scheme(), Some(scheme), "{text}");
    }
    assert_eq!(path("C:/my/windows/path").get_path(), "/C:/my/windows/path");
    assert_eq!(
        path("file:/C:/my/windows/path").get_path(),
        "/C:/my/windows/path"
    );
    assert_eq!(
        Path::new("").unwrap_err().to_string(),
        "Can not create a Path from an empty string"
    );
}

#[test]
fn is_absolute() {
    for text in [
        "/my/abs/path",
        "/",
        "C:/my/abs/windows/path",
        "y:/my/abs/windows/path",
        "/y:/my/abs/windows/path",
        "b:\\my\\abs\\windows\\path",
        "/c:/my/dir",
        "/C:/",
        "C:/",
        "\\my\\dir",
        "\\",
        "\\\\myServer\\myDir",
    ] {
        assert!(path(text).is_absolute(), "{text}");
    }
    for text in [
        "./my/rel/path",
        "my/rel/path",
        "C:",
        "C:my\\relative\\path",
        ".\\my\\relative\\path",
        "my\\relative\\path",
    ] {
        assert!(!path(text).is_absolute(), "{text}");
    }
}

/// A `Path` built from a URI is not normalized: doubled slashes count as separators in
/// `depth` as they do in Java.
#[test]
fn depth_counts_every_slash_of_a_path_built_from_a_uri() {
    use koral_connector_api::fs::Uri;
    for (uri_path, depth) in [
        ("/a//b", 3),
        ("/a///b///c", 7),
        ("/a/b", 2),
        ("/", 0),
        ("/a//", 3),
    ] {
        let path = Path::from_uri(Uri::new(Some("file"), None, uri_path).unwrap());
        assert_eq!(path.depth(), depth, "{uri_path}");
    }
}

#[test]
fn get_name() {
    for (text, name) in [
        ("/my/fancy/path", "path"),
        ("/my/fancy/path/", "path"),
        ("hdfs:///my/path", "path"),
        ("hdfs:///myPath/", "myPath"),
        ("/", ""),
        ("C:/my/windows/path", "path"),
        ("file:/C:/my/windows/path", "path"),
    ] {
        assert_eq!(path(text).get_name(), name, "{text}");
    }
}

#[test]
fn get_parent() {
    for (text, parent) in [
        ("/my/fancy/path", "/my/fancy"),
        ("/my/other/fancy/path/", "/my/other/fancy"),
        ("hdfs:///my/path", "/my"),
        ("hdfs:///myPath/", "/"),
        ("C:/my/windows/path", "/C:/my/windows"),
    ] {
        assert_eq!(
            path(text).get_parent().unwrap().unwrap().get_path(),
            parent,
            "{text}"
        );
    }
    assert!(path("/").get_parent().unwrap().is_none());
}

#[test]
fn suffix() {
    for (text, suffix, expected) in [
        ("/my/path", "_123", "/my/path_123"),
        ("/my/path/", "/abc", "/my/path/abc"),
        ("C:/my/windows/path", "/abc", "/C:/my/windows/path/abc"),
    ] {
        assert_eq!(path(text).suffix(suffix).unwrap().get_path(), expected);
    }
}

#[test]
fn depth() {
    for (text, depth) in [
        ("/my/path", 2),
        ("/my/fancy/path/", 3),
        (
            "/my/fancy/fancy/fancy/fancy/fancy/fancy/fancy/fancy/fancy/fancy/path",
            12,
        ),
        ("/", 0),
        ("C:/my/windows/path", 4),
    ] {
        assert_eq!(path(text).depth(), depth, "{text}");
    }
}

#[test]
fn parsing() {
    let scheme = "hdfs";
    let authority = "localhost:8000";
    let p = "/test/test";

    // hdfs://localhost:8000/test/test
    let u = path(&format!("{scheme}://{authority}{p}"));
    assert_eq!(u.get_scheme(), Some(scheme));
    assert_eq!(u.get_authority(), Some(authority));
    assert_eq!(u.get_path(), p);

    // hdfs:///test/test
    let u = path(&format!("{scheme}://{p}"));
    assert_eq!(u.get_scheme(), Some(scheme));
    assert_eq!(u.get_authority(), None);
    assert_eq!(u.get_path(), p);

    // hdfs:/test/test
    let u = path(&format!("{scheme}:{p}"));
    assert_eq!(u.get_scheme(), Some(scheme));
    assert_eq!(u.get_authority(), None);
    assert_eq!(u.get_path(), p);

    // incorrect usage: hdfs://test/test
    let u = path(&format!("{scheme}:/{p}"));
    assert_eq!(u.get_scheme(), Some(scheme));
    assert_eq!(u.get_authority(), Some("test"));
    assert_eq!(u.get_path(), "/test");

    // hdfs:////test/test
    let u = path(&format!("{scheme}:///{p}"));
    assert_eq!(u.get_scheme(), Some("hdfs"));
    assert_eq!(u.get_authority(), None);
    assert_eq!(u.get_path(), p);
}

#[test]
fn make_qualified() {
    let local = <dyn FileSystem>::get_local_file_system();
    // A relative path is made relative to the working directory.
    let p = path("test/test").make_qualified(local.as_ref()).unwrap();
    assert_eq!(p.get_scheme(), Some("file"));
    assert_eq!(p.get_authority(), None);
    let expected = Path::with_child(&local.get_working_directory(), "test/test").unwrap();
    assert_eq!(p.get_path(), expected.get_path());

    // An absolute path keeps its path.
    let p = path("/test/test").make_qualified(local.as_ref()).unwrap();
    assert_eq!(p.get_scheme(), Some("file"));
    assert_eq!(p.get_authority(), None);
    assert_eq!(p.get_path(), "/test/test");
}

#[test]
fn child_paths_resolve_like_flinks_path_constructor() {
    let parent = path("hdfs://host:1/a/b");
    assert_eq!(
        Path::with_child(&parent, "c").unwrap().to_string(),
        "hdfs://host:1/a/b/c"
    );
    // A child with a leading slash is read as relative.
    assert_eq!(
        Path::with_child(&parent, "/c/d").unwrap().to_string(),
        "hdfs://host:1/a/b/c/d"
    );
    // A root parent adds no extra slash; dot segments are normalised.
    assert_eq!(Path::with_child(&path("/"), "x").unwrap().get_path(), "/x");
    assert_eq!(
        Path::with_child(&path("/a/b"), "../c").unwrap().get_path(),
        "/a/c"
    );
    // A child with a scheme and an absolute path is rebuilt as a relative path under
    // that scheme, which a URI refuses.
    assert_eq!(
        Path::with_child(&parent, "file:///z")
            .unwrap_err()
            .to_string(),
        "java.net.URISyntaxException: Relative path in absolute URI: file:z"
    );
}

#[test]
fn display_matches_flinks_to_string() {
    assert_eq!(path("hdfs://h:1/a/b/").to_string(), "hdfs://h:1/a/b");
    assert_eq!(path("/a/b").to_string(), "/a/b");
    // A drive path without scheme prints without the slash in front of the drive.
    assert_eq!(path("C:/x/y").to_string(), "C:/x/y");
    assert_eq!(path("file:/C:/x").to_string(), "file:/C:/x");
}

/// `new URI(scheme, authority, path, null, null)` on OpenJDK 25: the path and authority it
/// holds, or the exception message.
#[test]
fn uri_new_follows_the_five_argument_constructor() {
    use koral_connector_api::fs::Uri;
    type Expected<'a> = Result<(&'a str, Option<&'a str>), &'a str>;
    let cases: [(Option<&str>, Option<&str>, &str, Expected); 19] = [
        (Some("file"), None, "/a", Ok(("/a", None))),
        (
            Some("file"),
            None,
            "a",
            Err("Relative path in absolute URI: file:a"),
        ),
        (
            Some("file"),
            None,
            "a//b",
            Err("Relative path in absolute URI: file:a//b"),
        ),
        (Some("file"), None, "/a//b", Ok(("/a//b", None))),
        (Some("s3"), Some("b"), "", Ok(("", Some("b")))),
        (
            Some("s3"),
            Some("b"),
            "x",
            Err("Relative path in absolute URI: s3://bx"),
        ),
        (Some("s3"), Some("b"), "/x", Ok(("/x", Some("b")))),
        (
            Some("kor"),
            Some(""),
            "",
            Err("Expected authority at index 6: kor://"),
        ),
        (Some("kor"), Some(""), "/x", Ok(("/x", None))),
        (None, None, "a//b", Ok(("a//b", None))),
        (None, Some("h"), "x", Ok(("", Some("hx")))),
        (None, None, "", Ok(("", None))),
        (
            Some("file"),
            None,
            "",
            Err("Expected scheme-specific part at index 5: file:"),
        ),
        (
            Some("file"),
            None,
            "a b",
            Err("Relative path in absolute URI: file:a%20b"),
        ),
        (
            Some("1x"),
            None,
            "/p",
            Err("Illegal character in scheme name at index 0: 1x:/p"),
        ),
        (None, Some("h:80"), "/p", Ok(("/p", Some("h:80")))),
        (Some("s3"), Some("h:x"), "/p", Ok(("/p", Some("h:x")))),
        (None, None, "//x", Ok(("", Some("x")))),
        (Some("file"), None, "/a\0b", Ok(("/a\0b", None))),
    ];
    for (scheme, authority, path, expected) in cases {
        let label = format!("{scheme:?} {authority:?} {path:?}");
        match (Uri::new(scheme, authority, path), expected) {
            (Ok(uri), Ok((expected_path, expected_authority))) => {
                assert_eq!(uri.get_path(), expected_path, "{label}");
                assert_eq!(uri.get_authority(), expected_authority, "{label}");
            }
            (Err(error), Err(message)) => assert_eq!(
                error.to_string(),
                format!("java.net.URISyntaxException: {message}"),
                "{label}"
            ),
            (got, want) => panic!("{label}: got {got:?}, expected {want:?}"),
        }
    }
}

/// `URI.toString` on OpenJDK 25: a URI keeps the text it was built from, and `normalize`
/// returns the same URI unless it changes the path.
#[test]
fn the_uri_string_is_the_text_java_keeps() {
    use koral_connector_api::fs::Uri;
    for (scheme, authority, path, expected) in [
        (Some("file"), Some(""), "/x", "file:///x"),
        (Some("file"), None, "/x", "file:/x"),
        (Some("file"), None, "//x", "file://x"),
        (None, Some("h"), "/p", "//h/p"),
        (Some("s3"), Some("b"), "", "s3://b"),
        (Some("file"), None, "/a b", "file:/a%20b"),
        (Some("kor"), Some(""), "/x", "kor:///x"),
        (Some("file"), Some(""), "//x", "file:////x"),
        (Some("s3"), Some("b"), "/a//b", "s3://b/a//b"),
        (None, None, "a b", "a%20b"),
        (Some("file"), None, "/a/./b", "file:/a/./b"),
    ] {
        let uri = Uri::new(scheme, authority, path).unwrap();
        assert_eq!(
            uri.to_uri_string(),
            expected,
            "{scheme:?} {authority:?} {path:?}"
        );
    }
    for (text, expected) in [
        ("file:///x", "file:///x"),
        ("file:///a/./b", "file:/a/b"),
        ("hdfs://h/a//b", "hdfs://h/a/b"),
        ("/x y", "/x%20y"),
        ("file://h/x", "file://h/x"),
        ("s3://b", "s3://b"),
        ("hdfs://h:9/a/", "hdfs://h:9/a"),
        ("a b/c", "a%20b/c"),
        ("file:/x/../y", "file:/y"),
        ("C:/x", "/C:/x"),
        // A normalized path rebuilds the text; an empty port is not written then.
        ("hdfs://h:/x/./y", "hdfs://h/x/y"),
        ("hdfs://h:/x", "hdfs://h:/x"),
        ("s3://[::1]:/./k", "s3://[::1]/k"),
        ("hdfs://u@h:/a/../b", "hdfs://u@h/b"),
        ("hdfs://h:9/x/./y", "hdfs://h:9/x/y"),
        ("hdfs://h:/", "hdfs://h:/"),
        ("//h:/x/./y", "//h/x/y"),
    ] {
        assert_eq!(path(text).to_uri().to_uri_string(), expected, "{text}");
    }
}

/// Where Java builds an opaque URI (a scheme with a colon, or a path that reads as
/// `scheme:rest`) there is no path component, which `Uri` cannot hold: the construction fails.
#[test]
fn an_opaque_uri_cannot_be_built() {
    use koral_connector_api::fs::Uri;
    for (scheme, authority, path) in [
        (Some("a:b"), Some("h:"), "/a"),
        (None, None, "a:b"),
        (None, None, "x:y/z"),
    ] {
        let error = Uri::new(scheme, authority, path).unwrap_err();
        assert!(
            error.to_string().contains("opaque"),
            "{scheme:?} {path:?}: {error}"
        );
    }
}

/// `Path.suffix` on OpenJDK 25: `new Path(getParent(), getName() + suffix)`.
#[test]
fn suffix_checks_the_child_before_the_parent_like_flink() {
    for (base, suffix, expected) in [
        ("/", "x", Err("java.lang.NullPointerException")),
        (
            "/",
            "1:a",
            Err("java.net.URISyntaxException: Relative path in absolute URI: 1:a"),
        ),
        ("/", "", Err("Can not create a Path from an empty string")),
        ("/a", "x", Ok("/ax")),
        (
            "/a",
            "1:a",
            Err("java.net.URISyntaxException: Relative path in absolute URI: a1:a"),
        ),
        ("s3://b", "x", Err("java.lang.NullPointerException")),
        (
            "s3://b/",
            "1:a",
            Err("java.net.URISyntaxException: Relative path in absolute URI: 1:a"),
        ),
        ("hdfs://h/", "x", Err("java.lang.NullPointerException")),
        ("/a/b", "..", Ok("/a/b..")),
        ("a", "", Ok("a")),
        ("/", "a/b", Err("java.lang.NullPointerException")),
    ] {
        match (path(base).suffix(suffix), expected) {
            (Ok(result), Ok(text)) => assert_eq!(result.to_string(), text, "{base} {suffix}"),
            (Err(error), Err(text)) => {
                assert!(error.to_string().contains(text), "{base} {suffix}: {error}")
            }
            (got, want) => panic!("{base} {suffix}: got {got:?}, expected {want:?}"),
        }
    }
}

/// `new Path(scheme, authority, path).toUri().toString()` on OpenJDK 25: the text rebuilt
/// after normalization keeps the escapes of the authority and writes a server authority as
/// user info, host and port.
#[test]
fn the_uri_string_of_a_path_from_parts_is_the_text_java_rebuilds() {
    for (scheme, authority, text, expected) in [
        (Some("x:/"), Some("/"), "/C:", "x:/:/%2F/C:"),
        (Some("x"), Some("h:"), "/./x", "x://h/x"),
        (Some("s3"), Some("u@h:"), "/./y", "s3://u@h/y"),
        (None, Some("h:"), "/./x", "//h/x"),
        (Some("s3"), Some("a?b"), "/p", "s3://a%3Fb/p"),
        (Some("s3"), Some("a/b"), "/q/./r", "s3://a%2Fb/q/r"),
    ] {
        let path = Path::from_parts(scheme, authority, text).unwrap();
        assert_eq!(
            path.to_uri().to_uri_string(),
            expected,
            "{scheme:?} {authority:?} {text}"
        );
    }
}
