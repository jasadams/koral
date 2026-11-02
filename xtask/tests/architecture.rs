use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use xtask::{Metadata, Policy};

static NEXT: AtomicU64 = AtomicU64::new(0);
const POLICY: &str = include_str!("../../architecture.toml");

struct Fixture {
    path: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let base = if let Some(path) =
            std::env::var_os("KORAL_AUDIT_TMPDIR").or_else(|| std::env::var_os("CARGO_TARGET_DIR"))
        {
            let path = PathBuf::from(path);
            assert!(path.is_absolute(), "fixture scratch base must be absolute");
            path
        } else if Path::new("/tmp/opencode").is_dir() {
            PathBuf::from("/tmp/opencode")
        } else {
            std::env::temp_dir()
        };
        let path = base.join(format!(
            "qa-audit-fixture-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let fixture = Self { path };
        fixture.write(
            "Cargo.toml",
            "[workspace]\nmembers = [\"a\", \"b\"]\nresolver = \"3\"\n",
        );
        fixture.write("architecture.toml", POLICY);
        fixture.package("a", Some("plan"), &[], "");
        fixture.package("b", Some("types"), &[], "");
        fixture
    }

    fn write(&self, name: &str, text: &str) {
        let path = self.path.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn package(&self, name: &str, role: Option<&str>, components: &[&str], deps: &str) {
        let class = role
            .map(|role| {
                format!("[package.metadata.koral]\nrole = {role:?}\ncomponents = {components:?}\n")
            })
            .unwrap_or_default();
        self.write(&format!("{name}/Cargo.toml"), &format!("[package]\nname = {name:?}\nversion = \"0.1.0\"\nedition = \"2024\"\n{class}\n{deps}"));
        self.write(&format!("{name}/src/lib.rs"), "#![forbid(unsafe_code)]\n");
    }

    fn metadata(&self) -> Value {
        let output = Command::new(env!("CARGO"))
            .current_dir(&self.path)
            .args([
                "metadata",
                "--offline",
                "--all-features",
                "--format-version",
                "1",
                "--manifest-path",
            ])
            .arg(self.path.join("Cargo.toml"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn audit(&self) -> Result<(), String> {
        self.metadata(); // Generate the fixture's lockfile offline, without compiling it.
        xtask::audit(&self.path.join("Cargo.toml"))
    }

    fn cli(&self) -> std::process::Output {
        Command::new(env!("CARGO_BIN_EXE_xtask"))
            .arg("architecture")
            .arg("--manifest-path")
            .arg(self.path.join("Cargo.toml"))
            .current_dir(&self.path)
            .output()
            .unwrap()
    }

    fn vendor(&self, name: &str, dependencies: &str) {
        self.write(".cargo/config.toml", "[source.crates-io]\nreplace-with = \"vendored\"\n[source.vendored]\ndirectory = \"vendor\"\n");
        self.write(&format!("vendor/{name}/Cargo.toml"), &format!("[package]\nname = {name:?}\nversion = \"0.1.0\"\nedition = \"2024\"\n{dependencies}\n"));
        self.write(
            &format!("vendor/{name}/src/lib.rs"),
            "#![forbid(unsafe_code)]\n",
        );
        self.write(
            &format!("vendor/{name}/.cargo-checksum.json"),
            r#"{"files":{},"package":null}"#,
        );
    }

    fn standard_aggregates() -> Self {
        let f = Self::new();
        f.write("Cargo.toml", "[workspace]\nmembers = [\"a\", \"b\", \"aggregate-api\", \"aggregate-execution\", \"koral-aggregates\", \"independent-aggregate\"]\nresolver = \"3\"\n");
        f.package("a", Some("composition"), &[], "[dependencies]\nstandard = { package = \"koral-aggregates\", path = \"../koral-aggregates\" }\nindependent-aggregate = { path = \"../independent-aggregate\" }\naggregate-execution = { path = \"../aggregate-execution\" }");
        f.package(
            "aggregate-api",
            Some("aggregate-api"),
            &[],
            "[dependencies]\nb = { path = \"../b\" }",
        );
        f.package(
            "aggregate-execution",
            Some("aggregate-execution"),
            &[],
            "[dependencies]\naggregate-api = { path = \"../aggregate-api\" }",
        );
        f.package(
            "koral-aggregates",
            Some("aggregate"),
            &[
                "aggregate:count",
                "aggregate:sum",
                "aggregate:avg",
                "aggregate:min",
                "aggregate:max",
            ],
            "[dependencies]\naggregate-api = { path = \"../aggregate-api\" }",
        );
        f.write(
            "koral-aggregates/src/lib.rs",
            "#![forbid(unsafe_code)]\nmod count;\nmod sum;\nmod avg;\nmod min_max;\nmod helpers;\n",
        );
        for module in ["count", "sum", "avg", "min_max", "helpers"] {
            f.write(&format!("koral-aggregates/src/{module}.rs"), "");
        }
        f.package(
            "independent-aggregate",
            Some("aggregate"),
            &["aggregate:independent"],
            "[dependencies]\naggregate-api = { path = \"../aggregate-api\" }",
        );
        f
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Only this test's uniquely created, owned directory, never shared caches.
        std::fs::remove_dir_all(&self.path).unwrap();
    }
}

fn validate(value: Value) -> Result<(), String> {
    let metadata: Metadata = serde_json::from_value(value).map_err(|e| e.to_string())?;
    xtask::validate(&Policy::parse(POLICY)?, &metadata)
}

fn rejected(result: Result<(), String>, text: &str) {
    let error = result.expect_err("forbidden architecture unexpectedly passed");
    assert!(error.contains(text), "expected {text:?} in {error:?}");
}

#[test]
fn cohesive_standard_aggregates_and_independent_extension_compose() {
    let f = Fixture::standard_aggregates();
    assert_eq!(f.audit(), Ok(()));
    assert!(f.cli().status.success());
}

#[test]
fn standard_aggregate_component_ids_still_have_one_owner() {
    for component in ["count", "sum", "avg", "min", "max"] {
        let f = Fixture::standard_aggregates();
        f.package(
            "independent-aggregate",
            Some("aggregate"),
            &[&format!("aggregate:{component}")],
            "[dependencies]\naggregate-api = { path = \"../aggregate-api\" }",
        );
        rejected(f.audit(), "duplicate component ownership");
    }
}

#[test]
fn cohesive_aggregate_does_not_allow_cross_crate_peer_reuse() {
    let f = Fixture::standard_aggregates();
    f.package("independent-aggregate", Some("aggregate"), &["aggregate:independent"], "[dependencies]\nstandard = { package = \"koral-aggregates\", path = \"../koral-aggregates\" }");
    rejected(f.audit(), "forbidden normal edge");
}

#[test]
fn valid_composition_and_inward_features() {
    let f = Fixture::new();
    f.write("Cargo.toml", "[workspace]\nmembers = [\"a\", \"b\", \"agg\", \"connector\", \"backend\"]\nresolver = \"3\"\n");
    f.package("a", Some("composition"), &[], "[dependencies]\nb = { path = \"../b\" }\nagg = { path = \"../agg\" }\nconnector = { path = \"../connector\" }\nbackend = { path = \"../backend\" }");
    f.package(
        "agg",
        Some("aggregate"),
        &["aggregate:sum"],
        "[dependencies]\nb = { path = \"../b\" }",
    );
    f.package(
        "connector",
        Some("connector"),
        &["connector:file"],
        "[dependencies]\nb = { path = \"../b\" }",
    );
    f.package(
        "backend",
        Some("backend"),
        &["backend:rocks"],
        "[dependencies]\nb = { path = \"../b\" }",
    );
    assert_eq!(f.audit(), Ok(()));
    assert!(f.cli().status.success());
}

#[test]
fn direct_edge_is_rejected_end_to_end_by_cli() {
    let f = Fixture::new();
    f.package("b", Some("aggregate"), &["aggregate:count"], "");
    f.package(
        "a",
        Some("plan"),
        &[],
        "[dependencies]\nrenamed = { package = \"b\", path = \"../b\" }",
    );
    f.metadata();
    let output = f.cli();
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(
        error.contains("forbidden normal edge a (plan) -> b (aggregate)"),
        "{error}"
    );
}

#[test]
fn regression_peer_implementation_cannot_hide_behind_a_registry_wrapper() {
    for role in [
        "aggregate",
        "operator",
        "expression",
        "connector",
        "backend",
    ] {
        let f = Fixture::new();
        f.write("Cargo.toml", "[workspace]\nmembers = [\"a\", \"b\"]\nresolver = \"3\"\n[patch.crates-io]\nb = { path = \"b\" }\n");
        f.package(
            "a",
            Some(role),
            &["count"],
            "[dependencies]\nwrapper = \"=0.1.0\"",
        );
        f.package("b", Some("aggregate"), &["sum"], "");
        f.vendor("wrapper", "[dependencies]\nb = \"=0.1.0\"");
        f.metadata();
        let output = f.cli();
        assert!(
            !output.status.success(),
            "peer implementation closure incorrectly passed"
        );
        assert!(String::from_utf8_lossy(&output.stderr).contains("forbidden production closure"));
    }
}

#[test]
fn dormant_external_optional_native_branch_is_outside_resolved_scope() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("plan"),
        &[],
        "[dependencies]\nwrapper = \"=0.1.0\"",
    );
    f.vendor(
        "wrapper",
        "[dependencies]\nhelper = { version = \"=0.1.0\", optional = true }",
    );
    f.vendor("helper", "[dependencies]\nrocksdb = \"=0.1.0\"");
    f.vendor("rocksdb", "");
    f.write(
        "vendor/helper/src/lib.rs",
        "compile_error!(\"metadata must not compile this fixture\");\n",
    );
    let metadata = f.metadata();
    assert!(
        !metadata["packages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["name"] == "helper" || p["name"] == "rocksdb")
    );
    let output = f.cli();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn activating_workspace_feature_reaudits_hidden_native_branch() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("plan"),
        &[],
        "[dependencies]\nwrapper = { version = '=0.1.0', default-features = false }\n",
    );
    f.vendor("wrapper", "[features]\nhidden = ['dep:helper']\n[dependencies]\nhelper = { version = '=0.1.0', optional = true }\n");
    f.vendor(
        "helper",
        "[dependencies]\nrenamed = { package = 'rocksdb', version = '=0.1.0' }\n",
    );
    f.vendor("rocksdb", "");
    assert_eq!(f.audit(), Ok(()));
    f.package("a", Some("plan"), &[], "[features]\nnative = ['wrapper/hidden']\n[dependencies]\nwrapper = { version = '=0.1.0', default-features = false }\n");
    rejected(f.audit(), "native dependency leaks into core");
}

#[test]
fn selected_external_target_and_build_native_edges_are_checked() {
    for header in ["dependencies", "build-dependencies"] {
        let f = Fixture::new();
        f.package(
            "a",
            Some("plan"),
            &[],
            "[dependencies]\nwrapper = '=0.1.0'\n",
        );
        f.vendor("wrapper", &format!("[target.'cfg(target_os = \"none\")'.{header}]\nalias = {{ package = 'helper', version = '=0.1.0' }}\n"));
        f.write("vendor/wrapper/build.rs", "fn main() {}\n");
        f.vendor("helper", "[dependencies]\nrocksdb = '=0.1.0'\n");
        f.vendor("rocksdb", "");
        rejected(f.audit(), "native dependency leaks into core");
    }
}

#[test]
fn unresolved_local_native_declarations_cannot_disappear_with_inactive_edges() {
    for kind in [Value::Null, json!("build"), json!("dev")] {
        let f = Fixture::new();
        let mut value = f.metadata();
        let a = package_id(&value, "a");
        let package = value["packages"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|p| p["id"] == a)
            .unwrap();
        package["dependencies"].as_array_mut().unwrap().push(json!({
            "name": "librocksdb-sys", "rename": "harmless", "kind": kind,
            "target": "cfg(target_os = \"none\")", "optional": true, "path": null
        }));
        rejected(validate(value), "unresolved dependency declaration");
    }
}

#[test]
fn selected_external_edges_still_require_matching_declarations() {
    let f = Fixture::new();
    let mut value = f.metadata();
    let a = package_id(&value, "a");
    external(&mut value, "wrapper-id", "wrapper");
    edge(&mut value, &a, "wrapper-id", "alias", None, None);
    value["packages"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|p| p["id"] == a)
        .unwrap()["dependencies"] = json!([]);
    rejected(validate(value), "missing/ambiguous declaration");
}

#[test]
fn regression_custom_library_target_names_and_explicit_aliases_are_valid() {
    for dependency in [
        "b = { path = \"../b\" }",
        "aliased = { package = \"b\", path = \"../b\" }",
    ] {
        let f = Fixture::new();
        f.package(
            "a",
            Some("plan"),
            &[],
            &format!("[dependencies]\n{dependency}"),
        );
        f.package("b", Some("types"), &[], "[lib]\nname = \"custom_types\"");
        assert_eq!(
            f.audit(),
            Ok(()),
            "custom library name should not change package identity"
        );
    }
}

#[test]
fn custom_library_names_do_not_bypass_policy_or_alias_validation() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("plan"),
        &[],
        "[dependencies]\naliased = { package = \"b\", path = \"../b\" }",
    );
    f.package(
        "b",
        Some("aggregate"),
        &["count"],
        "[lib]\nname = \"custom_types\"",
    );
    rejected(f.audit(), "forbidden normal edge");
    let mut value = f.metadata();
    let a = package_id(&value, "a");
    let node = value["resolve"]["nodes"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|n| n["id"] == a)
        .unwrap();
    node["deps"][0]["name"] = json!("invented_alias");
    rejected(validate(value), "missing/ambiguous declaration");
}

#[test]
fn tooling_only_unresolved_external_optionals_remain_valid() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("tooling"),
        &[],
        "[dependencies]\nwrapper = \"=0.1.0\"",
    );
    f.vendor(
        "wrapper",
        "[dependencies]\nhelper = { version = \"=0.1.0\", optional = true }",
    );
    f.vendor("helper", "");
    assert_eq!(f.audit(), Ok(()));
}

#[test]
fn composition_can_link_an_implementation_through_a_registry_wrapper() {
    let f = Fixture::new();
    f.write("Cargo.toml", "[workspace]\nmembers = [\"a\", \"b\"]\nresolver = \"3\"\n[patch.crates-io]\nb = { path = \"b\" }\n");
    f.package(
        "a",
        Some("composition"),
        &[],
        "[dependencies]\nwrapper = \"=0.1.0\"",
    );
    f.package("b", Some("aggregate"), &["sum"], "");
    f.vendor("wrapper", "[dependencies]\nb = \"=0.1.0\"");
    assert_eq!(f.audit(), Ok(()));
}

#[test]
fn explicitly_enabled_external_optional_closure_is_inspectable() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("plan"),
        &[],
        "[dependencies]\nwrapper = { version = \"=0.1.0\", features = [\"helper\"] }",
    );
    f.vendor(
        "wrapper",
        "[dependencies]\nhelper = { version = \"=0.1.0\", optional = true }",
    );
    f.vendor("helper", "");
    assert_eq!(f.audit(), Ok(()));
}

#[test]
fn unresolved_external_dev_declarations_do_not_poison_production_closure() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("plan"),
        &[],
        "[dependencies]\nwrapper = \"=0.1.0\"",
    );
    f.vendor("wrapper", "[dev-dependencies]\nhelper = \"=0.1.0\"");
    f.vendor("helper", "");
    assert_eq!(f.audit(), Ok(()));
}

#[test]
fn inactive_optional_and_target_declarations_are_checked() {
    for deps in [
        "[dependencies]\nb = { path = \"../b\", optional = true }",
        "[target.'cfg(target_os = \"none\")'.dependencies]\nb = { path = \"../b\" }",
        "[target.'cfg(target_os = \"none\")'.build-dependencies]\nalias = { package = \"b\", path = \"../b\", optional = true }",
    ] {
        let f = Fixture::new();
        f.package("a", Some("plan"), &[], deps);
        f.package("b", Some("aggregate"), &["count"], "");
        rejected(f.audit(), "forbidden");
    }
}

#[test]
fn path_declarations_are_checked_when_the_resolve_edge_is_missing() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("plan"),
        &[],
        "[dependencies]\nb = { path = \"../b\", optional = true }",
    );
    f.package("b", Some("aggregate"), &["count"], "");
    let mut value = f.metadata();
    let a = package_id(&value, "a");
    let node = value["resolve"]["nodes"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|n| n["id"] == a)
        .unwrap();
    node["dependencies"] = json!([]);
    node["deps"] = json!([]);
    rejected(validate(value), "forbidden normal edge");
}

#[test]
fn legal_test_only_dependency_does_not_poison_production_closure() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("types"),
        &[],
        "[dev-dependencies]\nb = { path = \"../b\" }",
    );
    f.package(
        "b",
        Some("conformance"),
        &[],
        "[dependencies]\na = { path = \"../a\" }",
    );
    assert_eq!(f.audit(), Ok(()));
}

#[test]
fn test_support_and_tooling_cannot_be_production_dependencies() {
    for role in ["conformance", "tooling"] {
        for header in [
            "dependencies",
            "build-dependencies",
            "target.'cfg(unix)'.dependencies",
        ] {
            let f = Fixture::new();
            f.package(
                "a",
                Some("composition"),
                &[],
                &format!("[{header}]\nb = {{ path = \"../b\" }}"),
            );
            f.package("b", Some(role), &[], "");
            rejected(f.audit(), "forbidden");
        }
    }
}

#[test]
fn dev_declarations_still_obey_direct_policy() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("types"),
        &[],
        "[dev-dependencies]\nb = { path = \"../b\" }",
    );
    f.package("b", Some("aggregate"), &["count"], "");
    rejected(f.audit(), "forbidden dev edge");
}

#[test]
fn missing_unknown_and_malformed_roles_fail_closed() {
    for role in [None, Some("typo")] {
        let f = Fixture::new();
        f.package("a", role, &[], "");
        rejected(
            f.audit(),
            if role.is_none() {
                "missing"
            } else {
                "unknown role"
            },
        );
    }
    let f = Fixture::new();
    f.write("a/Cargo.toml", "[package]\nname = \"a\"\nversion = \"0.1.0\"\n[package.metadata.koral]\nrole = \"types\"\nbypass = true\n");
    rejected(f.audit(), "unknown field");
}

#[test]
fn component_ownership_is_required_unique_and_not_on_contracts() {
    for (a_role, a_ids, b_role, b_ids) in [
        ("aggregate", vec![], "types", vec![]),
        ("aggregate", vec!["count"], "connector", vec!["count"]),
        ("aggregate", vec!["count", "count"], "types", vec![]),
        ("connector", vec![""], "types", vec![]),
        ("types", vec!["count"], "plan", vec![]),
    ] {
        let f = Fixture::new();
        f.package("a", Some(a_role), &a_ids, "");
        f.package("b", Some(b_role), &b_ids, "");
        rejected(f.audit(), "component ownership");
    }
}

#[test]
fn multiple_composition_roots_are_rejected() {
    let f = Fixture::new();
    f.package("a", Some("composition"), &[], "");
    f.package("b", Some("composition"), &[], "");
    rejected(f.audit(), "multiple composition roots");
}

#[test]
fn external_local_path_is_rejected_even_in_dev_and_inactive_targets() {
    for header in [
        "dependencies",
        "dev-dependencies",
        "target.'cfg(target_os = \"none\")'.build-dependencies",
    ] {
        let f = Fixture::new();
        f.write(
            "Cargo.toml",
            "[workspace]\nmembers = [\"w/a\", \"w/b\"]\nexclude = [\"donor\"]\nresolver = \"3\"\n",
        );
        // A separate workspace simulates a donor outside the audited workspace.
        f.write(
            "w/Cargo.toml",
            "[workspace]\nmembers = [\"a\", \"b\"]\nresolver = \"3\"\n",
        );
        f.write("w/architecture.toml", POLICY);
        f.package("w/a", Some("plan"), &[], "");
        f.write("w/a/Cargo.toml", &format!("[package]\nname = \"a\"\nversion = \"0.1.0\"\n[package.metadata.koral]\nrole = \"plan\"\n[{header}]\ndonor = {{ path = \"../../donor\", optional = false }}\n"));
        f.write("w/b/Cargo.toml", "[package]\nname = \"b\"\nversion = \"0.1.0\"\n[package.metadata.koral]\nrole = \"types\"\n");
        f.write("w/b/src/lib.rs", "");
        f.write(
            "donor/Cargo.toml",
            "[package]\nname = \"donor\"\nversion = \"0.1.0\"\n[workspace]\n",
        );
        f.write("donor/src/lib.rs", "");
        let output = Command::new(env!("CARGO"))
            .args([
                "metadata",
                "--offline",
                "--all-features",
                "--format-version",
                "1",
                "--manifest-path",
            ])
            .arg(f.path.join("w/Cargo.toml"))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        rejected(
            xtask::audit(&f.path.join("w/Cargo.toml")),
            "external local path",
        );
    }
}

#[test]
fn metadata_failure_and_cli_usage_are_nonzero() {
    let f = Fixture::new();
    // No lockfile: a locked metadata query must not silently generate one.
    rejected(
        xtask::audit(&f.path.join("Cargo.toml")),
        "cargo metadata failed",
    );
    f.write("Cargo.toml", "this is not TOML");
    assert!(!f.cli().status.success());
    assert!(
        !Command::new(env!("CARGO_BIN_EXE_xtask"))
            .arg("unknown")
            .output()
            .unwrap()
            .status
            .success()
    );
}

#[test]
fn malformed_policy_fails_closed() {
    for text in [
        POLICY.replace("schema = 1", "schema = 2"),
        POLICY.replace("resolved-external-all-local", "all-hypothetical-externals"),
        format!("{POLICY}\n[unknown]\nbypass = true\n"),
        POLICY.replace("plan = [\"types\"]", "plan = [\"typo\"]"),
        POLICY.replace("types = []", "types = [\"aggregate\"]"),
    ] {
        assert!(Policy::parse(&text).is_err());
    }
    let f = Fixture::new();
    f.write("architecture.toml", "schema = 1");
    rejected(f.audit(), "policy");
}

#[test]
fn narrow_support_is_exact_reviewed_and_cannot_target_implementations() {
    let f = Fixture::new();
    f.package(
        "a",
        Some("aggregate"),
        &["count"],
        "[dependencies]\nb = { path = \"../b\" }",
    );
    f.package("b", Some("checkpoint"), &[], "");
    rejected(f.audit(), "forbidden");
    let support = "[[support]]\nfrom = \"a\"\nto = \"b\"\nreason = \"Reviewed narrow shared checkpoint interface\"\n";
    f.write(
        "architecture.toml",
        &format!("{}\n{support}", POLICY.replace("support = []", "")),
    );
    assert_eq!(f.audit(), Ok(()));
    f.package("b", Some("aggregate"), &["sum"], "");
    rejected(f.audit(), "invalid narrow support exception");
}

fn external(value: &mut Value, id: &str, name: &str) {
    value["packages"].as_array_mut().unwrap().push(json!({
        "id": id, "name": name, "manifest_path": format!("/registry/{name}/Cargo.toml"),
        "source": "registry+https://example.invalid", "dependencies": [], "metadata": {},
        "targets": [{"name": name.replace('-', "_"), "kind": ["lib"]}]
    }));
    value["resolve"]["nodes"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "id": id, "dependencies": [], "deps": [], "features": []
        }));
}

fn edge(
    value: &mut Value,
    from: &str,
    to: &str,
    alias: &str,
    kind: Option<&str>,
    target: Option<&str>,
) {
    let name = value["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == to)
        .unwrap()["name"]
        .as_str()
        .unwrap()
        .to_owned();
    let package = value["packages"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|p| p["id"] == from)
        .unwrap();
    package["dependencies"].as_array_mut().unwrap().push(json!({
        "name": name, "rename": alias, "kind": kind, "target": target, "optional": false, "path": null
    }));
    let node = value["resolve"]["nodes"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|n| n["id"] == from)
        .unwrap();
    node["dependencies"].as_array_mut().unwrap().push(json!(to));
    node["deps"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": alias, "pkg": to, "dep_kinds": [{"kind": kind, "target": target}]}));
}

fn package_id(value: &Value, name: &str) -> String {
    value["packages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["name"] == name)
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn indirect_renamed_native_leaks_include_build_target_and_feature_edges() {
    for native in ["rdkafka-sys", "librocksdb-sys", "sasl2-sys"] {
        for kind in [None, Some("build")] {
            let f = Fixture::new();
            let mut value = f.metadata();
            let a = package_id(&value, "a");
            external(&mut value, "wrapper-id", "wrapper");
            external(&mut value, "native-id", native);
            edge(&mut value, &a, "wrapper-id", "innocent_alias", None, None);
            edge(
                &mut value,
                "wrapper-id",
                "native-id",
                "renamed_native",
                kind,
                Some("cfg(unix)"),
            );
            value["resolve"]["nodes"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|n| n["id"] == "wrapper-id")
                .unwrap()["features"] = json!(["native"]);
            rejected(validate(value), "native dependency leaks into core");
        }
    }
}

#[test]
fn unselected_external_native_declarations_do_not_enter_production_closure() {
    let f = Fixture::new();
    let mut value = f.metadata();
    let a = package_id(&value, "a");
    external(&mut value, "wrapper-id", "wrapper");
    edge(&mut value, &a, "wrapper-id", "wrapper", None, None);
    let wrapper = value["packages"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|p| p["id"] == "wrapper-id")
        .unwrap();
    wrapper["dependencies"].as_array_mut().unwrap().push(json!({
        "name": "librocksdb-sys", "rename": "harmless", "kind": "build",
        "target": "cfg(target_os = \"none\")", "optional": true, "path": null
    }));
    assert_eq!(validate(value), Ok(()));
}

#[test]
fn external_dev_native_edges_are_not_production_edges() {
    let f = Fixture::new();
    let mut value = f.metadata();
    let a = package_id(&value, "a");
    external(&mut value, "wrapper-id", "wrapper");
    external(&mut value, "native-id", "rdkafka-sys");
    edge(&mut value, &a, "wrapper-id", "wrapper", None, None);
    edge(
        &mut value,
        "wrapper-id",
        "native-id",
        "native",
        Some("dev"),
        None,
    );
    assert_eq!(validate(value), Ok(()));
}

#[test]
fn indirect_test_support_and_implementation_leaks_are_rejected() {
    for (role, components, expected) in [
        ("conformance", vec![], "production closure"),
        ("aggregate", vec!["count"], "production closure"),
    ] {
        let f = Fixture::new();
        f.package("b", Some(role), &components, "");
        let mut value = f.metadata();
        let a = package_id(&value, "a");
        let b = package_id(&value, "b");
        external(&mut value, "wrapper-id", "wrapper");
        edge(&mut value, &a, "wrapper-id", "wrapper", None, None);
        edge(&mut value, "wrapper-id", &b, "implementation", None, None);
        rejected(validate(value), expected);
    }
}

#[test]
fn malformed_resolve_graphs_and_cycles_fail_closed() {
    let f = Fixture::new();
    let original = f.metadata();
    let mut value = original.clone();
    value["resolve"] = Value::Null;
    assert!(validate(value).is_err());
    let mut value = original.clone();
    value["resolve"]["nodes"].as_array_mut().unwrap().pop();
    rejected(validate(value), "resolve node");
    let mut value = original.clone();
    let a = package_id(&value, "a");
    external(&mut value, "wrapper-id", "wrapper");
    edge(
        &mut value,
        &a,
        "wrapper-id",
        "wrapper",
        Some("mystery"),
        None,
    );
    rejected(validate(value), "unknown dependency kind");
    let mut value = original;
    let a = package_id(&value, "a");
    external(&mut value, "wrapper-id", "wrapper");
    edge(&mut value, &a, "wrapper-id", "wrapper", None, None);
    edge(&mut value, "wrapper-id", &a, "a", None, None);
    rejected(validate(value), "cycle");

    let mut value = f.metadata();
    external(&mut value, "wrapper-id", "wrapper");
    external(&mut value, "other-id", "other");
    edge(&mut value, "wrapper-id", "other-id", "other", None, None);
    edge(&mut value, "other-id", "wrapper-id", "wrapper", None, None);
    rejected(validate(value), "cycle");
}
