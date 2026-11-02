#![forbid(unsafe_code)]

use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

type Result<T> = std::result::Result<T, String>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    schema: u32,
    roles: BTreeMap<String, Vec<String>>,
    nonproduction: Vec<String>,
    components: Vec<String>,
    core: Vec<String>,
    native: Vec<String>,
    support: Vec<Support>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Support {
    from: String,
    to: String,
    reason: String,
}

#[derive(Deserialize)]
pub struct Metadata {
    packages: Vec<Package>,
    workspace_members: Vec<String>,
    workspace_root: PathBuf,
    resolve: Resolve,
    version: u32,
}

#[derive(Deserialize)]
struct Package {
    id: String,
    name: String,
    manifest_path: PathBuf,
    source: Option<String>,
    dependencies: Vec<Dependency>,
    metadata: serde_json::Value,
    targets: Vec<Target>,
}

#[derive(Deserialize)]
struct Target {
    name: String,
    kind: Vec<String>,
}

#[derive(Deserialize)]
struct Dependency {
    name: String,
    rename: Option<String>,
    kind: Option<String>,
    path: Option<PathBuf>,
    optional: bool,
    target: Option<String>,
}

#[derive(Deserialize)]
struct Resolve {
    nodes: Vec<Node>,
    root: Option<String>,
}

#[derive(Deserialize)]
struct Node {
    id: String,
    dependencies: Vec<String>,
    deps: Vec<Edge>,
    features: Vec<String>,
}

#[derive(Deserialize)]
struct Edge {
    name: String,
    pkg: String,
    dep_kinds: Vec<DepKind>,
}

#[derive(Deserialize)]
struct DepKind {
    kind: Option<String>,
    target: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Classification {
    role: String,
    #[serde(default)]
    components: Vec<String>,
}

fn read(path: &Path) -> Result<String> {
    std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))
}

impl Policy {
    pub fn parse(text: &str) -> Result<Self> {
        let policy: Self = toml::from_str(text).map_err(|e| format!("policy: {e}"))?;
        if policy.schema != 1 || policy.roles.is_empty() || policy.native.is_empty() {
            return Err("unsupported/empty policy schema".into());
        }
        let mut categories = BTreeSet::new();
        for role in policy
            .core
            .iter()
            .chain(&policy.components)
            .chain(&policy.nonproduction)
        {
            if !policy.roles.contains_key(role) || !categories.insert(role.as_str()) {
                return Err(format!("unknown/duplicate role category {role}"));
            }
        }
        if !categories.insert("composition") {
            return Err("composition must be its own role category".into());
        }
        if categories != policy.roles.keys().map(String::as_str).collect() {
            return Err("every role must have exactly one category".into());
        }
        for (role, allowed) in &policy.roles {
            let mut seen = BTreeSet::new();
            for target in allowed {
                if !policy.roles.contains_key(target) || !seen.insert(target) {
                    return Err(format!("invalid allowed role {role} -> {target}"));
                }
                if !policy.nonproduction.contains(role)
                    && (policy.nonproduction.contains(target)
                        || (policy.core.contains(role) && policy.components.contains(target)))
                {
                    return Err(format!("unsafe policy edge {role} -> {target}"));
                }
            }
        }
        if policy
            .nonproduction
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            != BTreeSet::from(["tooling", "conformance"])
            || !policy.roles.contains_key("composition")
        {
            return Err("policy requires tooling, conformance and composition roles".into());
        }
        let mut native_names = BTreeSet::new();
        for name in &policy.native {
            if name.is_empty() || name.trim() != name || !native_names.insert(name) {
                return Err("invalid/duplicate native package identity".into());
            }
        }
        Ok(policy)
    }
}

/// Cargo resolves all workspace features and all target platforms. No fixtures are compiled.
pub fn audit(manifest: &Path) -> Result<()> {
    let manifest = manifest
        .canonicalize()
        .map_err(|e| format!("manifest: {e}"))?;
    let output = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .current_dir(manifest.parent().ok_or("manifest has no parent")?)
        .args([
            "metadata",
            "--format-version",
            "1",
            "--locked",
            "--offline",
            "--all-features",
            "--manifest-path",
        ])
        .arg(&manifest)
        .output()
        .map_err(|e| format!("cargo metadata: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "cargo metadata failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    let metadata: Metadata = serde_json::from_slice(&output.stdout)
        .map_err(|e| format!("cargo metadata schema: {e}"))?;
    let policy = Policy::parse(&read(&metadata.workspace_root.join("architecture.toml"))?)?;
    validate(&policy, &metadata)
}

fn kind(kind: &Option<String>) -> Result<&str> {
    match kind.as_deref() {
        None | Some("normal") => Ok("normal"),
        Some("build") => Ok("build"),
        Some("dev") => Ok("dev"),
        Some(other) => Err(format!("unknown dependency kind {other}")),
    }
}

fn normalized(name: &str) -> String {
    name.replace('-', "_")
}

fn import_name(dependency: &Dependency, package: &Package) -> Result<String> {
    let mut libraries = package.targets.iter().filter(|target| {
        target.kind.iter().any(|kind| {
            matches!(
                kind.as_str(),
                "lib" | "rlib" | "dylib" | "cdylib" | "staticlib" | "proc-macro"
            )
        })
    });
    let library = libraries
        .next()
        .ok_or_else(|| format!("{}: missing library target", package.name))?;
    if libraries.next().is_some() {
        return Err(format!("{}: ambiguous library targets", package.name));
    }
    Ok(normalized(
        dependency.rename.as_deref().unwrap_or(&library.name),
    ))
}

fn matches(dependency: &Dependency, edge: &Edge, package: &Package, dk: &DepKind) -> Result<bool> {
    Ok(dependency.name == package.name
        && import_name(dependency, package)? == edge.name
        && kind(&dependency.kind)? == kind(&dk.kind)?
        && dependency.target == dk.target)
}

/// Checks typed Cargo output and the local manifests; aliases never define identity.
pub fn validate(policy: &Policy, metadata: &Metadata) -> Result<()> {
    if metadata.version != 1 || metadata.workspace_members.is_empty() {
        return Err("invalid metadata version or empty workspace".into());
    }
    let root = metadata
        .workspace_root
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let mut packages = BTreeMap::new();
    let mut local = BTreeMap::new();
    let mut owners = BTreeMap::new();
    let mut local_names = BTreeSet::new();
    let mut composition = None;
    let members: BTreeSet<_> = metadata.workspace_members.iter().collect();
    if members.len() != metadata.workspace_members.len() {
        return Err("duplicate workspace member".into());
    }
    for p in &metadata.packages {
        if packages.insert(p.id.as_str(), p).is_some() {
            return Err(format!("duplicate package {}", p.id));
        }
        if p.source.is_none() {
            let path = p.manifest_path.canonicalize().map_err(|e| e.to_string())?;
            if !members.contains(&p.id) || !path.starts_with(&root) {
                return Err(format!("external local path dependency: {}", p.name));
            }
            let manifest: toml::Value = toml::from_str(&read(&path)?).map_err(|e| e.to_string())?;
            if manifest
                .get("package")
                .and_then(|p| p.get("name"))
                .and_then(toml::Value::as_str)
                != Some(&p.name)
                || !local_names.insert(&p.name)
            {
                return Err(format!(
                    "{}: inconsistent/duplicate local package identity",
                    p.name
                ));
            }
            // Confirm classification against the actual manifest, not only metadata output.
            let value = manifest
                .get("package")
                .and_then(|v| v.get("metadata"))
                .and_then(|v| v.get("koral"))
                .ok_or_else(|| format!("{}: missing package.metadata.koral role", p.name))?;
            let class: Classification = value
                .clone()
                .try_into()
                .map_err(|e| format!("{}: {e}", p.name))?;
            let actual: Classification = serde_json::from_value(
                p.metadata
                    .get("koral")
                    .cloned()
                    .ok_or_else(|| format!("{}: missing metadata role", p.name))?,
            )
            .map_err(|e| format!("{}: {e}", p.name))?;
            if class.role != actual.role || class.components != actual.components {
                return Err(format!("{}: inconsistent manifest metadata", p.name));
            }
            if !policy.roles.contains_key(&class.role) {
                return Err(format!("{}: unknown role {}", p.name, class.role));
            }
            if class.role == "composition" && composition.replace(&p.id).is_some() {
                return Err("multiple composition roots".into());
            }
            if policy.components.contains(&class.role) == class.components.is_empty() {
                return Err(format!(
                    "{}: component ownership required only on implementation roles",
                    p.name
                ));
            }
            for component in &class.components {
                if component.is_empty()
                    || component.trim() != component
                    || owners.insert(component.clone(), p.name.clone()).is_some()
                {
                    return Err(format!(
                        "missing/duplicate component ownership: {component}"
                    ));
                }
            }
            local.insert(p.id.as_str(), class);
        } else if members.contains(&p.id) {
            return Err("workspace member is not local".into());
        }
    }
    if members.iter().any(|id| !local.contains_key(id.as_str())) {
        return Err("missing workspace package".into());
    }
    if metadata
        .resolve
        .root
        .as_ref()
        .is_some_and(|id| !packages.contains_key(id.as_str()))
    {
        return Err("unknown resolve root".into());
    }
    let nodes: BTreeMap<_, _> = metadata
        .resolve
        .nodes
        .iter()
        .map(|n| (n.id.as_str(), n))
        .collect();
    if nodes.len() != metadata.resolve.nodes.len()
        || nodes.keys().copied().collect::<BTreeSet<_>>() != packages.keys().copied().collect()
    {
        return Err("missing/duplicate/unknown resolve node".into());
    }
    let mut production: BTreeMap<&str, BTreeSet<&str>> =
        packages.keys().map(|id| (*id, BTreeSet::new())).collect();
    let mut native_declarations: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut uninspectable: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut internal_edges = BTreeSet::new();
    for (id, p) in &packages {
        let node = nodes[id];
        if node.features.iter().collect::<BTreeSet<_>>().len() != node.features.len() {
            return Err("duplicate resolved feature".into());
        }
        if node
            .dependencies
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            != node.deps.iter().map(|e| e.pkg.as_str()).collect()
        {
            return Err(format!("{}: inconsistent resolve edges", p.name));
        }
        if node.dependencies.iter().collect::<BTreeSet<_>>().len() != node.dependencies.len() {
            return Err(format!("{}: duplicate dependency identity", p.name));
        }
        let mut edge_keys = BTreeSet::new();
        for edge in &node.deps {
            let target = packages
                .get(edge.pkg.as_str())
                .ok_or("unknown edge package")?;
            if edge.dep_kinds.is_empty() {
                return Err("missing dependency kinds".into());
            }
            for dk in &edge.dep_kinds {
                let k = kind(&dk.kind)?;
                if !edge_keys.insert((&edge.name, &edge.pkg, k, &dk.target)) {
                    return Err(format!("{}: duplicate resolved edge", p.name));
                }
                let mut declarations = 0;
                for declaration in &p.dependencies {
                    if matches(declaration, edge, target, dk)? {
                        declarations += 1;
                    }
                }
                if declarations != 1 {
                    return Err(format!(
                        "{}: resolved edge has missing/ambiguous declaration",
                        p.name
                    ));
                }
                if k != "dev" {
                    production.get_mut(id).unwrap().insert(edge.pkg.as_str());
                }
                if local.contains_key(id) && local.contains_key(edge.pkg.as_str()) {
                    internal_edges.insert((*id, edge.pkg.as_str(), k));
                }
            }
        }
        for d in &p.dependencies {
            let k = kind(&d.kind)?;
            if k != "dev" && policy.native.contains(&d.name) {
                native_declarations.entry(id).or_default().insert(&d.name);
            }
            // Metadata declarations include inactive target/optional paths even if resolve omits them.
            if let Some(path) = &d.path {
                let manifest = path
                    .join("Cargo.toml")
                    .canonicalize()
                    .map_err(|e| e.to_string())?;
                let target = packages
                    .values()
                    .find(|candidate| {
                        candidate.manifest_path.canonicalize().ok().as_ref() == Some(&manifest)
                    })
                    .ok_or_else(|| format!("{}: unresolved path declaration {}", p.name, d.name))?;
                if !local.contains_key(id)
                    || !local.contains_key(target.id.as_str())
                    || target.name != d.name
                {
                    return Err(format!("external local path declaration {}", d.name));
                }
                internal_edges.insert((*id, target.id.as_str(), k));
                if k != "dev" {
                    production.get_mut(id).unwrap().insert(&target.id);
                }
            } else {
                let mut resolved = false;
                for edge in &node.deps {
                    for dk in &edge.dep_kinds {
                        resolved |= matches(d, edge, packages[edge.pkg.as_str()], dk)?;
                    }
                }
                if !resolved {
                    if local.contains_key(id) {
                        return Err(format!(
                            "{}: unresolved dependency declaration {} (optional={})",
                            p.name, d.name, d.optional
                        ));
                    }
                    if k != "dev" {
                        uninspectable.entry(id).or_default().push(&d.name);
                    }
                }
            }
        }
    }
    // Validate cycles throughout the production graph, including external-only
    // subgraphs; dev cycles (core tests -> conformance -> core) are legitimate.
    let mut indegree: BTreeMap<_, usize> = packages.keys().map(|id| (*id, 0)).collect();
    for targets in production.values() {
        for target in targets {
            *indegree.get_mut(target).unwrap() += 1;
        }
    }
    let mut ready: Vec<_> = indegree
        .iter()
        .filter_map(|(id, count)| (*count == 0).then_some(*id))
        .collect();
    let mut visited = 0;
    while let Some(id) = ready.pop() {
        visited += 1;
        for target in &production[id] {
            let count = indegree.get_mut(target).unwrap();
            *count -= 1;
            if *count == 0 {
                ready.push(*target);
            }
        }
    }
    if visited != packages.len() {
        return Err("production dependency cycle".into());
    }
    let mut support_pairs = BTreeSet::new();
    for exception in &policy.support {
        let from = local
            .iter()
            .find(|(id, _)| packages[**id].name == exception.from);
        let to = local
            .iter()
            .find(|(id, _)| packages[**id].name == exception.to);
        match (from, to) {
            (Some(_), Some((_, class)))
                if policy.core.contains(&class.role)
                    && !exception.reason.trim().is_empty()
                    && support_pairs.insert((&exception.from, &exception.to)) => {}
            _ => return Err("invalid narrow support exception".into()),
        }
    }
    for (from, to, k) in internal_edges {
        let a = &local[from].role;
        let b = &local[to].role;
        // A dev declaration is test-only, not a production import. Build dependencies are production.
        let test_only = k == "dev" && b == "conformance";
        let exception = policy
            .support
            .iter()
            .any(|s| s.from == packages[from].name && s.to == packages[to].name);
        if !test_only && !policy.roles[a].contains(b) && !exception {
            return Err(format!(
                "forbidden {k} edge {} ({a}) -> {} ({b})",
                packages[from].name, packages[to].name
            ));
        }
    }
    for (start, class) in &local {
        let mut seen = BTreeSet::new();
        let mut pending: Vec<_> = production[start].iter().copied().collect();
        while let Some(id) = pending.pop() {
            if !seen.insert(id) {
                continue;
            }
            if !policy.nonproduction.contains(&class.role) {
                if let Some(other) = local.get(id)
                    && (policy.nonproduction.contains(&other.role)
                        || (class.role != "composition"
                            && (policy.components.contains(&other.role)
                                || other.role == "composition")))
                {
                    return Err(format!(
                        "forbidden production closure {} -> {}",
                        packages[start].name, packages[id].name
                    ));
                }
                if policy.core.contains(&class.role)
                    && (policy.native.contains(&packages[id].name)
                        || native_declarations.contains_key(id))
                {
                    return Err(format!(
                        "native dependency leaks into core {} via {}",
                        packages[start].name, packages[id].name
                    ));
                }
                if let Some(declarations) = uninspectable.get(id) {
                    return Err(format!(
                        "uninspectable production declaration: {} reaches {} -> {}; Cargo did not resolve this normal/build dependency (including inactive optional/target declarations)",
                        packages[start].name,
                        packages[id].name,
                        declarations.join(", ")
                    ));
                }
            }
            pending.extend(production[id].iter().copied());
        }
        if policy.core.contains(&class.role) && native_declarations.contains_key(start) {
            return Err(format!(
                "native dependency leaks into core {}",
                packages[start].name
            ));
        }
    }
    Ok(())
}
