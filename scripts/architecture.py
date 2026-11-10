#!/usr/bin/env python3
"""Audit local declarations and the actual locked all-feature Cargo graph, offline.

No external feature powerset/SBOM crawler and no fixture compilation.
"""
import json
from pathlib import Path
import subprocess
import sys
import tomllib

ROLES = {'types', 'checkpoint', 'connector-api', 'connector-base', 'connector', 'format', 'runtime', 'operator', 'conformance', 'table-factory', 'plan', 'sql', 'composition'}
FORBIDDEN = ('rocksdb', 'rdkafka', 'kafka', 'librocksdb', 'gtk', 'webkit')


def audit(root, policy, metadata):
    root = Path(root).resolve()
    packages = {p['id']: p for p in metadata['packages']}
    members = {packages[i]['name']: packages[i] for i in metadata['workspace_members']}
    if set(members) != set(policy):
        raise ValueError('workspace packages must match classified policy')
    if any(p['name'] in members and p['id'] != members[p['name']]['id'] for p in packages.values()):
        raise ValueError('duplicate registry/local contract identity')
    for name, spec in policy.items():
        if spec['role'] not in ROLES or any(n not in policy for n in [*spec['allows'], *spec.get('dev_allows', [])]):
            raise ValueError('unknown role or allowed package')
        native = spec.get('native', [])
        if not isinstance(native, list) or any(not isinstance(item, str) for item in native):
            raise ValueError('native waiver must list exact package names')
        if native and spec['role'] not in ('connector', 'conformance', 'composition'):
            raise ValueError('only a connector, its conformance tests or the composition root may waive native packages')
        package = members[name]
        manifest = Path(package['manifest_path']).resolve()
        if not manifest.is_relative_to(root):
            raise ValueError('workspace path escapes repository')
        doc = tomllib.loads(manifest.read_text())
        features = doc.get('features', {})
        pending_features = list(features.get('default', []))
        seen_features = set()
        while pending_features:
            feature = pending_features.pop()
            if feature == 'test-utils' or feature.endswith('/test-utils'):
                raise ValueError('test support cannot be a default feature')
            if feature in seen_features:
                continue
            seen_features.add(feature)
            pending_features.extend(features.get(feature, []))
        tables = [doc]
        tables.extend(doc.get('target', {}).values())
        for table in tables:
            for kind in ('dependencies', 'build-dependencies', 'dev-dependencies'):
                for alias, dep in table.get(kind, {}).items():
                    dep = dep if isinstance(dep, dict) else {'version': dep}
                    if dep.get('workspace'):
                        shared = tomllib.loads((root/'Cargo.toml').read_text())['workspace']['dependencies'][alias]
                        shared = shared if isinstance(shared, dict) else {'version': shared}
                        # Cargo unions feature lists and ORs `optional` between the
                        # workspace entry and the member's activation.
                        member_features = dep.get('features', [])
                        member_optional = dep.get('optional', False)
                        dep = {
                            **shared,
                            **{k: v for k, v in dep.items() if k not in ('workspace', 'features', 'optional')},
                        }
                        features = list(dict.fromkeys([*shared.get('features', []), *member_features]))
                        if features:
                            dep['features'] = features
                        if shared.get('optional') or member_optional:
                            dep['optional'] = True
                        base = root
                    else:
                        base = manifest.parent
                    actual = dep.get('package', alias)
                    if kind != 'dev-dependencies' and 'test-utils' in dep.get('features', []):
                        raise ValueError('test support feature outside dev-dependencies')
                    if actual in policy:
                        if 'path' not in dep:
                            raise ValueError('local contract must use its classified workspace path')
                        if actual == name:
                            # A crate may enable its own `test-utils` feature for its
                            # unit and integration tests, never for production.
                            if kind != 'dev-dependencies' or alias != actual or not dep.get('features'):
                                raise ValueError('self dependency must be a test-only feature activation')
                        elif alias != actual or (actual not in spec['allows'] and not (kind == 'dev-dependencies' and actual in spec.get('dev_allows', []))):
                            raise ValueError('forbidden local alias/direct edge')
                        if spec['role'] == 'conformance' and kind != 'dev-dependencies':
                            raise ValueError('conformance implementation dependencies must be test-only')
                    if 'path' in dep:
                        target = (base/dep['path']).resolve()/'Cargo.toml'
                        if actual not in members or target != Path(members[actual]['manifest_path']).resolve():
                            raise ValueError('unclassified/donor path dependency')
                    elif actual not in policy:
                        allowed = spec.get('external', [])
                        if kind == 'dev-dependencies':
                            allowed = [*allowed, *spec.get('dev_external', [])]
                        if alias != actual or actual not in allowed:
                            raise ValueError('unreviewed direct external dependency')
                        if not dep.get('version', '').startswith('='):
                            raise ValueError('direct external dependency must be exactly pinned')
        for target in package['targets']:
            if any(t in ('proc-macro', 'custom-build') for t in target['kind']):
                raise ValueError('contract package cannot run a build script/proc macro')
    nodes = {n['id']: n for n in metadata['resolve']['nodes']}
    for name, package in members.items():
        spec = policy[name]
        native = spec.get('native', [])
        for edge in nodes[package['id']]['deps']:
            target = packages[edge['pkg']]
            if target['name'] in members:
                if target['name'] == name:
                    if any(k['kind'] != 'dev' for k in edge['dep_kinds']):
                        raise ValueError('self dependency must be test-only')
                else:
                    allowed_local = spec['allows']
                    # `dev_allows` names local crates a package may use only from its tests.
                    if edge['dep_kinds'] and all(k['kind'] == 'dev' for k in edge['dep_kinds']):
                        allowed_local = [*allowed_local, *spec.get('dev_allows', [])]
                    if target['name'] not in allowed_local or edge['name'] != target['name'].replace('-', '_'):
                        raise ValueError('forbidden resolved local edge/alias')
                if spec['role'] == 'conformance' and any(k['kind'] != 'dev' for k in edge['dep_kinds']):
                    raise ValueError('conformance has production dependency')
            else:
                allowed = spec.get('external', [])
                if edge['dep_kinds'] and all(k['kind'] == 'dev' for k in edge['dep_kinds']):
                    allowed = [*allowed, *spec.get('dev_external', [])]
                if target['name'] not in allowed:
                    raise ValueError('unreviewed resolved direct external dependency')
        # The shipped all-feature graph, including selected build/dev/target edges.
        pending = [package['id']]
        seen = set()
        while pending:
            ident = pending.pop()
            if ident in seen:
                continue
            seen.add(ident)
            target = packages[ident]
            # `native` names exact packages a connector (the conformance tests of it, or the composition root that links it) may have
            # in its closure; every other forbidden package is still rejected.
            if any(part in target['name'].lower() for part in FORBIDDEN) and target['name'] not in native:
                raise ValueError('native/connector/UI dependency in contract closure')
            if target['source'] is None and target['name'] not in members:
                raise ValueError('external path package in dependency closure')
            if spec['role'] != 'conformance' and target['name'] in policy and policy[target['name']]['role'] == 'conformance':
                raise ValueError('test support leaks into core')
            pending.extend(e['pkg'] for e in nodes[ident]['deps'])
    arrow = {p['version'] for p in packages.values() if p['name'] in ('arrow-array', 'arrow-schema', 'arrow-data', 'arrow-buffer')}
    if arrow and arrow != {'55.2.0'}:
        raise ValueError('duplicate or incompatible Arrow type universe')


def check(root, policy):
    result = subprocess.run(['cargo', 'metadata', '--format-version', '1', '--locked', '--offline', '--all-features'], cwd=root, check=True, capture_output=True, text=True)
    audit(root, policy, json.loads(result.stdout))


if __name__ == '__main__':
    directory = Path(__file__).resolve().parents[1]
    try:
        check(directory, json.loads((directory/'scripts/architecture-policy.json').read_text()))
    except (ValueError, subprocess.CalledProcessError) as error:
        print(f'architecture: FAIL: {error}', file=sys.stderr)
        sys.exit(1)
    print('architecture: classified packages; declarations and resolved closures PASS')
