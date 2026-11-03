#!/usr/bin/env python3
"""Audit local declarations and the actual locked all-feature Cargo graph, offline.

No external feature powerset/SBOM crawler and no fixture compilation.
"""
import json
from pathlib import Path
import subprocess
import sys
import tomllib

ROLES = {'types', 'checkpoint', 'operator-api', 'connector-api', 'connector-base', 'runtime', 'conformance'}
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
        if spec['role'] not in ROLES or any(n not in policy for n in spec['allows']):
            raise ValueError('unknown role or allowed package')
        package = members[name]
        manifest = Path(package['manifest_path']).resolve()
        if not manifest.is_relative_to(root):
            raise ValueError('workspace path escapes repository')
        doc = tomllib.loads(manifest.read_text())
        tables = [doc]
        tables.extend(doc.get('target', {}).values())
        for table in tables:
            for kind in ('dependencies', 'build-dependencies', 'dev-dependencies'):
                for alias, dep in table.get(kind, {}).items():
                    dep = dep if isinstance(dep, dict) else {'version': dep}
                    if dep.get('workspace'):
                        dep = tomllib.loads((root/'Cargo.toml').read_text())['workspace']['dependencies'][alias]
                        dep = dep if isinstance(dep, dict) else {'version': dep}
                        base = root
                    else:
                        base = manifest.parent
                    actual = dep.get('package', alias)
                    if actual in policy:
                        if 'path' not in dep:
                            raise ValueError('local contract must use its classified workspace path')
                        if alias != actual or actual not in spec['allows']:
                            raise ValueError('forbidden local alias/direct edge')
                        if spec['role'] == 'conformance' and kind != 'dev-dependencies':
                            raise ValueError('conformance implementation dependencies must be test-only')
                    if 'path' in dep:
                        target = (base/dep['path']).resolve()/'Cargo.toml'
                        if actual not in members or target != Path(members[actual]['manifest_path']).resolve():
                            raise ValueError('unclassified/donor path dependency')
                    elif actual not in policy:
                        if alias != actual or actual not in spec.get('external', []):
                            raise ValueError('unreviewed direct external dependency')
                        if not dep.get('version', '').startswith('='):
                            raise ValueError('direct external dependency must be exactly pinned')
        for target in package['targets']:
            if any(t in ('proc-macro', 'custom-build') for t in target['kind']):
                raise ValueError('contract package cannot run a build script/proc macro')
    nodes = {n['id']: n for n in metadata['resolve']['nodes']}
    for name, package in members.items():
        spec = policy[name]
        for edge in nodes[package['id']]['deps']:
            target = packages[edge['pkg']]
            if target['name'] in members:
                if target['name'] not in spec['allows'] or edge['name'] != target['name'].replace('-', '_'):
                    raise ValueError('forbidden resolved local edge/alias')
                if spec['role'] == 'conformance' and any(k['kind'] != 'dev' for k in edge['dep_kinds']):
                    raise ValueError('conformance has production dependency')
            elif target['name'] not in spec.get('external', []):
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
            if any(part in target['name'].lower() for part in FORBIDDEN):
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
