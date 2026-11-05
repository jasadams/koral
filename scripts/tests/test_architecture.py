import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location('architecture', Path(__file__).parents[1]/'architecture.py')
ARCH = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ARCH)


class ArchitectureTests(unittest.TestCase):
    def fixture(self, edge='', role='checkpoint', policy_edge=True, types_edge='', workspace_deps=''):
        directory = tempfile.TemporaryDirectory(prefix='koral-architecture-')
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        workspace = '[workspace]\nmembers=["types","checkpoint"]\nresolver="2"\n'
        if workspace_deps:
            workspace += f'[workspace.dependencies]\n{workspace_deps}'
        (root/'Cargo.toml').write_text(workspace)
        for path, name in [('types', 'koral-types'), ('checkpoint', 'koral-checkpoint')]:
            folder = root/path
            (folder/'src').mkdir(parents=True)
            (folder/'src/lib.rs').write_text('')
            extra = edge if path == 'checkpoint' else types_edge
            (folder/'Cargo.toml').write_text(f'[package]\nname="{name}"\nversion="0.1.0"\nedition="2024"\n' + extra)
        subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root, check=True, capture_output=True)
        policy = {'koral-types': {'role': 'types', 'allows': []}, 'koral-checkpoint': {'role': role, 'allows': ['koral-types'] if policy_edge else []}}
        return root, policy

    def test_valid_offline_workspace(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n')
        ARCH.check(root, policy)

    def test_forbidden_direct_edge(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', policy_edge=False)
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_alias_is_not_a_bypass(self):
        root, policy = self.fixture('[dependencies]\nhidden={package="koral-types",path="../types"}\n')
        with self.assertRaisesRegex(ValueError, 'alias'):
            ARCH.check(root, policy)

    def test_target_optional_build_edge_is_checked(self):
        root, policy = self.fixture('[target.\'cfg(unix)\'.build-dependencies]\nkoral-types={path="../types",optional=true}\n', policy_edge=False)
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_conformance_cannot_have_production_dependencies(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='conformance')
        with self.assertRaisesRegex(ValueError, 'test-only'):
            ARCH.check(root, policy)

    def test_self_test_utils_edge_is_allowed_only_as_a_dev_dependency(self):
        features = '[features]\ntest-utils=[]\n'
        root, policy = self.fixture(features + '[dev-dependencies]\nkoral-checkpoint={path=".",features=["test-utils"]}\n')
        ARCH.check(root, policy)
        root, policy = self.fixture(
            features + '[dev-dependencies]\nkoral-checkpoint={workspace=true,features=["test-utils"]}\n',
            workspace_deps='koral-checkpoint={path="checkpoint"}\n',
        )
        ARCH.check(root, policy)
        root, policy = self.fixture(
            '[features]\ntest-utils=[]\nother=[]\n[dependencies]\nkoral-types={workspace=true,features=["other"]}\n',
            workspace_deps='koral-types={path="types",features=["test-utils"]}\n',
            types_edge='[features]\ntest-utils=[]\nother=[]\n',
        )
        with self.assertRaisesRegex(ValueError, 'outside dev-dependencies'):
            ARCH.check(root, policy)
        root, policy = self.fixture(features + '[dev-dependencies]\nkoral-checkpoint={path="."}\n')
        with self.assertRaisesRegex(ValueError, 'test-only'):
            ARCH.check(root, policy)

    def test_test_utils_cannot_be_default_or_reach_production(self):
        root, policy = self.fixture('[features]\ntest-utils=[]\ndefault=["test-utils"]\n')
        with self.assertRaisesRegex(ValueError, 'default feature'):
            ARCH.check(root, policy)
        root, policy = self.fixture('[features]\ntest-utils=[]\ndefault=["dev"]\ndev=["test-utils"]\n')
        with self.assertRaisesRegex(ValueError, 'default feature'):
            ARCH.check(root, policy)
        root, policy = self.fixture('[features]\ntest-utils=[]\n[dependencies]\nkoral-types={path="../types",features=["test-utils"]}\n', types_edge='[features]\ntest-utils=[]\n')
        with self.assertRaisesRegex(ValueError, 'outside dev-dependencies'):
            ARCH.check(root, policy)
        root, policy = self.fixture('[features]\ntest-utils=[]\n')
        result = subprocess.run(['cargo', 'metadata', '--locked', '--offline', '--format-version', '1', '--all-features'], cwd=root, check=True, capture_output=True, text=True)
        graph = json.loads(result.stdout)
        checkpoint = next(p['id'] for p in graph['packages'] if p['name'] == 'koral-checkpoint')
        next(n for n in graph['resolve']['nodes'] if n['id'] == checkpoint)['deps'].append(
            {'name': 'koral_checkpoint', 'pkg': checkpoint, 'dep_kinds': [{'kind': None, 'target': None}]}
        )
        with self.assertRaisesRegex(ValueError, 'test-only'):
            ARCH.audit(root, policy, graph)

    def test_unknown_role_rejected(self):
        root, policy = self.fixture(role='fake-implementation')
        with self.assertRaisesRegex(ValueError, 'role'):
            ARCH.check(root, policy)

    def test_connector_base_is_classified_and_cannot_import_test_support(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='connector-base')
        ARCH.check(root, policy)
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)

    def test_public_contracts_cannot_import_connector_base(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', policy_edge=False)
        policy['koral-types']['role'] = 'connector-base'
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_runtime_is_classified_and_cannot_import_implementations_or_test_support(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='runtime')
        ARCH.check(root, policy)
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)
        policy['koral-types']['role'] = 'connector-base'
        policy['koral-checkpoint']['allows'] = []
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_core_cannot_import_test_support(self):
        root, policy = self.fixture('[dev-dependencies]\nkoral-types={path="../types"}\n')
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)

    def test_unclassified_path_dependency(self):
        root, policy = self.fixture()
        donor = root/'donor'
        (donor/'src').mkdir(parents=True)
        (donor/'src/lib.rs').write_text('')
        (donor/'Cargo.toml').write_text('[package]\nname="donor"\nversion="0.1.0"\n')
        with (root/'checkpoint/Cargo.toml').open('a') as f:
            f.write('[dependencies]\ndonor={path="../donor"}\n')
        subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root, check=True, capture_output=True)
        with self.assertRaises(ValueError):
            ARCH.check(root, policy)

    def test_donor_path_escape(self):
        root, policy = self.fixture()
        donor_dir = tempfile.TemporaryDirectory(prefix='koral-external-donor-')
        self.addCleanup(donor_dir.cleanup)
        donor = Path(donor_dir.name)
        (donor/'src').mkdir()
        (donor/'src/lib.rs').write_text('')
        (donor/'Cargo.toml').write_text('[package]\nname="donor"\nversion="0.1.0"\n[workspace]\n')
        with (root/'checkpoint/Cargo.toml').open('a') as f:
            f.write(f'[dependencies]\ndonor={{path="{donor}"}}\n')
        subprocess.run(['cargo', 'generate-lockfile', '--offline'], cwd=root, check=True, capture_output=True)
        with self.assertRaisesRegex(ValueError, 'path dependency'):
            ARCH.check(root, policy)

    def test_resolved_transitive_native_is_not_hidden_by_allowed_parent(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n')
        result = subprocess.run(['cargo', 'metadata', '--locked', '--offline', '--format-version', '1', '--all-features'], cwd=root, check=True, capture_output=True, text=True)
        graph = json.loads(result.stdout)
        # Inject a resolved transitive regression into an otherwise real offline
        # fixture graph; no actual native dependency is downloaded or compiled.
        core = next(p['id'] for p in graph['packages'] if p['name'] == 'koral-types')
        policy['koral-types']['external'] = ['sha2']
        for name in ('sha2', 'rdkafka-sys'):
            graph['packages'].append({'id': name, 'name': name, 'version': '1.0.0', 'source': 'registry+fixture'})
        edge = lambda name: {'name': name.replace('-', '_'), 'pkg': name, 'dep_kinds': [{'kind': None, 'target': None}]}
        next(n for n in graph['resolve']['nodes'] if n['id'] == core)['deps'].append(edge('sha2'))
        graph['resolve']['nodes'].extend([{'id': 'sha2', 'deps': [edge('rdkafka-sys')]}, {'id': 'rdkafka-sys', 'deps': []}])
        with self.assertRaisesRegex(ValueError, 'native/connector/UI'):
            ARCH.audit(root, policy, graph)
