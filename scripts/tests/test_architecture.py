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

    def test_table_factory_is_classified_and_cannot_import_test_support(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='table-factory')
        ARCH.check(root, policy)
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)

    def test_connector_is_classified_and_cannot_import_test_support(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='connector')
        ARCH.check(root, policy)
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)

    def test_connector_dev_dependency_edges_follow_the_allow_list(self):
        edge = '[dev-dependencies]\nkoral-types={path="../types"}\n'
        root, policy = self.fixture(edge, role='connector')
        ARCH.check(root, policy)
        root, policy = self.fixture(edge, role='connector', policy_edge=False)
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_core_cannot_import_test_support(self):
        root, policy = self.fixture('[dev-dependencies]\nkoral-types={path="../types"}\n')
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)

    def test_dev_external_allows_an_unreviewed_dev_only_dependency(self):
        root, policy = self.fixture('[dev-dependencies]\ncfg-if="=1.0.5"\n')
        policy['koral-checkpoint']['dev_external'] = ['cfg-if']
        ARCH.check(root, policy)

    def test_dev_external_does_not_cover_a_production_dependency(self):
        root, policy = self.fixture('[dependencies]\ncfg-if="=1.0.5"\n')
        policy['koral-checkpoint']['dev_external'] = ['cfg-if']
        with self.assertRaisesRegex(ValueError, 'unreviewed'):
            ARCH.check(root, policy)

    def _metadata_with_edge_kind(self, manifest_edge, forced_dep_kind):
        """Builds a real, offline-resolved graph for a `koral-checkpoint` ->
        `cfg-if` edge declared as `manifest_edge` in Cargo.toml, then forces
        the *resolved* edge's `dep_kinds` to `forced_dep_kind`, decoupling
        the declared (Cargo.toml) layer from the resolved (cargo metadata)
        layer so each can be tested on its own."""
        root, policy = self.fixture(manifest_edge)
        result = subprocess.run(['cargo', 'metadata', '--locked', '--offline', '--format-version', '1', '--all-features'], cwd=root, check=True, capture_output=True, text=True)
        graph = json.loads(result.stdout)
        checkpoint = next(p['id'] for p in graph['packages'] if p['name'] == 'koral-checkpoint')
        node = next(n for n in graph['resolve']['nodes'] if n['id'] == checkpoint)
        edge = next(e for e in node['deps'] if e['name'] == 'cfg_if')
        edge['dep_kinds'] = forced_dep_kind
        return root, policy, graph

    def test_dev_external_resolved_layer_rejects_on_its_own(self):
        # Declared as a dev-dependency (the declared layer would allow it via
        # dev_external), but the resolved edge is forced to look production;
        # only the resolved layer can catch this.
        root, policy, graph = self._metadata_with_edge_kind(
            '[dev-dependencies]\ncfg-if="=1.0.5"\n', [{'kind': None, 'target': None}])
        policy['koral-checkpoint']['dev_external'] = ['cfg-if']
        with self.assertRaisesRegex(ValueError, 'unreviewed resolved direct external dependency'):
            ARCH.audit(root, policy, graph)

    def test_dev_external_declared_layer_rejects_on_its_own(self):
        # Declared as a production dependency (the resolved layer, forced
        # dev-only below, would allow it via dev_external); only the
        # declared Cargo.toml layer can catch this.
        root, policy, graph = self._metadata_with_edge_kind(
            '[dependencies]\ncfg-if="=1.0.5"\n', [{'kind': 'dev', 'target': None}])
        policy['koral-checkpoint']['dev_external'] = ['cfg-if']
        with self.assertRaisesRegex(ValueError, '^unreviewed direct external dependency$'):
            ARCH.audit(root, policy, graph)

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
