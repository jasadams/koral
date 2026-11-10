import importlib.util
import json
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location('architecture', Path(__file__).parents[1]/'architecture.py')
ARCH = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ARCH)


class FixtureCase(unittest.TestCase):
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


class ArchitectureTests(FixtureCase):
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

    def test_plan_is_classified_and_cannot_import_test_support(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='plan')
        ARCH.check(root, policy)
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)

    def test_plan_edges_follow_the_allow_list(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='plan', policy_edge=False)
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_plan_policy_allows_only_contracts(self):
        policy = json.loads((Path(__file__).resolve().parents[1] / 'architecture-policy.json').read_text())
        self.assertEqual(policy['koral-plan']['role'], 'plan')
        self.assertEqual(sorted(policy['koral-plan']['allows']), ['koral-connector-api', 'koral-table-factory', 'koral-types'])
        self.assertEqual(policy['koral-plan']['external'], ['arrow-schema'])

    def test_runtime_depends_on_contracts_only_and_never_on_the_planner(self):
        policy = json.loads((Path(__file__).resolve().parents[1] / 'architecture-policy.json').read_text())
        self.assertEqual(policy['koral-runtime']['role'], 'runtime')
        self.assertEqual(sorted(policy['koral-runtime']['allows']), ['koral-connector-api', 'koral-types'])
        # The typed plan stays below the executable graph: the runtime never sees the plan.
        self.assertNotIn('koral-runtime', policy['koral-plan']['allows'])

    def test_runtime_uses_arrow_only_from_its_tests(self):
        policy = json.loads((Path(__file__).resolve().parents[1] / 'architecture-policy.json').read_text())
        spec = policy['koral-runtime']
        self.assertNotIn('arrow-array', spec['external'])
        self.assertNotIn('arrow-schema', spec['external'])
        self.assertEqual(sorted(spec['dev_external']), ['arrow-array', 'arrow-schema', 'tempfile'])

    def test_table_runtime_is_an_operator_family_over_the_plan_and_the_runtime_only(self):
        policy = json.loads((Path(__file__).resolve().parents[1] / 'architecture-policy.json').read_text())
        spec = policy['koral-table-runtime']
        self.assertEqual(spec['role'], 'operator')
        self.assertIn('operator', ARCH.ROLES)
        self.assertEqual(sorted(spec['allows']), ['koral-connector-api', 'koral-plan', 'koral-runtime', 'koral-types'])
        self.assertEqual(sorted(spec['external']), ['arrow-array', 'arrow-schema'])
        # It evaluates the plan's expressions on the runtime's operator contract: no SQL front end,
        # no connector and no state backend.
        for forbidden in ('koral-sql', 'koral-table-factory', 'koral-connector-kafka', 'koral-connector-files', 'koral-format-csv'):
            self.assertNotIn(forbidden, spec['allows'])
        self.assertNotIn('native', spec)

    def test_format_has_its_own_role_and_no_native_waiver(self):
        policy = json.loads((Path(__file__).resolve().parents[1] / 'architecture-policy.json').read_text())
        spec = policy['koral-format-csv']
        self.assertEqual(spec['role'], 'format')
        self.assertIn('format', ARCH.ROLES)
        self.assertEqual(sorted(spec['allows']), ['koral-connector-api', 'koral-connector-files', 'koral-table-factory', 'koral-types'])
        self.assertNotIn('native', spec)

    def test_sql_is_classified_and_cannot_import_test_support(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='sql')
        ARCH.check(root, policy)
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)

    def test_sql_edges_follow_the_allow_list(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='sql', policy_edge=False)
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_sql_policy_links_the_runtime_for_translation_and_no_connector_and_pins_one_parser(self):
        policy = json.loads((Path(__file__).resolve().parents[1] / 'architecture-policy.json').read_text())
        self.assertEqual(policy['koral-sql']['role'], 'sql')
        self.assertEqual(sorted(policy['koral-sql']['allows']), ['koral-connector-api', 'koral-plan', 'koral-runtime', 'koral-table-factory', 'koral-types'])
        self.assertEqual(sorted(policy['koral-sql']['external']), ['arrow-schema', 'sqlparser'])
        # The translation into the runtime's executable graph is the one edge that was added.
        for forbidden in ('koral-connector-files', 'koral-connector-kafka', 'koral-format-csv', 'koral-connector-base'):
            self.assertNotIn(forbidden, policy['koral-sql']['allows'])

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


class NativeAllowanceTests(FixtureCase):
    """The Kafka connector's native allowance: two packages, three exact package names."""

    NATIVE = ['koral-connector-kafka', 'rdkafka', 'rdkafka-sys']

    def graph_with_native_chain(self, fixture, chain=('rdkafka', 'rdkafka-sys'), extra_native=()):
        root, policy = fixture
        result = subprocess.run(['cargo', 'metadata', '--locked', '--offline', '--format-version', '1', '--all-features'], cwd=root, check=True, capture_output=True, text=True)
        graph = json.loads(result.stdout)
        owner = next(p['id'] for p in graph['packages'] if p['name'] == 'koral-checkpoint')
        edge = lambda name: {'name': name.replace('-', '_'), 'pkg': name, 'dep_kinds': [{'kind': None, 'target': None}]}
        previous = owner
        for name in (*chain, *extra_native):
            graph['packages'].append({'id': name, 'name': name, 'version': '1.0.0', 'source': 'registry+fixture'})
            node = next((n for n in graph['resolve']['nodes'] if n['id'] == previous), None)
            if node is None:
                node = {'id': previous, 'deps': []}
                graph['resolve']['nodes'].append(node)
            node['deps'].append(edge(name))
            previous = name
        graph['resolve']['nodes'].append({'id': previous, 'deps': []})
        return root, policy, graph

    def test_the_named_native_chain_passes_for_the_package_that_waives_it(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture())
        policy['koral-checkpoint']['role'] = 'connector'
        policy['koral-checkpoint']['external'] = ['rdkafka']
        policy['koral-checkpoint']['native'] = ['rdkafka', 'rdkafka-sys']
        ARCH.audit(root, policy, graph)

    def test_the_composition_root_may_waive_the_chain_it_links(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture())
        policy['koral-checkpoint']['role'] = 'composition'
        policy['koral-checkpoint']['external'] = ['rdkafka']
        policy['koral-checkpoint']['native'] = ['rdkafka', 'rdkafka-sys']
        ARCH.audit(root, policy, graph)

    def test_the_composition_root_without_the_waiver_fails(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture())
        policy['koral-checkpoint']['role'] = 'composition'
        policy['koral-checkpoint']['external'] = ['rdkafka']
        with self.assertRaisesRegex(ValueError, 'native/connector/UI'):
            ARCH.audit(root, policy, graph)

    def test_another_package_taking_the_native_crate_still_fails(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture())
        policy['koral-checkpoint']['role'] = 'connector'
        policy['koral-checkpoint']['external'] = ['rdkafka']
        with self.assertRaisesRegex(ValueError, 'native/connector/UI'):
            ARCH.audit(root, policy, graph)

    def test_the_waiver_covers_only_the_names_it_lists(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture(), extra_native=('librocksdb-sys',))
        policy['koral-checkpoint']['role'] = 'connector'
        policy['koral-checkpoint']['external'] = ['rdkafka']
        policy['koral-checkpoint']['native'] = ['rdkafka', 'rdkafka-sys']
        with self.assertRaisesRegex(ValueError, 'native/connector/UI'):
            ARCH.audit(root, policy, graph)

    def test_a_similarly_named_package_is_not_covered(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture(), chain=('rdkafka', 'rdkafka-sys2'))
        policy['koral-checkpoint']['role'] = 'connector'
        policy['koral-checkpoint']['external'] = ['rdkafka']
        policy['koral-checkpoint']['native'] = ['rdkafka', 'rdkafka-sys']
        with self.assertRaisesRegex(ValueError, 'native/connector/UI'):
            ARCH.audit(root, policy, graph)

    def test_only_a_connector_its_conformance_tests_or_the_composition_root_may_waive(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture())
        policy['koral-checkpoint']['role'] = 'runtime'
        policy['koral-checkpoint']['external'] = ['rdkafka']
        policy['koral-checkpoint']['native'] = ['rdkafka', 'rdkafka-sys']
        with self.assertRaisesRegex(ValueError, 'may waive'):
            ARCH.audit(root, policy, graph)

    def test_a_format_role_cannot_waive_native_packages(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture())
        policy['koral-checkpoint']['role'] = 'format'
        policy['koral-checkpoint']['external'] = ['rdkafka']
        policy['koral-checkpoint']['native'] = ['rdkafka', 'rdkafka-sys']
        with self.assertRaisesRegex(ValueError, 'may waive'):
            ARCH.audit(root, policy, graph)

    def test_the_waiver_must_list_exact_names(self):
        root, policy, graph = self.graph_with_native_chain(self.fixture())
        policy['koral-checkpoint']['role'] = 'connector'
        policy['koral-checkpoint']['native'] = 'rdkafka'
        with self.assertRaisesRegex(ValueError, 'exact package names'):
            ARCH.audit(root, policy, graph)

    def test_the_repository_policy_waives_exactly_three_packages_for_exactly_three_names(self):
        policy = json.loads((Path(__file__).parents[1]/'architecture-policy.json').read_text())
        waivers = {name: spec['native'] for name, spec in policy.items() if spec.get('native')}
        # the connector, its conformance tests and the composition root that links it
        self.assertEqual(set(waivers), {'koral-connector-kafka', 'koral-connector-conformance', 'koral'})
        for names in waivers.values():
            self.assertEqual(sorted(names), self.NATIVE)

    def test_the_kafka_connector_cannot_import_the_runtime_or_anything_but_the_connector_contracts_the_types_and_the_table_factory(self):
        policy = json.loads((Path(__file__).parents[1]/'architecture-policy.json').read_text())
        kafka = policy['koral-connector-kafka']
        self.assertEqual(kafka['role'], 'connector')
        self.assertEqual(sorted(kafka['allows']), ['koral-connector-api', 'koral-connector-base', 'koral-table-factory', 'koral-types'])
        self.assertEqual(sorted(kafka['external']), ['arrow-array', 'arrow-schema', 'rdkafka', 'tokio'])
        self.assertNotIn('koral-runtime', kafka['allows'])

    def test_the_kafka_connector_takes_the_csv_format_only_as_a_dev_dependency(self):
        policy = json.loads((Path(__file__).parents[1]/'architecture-policy.json').read_text())
        kafka = policy['koral-connector-kafka']
        self.assertEqual(kafka['dev_allows'], ['koral-format-csv'])
        self.assertNotIn('koral-format-csv', kafka['allows'])

    def test_dev_allows_admits_a_local_dev_dependency_only(self):
        edge = '[dev-dependencies]\nkoral-types={path="../types"}\n'
        root, policy = self.fixture(edge, role='connector', policy_edge=False)
        policy['koral-checkpoint']['dev_allows'] = ['koral-types']
        ARCH.check(root, policy)

    def test_dev_allows_does_not_cover_a_normal_dependency(self):
        edge = '[dependencies]\nkoral-types={path="../types"}\n'
        root, policy = self.fixture(edge, role='connector', policy_edge=False)
        policy['koral-checkpoint']['dev_allows'] = ['koral-types']
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_dev_allows_does_not_cover_a_resolved_normal_edge(self):
        # Declared as a dev-dependency (the declared layer admits it through dev_allows),
        # but the resolved edge is forced to look like a normal one; only the resolved
        # layer can catch this.
        edge = '[dev-dependencies]\nkoral-types={path="../types"}\n'
        root, policy = self.fixture(edge, role='connector', policy_edge=False)
        policy['koral-checkpoint']['dev_allows'] = ['koral-types']
        result = subprocess.run(['cargo', 'metadata', '--locked', '--offline', '--format-version', '1', '--all-features'], cwd=root, check=True, capture_output=True, text=True)
        graph = json.loads(result.stdout)
        checkpoint = next(p['id'] for p in graph['packages'] if p['name'] == 'koral-checkpoint')
        node = next(n for n in graph['resolve']['nodes'] if n['id'] == checkpoint)
        next(e for e in node['deps'] if e['name'] == 'koral_types')['dep_kinds'] = [{'kind': None, 'target': None}]
        with self.assertRaisesRegex(ValueError, 'forbidden resolved local edge/alias'):
            ARCH.audit(root, policy, graph)

    def test_dev_allows_must_name_a_classified_package(self):
        edge = '[dev-dependencies]\nkoral-types={path="../types"}\n'
        root, policy = self.fixture(edge, role='connector', policy_edge=False)
        policy['koral-checkpoint']['dev_allows'] = ['koral-types', 'koral-missing']
        with self.assertRaisesRegex(ValueError, 'unknown role or allowed package'):
            ARCH.check(root, policy)

    def test_a_connector_importing_the_runtime_fails_the_edge_check(self):
        root, policy = self.fixture(edge='[dependencies]\nkoral-types={path="../types"}\n', role='connector', policy_edge=False)
        policy['koral-types']['role'] = 'runtime'
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_conformance_may_take_the_kafka_connector_only_as_a_dev_dependency(self):
        root, policy = self.fixture(edge='[dependencies]\nkoral-types={path="../types"}\n', role='conformance')
        with self.assertRaisesRegex(ValueError, 'test-only'):
            ARCH.check(root, policy)
        root, policy = self.fixture(edge='[dev-dependencies]\nkoral-types={path="../types"}\n', role='conformance')
        ARCH.check(root, policy)

    def test_composition_is_classified_and_cannot_import_test_support(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='composition')
        ARCH.check(root, policy)
        policy['koral-types']['role'] = 'conformance'
        with self.assertRaisesRegex(ValueError, 'test support'):
            ARCH.check(root, policy)

    def test_composition_edges_follow_the_allow_list(self):
        root, policy = self.fixture('[dependencies]\nkoral-types={path="../types"}\n', role='composition', policy_edge=False)
        with self.assertRaisesRegex(ValueError, 'direct edge'):
            ARCH.check(root, policy)

    def test_the_composition_root_links_the_core_and_exactly_the_kafka_and_csv_implementations(self):
        policy = json.loads((Path(__file__).parents[1]/'architecture-policy.json').read_text())
        root_spec = policy['koral']
        self.assertEqual(root_spec['role'], 'composition')
        self.assertEqual(
            sorted(root_spec['allows']),
            ['koral-connector-api', 'koral-connector-kafka', 'koral-format-csv', 'koral-plan', 'koral-runtime', 'koral-sql', 'koral-table-factory', 'koral-table-runtime', 'koral-types'],
        )
        self.assertEqual(root_spec['external'], ['arrow-array', 'signal-hook', 'tokio'])
        self.assertEqual(sorted(root_spec['native']), self.NATIVE)
        # No other implementation, no connector-side machinery and no test support.
        for forbidden in ('koral-connector-files', 'koral-connector-base', 'koral-connector-conformance'):
            self.assertNotIn(forbidden, root_spec['allows'])


class DocumentationPolicyTests(unittest.TestCase):
    """ARCHITECTURE.md's module table and the policy must name the same allowed edges."""

    ROOT = Path(__file__).resolve().parents[2]
    POLICY = json.loads((Path(__file__).resolve().parents[1] / 'architecture-policy.json').read_text())
    # Documented but not yet in the tree; the policy lists only packages that exist.
    PLANNED = {'koral-aggregate-api', 'koral-aggregate-execution', 'koral-local-query'}
    # Lists selected implementations, not a closed edge set.
    COMPOSITION = {'koral'}
    # Dev-only support: its row names the role, and it is not compared as a production edge set.
    TEST_SUPPORT = {'koral-connector-conformance'}

    def rows(self):
        text = (self.ROOT / 'ARCHITECTURE.md').read_text()
        section = text.split('## Responsibilities and dependency policy', 1)[1].split('\n## ', 1)[0]
        rows = {}
        for line in section.splitlines():
            if not line.startswith('|') or set(line) <= set('|- '):
                continue
            cells = [cell.strip() for cell in line.strip().strip('|').split('|')]
            if len(cells) != 3:
                continue
            names = re.findall(r'`(koral[-a-z]*)`', cells[0])
            if names:
                if names[0] in rows:
                    raise AssertionError(f'duplicate module row for {names[0]}')
                rows[names[0]] = cells[2]
        return rows

    @staticmethod
    def edges(cell):
        allowed = re.sub(r'\([^)]*\)', '', cell).split(';')[0].replace(' and ', ', ')
        tokens = [token.strip() for token in allowed.split(',') if token.strip() and token.strip().lower() != 'none']
        return {'koral-' + token for token in tokens}

    def test_every_package_has_a_row_and_every_row_names_a_package(self):
        rows = self.rows()
        self.assertEqual(set(self.POLICY) - self.COMPOSITION - set(rows), set())
        self.assertEqual(set(rows) - set(self.POLICY) - self.PLANNED, set())

    def test_a_planned_crate_is_retired_when_its_policy_entry_lands(self):
        self.assertEqual(self.PLANNED & set(self.POLICY), set())

    def test_module_table_names_the_policy_edges(self):
        rows = self.rows()
        for name in sorted(set(self.POLICY) - self.COMPOSITION - self.TEST_SUPPORT):
            documented = self.edges(rows[name])
            # A misspelt or unknown edge fails here instead of being dropped.
            self.assertEqual(documented - set(self.POLICY) - self.PLANNED, set(), name)
            self.assertEqual(documented & set(self.POLICY), set(self.POLICY[name]['allows']), name)

    def test_the_module_table_does_not_name_a_state_api_crate(self):
        for document in ('ARCHITECTURE.md', 'CONTRACTS.md'):
            self.assertFalse('koral-state-api' in (self.ROOT / document).read_text(), document)
        self.assertFalse('koral-state-api' in self.POLICY)
