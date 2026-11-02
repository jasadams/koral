"""Exercise the launcher in real Git worktrees without running any Rust build."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


class CheckLauncherTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix='koral-check-fixture-', dir='/tmp/opencode' if Path('/tmp/opencode').is_dir() else None)
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.main = self.root/'main checkout'
        self.linked = self.root/'linked checkout'
        self.bin = self.root/'bin'
        self.bin.mkdir()
        # A closed utility PATH guarantees the fallback case cannot discover a
        # real machine queue (or compiler) from an arbitrary host installation.
        for name in ('bash', 'dirname', 'env', 'flock', 'git', 'mkdir', 'python3'):
            executable = shutil.which(name)
            self.assertIsNotNone(executable, f'missing required host utility: {name}')
            (self.bin/name).symlink_to(executable)
        subprocess.run(['git', 'init', '--quiet', '--initial-branch=main', str(self.main)], check=True)
        (self.main/'scripts').mkdir()
        shutil.copy2(Path(__file__).parents[1]/'check', self.main/'scripts/check')
        (self.main/'Cargo.toml').write_text('[workspace]\nresolver="2"\n')
        (self.main/'rust-toolchain.toml').write_text('[toolchain]\nchannel="1.96.0"\n')
        subprocess.run(['git', 'add', '.'], cwd=self.main, check=True)
        subprocess.run(['git', '-c', 'core.hooksPath=/dev/null', '-c', 'user.name=Fixture',
                        '-c', 'user.email=fixture@example.invalid', '-c', 'commit.gpgsign=false',
                        'commit', '--quiet', '-m', 'fixture'], cwd=self.main, check=True)
        subprocess.run(['git', '-c', 'core.hooksPath=/dev/null', 'worktree', 'add', '--quiet',
                        '-b', 'linked', str(self.linked)], cwd=self.main, check=True)
        self.program('cargo', '''
print(json.dumps({'stage': 'cargo', 'target': os.environ['CARGO_TARGET_DIR'], 'args': sys.argv[1:]}), flush=True)
sys.exit(int(os.environ.get('FAKE_CARGO_EXIT', '0')))
''')
        self.program('rust-build', '''
outer_target = os.environ.get('CARGO_TARGET_DIR')
child_target = next((arg.split('=', 1)[1] for arg in sys.argv[1:] if arg.startswith('CARGO_TARGET_DIR=')), outer_target)
print(json.dumps({'stage': 'queue', 'target': child_target, 'outer_target': outer_target,
                  'guard_skip': os.environ.get('BUILD_QUEUE_SKIP_DISK_GUARD')}), flush=True)
# An unfixed launcher must never touch a real shared target from this fixture.
if child_target != os.environ['EXPECTED_TARGET']:
    sys.exit(0)
os.execvpe(sys.argv[1], sys.argv[1:], os.environ)
''')

    def program(self, name, body):
        path = self.bin/name
        path.write_text(f'#!{sys.executable}\nimport json, os, sys\n{body}')
        path.chmod(0o755)

    def launch(self, checkout, *, override=False, exit_code=0):
        expected = self.main/'target'
        env = dict(os.environ, PATH=str(self.bin), KORAL_CHECK_RESERVED='0',
                   EXPECTED_TARGET=str(expected), FAKE_CARGO_EXIT=str(exit_code),
                   CARGO_TARGET_DIR=str(self.root/'unrelated inherited target'),
                   XDG_CACHE_HOME=str(self.root/'cache'), TMPDIR=str(self.root/'tmp'))
        env.pop('BUILD_QUEUE_SKIP_DISK_GUARD', None)
        env.pop('KORAL_SHARED_TARGET', None)
        if override:
            env['KORAL_SHARED_TARGET'] = str(self.root/'override target')
        result = subprocess.run([str(checkout/'scripts/check'), '--version'], cwd=checkout,
                                env=env, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, exit_code, result.stderr)
        return [json.loads(line) for line in result.stdout.splitlines()], expected

    def test_default_target_is_canonical_across_real_linked_worktrees(self):
        for checkout in (self.main, self.linked):
            records, expected = self.launch(checkout)
            self.assertEqual(records[0]['target'], str(expected))
            self.assertEqual(records[-1], {'stage': 'cargo', 'target': str(expected), 'args': ['--version']})
            self.assertTrue(expected.is_dir())

    def test_machine_queue_does_not_receive_forced_disk_guard_bypass(self):
        records, _ = self.launch(self.main)
        self.assertIsNone(records[0]['guard_skip'])

    def test_focused_cargo_failure_exit_propagates(self):
        records, _ = self.launch(self.linked, exit_code=23)
        self.assertEqual(records[-1]['stage'], 'cargo')

    def test_cross_repository_target_override_is_rejected(self):
        records, _ = self.launch(self.linked, override=True, exit_code=2)
        self.assertEqual(records, [])

    def test_queue_guard_environment_is_isolated_from_child_cargo_target(self):
        records, expected = self.launch(self.linked)
        self.assertIsNone(records[0]['outer_target'])
        self.assertEqual(records[-1]['target'], str(expected))

    def test_without_machine_queue_only_canonical_target_lock_is_used(self):
        (self.bin/'rust-build').unlink()
        records, expected = self.launch(self.linked)
        self.assertEqual(records[-1]['stage'], 'cargo')
        self.assertTrue((expected/'.koral-check.lock').exists())
        self.assertFalse((self.root/'cache/rust-build/build.lock').exists())
