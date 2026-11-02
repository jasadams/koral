"""Exercise orchestration with command doubles, never a nested Rust build."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class DevScript(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="koral-dev-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "repo"
        (self.root / "scripts").mkdir(parents=True)
        shutil.copy2(Path(__file__).resolve().parents[1] / "dev", self.root / "scripts/dev")
        (self.root / "xtask/src").mkdir(parents=True)
        for name in ["Cargo.toml", "Cargo.lock", "architecture.toml", "xtask/src/lib.rs"]:
            (self.root / name).touch()
        subprocess.run(["git", "init", "--quiet", str(self.root)], check=True)
        self.bin = Path(self.temp.name) / "bin"
        self.bin.mkdir()
        self.log = Path(self.temp.name) / "commands"
        for name in ["cargo", "python3"]:
            self.stub(name, 'printf "%s\\n" "$(basename "$0") $* target=$CARGO_TARGET_DIR" >> "$LOG"\n'
                      'if [[ -n ${FAIL_COMMAND:-} && "$*" == "$FAIL_COMMAND" ]]; then exit 42; fi\n'
                      'if [[ "$*" == *"--list" && -z ${EMPTY_TESTS:-} ]]; then echo "architecture: test"; fi\n')
        self.stub("rust-build", 'echo queue >> "$LOG"\nexport RUST_BUILD_QUEUE_HELD=test\nexec "$@"\n')
        # Deliberately exclude a host-installed rust-build for the fallback test.
        self.env = os.environ | {"PATH": f"{self.bin}:/usr/bin:/bin", "LOG": str(self.log)}
        self.env.pop("RUST_BUILD_QUEUE_HELD", None)

    def stub(self, name, body):
        path = self.bin / name
        path.write_text("#!/bin/bash\nset -eu\n" + body)
        path.chmod(0o755)

    def run_dev(self, **changes):
        return subprocess.run([str(self.root / "scripts/dev")], env=self.env | changes,
                              capture_output=True, text=True, timeout=15)

    def test_complete_gate_uses_queue_locked_commands_and_shared_target(self):
        result = self.run_dev()
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = self.log.read_text().splitlines()
        self.assertEqual(lines[0], "queue")
        commands = [line.split(" target=")[0] for line in lines[1:]]
        self.assertEqual(commands, [
            "python3 -m unittest discover -s scripts/tests -p test_*.py",
            "cargo fmt --all -- --check",
            "cargo check --locked --workspace --all-targets",
            "cargo clippy --locked --workspace --all-targets -- -D warnings",
            "cargo test --locked --workspace --all-targets -- --list",
            "cargo test --locked --workspace --all-targets -- --include-ignored",
            "cargo xtask architecture",
        ])
        for line in lines[1:]:
            self.assertTrue(line.endswith(f"target={self.root}/target"), line)
        self.assertTrue((self.root / ".git/koral-dev.lock").exists())

    def test_each_check_failure_stops_the_gate(self):
        for command in ["fmt --all -- --check", "check --locked --workspace --all-targets",
                        "clippy --locked --workspace --all-targets -- -D warnings",
                        "test --locked --workspace --all-targets -- --list",
                        "test --locked --workspace --all-targets -- --include-ignored", "xtask architecture"]:
            with self.subTest(command=command):
                self.log.unlink(missing_ok=True)
                result = self.run_dev(FAIL_COMMAND=command)
                self.assertEqual(result.returncode, 42, result.stderr)
                self.assertIn(f"cargo {command} target=", self.log.read_text().splitlines()[-1])

    def test_empty_test_selection_is_a_failure(self):
        result = self.run_dev(EMPTY_TESTS="1")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("No tooling tests selected", result.stderr)
        self.assertNotIn("cargo xtask architecture", self.log.read_text())

    def test_local_fallback_and_existing_reservation_do_not_enqueue(self):
        result = self.run_dev(RUST_BUILD_QUEUE_HELD="existing")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("queue", self.log.read_text())
        (self.bin / "rust-build").unlink()
        self.log.unlink()
        result = self.run_dev()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("queue", self.log.read_text())

    def test_source_switch_refreshes_inputs_without_deleting_cache(self):
        target = self.root / "target"
        target.mkdir()
        (target / ".koral-source").write_text("different-worktree\n")
        artifact = target / "keep-cache"
        artifact.write_text("retained")
        source = self.root / "xtask/src/lib.rs"
        os.utime(source, (1, 1))
        result = self.run_dev()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertGreater(source.stat().st_mtime, 1)
        self.assertEqual(artifact.read_text(), "retained")
        self.assertEqual((target / ".koral-source").read_text(), f"{self.root}\n")

    def test_linked_checkout_uses_the_common_repository_target(self):
        sibling = Path(self.temp.name) / "linked"
        shutil.copytree(self.root, sibling, ignore=shutil.ignore_patterns(".git"))
        # Git's gitfile indirection, as used by linked worktrees, with the same
        # common repository. No fixture commits or Rust compilation are needed.
        (sibling / ".git").write_text(f"gitdir: {self.root}/.git\n")
        result = subprocess.run([str(sibling / "scripts/dev")], env=self.env,
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = self.log.read_text().splitlines()
        for line in lines[1:]:
            self.assertTrue(line.endswith(f"target={self.root}/target"), line)
        self.assertFalse((sibling / "target").exists())


if __name__ == "__main__":
    unittest.main()
