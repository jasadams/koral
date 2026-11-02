"""Exercise orchestration with command doubles, never a nested Rust build."""

import os
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import sys
import signal
import time
import fcntl


class DevScript(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="koral-dev-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "repo"
        (self.root / "scripts").mkdir(parents=True)
        shutil.copy2(Path(__file__).resolve().parents[1] / "dev", self.root / "scripts/dev")
        source = Path(__file__).resolve().parents[2]
        shutil.copy2(source / "scripts/native", self.root / "scripts/native")
        (self.root / "docker").mkdir()
        shutil.copy2(source / "docker/native-checks", self.root / "docker/native-checks")
        shutil.copy2(source / "Dockerfile.native", self.root / "Dockerfile.native")
        (self.root / "xtask/src").mkdir(parents=True)
        (self.root / "crates/backend/native").mkdir(parents=True)
        for name in ["Cargo.toml", "Cargo.lock", "architecture.toml", "xtask/src/lib.rs",
                     "crates/backend/native/input.cc", "crates/backend/build.rs"]:
            (self.root / name).touch()
        (self.root / "Cargo.toml").write_text('[workspace]\n[workspace.dependencies]\nrocksdb = { version = "=0.24.0", default-features = false, features = ["bindgen-runtime", "lz4"] }\n')
        (self.root / "crates/backend/Cargo.toml").write_text('[package]\nname = "backend"\n[package.metadata.koral]\nrole = "backend"\n[dependencies]\nrocksdb = { workspace = true }\n')
        (self.root / "Cargo.lock").write_text('[[package]]\nname = "rocksdb"\nversion = "0.24.0"\n[[package]]\nname = "librocksdb-sys"\nversion = "0.17.3+10.4.2"\n')
        self.metadata = {
            "workspace_members": ["backend", "koral"],
            "packages": [
                {"id": "backend", "name": "backend", "manifest_path": str(self.root / "crates/backend/Cargo.toml"),
                 "metadata": {"koral": {"role": "backend"}}, "dependencies": [
                     {"name": "rocksdb", "req": "=0.24.0", "uses_default_features": False,
                      "features": ["bindgen-runtime", "lz4"], "kind": None}]},
                {"id": "rocks", "name": "rocksdb", "version": "0.24.0"},
                {"id": "sys", "name": "librocksdb-sys", "version": "0.17.3+10.4.2"},
                {"id": "lz4", "name": "lz4-sys", "version": "1.11.1"},
            ],
            "resolve": {"nodes": [
                {"id": "backend", "features": [], "deps": [{"pkg": "rocks"}]},
                {"id": "rocks", "features": ["bindgen-runtime", "lz4"], "deps": [{"pkg": "sys"}]},
                {"id": "sys", "features": ["bindgen-runtime", "lz4", "lz4-sys", "static"], "deps": [{"pkg": "lz4"}]},
                {"id": "lz4", "features": [], "deps": []},
            ]},
        }
        self.metadata_path = Path(self.temp.name) / "metadata.json"
        self.metadata_path.write_text(json.dumps(self.metadata))
        subprocess.run(["git", "init", "--quiet", str(self.root)], check=True)
        self.bin = Path(self.temp.name) / "bin"
        self.bin.mkdir()
        self.log = Path(self.temp.name) / "commands"
        self.stub("cargo", 'printf "%s\\n" "$(basename "$0") $* target=$CARGO_TARGET_DIR" >> "$LOG"\n'
                      'if [[ -n ${FAIL_COMMAND:-} && "$*" == "$FAIL_COMMAND" ]]; then exit 42; fi\n'
                      'if [[ $1 == metadata ]]; then cat "$METADATA_FILE"; fi\n'
                      'if [[ "$*" == *"--list"* && -z ${EMPTY_TESTS:-} ]]; then\n'
                      ' if [[ "$*" == *"--test recovery"* && -z ${TOOLING_ONLY_TESTS:-} ]]; then\n'
                      '  if [[ "$*" != *"--ignored"* || -n ${IGNORED_RECOVERY:-} ]]; then echo "process_sigkill_recovery: test"; fi\n'
                      ' else echo "architecture: test"; fi\n'
                      'fi\n')
        self.stub("python3", 'if [[ "$*" == "-m unittest discover -s scripts/tests -p test_*.py" ]]; then\n'
                  ' echo "python3 $* target=$CARGO_TARGET_DIR" >> "$LOG"; exit 0; fi\n'
                  f'exec "{sys.executable}" "$@"\n')
        self.stub("rust-build", 'echo queue >> "$LOG"\nexport RUST_BUILD_QUEUE_HELD=test\nexec "$@"\n')
        # Deliberately exclude a host-installed rust-build for the fallback test.
        self.env = os.environ | {"PATH": f"{self.bin}:/usr/bin:/bin", "LOG": str(self.log),
                                 "CARGO_HOME": str(Path(self.temp.name) / "cargo")}
        self.env["METADATA_FILE"] = str(self.metadata_path)
        self.env.pop("RUST_BUILD_QUEUE_HELD", None)

    def stub(self, name, body):
        path = self.bin / name
        path.write_text("#!/bin/bash\nset -eu\n" + body)
        path.chmod(0o755)

    def run_dev(self, *args, **changes):
        return subprocess.run([str(self.root / "scripts/dev"), *args], env=self.env | changes,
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
            "cargo check --locked -p xtask --all-targets",
            "cargo clippy --locked -p xtask --all-targets -- -D warnings",
            "cargo test --locked -p xtask --all-targets -- --list",
            "cargo test --locked -p xtask --all-targets -- --include-ignored",
            "cargo fetch --locked",
            "cargo xtask architecture",
        ])
        for line in lines[1:]:
            self.assertTrue(line.endswith(f"target={self.root}/target"), line)
        self.assertTrue((self.root / ".git/koral-dev.lock").exists())

    def test_each_check_failure_stops_the_gate(self):
        for command in ["fmt --all -- --check", "check --locked -p xtask --all-targets",
                        "clippy --locked -p xtask --all-targets -- -D warnings",
                        "test --locked -p xtask --all-targets -- --list",
                        "test --locked -p xtask --all-targets -- --include-ignored",
                        "fetch --locked", "xtask architecture"]:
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
        native_source = self.root / "crates/backend/native/input.cc"
        os.utime(native_source, (1, 1))
        result = self.run_dev()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertGreater(source.stat().st_mtime, 1)
        self.assertGreater(native_source.stat().st_mtime, 1)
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

    def native_doubles(self):
        self.stub("uname", 'echo "Linux x86_64"\n')
        self.stub("rustc", 'echo "rustc 1.96.0 (fixture)"\n')
        self.stub("clang", 'echo "Debian clang version 14.0.6 (fixture)"\n')
        self.env["OCI_STATE"] = str(Path(self.temp.name) / "container.json")
        body = '''import json, os, signal, subprocess, sys, time
from pathlib import Path
a = sys.argv[1:]
state = Path(os.environ["OCI_STATE"])
with open(os.environ["LOG"], "a") as log: log.write("container " + " ".join(a) + "\\n")
if a[0] == "build":
    Path(a[a.index("--iidfile")+1]).write_text(os.environ.get("MOCK_IMAGE_ID", "sha256:" + "0"*63 + "1"))
    sys.exit(int(os.environ.get("FAIL_IMAGE", "0")))
if a[0] in ("create", "run"):
    Path(str(state)+".creating").touch()
    while os.environ.get("PAUSE_CREATE") and not Path(str(state)+".release-create").exists(): time.sleep(.01)
    state.write_text(json.dumps({"args": a, "running": False}))
    if a[0] == "create": sys.exit(0)
if a[0] in ("start", "run"):
    data = json.loads(state.read_text()); data.update(pid=os.getpid(), running=True)
    state.write_text(json.dumps(data)); Path(str(state)+".started").touch()
    if os.environ.get("MOCK_SELINUX_ENFORCING") and Path(sys.argv[0]).name == "podman":
        if "--security-opt" not in data["args"] or "label=disable" not in data["args"]:
            print("bash: docker/native-checks: Permission denied", file=sys.stderr); sys.exit(126)
    if os.environ.get("HOLD_CONTAINER"):
        while True: time.sleep(.01)
    args = data["args"]; index = args.index("bash")
    env = dict(os.environ)
    for i, arg in enumerate(args):
        if arg == "--env":
            key, value = args[i+1].split("=", 1); env[key] = value
    os.execvpe("bash", args[index:], env)
if not state.exists(): sys.exit(1)
data = json.loads(state.read_text())
if a[0] == "inspect":
    print(json.dumps([{"State": {"Running": data["running"]}}])); sys.exit(0)
if a[0] == "stop":
    Path(str(state)+".stopping").touch()
    while os.environ.get("PAUSE_STOP") and not Path(str(state)+".release-stop").exists(): time.sleep(.01)
    if data.get("running"):
        try: os.kill(data["pid"], signal.SIGTERM)
        except ProcessLookupError: pass
    data["running"] = False; state.write_text(json.dumps(data)); sys.exit(0)
if a[0] == "wait": sys.exit(0)
if a[0] == "rm": state.unlink(); sys.exit(0)
sys.exit(2)
'''
        for name in ["podman", "docker"]:
            path = self.bin / name
            path.write_text(f"#!{sys.executable}\n" + body)
            path.chmod(0o755)

    def test_native_gate_runs_full_workspace_inside_queued_container(self):
        self.native_doubles()
        result = self.run_dev("--native")
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = self.log.read_text().splitlines()
        self.assertEqual(lines[0], "queue")
        self.assertIn("--file Dockerfile.native --iidfile", lines[1])
        self.assertIn(f"--volume {self.root}/target:{self.root}/target", lines[2])
        self.assertIn("--userns=keep-id", lines[2])
        self.assertIn("cargo check --locked --workspace --all-targets", "\n".join(lines))
        self.assertIn("cargo clippy --locked --workspace --all-targets -- -D warnings", "\n".join(lines))
        self.assertIn("cargo test --locked --workspace --all-targets -- --include-ignored", "\n".join(lines))
        self.assertTrue(any("cargo xtask architecture" in line for line in lines))
        commands = [line.split(" target=")[0] for line in lines if line.startswith("cargo ")]
        self.assertEqual(commands[-2:], ["cargo fetch --locked", "cargo xtask architecture"])
        self.assertEqual([command for command in commands if command.startswith("cargo xtask ")],
                         ["cargo xtask architecture"])
        self.assertIn("mode=source", result.stdout)

    def test_native_podman_reads_home_labeled_mounts_without_relabeling_shared_inputs(self):
        self.native_doubles()
        result = self.run_dev("--native", "cargo", "check", MOCK_SELINUX_ENFORCING="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        create = next(line for line in self.log.read_text().splitlines() if line.startswith("container create "))
        self.assertIn("--security-opt label=disable", create)
        self.assertIn(f"--volume {self.root}:{self.root}:ro", create)
        self.assertIn(f"--volume {self.root}/target:{self.root}/target ", create)
        self.assertNotIn(":z", create)
        self.assertNotIn(":Z", create)

    def test_native_empty_tests_and_failures_stop_gate(self):
        self.native_doubles()
        for changes, expected in [({"EMPTY_TESTS": "1"}, 1),
                                  ({"FAIL_IMAGE": "42"}, 42),
                                  ({"FAIL_COMMAND": "check --locked --workspace --all-targets"}, 42),
                                  ({"FAIL_COMMAND": "fetch --locked"}, 42)]:
            with self.subTest(changes=changes):
                self.log.unlink(missing_ok=True)
                result = self.run_dev("--native", **changes)
                self.assertEqual(result.returncode, expected, result.stderr)
                self.assertNotIn("cargo xtask architecture", self.log.read_text())

    def test_native_helper_is_locked_queued_and_preserves_arguments(self):
        self.native_doubles()
        self.stub("cargo", 'if [[ $1 == metadata ]]; then cat "$METADATA_FILE"; exit 0; fi\n'
                  'printf "<%s>" "$@" >> "$LOG"\nprintf "\\n" >> "$LOG"\n')
        result = subprocess.run([str(self.root / "scripts/native"), "cargo", "test", "-p", "engine", "--", "a b"],
                                env=self.env | {"KORAL_CONTAINER_ENGINE": "docker"},
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        lines = self.log.read_text().splitlines()
        self.assertEqual(lines[0], "queue")
        self.assertNotIn("--userns=keep-id", lines[2])
        self.assertNotIn("--security-opt", lines[2])
        self.assertIn("<test><--locked><-p><engine><--><a b>", lines)
        self.assertNotIn("cargo xtask architecture", "\n".join(lines))

    def test_native_rejects_cache_profile_and_command_overrides(self):
        self.native_doubles()
        for args in [("cargo", "clean"), ("cargo", "build", "--target-dir=elsewhere"),
                     ("cargo", "build", "--config", "build.target-dir='other'"),
                     ("cargo", "test", "--release"), ("cargo", "build", "-r"),
                     ("cargo", "build", "-qr"), ("cargo", "build", "-rj2"),
                     ("bash", "-c", "false")]:
            with self.subTest(args=args):
                self.log.unlink(missing_ok=True)
                result = self.run_dev("--native", *args)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertNotIn("container", self.log.read_text())

    def test_native_unsets_inherited_archive_hints(self):
        self.native_doubles()
        self.stub("cargo", '[[ -z ${ROCKSDB_LIB_DIR+x} && -z ${LZ4_LIB_DIR+x} && -z ${ROCKSDB_STATIC+x} ]]\n'
                  'if [[ $1 == metadata ]]; then cat "$METADATA_FILE"; fi\n')
        result = self.run_dev("--native", "cargo", "check", ROCKSDB_LIB_DIR="/unverified",
                              LZ4_LIB_DIR="/unverified", ROCKSDB_STATIC="1")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_native_internal_mode_requires_inherited_lock(self):
        result = subprocess.run([str(self.root / "scripts/native"), "--queued"], env=self.env,
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 2, result.stderr)

    def test_native_rejects_wrong_locked_rocksdb_versions(self):
        self.native_doubles()
        # Run the real standard-library lock parser, but never real Rust/container commands.
        (self.bin / "python3").unlink()
        for version, expected in [("0.23.0", 1), ("0.24.0", 0)]:
            with self.subTest(version=version):
                (self.root / "Cargo.lock").write_text(
                    f'[[package]]\nname = "rocksdb"\nversion = "{version}"\n'
                    '[[package]]\nname = "librocksdb-sys"\nversion = "0.17.3+10.4.2"\n')
                result = self.run_dev("--native", "cargo", "check")
                self.assertEqual(result.returncode, expected, result.stderr)

    def test_native_rejects_unsupported_platform_and_engine_without_running_container(self):
        self.native_doubles()
        result = self.run_dev("--native", KORAL_CONTAINER_ENGINE="untrusted-command")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.stub("uname", 'echo "Darwin arm64"\n')
        result = self.run_dev("--native")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertNotIn("container", self.log.read_text())

    def test_native_tooling_only_or_ignored_recovery_tests_are_not_acceptance(self):
        self.native_doubles()
        for change in [{"TOOLING_ONLY_TESTS": "1"}, {"IGNORED_RECOVERY": "1"}]:
            with self.subTest(change=change):
                result = self.run_dev("--native", **change)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("recovery acceptance", result.stderr)

    def test_native_rejects_defaults_extra_features_and_unreachable_lock_entries(self):
        self.native_doubles()
        for defect in ["default", "extra", "unreachable", "manifest"]:
            with self.subTest(defect=defect):
                data = json.loads(json.dumps(self.metadata))
                if defect == "default":
                    data["packages"][0]["dependencies"][0]["uses_default_features"] = True
                elif defect == "extra":
                    data["resolve"]["nodes"][2]["features"].append("snappy")
                elif defect == "unreachable":
                    data["resolve"]["nodes"][0]["deps"] = []
                else:
                    (self.root / "Cargo.toml").write_text('[workspace.dependencies]\nrocksdb = { version = "0.24", features = ["lz4"] }\n')
                self.metadata_path.write_text(json.dumps(data))
                result = self.run_dev("--native", "cargo", "check")
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertNotIn("Native mode=source", result.stdout)

    def test_native_rejects_archive_hints_in_cargo_configuration(self):
        self.native_doubles()
        (self.root / ".cargo").mkdir()
        (self.root / ".cargo/config.toml").write_text('[env]\nROCKSDB_LIB_DIR = { value = "/unverified", force = true }\n')
        result = self.run_dev("--native", "cargo", "check")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertNotIn("Native mode=source", result.stdout)

    def test_native_rejects_cc_rs_target_and_host_configuration_overrides(self):
        self.native_doubles()
        (self.root / ".cargo").mkdir()
        # cc-rs target_envs: target spelling, underscore spelling, HOST_/TARGET_,
        # then bare variable. Flag variables accumulate all of these forms.
        for base in ["CC", "CXX", "AR", "RANLIB", "CFLAGS", "CXXFLAGS", "ARFLAGS",
                     "RANLIBFLAGS", "CXXSTDLIB", "CXXSTDLIB_STATIC"]:
            for name in [base, f"{base}_x86_64-unknown-linux-gnu",
                         f"{base}_x86_64_unknown_linux_gnu", f"HOST_{base}", f"TARGET_{base}"]:
                with self.subTest(name=name):
                    (self.root / ".cargo/config.toml").write_text(
                        f'[env]\n"{name}" = {{ value = "/unverified", force = true }}\n')
                    result = self.run_dev("--native", "cargo", "check")
                    self.assertNotEqual(result.returncode, 0, result.stdout)
                    self.assertNotIn("Native mode=source", result.stdout)

    def test_native_source_digest_represents_tracked_deletion_distinct_from_empty(self):
        self.native_doubles()
        source = self.root / "tracked-input"
        source.touch()
        subprocess.run(["git", "add", "tracked-input"], cwd=self.root, check=True)
        empty = self.run_dev("--native", "cargo", "check")
        self.assertEqual(empty.returncode, 0, empty.stderr)
        source.unlink()
        deleted = self.run_dev("--native", "cargo", "check")
        self.assertEqual(deleted.returncode, 0, deleted.stderr)
        def digest(result):
            return result.stdout.split("inputs_sha256=", 1)[1].split()[0]
        self.assertNotEqual(digest(empty), digest(deleted))
        repeated = self.run_dev("--native", "cargo", "check")
        self.assertEqual(repeated.returncode, 0, repeated.stderr)
        self.assertEqual(digest(deleted), digest(repeated))

    def test_native_internal_mode_rejects_unrelated_fd_and_noncanonical_target(self):
        self.native_doubles()
        for target in [str(self.root / "target"), str(self.root / "wrong-target")]:
            with self.subTest(target=target):
                result = subprocess.run(["bash", "-c", 'exec 9>"$1"; export CARGO_TARGET_DIR="$2"; exec "$3" --queued',
                                         "fixture", str(self.root / "unrelated"), target, str(self.root / "scripts/native")],
                                        env=self.env | {"KORAL_CHECK_STARTED_AT": str(int(time.time()))},
                                        capture_output=True, text=True, timeout=15)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertNotIn("container", self.log.read_text() if self.log.exists() else "")

    def test_native_environment_change_invalidates_only_native_packages(self):
        self.native_doubles()
        result = self.run_dev("--native", "cargo", "check")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cargo clean --locked -p librocksdb-sys -p lz4-sys", self.log.read_text())
        self.log.unlink()
        result = self.run_dev("--native", "cargo", "check")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("cargo clean", self.log.read_text())
        self.log.unlink()
        sentinel = self.root / "target/keep-other-artifact"
        sentinel.write_text("retained")
        result = self.run_dev("--native", "cargo", "check", MOCK_IMAGE_ID="sha256:" + "2"*64)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cargo clean --locked -p librocksdb-sys -p lz4-sys", self.log.read_text())
        self.assertEqual(sentinel.read_text(), "retained")
        self.log.unlink()
        self.stub("clang", 'echo "Debian clang version 14.0.7 (fixture replacement)"\n')
        result = self.run_dev("--native", "cargo", "check", MOCK_IMAGE_ID="sha256:" + "2"*64)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cargo clean --locked -p librocksdb-sys -p lz4-sys", self.log.read_text())
        self.assertEqual(sentinel.read_text(), "retained")

    def wait_fixture(self, suffix):
        marker = Path(self.env["OCI_STATE"] + suffix)
        deadline = time.monotonic() + 5
        while not marker.exists():
            if time.monotonic() > deadline:
                self.fail(f"fixture did not reach {suffix}: {self.log.read_text()}")
            time.sleep(.01)

    def test_native_cancellation_and_killed_attached_client_keep_lock_until_cleanup(self):
        for killed_client in [False, True]:
            with self.subTest(killed_client=killed_client):
                self.native_doubles()
                for suffix in [".started", ".stopping", ".release-stop"]:
                    Path(self.env["OCI_STATE"] + suffix).unlink(missing_ok=True)
                process = subprocess.Popen([str(self.root / "scripts/dev"), "--native"],
                                           env=self.env | {"HOLD_CONTAINER": "1", "PAUSE_STOP": "1"},
                                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                try:
                    self.wait_fixture(".started")
                    if killed_client:
                        os.kill(json.loads(Path(self.env["OCI_STATE"]).read_text())["pid"], signal.SIGKILL)
                    else:
                        process.terminate()
                    self.wait_fixture(".stopping")
                    with (self.root / ".git/koral-dev.lock").open("w") as lock:
                        with self.assertRaises(BlockingIOError):
                            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    self.assertIsNone(process.poll())
                finally:
                    Path(self.env["OCI_STATE"] + ".release-stop").touch()
                    if not Path(self.env["OCI_STATE"] + ".stopping").exists() and Path(self.env["OCI_STATE"]).exists():
                        try:
                            os.kill(json.loads(Path(self.env["OCI_STATE"]).read_text())["pid"], signal.SIGTERM)
                        except ProcessLookupError:
                            pass
                    out, err = process.communicate(timeout=10)
                self.assertNotEqual(process.returncode, 0, out + err)
                self.assertFalse(Path(self.env["OCI_STATE"]).exists())
                self.assertIn("container wait", self.log.read_text())

    def test_native_cancellation_during_create_never_starts_container(self):
        self.native_doubles()
        process = subprocess.Popen([str(self.root / "scripts/dev"), "--native"],
                                   env=self.env | {"PAUSE_CREATE": "1"},
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            self.wait_fixture(".creating")
            process.terminate()
        finally:
            Path(self.env["OCI_STATE"] + ".release-create").touch()
            process.communicate(timeout=10)
        self.assertNotEqual(process.returncode, 0)
        self.assertNotIn("container start", self.log.read_text())
        self.assertFalse(Path(self.env["OCI_STATE"]).exists())


if __name__ == "__main__":
    unittest.main()
