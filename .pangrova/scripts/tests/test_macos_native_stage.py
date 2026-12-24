"""Exercise the real stage archive and identity contract, not a Native build."""
import errno
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import unittest
import unicodedata

ROOT = Path(__file__).resolve().parents[3]
STAGE = ROOT / ".pangrova/scripts/macos-native-stage.sh"


class MacOSNativeStageTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="macos-native-stage-")
        self.addCleanup(temp.cleanup)
        self.temp = Path(temp.name)
        self.home = self.temp / "home"
        self.root = self.home / ".pangrova"
        self.bin = self.temp / "bin"
        self.bundle = self.temp / "bundle"
        self.llvm = self.temp / "llvm"
        self.flex = self.temp / "flex"
        for path in (self.home, self.bin, self.llvm / "bin"):
            path.mkdir(parents=True)
        (self.bin / "python3").symlink_to(sys.executable)
        self.executable(self.bin / "uname",
                        'case "$1" in -s) echo Darwin;; -m) echo "${TEST_ARCH:-arm64}";; esac')
        self.executable(self.bin / "sw_vers", 'echo "${TEST_OS_BUILD:-24D70}"')
        self.executable(self.bin / "xcodebuild", "echo 'Xcode 16.4'")
        self.executable(self.bin / "xcrun", """
if [ "$1" = lipo ]; then
    # Xcode lipo expects input files before -verify_arch; every following
    # argument is interpreted as an architecture, not another input file.
    [ "$#" -eq 4 ] && [ -f "$2" ] && [ "$3" = -verify_arch ] || exit 2
    [ "$4" = "${TEST_ARCH:-arm64}" ] || exit 2
    [ "${TEST_WRONG_BINARY:-}" != "$2" ] || exit 1
else
    echo 15.5
fi
""")
        self.executable(self.bin / "brew", """
echo "openssl@3 ${TEST_OPENSSL_VERSION:-3.5.1}"
echo "libevent ${TEST_LIBEVENT_VERSION:-2.1.12}"
""")
        (self.flex / "bin").mkdir(parents=True)
        (self.flex / "include").mkdir()
        (self.flex / "lib").mkdir()
        self.executable(self.flex / "bin/flex", 'echo "flex 2.7.21"')
        (self.flex / "include/FlexLexer.h").write_text("fixture header\n")
        (self.flex / "lib/libfl.a").write_text("fixture archive\n")
        self.executable(self.llvm / "bin/clang++", 'echo "clang version ${TEST_CLANG_VERSION:-18.1.8}"')
        self.env = dict(os.environ, HOME=str(self.home),
                        PATH=f"{self.bin}{os.pathsep}{os.defpath}",
                        PANGROVA_LLVM_PREFIX=str(self.llvm), PANGROVA_FLEX_PREFIX=str(self.flex),
                        PANGROVA_HOME=str(self.root),
                        SDKROOT="/test/MacOSX.sdk", MACOSX_DEPLOYMENT_TARGET="13.0",
                        GITHUB_RUN_ID="12",
                        GITHUB_SHA="a" * 40, GITHUB_WORKSPACE=str(ROOT),
                        ImageVersion="test-image")

    @staticmethod
    def executable(path, command):
        path.write_text("#!/bin/sh\n" + command + "\n")
        path.chmod(0o755)

    def create(self, name, value="fixture\n"):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value)
        return path

    def prepare(self, sdk=False):
        for name in ("bin/protoc", "bin/grpc_cpp_plugin",
                     "lib/cmake/protobuf/protobuf-config.cmake",
                     "lib/cmake/grpc/gRPCConfig.cmake",
                     "lib/cmake/re2/re2Config.cmake", "lib/libre2.a"):
            self.create("native-deps/" + name)
        for tool in ("protoc", "grpc_cpp_plugin"):
            (self.root / "native-deps/bin" / tool).chmod(0o755)
        for name in ("velox/core/PlanNode.h", ".git/HEAD", "deps-install/lib/libfolly.a",
                     "deps-install/.pangrova-folly-alignment", "deps-install/.pangrova-fbthrift-ready",
                     "deps-install/lib/cmake/Snappy/SnappyConfig.cmake", "deps-install/lib/libsnappy.a",
                     "deps-install/lib/cmake/AWSSDK/AWSSDKConfig.cmake"):
            self.create("velox/" + name)
        if sdk:
            self.create("native-deps/lib/libarrow_flight.18.dylib")
            (self.root / "native-deps/lib/libarrow_flight.dylib").symlink_to(
                "libarrow_flight.18.dylib")
            for name in ("velox/core/PlanNode.h", "_build/release/lib/libvelox.a",
                         "_build/release/lib/libvelox.a.pangrova-provenance",
                         "_build/release/CMakeCache.txt", ".git/HEAD",
                         "_build/release/velox/generated.h"):
                self.create("velox/" + name)
            self.create("velox/_build/release/temporary.o")
            self.create("velox/archive-cache/source.tar.gz")

    def run_stage(self, operation, stage, **overrides):
        return subprocess.run(["bash", str(STAGE), operation, stage, str(self.bundle)],
                              env=dict(self.env, **overrides),
                              text=True, capture_output=True)

    def assert_ok(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def fresh(self):
        shutil.rmtree(self.root)

    def test_same_runner_seals_and_rechecks_actual_prefix_without_replacing_it(self):
        self.prepare()
        original = self.root / "native-deps/bin/protoc"
        inode = original.stat().st_ino
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.assert_ok(self.run_stage("verify-local", "core"))
        self.assertEqual(original.stat().st_ino, inode)
        self.assertIn("local-prefix.identity", (self.bundle / "prefix.sha256").read_text())
        local_identity = {entry[0]: entry for entry in map(
            json.loads, (self.bundle / "local-prefix.identity").read_text().splitlines())}
        self.assertEqual(local_identity["native-deps/bin/protoc"][-1],
                         hashlib.sha256(original.read_bytes()).hexdigest())

        self.prepare(sdk=True)
        original = self.root / "velox/_build/release/lib/libvelox.a"
        inode = original.stat().st_ino
        self.assert_ok(self.run_stage("pack", "sdk", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.assert_ok(self.run_stage("verify-local", "sdk"))
        self.assertEqual(original.stat().st_ino, inode)
        self.assertTrue((self.root / "native-deps/lib/libarrow_flight.dylib").is_symlink())
        self.assertIn("libvelox.a", (self.bundle / "local-prefix.identity").read_text())

    def test_same_runner_warm_baseline_preserves_actual_source_archive(self):
        self.prepare()
        archive = self.create("velox/archive-cache/source.tar.gz")
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1",
                                      PANGROVA_MACOS_STAGE_ARCHIVES="1"))
        self.assert_ok(self.run_stage("verify-local", "core", PANGROVA_MACOS_STAGE_ARCHIVES="1"))
        self.assertIn("velox/archive-cache/source.tar.gz",
                      (self.bundle / "local-prefix.identity").read_text())
        self.assertEqual(archive.read_text(), "fixture\n")

    def test_same_runner_sealed_sdk_remains_compatible_with_exact_cached_restore(self):
        self.prepare(sdk=True)
        self.assert_ok(self.run_stage("pack", "sdk", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.assert_ok(self.run_stage("verify-local", "sdk"))
        self.fresh()
        self.assert_ok(self.run_stage("restore-cached", "sdk", GITHUB_RUN_ID="42", GITHUB_SHA="b" * 40))
        self.assertEqual((self.root / "velox/_build/release/lib/libvelox.a").read_text(), "fixture\n")
        self.assertTrue((self.root / "native-deps/lib/libarrow_flight.dylib").is_symlink())

    def test_scheduled_staged_core_preserves_baseline_package_inputs(self):
        self.prepare()
        self.create("velox/archive-cache/source.tar.gz", "pinned source")
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1",
                                      PANGROVA_MACOS_STAGE_ARCHIVES="1"))
        self.fresh()
        self.assert_ok(self.run_stage("restore-staged", "core", PANGROVA_MACOS_STAGE_ARCHIVES="1"))
        self.assertEqual((self.root / "velox/archive-cache/source.tar.gz").read_text(), "pinned source")
        # Simulate the SDK build outputs, then execute the actual baseline packaging step.
        self.create("velox/_build/release/_deps/generated.h")
        action = (ROOT / ".github/actions/prepare-macos-native-sdk/action.yml").read_text()
        step = action.split("- name: Package dependency baseline (macOS)\n", 1)[1].split("\n\n", 1)[0]
        command = textwrap.dedent(step.split("run: |\n", 1)[1])
        if not shutil.which("zstd"):
            self.skipTest("zstd is required for real baseline fixture packaging")
        result = subprocess.run(["bash", "-eu", "-c", command], text=True, capture_output=True,
                                env=dict(self.env, PATH=os.environ["PATH"], RUNNER_TEMP=str(self.temp),
                                         PLATFORM="osx-x86_64"))
        self.assert_ok(result)
        members = subprocess.check_output(["tar", "--zstd", "-tf",
                                           str(self.temp / "native-deps-osx-x86_64.tar.zst")], text=True)
        for member in ("native-deps/bin/protoc", "velox/deps-install/lib/libfolly.a",
                       "velox/archive-cache/source.tar.gz", "velox/_build/release/_deps/generated.h"):
            self.assertIn(member, members)

    def test_staged_core_and_sdk_verify_actual_members_on_fresh_prefix(self):
        for stage in ("core", "sdk"):
            with self.subTest(stage=stage):
                self.prepare(sdk=stage == "sdk")
                self.assert_ok(self.run_stage("pack", stage, PANGROVA_MACOS_LOCAL_STAGE="1"))
                self.fresh()
                self.assert_ok(self.run_stage("restore-staged", stage))
                self.fresh()

    def test_staged_restore_preserves_sealed_modes_under_consumer_umask(self):
        self.prepare()
        directory = self.root / "velox/deps-install/lib"
        directory.chmod(0o775)
        payload = self.create("velox/deps-install/lib/vendor-mode.a")
        payload.chmod(0o664)
        (directory / "vendor-alias.a").symlink_to(payload.name)
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.fresh()
        result = subprocess.run(
            ["bash", str(STAGE), "restore-staged", "core", str(self.bundle)],
            env=self.env, text=True, capture_output=True, umask=0o077)
        self.assert_ok(result)
        self.assertEqual(directory.stat().st_mode & 0o777, 0o775)
        self.assertEqual(payload.stat().st_mode & 0o777, 0o664)
        self.assertTrue((directory / "vendor-alias.a").is_symlink())

    def repackage_decomposed_archive(self):
        # Model the macOS archive handoff where the original name is preserved
        # by APFS but the restored archive uses a canonically equivalent form.
        archive = self.bundle / "prefix.tar.gz"

        def decomposed(member):
            member.name = unicodedata.normalize("NFD", member.name)
            return member

        with tarfile.open(archive, "w:gz", format=tarfile.PAX_FORMAT) as tar:
            for directory in ("native-deps", "velox"):
                tar.add(self.root / directory, arcname=directory, filter=decomposed)
        receipt = self.bundle / "prefix.sha256"
        receipt.write_text("".join(
            hashlib.sha256(archive.read_bytes()).hexdigest() + "  prefix.tar.gz\n"
            if "prefix.tar.gz" in line else line
            for line in receipt.read_text().splitlines(keepends=True)))

    def test_staged_handoff_accepts_only_canonically_equivalent_member_names(self):
        self.prepare()
        self.create("velox/resources/ascii.txt")
        self.create("velox/resources/Å Éxample.txt", "exact original bytes")
        self.create("velox/resources/Édir/Åfile", "nested exact bytes")
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.repackage_decomposed_archive()
        self.fresh()
        self.assert_ok(self.run_stage("restore-staged", "core"))
        restored = self.root / unicodedata.normalize("NFD", "velox/resources/Å Éxample.txt")
        self.assertEqual(restored.read_text(), "exact original bytes")
        restored = self.root / unicodedata.normalize("NFD", "velox/resources/Édir/Åfile")
        self.assertEqual(restored.read_text(), "nested exact bytes")

    def test_unicode_name_equivalence_does_not_hide_changed_data_mode_or_target(self):
        for changed in ("data", "mode", "target", "case"):
            with self.subTest(changed=changed):
                self.prepare()
                path = self.create("velox/resources/Å Éxample.txt", "exact bytes")
                link = path.parent / "link"
                link.symlink_to(path.name)
                self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1"))
                if changed == "data":
                    path.write_text("wrong bytes")
                elif changed == "mode":
                    path.chmod(0o755)
                elif changed == "target":
                    link.unlink()
                    link.symlink_to(unicodedata.normalize("NFD", path.name))
                else:
                    path.rename(path.with_name("å Éxample.txt"))
                self.repackage_decomposed_archive()
                self.fresh()
                result = self.run_stage("restore-staged", "core")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Restored stage members differ", result.stderr)
                self.fresh()

    def test_ambiguous_normalized_siblings_refuse_sealing(self):
        self.prepare()
        original = self.create("velox/resources/Å Éxample.txt", "exact bytes")
        alias = original.with_name(unicodedata.normalize("NFD", original.name))
        try:
            with alias.open("x") as stream:
                stream.write("different bytes")
        except FileExistsError:
            # A normalization-insensitive source filesystem rejects the second
            # name itself. No collision can reach that filesystem's tree walk.
            self.assertTrue(alias.samefile(original))
            return
        result = self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Ambiguous normalized stage member", result.stderr)
        self.assertFalse((self.bundle / "prefix.sha256").exists())

    def test_non_utf8_stage_name_refuses_sealing(self):
        self.prepare()
        raw = os.fsencode(self.root / "velox") + b"/invalid-\xff"
        try:
            with open(raw, "xb") as stream:
                stream.write(b"exact bytes")
        except OSError as error:
            # Darwin normally rejects non-Unicode filenames at creation.
            if error.errno not in (errno.EILSEQ, errno.EINVAL):
                raise
            return
        result = self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UnicodeEncodeError", result.stderr)
        self.assertFalse((self.bundle / "prefix.sha256").exists())

    def test_previous_raw_name_identity_versions_cannot_be_reused(self):
        for operation, member, current, previous in (
                ("restore-staged", "identity.txt", "pangrova-macos-native-stage-v4",
                 "pangrova-macos-native-stage-v3"),
                ("restore-cached", "cache-identity.txt", "pangrova-macos-sdk-cache-v2",
                 "pangrova-macos-sdk-cache-v1")):
            with self.subTest(operation=operation):
                self.prepare(sdk=True)
                self.assert_ok(self.run_stage("pack", "sdk", PANGROVA_MACOS_LOCAL_STAGE="1"))
                identity = self.bundle / member
                self.assertIn(current, identity.read_text())
                identity.write_text(identity.read_text().replace(current, previous))
                receipt = self.bundle / "prefix.sha256"
                receipt.write_text("".join(
                    hashlib.sha256(identity.read_bytes()).hexdigest() + f"  {member}\n"
                    if line.endswith(f"  {member}\n") else line
                    for line in receipt.read_text().splitlines(keepends=True)))
                self.fresh()
                result = self.run_stage(operation, "sdk")
                self.assertNotEqual(result.returncode, 0)
                self.assertRegex(result.stderr, r"(does|do) not match")
                self.assertFalse(self.root.exists())

    def test_staged_handoff_rejects_different_run_revision_and_image(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.fresh()
        for override in ({"GITHUB_RUN_ID": "43"}, {"GITHUB_SHA": "b" * 40},
                         {"ImageVersion": "different-image"}, {"TEST_ARCH": "x86_64"}):
            with self.subTest(override=override):
                result = self.run_stage("restore-staged", "core", **override)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.root.exists())

    def test_staged_handoff_rejects_missing_inner_receipt(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.fresh()
        receipt = self.bundle / "prefix.sha256"
        receipt.write_text("".join(line for line in receipt.read_text().splitlines(keepends=True)
                                   if "local-prefix.identity" not in line))
        result = self.run_stage("restore-staged", "core")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.root.exists())

    def test_staged_handoff_rejects_changed_archive_even_with_new_archive_checksum(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.create("velox/extra-file", "not a sealed member")
        archive = self.bundle / "prefix.tar.gz"
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(self.root / "native-deps", arcname="native-deps")
            tar.add(self.root / "velox", arcname="velox")
        receipt = self.bundle / "prefix.sha256"
        receipt.write_text("".join(
            hashlib.sha256(archive.read_bytes()).hexdigest() + "  prefix.tar.gz\n"
            if "prefix.tar.gz" in line else line for line in receipt.read_text().splitlines(keepends=True)))
        self.fresh()
        result = self.run_stage("restore-staged", "core")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Restored stage members differ", result.stderr)
        self.assertIn("Stage identity record ", result.stderr)
        self.assertNotIn("BrokenPipeError", result.stderr)

    def test_core_round_trip_preserves_executable_and_package_config(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core"))
        self.fresh()
        self.assert_ok(self.run_stage("restore", "core"))
        for tool in ("protoc", "grpc_cpp_plugin"):
            self.assertTrue((self.root / "native-deps/bin" / tool).stat().st_mode & 0o100)
        self.assertTrue((self.root / "velox/deps-install/lib/libfolly.a").is_file())
        self.assertFalse((self.root / "velox/_build/release/lib/libvelox.a").exists())

    def test_baseline_core_bundle_carries_its_archive_cache(self):
        self.prepare()
        self.create("velox/archive-cache/source.tar.gz")
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_STAGE_ARCHIVES="1"))
        self.fresh()
        self.assert_ok(self.run_stage("restore", "core"))
        self.assertEqual((self.root / "velox/archive-cache/source.tar.gz").read_text(), "fixture\n")

    def test_intel_core_round_trip_uses_x86_64_architecture(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core", TEST_ARCH="x86_64"))
        self.fresh()
        self.assert_ok(self.run_stage("restore", "core", TEST_ARCH="x86_64"))

    def test_sdk_round_trip_preserves_libraries_symlinks_headers_and_source_identity(self):
        self.prepare(sdk=True)
        self.assert_ok(self.run_stage("pack", "sdk"))
        self.fresh()
        self.assert_ok(self.run_stage("restore", "sdk"))
        self.assertTrue((self.root / "native-deps/lib/libarrow_flight.dylib").is_symlink())
        self.assertEqual((self.root / "velox/_build/release/lib/libvelox.a").read_text(), "fixture\n")
        self.assertTrue((self.root / "velox/.git/HEAD").is_file())
        self.assertTrue((self.root / "velox/_build/release/velox/generated.h").is_file())
        self.assertFalse((self.root / "velox/_build/release/temporary.o").exists())
        self.assertFalse((self.root / "velox/archive-cache").exists())

    def test_cached_sdk_without_full_local_seal_is_not_reusable(self):
        self.prepare(sdk=True)
        self.assert_ok(self.run_stage("pack", "sdk"))
        self.fresh()
        result = self.run_stage("restore-cached", "sdk", GITHUB_RUN_ID="42")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.root.exists())

    def test_cached_sdk_reuses_matching_dependencies_across_revisions_and_runs(self):
        self.prepare(sdk=True)
        self.assert_ok(self.run_stage("pack", "sdk", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.fresh()
        self.assert_ok(self.run_stage("restore-cached", "sdk", GITHUB_RUN_ID="42", GITHUB_SHA="b" * 40))
        self.assertTrue((self.root / "velox/_build/release/lib/libvelox.a").is_file())

    def test_exact_flex_header_and_runtime_changes_reject_staged_restore(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.fresh()
        for member in ("bin/flex", "include/FlexLexer.h", "lib/libfl.a"):
            path = self.flex / member
            original = path.read_bytes()
            try:
                with path.open("ab") as stream:
                    stream.write(b"changed\n")
                result = self.run_stage("restore-staged", "core")
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.root.exists())
            finally:
                path.write_bytes(original)

    def test_cached_sdk_rejects_runner_image_and_toolchain_changes_before_extraction(self):
        self.prepare(sdk=True)
        self.assert_ok(self.run_stage("pack", "sdk", PANGROVA_MACOS_LOCAL_STAGE="1"))
        self.fresh()
        for overrides in ({"ImageVersion": "different-image"}, {"TEST_CLANG_VERSION": "19.1.0"},
                          {"TEST_LIBEVENT_VERSION": "2.1.13"}, {"TEST_ARCH": "x86_64"}):
            with self.subTest(overrides=overrides):
                result = self.run_stage("restore-cached", "sdk", **overrides)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("dependency inputs, runner image or toolchain do not match", result.stderr)
                self.assertFalse(self.root.exists())

    def test_sdk_cache_key_tracks_dependencies_without_using_the_source_revision(self):
        workspace = self.temp / "workspace"
        dependency = workspace / "pangrova-velox/dependency-versions.txt"
        dependency.parent.mkdir(parents=True)
        dependency.write_text("VELox=original\n")
        boost = workspace / "pangrova-velox/bin/prepare-boost-source.sh"
        boost.parent.mkdir()
        boost.write_text("original boost recipe\n")
        prepare = workspace / ".github/actions/prepare-macos-native-sdk/action.yml"
        prepare.parent.mkdir(parents=True)
        prepare.write_text("original same-run recipe\n")
        subprocess.run(["git", "init", "-q", str(workspace)], check=True)
        subprocess.run(["git", "-C", str(workspace), "add", str(dependency), str(boost), str(prepare)], check=True)
        command = ["bash", str(STAGE), "cache-key", "sdk"]
        env = dict(self.env, GITHUB_WORKSPACE=str(workspace))
        original = subprocess.check_output(command, env=env)
        self.assertRegex(original.decode().strip(), "^[0-9a-f]{64}$")
        self.assertEqual(original, subprocess.check_output(command, env=dict(env, GITHUB_SHA="b" * 40)))
        dependency.write_text("VELox=changed\n")
        self.assertNotEqual(original, subprocess.check_output(command, env=env))
        dependency.write_text("VELox=original\n")
        boost.write_text("updated boost recipe\n")
        self.assertNotEqual(original, subprocess.check_output(command, env=env))
        boost.write_text("original boost recipe\n")
        prepare.write_text("updated same-run recipe\n")
        self.assertNotEqual(original, subprocess.check_output(command, env=env))

    def test_missing_output_refuses_to_package(self):
        self.prepare(sdk=True)
        (self.root / "velox/_build/release/lib/libvelox.a.pangrova-provenance").unlink()
        result = self.run_stage("pack", "sdk")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("lacks required output", result.stderr)

    def test_required_package_config_must_be_regular_nonempty_file(self):
        self.prepare()
        config = self.root / "native-deps/lib/cmake/protobuf/protobuf-config.cmake"
        config.unlink()
        config.mkdir()
        (config / "README").write_text("not a CMake package config")
        result = self.run_stage("pack", "core")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("lacks required output", result.stderr)

    def test_both_build_tools_must_be_executable(self):
        self.prepare()
        for tool in ("protoc", "grpc_cpp_plugin"):
            with self.subTest(tool=tool):
                path = self.root / "native-deps/bin" / tool
                path.chmod(0o644)
                result = self.run_stage("pack", "core")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("not executable", result.stderr)
                path.chmod(0o755)

    def test_restored_tool_must_be_executable(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core"))
        (self.root / "native-deps/bin/grpc_cpp_plugin").chmod(0o644)
        archive = self.bundle / "prefix.tar.gz"
        # Model an older genuine stage archive with an incorrect tool mode.
        with tarfile.open(archive, "w:gz") as bundle:
            for directory in ("native-deps", "velox"):
                bundle.add(self.root / directory, arcname=directory)
        checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
        (self.bundle / "prefix.sha256").write_text(f"{checksum}  prefix.tar.gz\n")
        self.fresh()
        result = self.run_stage("restore", "core")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not executable", result.stderr)

    def test_both_build_tools_must_match_runner_architecture(self):
        self.prepare()
        for tool in ("protoc", "grpc_cpp_plugin"):
            with self.subTest(tool=tool):
                path = self.root / "native-deps/bin" / tool
                result = self.run_stage("pack", "core", TEST_WRONG_BINARY=str(path))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("incompatible binary architecture", result.stderr)

    def test_revision_run_architecture_and_toolchain_mismatch_are_rejected(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core"))
        self.fresh()
        for overrides in ({"GITHUB_SHA": "b" * 40}, {"GITHUB_RUN_ID": "13"},
                          {"TEST_ARCH": "x86_64"}, {"TEST_OS_BUILD": "24D71"},
                          {"SDKROOT": "/different/sdk"}, {"TEST_CLANG_VERSION": "19.1.1"},
                          {"TEST_OPENSSL_VERSION": "3.5.2"}, {"TEST_LIBEVENT_VERSION": "2.1.13"},
                          {"MACOSX_DEPLOYMENT_TARGET": "14.0"}):
            with self.subTest(overrides=overrides):
                result = self.run_stage("restore", "core", **overrides)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("does not match", result.stderr)
                self.assertFalse(self.root.exists())

    def test_changed_compiler_binary_with_same_version_is_rejected(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core"))
        self.fresh()
        compiler = self.llvm / "bin/clang++"
        with compiler.open("a") as stream:
            stream.write("# changed compiler contents\n")
        result = self.run_stage("restore", "core")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match", result.stderr)
        self.assertFalse(self.root.exists())

    def test_runner_image_rollout_preserves_compatible_stage_restore(self):
        self.prepare(sdk=True)
        self.assert_ok(self.run_stage("pack", "sdk", ImageVersion="new-image"))
        self.fresh()
        restored = self.run_stage("restore", "sdk", ImageVersion="previous-image")
        self.assert_ok(restored)
        self.assertIn("previous-image", restored.stdout)
        self.assertTrue((self.root / "velox/_build/release/lib/libvelox.a").is_file())

    def test_wrong_binary_architecture_refuses_to_package(self):
        self.prepare(sdk=True)
        wrong = self.root / "velox/_build/release/lib/libvelox.a"
        result = self.run_stage("pack", "sdk", TEST_WRONG_BINARY=str(wrong))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("incompatible binary architecture", result.stderr)

    def test_corrupted_archive_is_rejected_before_extraction(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core"))
        self.fresh()
        with (self.bundle / "prefix.tar.gz").open("ab") as output:
            output.write(b"changed")
        result = self.run_stage("restore", "core")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.root.exists())

    def test_existing_prefix_is_not_overlaid(self):
        self.prepare()
        self.assert_ok(self.run_stage("pack", "core"))
        result = self.run_stage("restore", "core")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires a fresh dependency prefix", result.stderr)


if __name__ == "__main__":
    unittest.main()
