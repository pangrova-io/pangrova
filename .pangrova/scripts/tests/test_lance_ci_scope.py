"""Regression coverage for the official Lance SDK qualification in the main CI run."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / ".pangrova/scripts/ci_change_scope.py"
WORKFLOW = ROOT / ".github/workflows/lance-sdk-compatibility.yml"
spec = importlib.util.spec_from_file_location("scope", SCRIPT)
scope = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scope)


class LanceCiScopeTest(unittest.TestCase):
    def test_all_original_inputs_and_main_ci_select_the_complete_chain(self):
        for path in (
                "pangrova-worker-native/lance-ffi/sdk-tests/modern-catalog/README.md",
                "pangrova-worker-native/src/lance/LanceOrdinaryFileStage.h",
                "pangrova-worker-native/src/engine/columnar/FixedVectorArrayProjection.h",
                "pangrova-worker-native/filesystem-transport/README.md",
                "pangrova-worker-native/src/lance/LanceBlobInputReader.cpp",
                "pangrova-worker-native/src/lance/LanceBlobInputProjection.h",
                "pangrova-worker-native/src/lance/LanceBlobInputSpool.test.cpp",
                "pangrova-worker-native/src/lance/LanceBlobInputLimits.h",
                "pangrova-worker-native/src/engine/memory/ArrowBufferOwnership.h",
                "pangrova-worker-native/src/engine/resource/VerifiedTabularRangeReader.h",
                "pangrova-worker-native/src/engine/resource/OrderedTabularChunkWriter.cpp",
                "pangrova-worker-native/src/engine/resource/BoundedTabularOutputStream.cpp",
                "pangrova-worker-native/src/engine/resource/FileContentIdentity.h",
                "pangrova-worker-native/bin/build-lance-ffi.sh",
                "pangrova-worker-native/bin/lance-ffi-provenance.py",
                "pangrova-protocol/src/main/proto/substrait/plan.proto",
                "pangrova-protocol/src/main/proto-imports/google/protobuf/any.proto",
                ".pangrova/scripts/proto-descriptors/README.md",
                ".pangrova/scripts/proto-descriptor-diff.sh",
                ".pangrova/scripts/ProtoDescriptorManifest.java",
                ".github/actions/prepare-proto-toolchain/README.md",
                "pom.xml",
                ".github/actions/setup-native-build/install-pinned-rust-toolchain.py",
                ".github/workflows/lance-sdk-compatibility.yml",
                ".github/workflows/ci.yml",
                ".pangrova/scripts/ci_change_scope.py"):
            with self.subTest(path=path):
                self.assertTrue(scope.needs_lance_sdk([path]))
                self.assertTrue(scope.needs_runtime([path]))
                self.assertTrue(scope.needs_native_checks([path]))
                self.assertTrue(scope.needs_python_sdk([path]))

    def test_unrelated_runtime_and_documentation_inputs_do_not_select_lance(self):
        self.assertFalse(scope.needs_lance_sdk([]))
        self.assertFalse(scope.needs_lance_sdk([
            "docs/getting-started/connectors/lance.md",
            "pangrova-worker-native/README.md",
            "pangrova-worker-native/lance-ffi-other/src/lib.rs",
            "pangrova-worker-native/src/lance/LanceBlobInputReaderTest.cpp",
            "pangrova-worker-native/src/lance/LanceBlobInputReader.cpp/child.h",
            "pangrova-worker-native/src/lance/LanceBlobInputLimits.cpp",
            "pangrova-worker-native/src/engine/resource/FileContentIdentityTest.cpp",
            "pangrova-protocol/src/main/proto-other/message.proto",
            "pangrova-protocol/pom.xml",
            ".github/workflows/native-platform.yml",
        ]))

    def test_cli_selects_full_validation_and_renamed_or_deleted_lance_inputs(self):
        with tempfile.TemporaryDirectory() as work:
            def git(*args):
                return subprocess.check_output(["git", *args], cwd=work, text=True).strip()

            def selection(*args):
                output = subprocess.check_output([sys.executable, str(SCRIPT), *args], cwd=work, text=True)
                return dict(line.split("=", 1) for line in output.splitlines())

            git("init", "-q")
            git("config", "user.name", "Gate Test")
            git("config", "user.email", "gate-test@example.invalid")
            path = "pangrova-worker-native/lance-ffi/README.md"
            fixture = Path(work) / path
            fixture.parent.mkdir(parents=True)
            fixture.write_text("fixture\n")
            git("add", path)
            git("commit", "-qm", "base")
            base = git("rev-parse", "HEAD")
            self.assertEqual(selection("--base-ref", base)["lance_sdk"], "false")
            git("mv", path, "README.md")
            git("commit", "-qm", "move outside SDK")
            renamed = selection("--base-ref", base)
            git("rm", "README.md")
            git("commit", "-qm", "remove unrelated README")
            self.assertEqual(selection("--base-ref", "HEAD^")["lance_sdk"], "false")
            for outputs in (renamed, selection("--base-ref", base), selection("--full")):
                for gate in ("lance_sdk", "runtime", "native", "python_sdk"):
                    self.assertEqual(outputs[gate], "true", gate)
                self.assertEqual(len(json.loads(outputs["native_matrix"])), 3)

    def test_only_reusable_call_and_matching_verified_checkout_can_run_the_probes(self):
        workflow = WORKFLOW.read_text()
        triggers = workflow.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
        self.assertEqual([line.strip() for line in triggers.splitlines()
                          if line.startswith("  ") and not line.startswith("   ")], ["workflow_call:"])
        self.assertIn("inputs:\n      verified-sha:", triggers)
        self.assertIn("required: true", triggers)
        self.assertIn("type: string", triggers)
        self.assertNotIn("concurrency:", workflow)
        self.assertNotIn("protocol-contract", workflow)
        self.assertIn("VERIFIED_SHA: ${{ inputs.verified-sha }}", workflow)
        check = 'test "$(git rev-parse HEAD)" = "$VERIFIED_SHA"'
        self.assertLess(workflow.index("actions/checkout@"), workflow.index(check))
        self.assertLess(workflow.index(check), workflow.index("build-lance-ffi.sh"))
        self.assertLess(workflow.index(check), workflow.index("Qualify ordinary sequence"))
        with tempfile.TemporaryDirectory() as work:
            subprocess.run(["git", "init", "-q"], cwd=work, check=True)
            subprocess.run(["git", "-c", "user.name=Gate Test", "-c", "user.email=gate-test@example.invalid",
                            "commit", "--allow-empty", "-qm", "verified checkout"], cwd=work, check=True)
            head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=work).strip()
            for sha, expected in ((head, 0), ("", 1), (head[:12], 1), ("0" * len(head), 1)):
                result = subprocess.run(["bash", "-ec", check], cwd=work, env=dict(os.environ, VERIFIED_SHA=sha))
                self.assertEqual(result.returncode, expected)


if __name__ == "__main__":
    unittest.main()
