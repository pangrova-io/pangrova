"""Exercise release, sanitizer and retained Native artifact checks without a build."""

import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest


ROOT = Path(__file__).resolve().parents[3] / ".github"
RELEASE = (ROOT / "workflows/release.yml").read_text()
SANITIZER = (ROOT / "workflows/native-sanitizer.yml").read_text()
SDK = (ROOT / "actions/prepare-macos-native-sdk/action.yml").read_text()


def step_script(workflow, title):
    body = workflow.split("- name: " + title + "\n", 1)[1].split("\n\n", 1)[0]
    return textwrap.dedent(body.split("run: |\n", 1)[1])


class NativeWorkflowContractsTest(unittest.TestCase):
    def test_linked_oss_qualification_has_its_own_x86_runner_and_artifact(self):
        workflow = (ROOT / "workflows/native-platform.yml").read_text()
        canonical, independent = workflow.split("\n  native-oss-linked:\n", 1)
        independent, aggregate = independent.split("\n  native-validation:\n", 1)
        self.assertIn("!inputs.sdk-only && fromJSON(inputs.platform).name == 'linux-x86_64'", independent)
        self.assertNotIn("needs:", independent)
        self.assertNotIn("actions/cache/save", independent)
        seal = "Seal actual Native OSS qualification artifacts"
        canonical_seal = workflow.split(seal, 1)[1].split("      - name:", 1)[0]
        independent_seal = independent.split(seal, 1)[1].split("      - name:", 1)[0]
        self.assertEqual(canonical_seal.split("        run: |", 1)[1],
                         independent_seal.split("        run: |", 1)[1])
        self.assertLess(independent.index(seal), independent.index('(cd "$sdk/artifact" && sha256sum -c SHA256SUMS)'))
        self.assertNotIn("actions/download-artifact", independent)
        self.assertIn("Run native tests (GTest via CTest)", canonical)
        self.assertNotIn("native-oss-linked-qualification-linux-x86_64", canonical)
        for evidence in ("-DPANGROVA_LINK_OSS_READER=ON", 'sha256sum -c SHA256SUMS',
                         '"$GITHUB_SHA" > "$stage/source.commit"', "sdk-build-",
                         "native-oss-linked-qualification-linux-x86_64"):
            self.assertIn(evidence, independent)
        self.assertIn("needs: [native-build, native-oss-linked]", aggregate)

    def test_native_gate_does_not_accept_incomplete_oss_or_canonical_results(self):
        workflow = (ROOT / "workflows/native-platform.yml").read_text()
        script = step_script(workflow, "Require the platform test job to succeed")
        states = ("success", "failure", "cancelled", "skipped", "queued", "")
        for platform in ("linux-x86_64", "linux-aarch_64", "osx-x86_64", "osx-aarch_64"):
            for native in states:
                for oss in states:
                    with self.subTest(platform=platform, native=native, oss=oss):
                        env = dict(os.environ, PLATFORM=platform, NATIVE_RESULT=native, OSS_RESULT=oss)
                        result = subprocess.run(["bash", "-eu", "-c", script], env=env, capture_output=True)
                        expected = native == "success" and oss == ("success" if platform == "linux-x86_64" else "skipped")
                        self.assertEqual(result.returncode == 0, expected)

    def test_linux_release_uses_only_matching_native_builders(self):
        self.assertNotIn("setup-qemu-action", RELEASE)
        script = step_script(RELEASE, "Build the self-contained Linux production JNI")
        self.assertIn('docker buildx build', script)
        self.assertIn('--platform "$DOCKER_PLATFORM" --target output', script)
        guard = script.split("docker buildx build", 1)[0]
        for arch in ("X64", "ARM64", "unknown"):
            for platform in ("linux/amd64", "linux/arm64"):
                with self.subTest(arch=arch, platform=platform):
                    result = subprocess.run(["bash", "-ec", guard], capture_output=True,
                                            env=dict(os.environ, RUNNER_ARCH=arch, DOCKER_PLATFORM=platform))
                    self.assertEqual(result.returncode == 0, (arch, platform) in {
                        ("X64", "linux/amd64"), ("ARM64", "linux/arm64")})

    def test_sanitizer_must_run_the_expected_preset_after_the_expected_dependency_result(self):
        consumer = SANITIZER.split("\n  native-tests:\n", 1)[1]
        self.assertIn("if: ${{ !cancelled() }}", consumer.split("    steps:", 1)[0])
        self.assertIn("inputs.name == 'asan' && needs.asan-dependencies.result == 'success'", consumer)
        self.assertIn("inputs.name == 'ubsan' && needs.asan-dependencies.result == 'skipped'", consumer)
        title = "Require the requested sanitizer and its dependency stage"
        self.assertLess(consumer.index(title), consumer.index("actions/checkout@"))
        script = step_script(consumer, title)
        for name in ("asan", "ubsan", "ASAN", "unknown", ""):
            for preset in ("dev-asan", "dev-ubsan", "dev-release", ""):
                for ready in ("true", "false", ""):
                    with self.subTest(name=name, preset=preset, ready=ready):
                        result = subprocess.run(["bash", "-ec", script], capture_output=True,
                                                env=dict(os.environ, SANITIZER=name, PRESET=preset,
                                                         STAGE_READY=ready))
                        self.assertEqual(result.returncode == 0, ready == "true" and (name, preset) in {
                            ("asan", "dev-asan"), ("ubsan", "dev-ubsan")})

    def test_retained_sdk_receipt_matches_source_run_before_restore(self):
        self.assertIn("[.path, .head_sha] | @tsv", SDK)
        self.assertIn('echo "revision=$revision" >> "$GITHUB_OUTPUT"', SDK)
        self.assertIn("SOURCE_RUN: ${{ steps.cached-sdk.outputs.run }}", SDK)
        self.assertIn("SOURCE_REVISION: ${{ steps.cached-sdk.outputs.revision }}", SDK)
        script = step_script(SDK, "Verify and restore the selected Native SDK")
        self.assertIn("macos-native-stage.sh restore-cached sdk", script)
        guard = script.split("bash .pangrova/scripts/macos-native-stage.sh", 1)[0]
        revision = "a" * 40
        identity = f"stage=sdk\nrun=37\nrevision={revision}\n"
        receipt = "b" * 64 + "  prefix.tar.gz\n"
        with tempfile.TemporaryDirectory() as work:
            sdk = Path(work) / "macos-sdk"
            sdk.mkdir()
            for metadata, checksums, valid in (
                    (identity, receipt, True),
                    (identity.replace("stage=sdk", "stage=core"), receipt, False),
                    (identity.replace("37", "371"), receipt, False),
                    (identity.replace(revision, "b" * 40), receipt, False),
                    (identity + "run=42\n", receipt, False),
                    ("", receipt, False),
                    (identity, receipt.replace("prefix.tar.gz", "local-prefix.identity"), False),
                    (identity, "", False)):
                with self.subTest(metadata=metadata, checksums=checksums):
                    (sdk / "identity.txt").write_text(metadata)
                    (sdk / "prefix.sha256").write_text(checksums)
                    result = subprocess.run(["bash", "-ec", guard], capture_output=True,
                                            env=dict(os.environ, RUNNER_TEMP=work, SOURCE_RUN="37",
                                                     SOURCE_REVISION=revision))
                    self.assertEqual(result.returncode == 0, valid)

    def test_native_downloads_require_digests_and_checkout_does_not_retain_credentials(self):
        java = (ROOT / "actions/restore-java-native-test-runtime/action.yml").read_text()
        for workflow in (RELEASE, SANITIZER, SDK, java):
            self.assertGreater(workflow.count("actions/download-artifact@"), 0)
            for step in workflow.split("actions/download-artifact@")[1:]:
                self.assertIn("digest-mismatch: error", step.split("\n\n", 1)[0])
        for workflow in (RELEASE, SANITIZER):
            self.assertGreater(workflow.count("actions/checkout@"), 0)
            self.assertEqual(workflow.count("actions/checkout@"), workflow.count("persist-credentials: false"))
        self.assertNotIn(": write", SANITIZER)


if __name__ == "__main__":
    unittest.main()
