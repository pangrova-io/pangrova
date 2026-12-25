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
    def test_native_arm_fixture_jdk_is_pinned_without_runtime_fallback(self):
        workflow = (ROOT / "workflows/native-platform.yml").read_text()
        native = workflow.split("\n  native-build:\n", 1)[1].split("\n  native-oss-linked:\n", 1)[0]
        fixture = native.split("- name: Set up Native fixture JDK\n", 1)[1].split("\n\n", 1)[0]
        platform = "fromJSON(inputs.platform).name == 'linux-aarch_64'"
        self.assertEqual(native.count("actions/setup-java@"), 1)
        self.assertIn("|| " + platform + " && '17.0.21.1.2' || '17' }}", fixture)
        self.assertIn("|| " + platform + " && 'corretto' || 'temurin' }}", fixture)
        self.assertNotIn("continue-on-error", fixture)
        self.assertNotIn("if:", fixture)
        independent = workflow.split("\n  native-oss-linked:\n", 1)[1]
        fixture = independent.split("- name: Set up Native fixture JDK\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("java-version: '17'", fixture)
        self.assertIn("distribution: temurin", fixture)

    def test_macos_native_fixture_jdk_is_exact_and_fail_closed(self):
        workflow = (ROOT / "workflows/native-platform.yml").read_text()
        native = workflow.split("\n  native-build:\n", 1)[1].split("\n  native-oss-linked:\n", 1)[0]
        fetch = step_script(native, "Fetch the exact macOS Native fixture JDK")
        verify = step_script(native, "Verify the installed macOS fixture JDK")
        fixture = native.split("- name: Set up Native fixture JDK\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("osx-aarch_64:arm64)", fetch)
        self.assertIn("osx-x86_64:x86_64)", fetch)
        self.assertIn("2a88ccb044a8fb00957be93245da6357c11b55717511509d147cbcc5d93b2109", fetch)
        self.assertIn("63a1469b52a8063a9f70e539f815093f3a33ef71e6f901b5f43545dbe4e72858", fetch)
        self.assertIn("jdk-17.0.21.1%2B2/OpenJDK17U-jdk_${arch}_mac_hotspot_17.0.21.1_2.tar.gz", fetch)
        self.assertIn("| shasum -a 256 -c -", fetch)
        self.assertIn("'osx' && '17.0.21.1+2'", fixture)
        self.assertIn("'osx' && 'jdkfile'", fixture)
        self.assertIn("format('{0}/native-fixture-jdk.tar.gz', runner.temp)", fixture)
        self.assertIn("force-download: ${{ fromJSON(inputs.platform).os == 'osx' }}", fixture)
        self.assertIn("java.runtime.version = 17.0.21.1+2", verify)
        self.assertIn("java.vendor = Eclipse Adoptium", verify)
        self.assertIn('os.arch = $arch', verify)
        for script in (fetch, verify):
            subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        # A mismatched platform is rejected before any download or installation.
        result = subprocess.run(["bash", "-c", fetch], env={**os.environ, "NATIVE_PLATFORM": "unsupported"},
                                text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Unexpected macOS Native fixture platform", result.stderr)
        # A successful transport with altered bytes is still a rejected archive.
        with tempfile.TemporaryDirectory() as directory:
            tmp = Path(directory)
            (tmp / "uname").write_text('#!/bin/sh\necho arm64\n')
            (tmp / "curl").write_text('#!/bin/sh\nwhile [ "$1" != -o ]; do shift; done\nprintf altered > "$2"\n')
            for command in ("uname", "curl"):
                (tmp / command).chmod(0o755)
            result = subprocess.run(["bash", "-c", fetch],
                                    env={**os.environ, "PATH": f"{tmp}:{os.environ['PATH']}",
                                         "NATIVE_PLATFORM": "osx-aarch_64", "RUNNER_TEMP": directory},
                                    text=True, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual((tmp / "native-fixture-jdk.tar.gz").read_text(), "altered")
            self.assertIn("FAILED", result.stdout)

    def test_linked_oss_qualification_has_its_own_x86_runner_and_artifact(self):
        workflow = (ROOT / "workflows/native-platform.yml").read_text()
        canonical, independent = workflow.split("\n  native-oss-linked:\n", 1)
        independent, aggregate = independent.split("\n  native-validation:\n", 1)
        self.assertIn("!inputs.sdk-only && fromJSON(inputs.platform).name == 'linux-x86_64'", independent)
        self.assertIn("inputs.x86-sdk-result == 'success'", independent)
        self.assertNotIn("needs: native-build", independent)
        self.assertNotIn("actions/cache/save", independent)
        seal = "Seal actual Native OSS qualification artifacts"
        canonical_seal = workflow.split(seal, 1)[1].split("      - name:", 1)[0]
        independent_seal = independent.split(seal, 1)[1].split("      - name:", 1)[0]
        self.assertEqual(canonical_seal.split("        run: |", 1)[1],
                         independent_seal.split("        run: |", 1)[1])
        self.assertLess(independent.index(seal), independent.index('(cd "$sdk/artifact" && sha256sum -c SHA256SUMS)'))
        self.assertEqual(independent.count("./.github/actions/restore-linux-release-sdk"), 1)
        self.assertIn("artifact-id: ${{ inputs.x86-sdk-id }}", independent)
        self.assertIn("cached-id: ${{ inputs.x86-sdk-cached-id }}", independent)
        restore = (ROOT / "actions/restore-linux-release-sdk/action.yml").read_text()
        self.assertEqual(restore.count("actions/download-artifact@v8"), 2)
        self.assertIn("artifact-ids: ${{ inputs.artifact-id }}", restore)
        self.assertIn("artifact-ids: ${{ inputs.cached-id }}", restore)
        self.assertNotIn("java-native-test-runtime-linux-x86_64", independent)
        self.assertIn("Run native tests (GTest via CTest)", canonical)
        self.assertNotIn("native-oss-linked-qualification-linux-x86_64", canonical)
        for evidence in ("-DPANGROVA_LINK_OSS_READER=ON", 'sha256sum -c SHA256SUMS',
                         '"$GITHUB_SHA" > "$stage/source.commit"', "sdk-build-",
                         "native-oss-linked-qualification-linux-x86_64"):
            self.assertIn(evidence, independent)
        self.assertIn("needs: [macos-native-sdk, linux-native-sdk, native-build, native-oss-linked]", aggregate)

    def test_native_gate_does_not_accept_incomplete_oss_or_canonical_results(self):
        workflow = (ROOT / "workflows/native-platform.yml").read_text()
        script = step_script(workflow, "Require the platform test job to succeed")
        states = ("success", "failure", "cancelled", "skipped", "queued", "")
        for platform in ("linux-x86_64", "linux-aarch_64", "osx-x86_64", "osx-aarch_64"):
            for native in states:
                for oss in states:
                    for sdk in states:
                        for linux_sdk in states:
                            with self.subTest(platform=platform, native=native, oss=oss, sdk=sdk,
                                              linux_sdk=linux_sdk):
                                env = dict(os.environ, PLATFORM=platform, NATIVE_RESULT=native,
                                           OSS_RESULT=oss, SDK_RESULT=sdk, LINUX_SDK_RESULT=linux_sdk,
                                           X86_SDK_RESULT="success" if platform == "linux-x86_64" else "skipped")
                                result = subprocess.run(["bash", "-eu", "-c", script], env=env, capture_output=True)
                                expected = (native == "success"
                                            and oss == ("success" if platform == "linux-x86_64" else "skipped")
                                            and sdk == ("success" if platform.startswith("osx-") else "skipped")
                                            and linux_sdk == ("success" if platform == "linux-aarch_64" else "skipped"))
                                self.assertEqual(result.returncode == 0, expected)

    def test_x86_shared_sdk_is_exclusive_and_sanitizers_remain_independent(self):
        workflow = (ROOT / "workflows/native-platform.yml").read_text()
        ci = (ROOT / "workflows/ci.yml").read_text()
        script = step_script(workflow, "Require the platform test job to succeed")
        for platform, mac, arm in (("linux-x86_64", "skipped", "skipped"),
                                   ("linux-aarch_64", "skipped", "success"),
                                   ("osx-x86_64", "success", "skipped")):
            for shared in ("success", "failure", "cancelled", "skipped", "queued", ""):
                env = dict(os.environ, PLATFORM=platform, NATIVE_RESULT="success",
                           OSS_RESULT="success" if platform == "linux-x86_64" else "skipped",
                           SDK_RESULT=mac, LINUX_SDK_RESULT=arm, X86_SDK_RESULT=shared)
                actual = subprocess.run(["bash", "-eu", "-c", script], env=env, capture_output=True)
                self.assertEqual(actual.returncode == 0, shared == ("success" if platform == "linux-x86_64" else "skipped"))
        asan, ubsan = ci.split("\n  native-asan:\n", 1)[1].split("\n  native-ubsan:\n", 1)
        ubsan, gate = ubsan.split("\n  native-sanitizers:\n", 1)
        self.assertNotIn("linux-x86-release-sdk", asan)
        self.assertIn("needs: [change-scope, iceberg-sdk, linux-x86-release-sdk]", ubsan)
        self.assertIn("sdk-id: ${{ needs.linux-x86-release-sdk.outputs.sdk_artifact_id }}", ubsan)
        self.assertIn("needs: [change-scope, native-asan, native-ubsan]", gate)
        script = step_script(ci, "Require both original sanitizer jobs")
        for a in ("success", "failure", "cancelled", "skipped", ""):
            for u in ("success", "failure", "cancelled", "skipped", ""):
                actual = subprocess.run(["bash", "-eu", "-c", script], env=dict(os.environ, ASAN=a, UBSAN=u), capture_output=True)
                self.assertEqual(actual.returncode == 0, a == u == "success")

    def test_sdk_qualification_requires_complete_exclusive_handoff(self):
        workflow = (ROOT / "workflows/macos-native-sdk.yml").read_text()
        script = step_script(workflow, "Require complete cold or cached SDK identity")
        good_cold = {"CORE_RESULT": "success", "SDK_RESULT": "success",
                     "CORE": "1", "SDK": "2"}
        good_cached = {"CORE_RESULT": "success", "SDK_RESULT": "skipped",
                       "CACHE_RUN": "4", "CACHE_REV": "a" * 40, "CACHE_ID": "5"}
        for values, valid in (
                (good_cold, True), (good_cached, True),
                ({**good_cold, "CORE_RESULT": "cancelled"}, False),
                ({**good_cold, "SDK_RESULT": "failure"}, False),
                ({**good_cold, "SDK": ""}, False),
                ({**good_cached, "SDK_RESULT": "success"}, False),
                ({**good_cached, "CACHE_ID": ""}, False),
                ({**good_cached, "CORE": "3"}, False),
                ({**good_cold, "CACHE_REV": "a" * 40}, False)):
            with self.subTest(values=values):
                env = dict(os.environ, **dict.fromkeys(
                    ("CORE_RESULT", "SDK_RESULT", "CORE", "SDK", "CACHE_RUN", "CACHE_REV", "CACHE_ID"), ""))
                env.update(values)
                result = subprocess.run(["bash", "-eu", "-c", script], env=env, capture_output=True)
                self.assertEqual(result.returncode == 0, valid)

    def test_stage_routes_fail_closed_before_any_artifact_download(self):
        script = step_script(SDK, "Require an unambiguous stage handoff")
        fields = ("CORE", "SDK", "CACHE_RUN", "CACHE_REV", "CACHE_ID")
        valid_cache = {"CACHE_RUN": "21", "CACHE_REV": "a" * 40, "CACHE_ID": "51"}
        for phase, vals, accepted in (
                ("core", {}, True), ("core", {"CORE": "4"}, False),
                ("sdk", {"CORE": "4"}, True), ("sdk", {}, False),
                ("sdk", {"CORE": "invalid"}, False),
                ("restore", {"SDK": "5"}, True), ("restore", valid_cache, True),
                ("restore", {}, False), ("restore", {"SDK": "5", **valid_cache}, False),
                ("restore", {**valid_cache, "CACHE_ID": ""}, False),
                ("restore", {**valid_cache, "CACHE_REV": "bad"}, False),
                ("unknown", {}, False)):
            with self.subTest(phase=phase, vals=vals):
                env = dict(os.environ, **dict.fromkeys(fields, ""), PHASE=phase)
                env.update(vals)
                result = subprocess.run(["bash", "-eu", "-c", script], env=env, capture_output=True)
                self.assertEqual(result.returncode == 0, accepted)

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
        self.assertIn("SOURCE_RUN: ${{ inputs.cached-sdk-run }}", SDK)
        self.assertIn("SOURCE_REVISION: ${{ inputs.cached-sdk-revision }}", SDK)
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
        for workflow in (RELEASE, SANITIZER, SDK, java, (ROOT / "actions/restore-linux-release-sdk/action.yml").read_text()):
            self.assertGreater(workflow.count("actions/download-artifact@"), 0)
            for step in workflow.split("actions/download-artifact@")[1:]:
                self.assertIn("digest-mismatch: error", step.split("\n\n", 1)[0])
        for workflow in (RELEASE, SANITIZER):
            self.assertGreater(workflow.count("actions/checkout@"), 0)
            self.assertEqual(workflow.count("actions/checkout@"), workflow.count("persist-credentials: false"))
        self.assertNotIn(": write", SANITIZER)


if __name__ == "__main__":
    unittest.main()
