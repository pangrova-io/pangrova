"""Test the exact protocol cache identity and publication order without a network."""
from pathlib import Path
import hashlib
import os
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[3]
ACTION = ROOT / ".github/actions/prepare-proto-toolchain/action.yml"


def step_script(name):
    text = ACTION.read_text()
    match = re.search(r"    - name: " + re.escape(name)
                      + r"\n(?:[\s\S]*?)      run: \|\n((?:(?: {8}[^\n]*\n)|\n)+)", text)
    if not match:
        raise AssertionError(f"Missing actual cache step: {name}")
    return textwrap.dedent(match.group(1))


class ProtoToolchainCacheTest(unittest.TestCase):
    def test_key_depends_on_pin_and_platform_not_reactor_pom(self):
        with tempfile.TemporaryDirectory() as space:
            work = Path(space)
            env = dict(os.environ, GITHUB_WORKSPACE=space, GITHUB_OUTPUT=str(work / "out"),
                       TOOLCHAIN_SCRIPT_SHA="a" * 64, RUNNER_OS="Linux", RUNNER_ARCH="X64",
                       MAVEN_REPO_LOCAL=str(work / "maven"))
            script = step_script("Resolve exact protocol toolchain cache identity")

            def identity(version, other):
                (work / "pom.xml").write_text(
                    f"<project>\n<protobuf.version>{version}</protobuf.version>\n<name>{other}</name>\n</project>")
                (work / "out").write_text("")
                subprocess.run(["bash", "-c", script], env=env, check=True)
                return (work / "out").read_text()

            original = identity("4.36.2", "first")
            self.assertEqual(original, identity("4.36.2", "unrelated project edit"))
            self.assertNotEqual(original, identity("4.36.3", "first"))
            self.assertIn("pangrova-proto-tools-v1-Linux-X64-4.36.2-" + "a" * 64, original)
            self.assertIn("/com/google/protobuf/protoc/4.36.2", original)
            self.assertIn("/com/google/protobuf/protobuf-java/4.36.2", original)

    def test_original_artifacts_are_checked_before_reuse(self):
        with tempfile.TemporaryDirectory() as space:
            work = Path(space)
            repo = work / "repo"
            version = "4.36.2"
            protoc = repo / "protoc" / version / f"protoc-{version}-linux-x86_64.exe"
            jar = repo / "protobuf-java" / version / f"protobuf-java-{version}.jar"
            for file, content in ((protoc, b"isolated compiler fixture"), (jar, b"isolated runtime fixture")):
                file.parent.mkdir(parents=True)
                file.write_bytes(content)
            gate = work / ".pangrova/scripts/proto-descriptor-diff.sh"
            gate.parent.mkdir(parents=True)
            gate.write_text('set -eu\ntest "$1" = --prepare-only\nprintf x >> "$GITHUB_WORKSPACE/calls"\n')
            env = dict(os.environ, GITHUB_WORKSPACE=space, PROTO_REPO=str(repo), PROTO_VERSION=version,
                       CACHE_HIT="false")
            script = step_script("Prepare the original pinned Maven artifacts")
            subprocess.run(["bash", "-c", script], env=env, check=True)
            stamp = protoc.parent / "pangrova-toolchain.sha256"
            self.assertIn(hashlib.sha256(protoc.read_bytes()).hexdigest(), stamp.read_text())
            self.assertIn(hashlib.sha256(jar.read_bytes()).hexdigest(), stamp.read_text())
            env["CACHE_HIT"] = "true"
            subprocess.run(["bash", "-c", script], env=env, check=True)
            self.assertEqual("xx", (work / "calls").read_text())
            # A damaged cache is an explicit integrity failure, not a reason to use a different tool.
            jar.write_bytes(b"damaged fixture")
            failed = subprocess.run(["bash", "-c", script], env=env, capture_output=True)
            self.assertNotEqual(failed.returncode, 0)
            self.assertEqual("xx", (work / "calls").read_text())

    def test_one_verified_descriptor_gate_feeds_the_lance_checkout(self):
        ci = (ROOT / ".github/workflows/ci.yml").read_text()
        lance = (ROOT / ".github/workflows/lance-sdk-compatibility.yml").read_text()
        lint, sdk = ci.split("  lint:\n", 1)[1].split("  lance-sdk:\n", 1)
        sdk = sdk.split("  static-analysis:\n", 1)[0]
        restore = lint.index("uses: ./.github/actions/prepare-proto-toolchain")
        verify = lint.index("bash .pangrova/scripts/proto-descriptor-diff.sh", restore)
        semantic = lint.index("bash .pangrova/scripts/tests/proto-descriptor-semantic-test.sh", verify)
        identity = lint.index('test "$sha" = "$GITHUB_SHA"', semantic)
        receipt = lint.index('echo "sha=$sha" >> "$GITHUB_OUTPUT"', identity)
        save = lint.index("uses: actions/cache/save@v6", receipt)
        self.assertIn("success() &&", lint[receipt:save])
        self.assertIn("protocol_sha: ${{ steps.protocol.outputs.sha }}", lint)
        self.assertIn("needs: [change-scope, lint]", sdk)
        self.assertIn("if: needs.change-scope.outputs.lance_sdk == 'true'", sdk)
        self.assertIn("uses: ./.github/workflows/lance-sdk-compatibility.yml", sdk)
        self.assertIn("verified-sha: ${{ needs.lint.outputs.protocol_sha }}", sdk)
        self.assertNotIn("prepare-proto-toolchain", lance)
        self.assertIn("VERIFIED_SHA: ${{ inputs.verified-sha }}", lance)
        self.assertLess(lance.index('test "$(git rev-parse HEAD)" = "$VERIFIED_SHA"'),
                        lance.index('bash pangrova-worker-native/bin/build-lance-ffi.sh'))
        self.assertNotIn("restore-keys:", ACTION.read_text())
        self.assertIn('"${MAVEN_BIN}" -C -q',
                      (ROOT / ".pangrova/scripts/proto-descriptor-diff.sh").read_text())


if __name__ == "__main__":
    unittest.main()
