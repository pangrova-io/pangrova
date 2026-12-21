"""Exercise the actual CI artifact selectors against isolated local files."""

import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest
import zipfile


ROOT = Path(__file__).resolve().parents[3]
CI = (ROOT / ".github/workflows/ci.yml").read_text()


def step(name):
    body = CI.split("      - name: " + name + "\n", 1)[1].split("\n      - ", 1)[0]
    return textwrap.dedent(body.split("        run: |\n", 1)[1])


class ArtifactTest(unittest.TestCase):
    def test_only_matching_jni_reaches_the_maven_installer(self):
        script, install = step("Install classifier JAR to local Maven repo").split("mvn -B install:install-file")
        self.assertIn("-DpomFile=pangrova-native-bundle/pom.xml", install)
        self.assertIn('-Dfile="${bundles[0]}"', install)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bundles = root / "native-bundle-jar"
            bundles.mkdir()
            library = root / "libpangrova_native.so"
            library.write_bytes(b"original JNI")

            def verify():
                return subprocess.run(["bash", "-ec", script], cwd=root, capture_output=True,
                                      env=dict(os.environ, NATIVE_LIB_DIR=directory)).returncode

            def package(version):
                with zipfile.ZipFile(bundles / f"pangrova-native-bundle-{version}-linux-x86_64.jar", "w") as jar:
                    jar.writestr("META-INF/native/linux/x86_64/libpangrova_native.so", b"original JNI")

            self.assertNotEqual(verify(), 0)
            package("1.2.3")
            self.assertEqual(verify(), 0)
            library.write_bytes(b"other JNI")
            self.assertNotEqual(verify(), 0)
            library.write_bytes(b"original JNI")
            package("1.2.4")
            self.assertNotEqual(verify(), 0)

    def test_one_cli_and_one_verified_wheel_are_required(self):
        for name, directory, artifact, boundary in (
                ("Verify persistent production client over real HTTP and Flight transport", "tpc-client",
                 "pangrova-client-cli-{}-exec.jar", "python pangrova-testing/"),
                ("Install the tested wheel once for the isolated SQL and Flight probes", "tested-wheel",
                 "pangrova-{}-py3-none-any.whl", "python3 -m venv")):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as root:
                script, _ = step(name).split(boundary)
                folder = Path(root) / directory
                folder.mkdir()
                for count in range(3):
                    if count:
                        (folder / artifact.format(count)).touch()
                    result = subprocess.run(["bash", "-ec", script], cwd=root, capture_output=True,
                                            env=dict(os.environ, RUNNER_TEMP=root))
                    self.assertEqual(result.returncode == 0, count == 1, result.stderr)

    def test_production_regression_checks_the_same_run_wheel_before_expensive_work(self):
        job = CI.split("\n  production-regression:\n", 1)[1]
        download, remainder = job.split("- name: Download the same-run verified Python client", 1)
        self.assertNotIn("restore-java-native-test-runtime", download)
        self.assertNotIn("Set up JDK", download)
        self.assertNotIn("Download the same-run production image", download)
        wheel = remainder.split("\n      - name:", 1)[0]
        self.assertIn("digest-mismatch: error", wheel)
        self.assertNotIn("run-id:", wheel)
        self.assertNotIn("continue-on-error:", wheel)
        self.assertIn("if: failure() && steps.download-tested-wheel.outcome == 'failure'", remainder)
        self.assertIn('rerun its producer on the same revision', remainder)
        producer = CI.split("name: tested-python-sdk\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("retention-days: 3", producer)

    def test_downloads_and_packaged_checks_are_mandatory(self):
        for download in CI.split("uses: actions/download-artifact@v8")[1:]:
            self.assertIn("digest-mismatch: error", download.split("\n      - ", 1)[0])
        self.assertNotIn("0.1.0-SNAPSHOT", CI)
        self.assertLess(CI.index("verify -Pspotbugs-analysis"), CI.index("spotbugs-immutable-filter-test.py"))
        self.assertLess(CI.index("id: daily-tests"), CI.index("packaged-cli-runtime-test.py"))
        self.assertIn('name: tested-python-sdk', CI)
        sdk = (ROOT / ".pangrova/scripts/test-python-sdk.sh").read_text()
        self.assertLess(sdk.index('run_contract_tests "$flight" -I'), sdk.index('cp "$wheel"'))
