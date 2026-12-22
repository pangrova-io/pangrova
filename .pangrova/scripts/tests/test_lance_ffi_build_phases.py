import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[3] / "pangrova-worker-native/bin/build-lance-ffi.sh"
TARGET = "x86_64-unknown-linux-gnu"
TRANSFER_WARNING = "warning: spurious network error (3 tries remaining): transfer too slow"

CARGO_FIXTURE = """#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
phase = args[0]
with Path(os.environ["CARGO_CALLS"]).open("a") as out:
    out.write(json.dumps(args) + "\\n")
if phase == "fetch":
    print(os.environ["TRANSFER_WARNING"], file=sys.stderr)
    sys.exit(int(os.environ["FETCH_STATUS"]))
if phase == "metadata":
    print("{}")
elif phase in ("build", "rustc"):
    if "--offline" not in args:
        print(os.environ["TRANSFER_WARNING"], file=sys.stderr)
    diagnostic = os.environ["BUILD_DIAGNOSTIC"]
    if diagnostic:
        print(diagnostic, file=sys.stderr)
    status = int(os.environ["BUILD_STATUS"])
    if status:
        sys.exit(status)
    target = args[args.index("--target") + 1]
    archive = Path("target") / target / "release/liblance_c_ffi.a"
    archive.parent.mkdir(parents=True, exist_ok=True)
    archive.write_text("local build fixture")
else:
    sys.exit(98)
"""

PROVENANCE_FIXTURE = """import os
from pathlib import Path
import sys

if sys.argv[1] == "verify-official-resolution":
    sys.stdin.read()
with Path(os.environ["PROVENANCE_CALLS"]).open("a") as out:
    out.write(sys.argv[1] + "\\n")
"""


class LanceFfiBuildPhasesTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.native = self.root / "pangrova-worker-native"
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        self.script = self.native / "bin/build-lance-ffi.sh"
        self.script.parent.mkdir(parents=True)
        shutil.copyfile(SCRIPT, self.script)
        self.write(self.native / "lance-ffi/Cargo.toml", "[package]\nname = 'fixture'\n")
        self.write(self.script.parent / "lance-ffi-provenance.py", PROVENANCE_FIXTURE)
        for name, content in (("cargo", CARGO_FIXTURE), ("rustc", "#!/bin/sh\nexit 0\n")):
            path = self.bin_dir / name
            self.write(path, content)
            path.chmod(0o700)
        self.cargo_calls = self.root / "cargo-calls"
        self.provenance_calls = self.root / "provenance-calls"

    @staticmethod
    def write(path, content):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    def build(self, *, fetch_status=0, build_status=0, diagnostic="", record_link=False, target=TARGET):
        env = os.environ.copy()
        env.update({
            "CI": "false",
            "PATH": str(self.bin_dir) + os.pathsep + env["PATH"],
            "TMPDIR": str(self.root),
            "CARGO_CALLS": str(self.cargo_calls),
            "PROVENANCE_CALLS": str(self.provenance_calls),
            "TRANSFER_WARNING": TRANSFER_WARNING,
            "FETCH_STATUS": str(fetch_status),
            "BUILD_STATUS": str(build_status),
            "BUILD_DIAGNOSTIC": diagnostic,
        })
        return subprocess.run(
            ["bash", "--noprofile", "--norc", str(self.script), "--target", target]
            + (["--record-native-link-flags"] if record_link else []),
            env=env, cwd=self.root, capture_output=True, text=True, timeout=15,
        )

    def cargo_commands(self):
        return [json.loads(line) for line in self.cargo_calls.read_text().splitlines()]

    def assert_not_sealed(self):
        self.assertNotIn("seal", self.provenance_calls.read_text().splitlines())

    def test_link_receipt_mode_uses_one_release_invocation_and_warm_skips_cargo(self):
        self.assertEqual(self.build(record_link=True).returncode, 0)
        fetch, metadata, rustc = self.cargo_commands()
        self.assertEqual(["fetch", "metadata", "rustc"], [value[0] for value in (fetch, metadata, rustc)])
        self.assertIn("--release", rustc)
        self.assertIn("--offline", rustc)
        self.assertEqual(["--", "--print", "native-static-libs"], rustc[-3:])
        self.assertEqual(self.build(record_link=True).returncode, 0)
        self.assertEqual([fetch, metadata, rustc], self.cargo_commands())
        self.assertEqual("read-link-flags", self.provenance_calls.read_text().splitlines()[-1])

    def test_recovered_download_warning_is_outside_strict_compilation(self):
        result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(TRANSFER_WARNING, result.stderr)
        fetch, metadata, build = self.cargo_commands()
        self.assertEqual(fetch, ["fetch", "--color", "never", "--locked", "--target", TARGET])
        self.assertEqual(metadata, ["metadata", "--locked", "--offline", "--format-version", "1",
                                    "--filter-platform", TARGET])
        self.assertEqual(build, ["build", "--color", "never", "--locked", "--offline", "--release",
                                 "--target", TARGET])
        self.assertEqual(self.provenance_calls.read_text().splitlines(),
                         ["capture", "verify-official-resolution", "seal"])

    def test_macos_archive_seals_without_linux_link_arguments(self):
        target = "aarch64-apple-darwin"
        result = self.build(target=target)
        self.assertEqual(result.returncode, 0, result.stderr)
        build = self.cargo_commands()[-1]
        self.assertEqual(build, ["build", "--color", "never", "--locked", "--offline", "--release",
                                 "--target", target])
        self.assertEqual(self.provenance_calls.read_text().splitlines(),
                         ["capture", "verify-official-resolution", "seal"])

    def test_failed_acquisition_never_attempts_compilation(self):
        result = self.build(fetch_status=101)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("dependency acquisition failed", result.stderr)
        self.assertEqual([args[0] for args in self.cargo_commands()], ["fetch"])
        self.assert_not_sealed()

    def test_compiler_warning_is_still_fatal(self):
        result = self.build(diagnostic="warning[unused_variables]: unused variable")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("compilation emitted warnings", result.stderr)
        logs = list(self.root.glob("pangrova-lance-build.*"))
        self.assertEqual(len(logs), 1)
        self.assertIn("warning[unused_variables]", logs[0].read_text())
        self.assertNotIn(TRANSFER_WARNING, logs[0].read_text())
        self.assert_not_sealed()

    def test_plain_compiler_warning_is_still_fatal(self):
        result = self.build(diagnostic="warning: unused function")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("compilation emitted warnings", result.stderr)
        self.assert_not_sealed()

    def test_compiler_error_remains_fatal(self):
        result = self.build(build_status=101, diagnostic="error: could not compile")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("compilation failed", result.stderr)
        self.assert_not_sealed()


if __name__ == "__main__":
    unittest.main()
