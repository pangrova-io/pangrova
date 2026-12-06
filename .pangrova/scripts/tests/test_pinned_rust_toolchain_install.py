import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
import unittest


ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / ".github/actions/setup-native-build/install-pinned-rust-toolchain.py"
MANIFEST = ROOT / "pangrova-worker-native/lance-ffi/rust-toolchain.toml"
PIN = tomllib.loads(MANIFEST.read_text())["toolchain"]
CHANNEL = PIN["channel"]
TARGETS = PIN["targets"]
DNS = (
    "error: could not download file from 'https://static.rust-lang.org/dist/channel-rust-"
    + CHANNEL + ".toml.sha256' to '/tmp/toolchain': error downloading file: "
    "error sending request for url: client error (Connect): dns error: failed to lookup address information"
)
HTTP = "error: could not download file from 'https://static.rust-lang.org/manifest': HTTP status: "

FAKE_TOOL = """#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

tool = Path(sys.argv[0]).name
auto = os.environ.get("RUSTUP_AUTO_INSTALL", "")
path = Path(os.environ["TOOL_REQUESTS"])
previous = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
with path.open("a") as out:
    out.write(json.dumps([tool, sys.argv[1:], auto]) + "\\n")
if tool == "cargo" and auto != "0":
    attempts = sum(call[0] == "cargo" and call[2] != "0" for call in previous)
    sequence = json.loads(os.environ["INSTALL_STEPS"])
    if attempts >= len(sequence):
        sys.exit(98)
    code, output = sequence[attempts]
    print(output)
    sys.exit(code)
if tool == "cargo":
    print("cargo " + os.environ["VERIFY_CARGO_VERSION"])
elif tool == "rustc":
    print("rustc " + os.environ["VERIFY_RUSTC_VERSION"])
elif tool == "rustup" and sys.argv[1:] == ["target", "list", "--installed"]:
    print("\\n".join(json.loads(os.environ["INSTALLED_TARGETS"])))
else:
    sys.exit(99)
"""


class PinnedRustToolchainInstallTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "rust-toolchain.toml").write_text(MANIFEST.read_text())
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        for name in ("cargo", "rustc", "rustup"):
            path = self.bin_dir / name
            path.write_text(FAKE_TOOL)
            path.chmod(0o700)
        self.requests = self.root / "requests"
        self.github_env = self.root / "github-env"

    def run_install(self, steps, targets=None, cargo_version=CHANNEL, rustc_version=CHANNEL):
        env = os.environ.copy()
        env.pop("RUSTUP_AUTO_INSTALL", None)
        env.update({
            "PATH": str(self.bin_dir) + os.pathsep + env["PATH"],
            "TOOL_REQUESTS": str(self.requests),
            "INSTALL_STEPS": json.dumps(steps),
            "VERIFY_CARGO_VERSION": cargo_version,
            "VERIFY_RUSTC_VERSION": rustc_version,
            "INSTALLED_TARGETS": json.dumps(TARGETS if targets is None else targets),
            "GITHUB_ENV": str(self.github_env),
        })
        # Same shell success boundary as the composite Action: guard is
        # published only after the helper verifies the actual contract.
        return subprocess.run(
            ["bash", "--noprofile", "--norc", "-e", "-c",
             '"$1" "$2"; echo "RUSTUP_AUTO_INSTALL=0" >> "$GITHUB_ENV"',
             "rust-test", sys.executable, str(SCRIPT)],
            env=env, cwd=self.root, capture_output=True, text=True, timeout=20,
        )

    def calls(self):
        return [json.loads(line) for line in self.requests.read_text().splitlines()]

    def attempts(self):
        return [call for call in self.calls() if call[0] == "cargo" and call[2] != "0"]

    def assert_verified(self, result, attempts):
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.attempts()), attempts)
        self.assertEqual(self.calls()[-3:], [
            ["cargo", ["--version"], "0"], ["rustc", ["--version"], "0"],
            ["rustup", ["target", "list", "--installed"], "0"],
        ])
        self.assertEqual(self.github_env.read_text(), "RUSTUP_AUTO_INSTALL=0\n")

    def assert_failed(self, result, attempts):
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(len(self.attempts()), attempts)
        self.assertFalse(self.github_env.exists())

    def test_transient_dns_then_verified_install(self):
        result = self.run_install([[1, DNS], [0, f"cargo {CHANNEL}"]])
        self.assert_verified(result, 2)

    def test_persistent_dns_is_bounded_and_fails(self):
        result = self.run_install([[1, DNS]] * 3)
        self.assert_failed(result, 3)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(len(self.calls()), 3)

    def test_transient_http_then_verified_install(self):
        result = self.run_install([[1, HTTP + "503"], [0, f"cargo {CHANNEL}"]])
        self.assert_verified(result, 2)

    def test_checksum_failure_not_retried(self):
        result = self.run_install([[1, DNS + ": checksum mismatch"], [0, f"cargo {CHANNEL}"]])
        self.assert_failed(result, 1)

    def test_certificate_failure_not_retried(self):
        result = self.run_install([[1, DNS + ": invalid peer certificate"], [0, f"cargo {CHANNEL}"]])
        self.assert_failed(result, 1)

    def test_permanent_http_not_retried(self):
        result = self.run_install([[1, HTTP + "404"], [0, f"cargo {CHANNEL}"]])
        self.assert_failed(result, 1)

    def test_unknown_failure_not_retried(self):
        result = self.run_install([[1, "error: unknown toolchain channel"], [0, f"cargo {CHANNEL}"]])
        self.assert_failed(result, 1)

    def test_multiple_errors_one_nontransient_not_retried(self):
        result = self.run_install([[1, DNS + "\nerror: permission denied"], [0, f"cargo {CHANNEL}"]])
        self.assert_failed(result, 1)

    def test_cached_toolchain_only_verified_not_reinstalled(self):
        result = self.run_install([[0, f"cargo {CHANNEL}"]])
        self.assert_verified(result, 1)

    def test_wrong_cargo_version_rejected_without_retry(self):
        result = self.run_install([[0, "cargo 0.0.0"]])
        self.assert_failed(result, 1)

    def test_wrong_verification_cargo_version_rejected(self):
        result = self.run_install([[0, f"cargo {CHANNEL}"]], cargo_version="0.0.0")
        self.assert_failed(result, 1)

    def test_wrong_rustc_version_rejected_without_retry(self):
        result = self.run_install([[0, f"cargo {CHANNEL}"]], rustc_version="0.0.0")
        self.assert_failed(result, 1)

    def test_partial_cache_missing_declared_target_fails_without_reinstall(self):
        result = self.run_install([[0, f"cargo {CHANNEL}"]], targets=TARGETS[:-1])
        self.assert_failed(result, 1)
        self.assertIn(TARGETS[-1], result.stderr)
        self.assertEqual(self.calls()[-1], ["rustup", ["target", "list", "--installed"], "0"])

    def test_command_deadline_fails_nonzero(self):
        spec = importlib.util.spec_from_file_location("pinned_rust_install", SCRIPT)
        install = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(install)
        status, output = install.run_command(
            [sys.executable, "-c", "import time; time.sleep(1)"], os.environ.copy(), 0.01,
        )
        self.assertEqual(status, 124)
        self.assertFalse(install.transient_download_failure(output))


if __name__ == "__main__":
    unittest.main()
