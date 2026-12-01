import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[3] / "pangrova-worker-native/bin/prepare-lance-sdk.sh"
PAYLOAD = b"fixed offline archive fixture\n"

# Model the exit code and HTTP status contract of curl without reaching the
# network. The real obtain_archive function verifies the actual output bytes.
CURL_FIXTURE = """#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

argv = sys.argv[1:]
requests = Path(os.environ["CURL_REQUESTS"])
calls = requests.read_text().splitlines() if requests.exists() else []
output = Path(argv[argv.index("--output") + 1])
with requests.open("a") as out:
    out.write(json.dumps({"args": argv, "output_exists": output.exists()}) + "\\n")
steps = json.loads(os.environ["CURL_STEPS"])
if len(calls) >= len(steps):
    sys.exit(98)
code, status, payload = steps[len(calls)]
if payload is not None:
    output.write_bytes(bytes.fromhex(payload))
if "--write-out" in argv:
    print(status, end="")
sys.exit(code)
"""

SLEEP_FIXTURE = """#!/usr/bin/env bash
printf '%s\\n' "$1" >> "$SLEEP_REQUESTS"
"""


class PrepareLanceSdkDownloadTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        for name, source in (("curl", CURL_FIXTURE), ("sleep", SLEEP_FIXTURE)):
            path = self.bin_dir / name
            path.write_text(source)
            path.chmod(0o700)
        self.requests = self.root / "requests"
        self.sleeps = self.root / "sleeps"
        self.output = self.root / "fixture.crate"
        self.expected = hashlib.sha256(PAYLOAD).hexdigest()
        self.cargo_home = self.root / "cargo"
        self.pangrova_home = self.root / "pangrova"
        self.owned_archive = self.pangrova_home / "lance-sdk-archives" / (self.expected + ".crate")

    def run_download(self, steps):
        env = os.environ.copy()
        env.update({
            "PATH": str(self.bin_dir) + os.pathsep + env["PATH"],
            "CARGO_HOME": str(self.cargo_home),
            "PANGROVA_HOME": str(self.pangrova_home),
            "CURL_REQUESTS": str(self.requests),
            "SLEEP_REQUESTS": str(self.sleeps),
            "CURL_STEPS": json.dumps(steps),
        })
        return subprocess.run(
            ["bash", "--noprofile", "--norc", "-c",
             'source "$1"; obtain_archive fixture "$2" "$3"',
             "download-test", str(SCRIPT), self.expected, str(self.output)],
            env=env, cwd=self.root, capture_output=True, text=True, timeout=10,
        )

    def calls(self):
        if not self.requests.exists():
            return []
        return [json.loads(line) for line in self.requests.read_text().splitlines()]

    def backoffs(self):
        return self.sleeps.read_text().splitlines() if self.sleeps.exists() else []

    def assert_downloaded(self, result):
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_bytes(), PAYLOAD)

    def test_transient_dns_then_verified_success(self):
        result = self.run_download([[6, "000", None], [0, "200", PAYLOAD.hex()]])
        self.assert_downloaded(result)
        self.assertEqual(len(self.calls()), 2)
        self.assertEqual(self.backoffs(), ["2"])

    def test_persistent_dns_is_bounded_and_respects_original_exit(self):
        result = self.run_download([[6, "000", None]] * 3)
        self.assertEqual(result.returncode, 6, result.stderr)
        self.assertEqual(len(self.calls()), 3)
        self.assertEqual(self.backoffs(), ["2", "4"])
        self.assertFalse(self.output.exists())
        for call in self.calls():
            args = call["args"]
            self.assertIn("--fail", args)
            self.assertEqual(args[args.index("--connect-timeout") + 1], "30")
            self.assertEqual(args[args.index("--max-time") + 1], "120")

    def test_partial_transfer_is_discarded_before_retry(self):
        result = self.run_download([[18, "200", b"partial".hex()], [0, "200", PAYLOAD.hex()]])
        self.assert_downloaded(result)
        self.assertEqual(len(self.calls()), 2)
        self.assertFalse(self.calls()[1]["output_exists"])

    def test_persistent_partial_transfer_leaves_no_staging_file(self):
        result = self.run_download([[18, "200", b"partial".hex()]] * 3)
        self.assertEqual(result.returncode, 18)
        self.assertEqual(len(self.calls()), 3)
        self.assertFalse(self.output.exists())
        self.assertTrue(all(not call["output_exists"] for call in self.calls()))

    def test_transient_http_then_verified_success(self):
        result = self.run_download([[22, "503", None], [0, "200", PAYLOAD.hex()]])
        self.assert_downloaded(result)
        self.assertEqual(len(self.calls()), 2)

    def test_nontransient_http_not_retried(self):
        result = self.run_download([[22, "404", None], [0, "200", PAYLOAD.hex()]])
        self.assertEqual(result.returncode, 22)
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.backoffs(), [])

    def test_nontransient_certificate_failure_not_retried(self):
        result = self.run_download([[60, "000", None], [0, "200", PAYLOAD.hex()]])
        self.assertEqual(result.returncode, 60)
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.backoffs(), [])

    def test_local_write_failure_not_retried(self):
        result = self.run_download([[23, "200", b"partial".hex()], [0, "200", PAYLOAD.hex()]])
        self.assertEqual(result.returncode, 23)
        self.assertEqual(len(self.calls()), 1)
        self.assertFalse(self.output.exists())
        self.assertEqual(self.backoffs(), [])

    def test_checksum_mismatch_never_retried(self):
        result = self.run_download([[0, "200", b"wrong".hex()], [0, "200", PAYLOAD.hex()]])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Pinned SDK archive checksum differs: fixture", result.stderr)
        self.assertFalse(self.output.exists())
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.backoffs(), [])

    def test_valid_cache_never_contacts_network(self):
        cache = self.cargo_home / "registry/cache/fixture-registry"
        cache.mkdir(parents=True)
        (cache / "fixture-0.20.0.crate").write_bytes(PAYLOAD)
        result = self.run_download([])
        self.assert_downloaded(result)
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.backoffs(), [])
        self.assertEqual(self.owned_archive.read_bytes(), PAYLOAD)

    def test_bad_cache_is_not_changed_or_trusted(self):
        cache = self.cargo_home / "registry/cache/fixture-registry"
        cache.mkdir(parents=True)
        wrong = cache / "fixture-0.20.0.crate"
        wrong.write_bytes(b"bad cached payload")
        result = self.run_download([[6, "000", None], [0, "200", PAYLOAD.hex()]])
        self.assert_downloaded(result)
        self.assertEqual(wrong.read_bytes(), b"bad cached payload")
        self.assertEqual(len(self.calls()), 2)


    def test_cold_download_populates_owned_cache_and_warm_read_is_offline(self):
        self.assert_downloaded(self.run_download([[0, "200", PAYLOAD.hex()]]))
        self.assertEqual(self.owned_archive.read_bytes(), PAYLOAD)
        self.output.unlink()
        self.assert_downloaded(self.run_download([]))
        self.assertEqual(len(self.calls()), 1)

    def test_corrupt_owned_cache_refills_only_verified_bytes(self):
        self.owned_archive.parent.mkdir(parents=True)
        self.owned_archive.write_bytes(b"corrupt")
        self.assert_downloaded(self.run_download([[0, "200", PAYLOAD.hex()]]))
        self.assertEqual(self.owned_archive.read_bytes(), PAYLOAD)
        self.assertEqual(list(self.owned_archive.parent.iterdir()), [self.owned_archive])

    def test_failed_transfer_never_publishes_owned_cache(self):
        result = self.run_download([[6, "000", None]] * 3)
        self.assertEqual(result.returncode, 6)
        self.assertFalse(self.owned_archive.exists())
        self.assertEqual(list(self.owned_archive.parent.iterdir()), [])

    def test_checksum_mismatch_never_publishes_owned_cache(self):
        result = self.run_download([[0, "200", b"wrong".hex()]])
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.owned_archive.exists())
        self.assertEqual(list(self.owned_archive.parent.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
