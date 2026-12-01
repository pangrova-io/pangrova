"""Local real loopback FILE and pure admission tests; not a production cloud run."""

import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

from pangrova import Client, PangrovaError
from pangrova.files import FileClient, FileLocation, FileVersion
from file_consumer import MIN_FILE_BYTES, read_version_receipt, scan_file, validate_bounds, version_digest
# Reuse the same committed, actual local TLS and range fixture as the SDK tests.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from test_client import coordinator
from test_seekable_file import SparseRangeFixture


class FullFileConsumerContractTest(unittest.TestCase):
    location = FileLocation("stages", "lake", "media", "landing", "fixture.bin")

    def _run(self, *, expected=None, replace_after=None, rss_limit=256 * 1024 ** 2):
        root = Path(__file__).resolve().parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = str(tls / "localhost-cert.pem"), str(tls / "localhost-key.pem")
        data = b"actual bounded file bytes"
        expected = hashlib.sha256(data).hexdigest() if expected is None else expected
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "source.bin"
            path.write_bytes(data)
            fixture = SparseRangeFixture(path, self.location)
            fixture.replace_after = replace_after
            with fixture.worker(tls=(cert, key)) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, (cert, key)) as url, Client(url, token="fixture", ca_file=cert) as client:
                    files = FileClient(client, worker_origins=[worker], ca_file=cert, chunk_bytes=3)
                    version = files.stat(self.location)
                    try:
                        result = scan_file(files, version, expected, window_bytes=8, chunk_bytes=3,
                                           rss_limit=rss_limit, timeout_seconds=30.0)
                    except (AssertionError, PangrovaError) as error:
                        result = error
            return data, fixture, coord, version, result

    def test_actual_full_tls_fixture_read_preserves_exact_bytes_and_window_limits(self):
        data, fixture, coord, observed, result = self._run()
        self.assertIsInstance(result, dict)
        self.assertEqual(result["client_delivered_bytes"], len(data))
        self.assertEqual(result["actual_sha256"], hashlib.sha256(data).hexdigest())
        self.assertEqual(result["file_version_receipt_sha256"], version_digest(observed))
        self.assertEqual(result["range_windows"], (len(data) + 7) // 8)
        self.assertLessEqual(result["max_window_bytes"], 8)
        self.assertLessEqual(result["max_chunk_bytes"], 3)
        self.assertEqual(fixture.bytes_served, len(data))
        self.assertEqual(fixture.ranges, [(start, min(start + 8, len(data))) for start in range(0, len(data), 8)])
        self.assertEqual([request[3]["operation"] for request in coord.requests],
                         ["head"] + ["read"] * len(fixture.ranges))
        self.assertIsNone(result["provider_physical_read_bytes"])
        self.assertIsNone(result["provider_network_bytes"])

    def test_known_digest_mismatch_and_changed_current_version_never_qualify(self):
        data, fixture, _, _, result = self._run(expected="a" * 64)
        self.assertIsInstance(result, AssertionError)
        self.assertEqual(fixture.bytes_served, len(data))
        _, changed, coord, _, result = self._run(replace_after=1)
        self.assertIsInstance(result, PangrovaError)
        self.assertEqual(changed.bytes_served, 8)
        self.assertEqual([request[3]["operation"] for request in coord.requests], ["head", "read", "read"])

    def test_resource_limit_fails_before_any_body_request(self):
        _, fixture, coord, _, result = self._run(rss_limit=1)
        self.assertIsInstance(result, AssertionError)
        self.assertEqual(fixture.bytes_served, 0)
        self.assertEqual([request[3]["operation"] for request in coord.requests], ["head"])

    def test_exact_receipt_and_operator_bounds_are_canonical(self):
        observed = FileVersion(self.location, "fixture", MIN_FILE_BYTES, '"etag"')
        validate_bounds(observed, MIN_FILE_BYTES, 1024, 128)
        for bounds in ((MIN_FILE_BYTES - 1, 1024, 128), (MIN_FILE_BYTES, 8, 9),
                       (MIN_FILE_BYTES, 64 * 1024**2 + 1, 128)):
            with self.subTest(bounds=bounds), self.assertRaises(AssertionError):
                validate_bounds(observed, *bounds)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "version.json"
            path.write_text(json.dumps(observed.to_dict()), encoding="utf-8")
            self.assertEqual(read_version_receipt(path), observed)
            path.write_text(json.dumps(observed.to_dict()).replace(
                '"version": "fixture"', '"version": "fixture", "version": "other"'), encoding="utf-8")
            with self.assertRaises(ValueError):
                read_version_receipt(path)


if __name__ == "__main__":
    unittest.main()
