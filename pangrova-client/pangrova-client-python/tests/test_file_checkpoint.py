"""FILE checkpoint semantics over real version-conditional HTTP and TLS ranges."""

import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from pangrova import Client, ProtocolError, RequestError
from pangrova.files import FileClient, FileLocation, FileRangeCheckpoint, FileVersion
from test_client import coordinator
from test_files import FileFixture
from test_seekable_file import SparseRangeFixture


def _write_checkpoint(path, checkpoint):
    # The application's own durable state. Do not persist an unconfirmed offset.
    temporary = path.with_suffix(".new")
    with temporary.open("w") as output:
        json.dump(checkpoint.to_dict(), output)
        output.flush()
        os.fsync(output.fileno())
    temporary.replace(path)


def _consume_window(files, checkpoint, sink, *, max_bytes):
    # Commit the bytes before publishing their application-confirmed offset.
    start, stop = checkpoint.next_window(max_bytes)
    offset = start
    with files.open_checkpoint(checkpoint, max_bytes=max_bytes) as chunks:
        for chunk in chunks:
            count = sink.write(chunk)
            if count != len(chunk):
                raise IOError("Incomplete application output")
            offset += count
    if offset != stop:
        raise IOError("Incomplete FILE checkpoint window")
    sink.flush()
    os.fsync(sink.fileno())
    return checkpoint.advance(start, offset)


# Executed by an independent Python process with the same installed SDK and only
# the application's saved progress plus ordinary connection configuration.
_RESUME = """
import json, os, sys, tracemalloc
from pathlib import Path
from pangrova import Client
from pangrova.files import FileClient, FileRangeCheckpoint

url, worker, cert, state, output, window = sys.argv[1:]
state, output, window = Path(state), Path(output), int(window)
checkpoint = FileRangeCheckpoint.from_dict(json.loads(state.read_text()))
assert output.stat().st_size == checkpoint.next_offset - checkpoint.start
with Client(url, token="checkpoint-owner", ca_file=cert) as client:
    files = FileClient(client, worker_origins=[worker], ca_file=cert, chunk_bytes=64 * 1024)
    with output.open("ab") as sink:
        tracemalloc.start()
        while not checkpoint.complete:
            start, stop = checkpoint.next_window(window)
            offset = start
            with files.open_checkpoint(checkpoint, max_bytes=window) as chunks:
                for chunk in chunks:
                    assert len(chunk) <= 64 * 1024
                    assert sink.write(chunk) == len(chunk)
                    offset += len(chunk)
            assert offset == stop
            sink.flush()
            os.fsync(sink.fileno())
            checkpoint = checkpoint.advance(start, offset)
            temporary = state.with_suffix(".new")
            with temporary.open("w") as receipt:
                json.dump(checkpoint.to_dict(), receipt)
                receipt.flush()
                os.fsync(receipt.fileno())
            temporary.replace(state)
        with files.open_checkpoint(checkpoint) as chunks:
            assert list(chunks) == []
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
print(json.dumps({"pid": os.getpid(), "peak_python_bytes": peak, "completed": checkpoint.complete}))
"""


class FileCheckpointTest(unittest.TestCase):
    location = FileLocation("stages", "lake", "media", "incoming", "large.bin")
    large_offset = 100 * 1024 ** 3

    def test_codec_preserves_original_range_exact_identity_and_explicit_progress(self):
        version = FileVersion(self.location, "observed-version", self.large_offset + 4096,
                              '"entity-tag"', "application/octet-stream")
        first = FileRangeCheckpoint.begin(version, start=self.large_offset + 1, stop=version.size - 3)
        self.assertEqual(first.next_window(7), (first.start, first.start + 7))
        candidate = first.advance(first.start, first.start + 7)
        self.assertEqual(first.next_offset, first.start)
        self.assertEqual(candidate.version, version)
        self.assertEqual(candidate.start, first.start)
        self.assertEqual(candidate.stop, first.stop)
        wire = json.loads(json.dumps(candidate.to_dict()))
        restored = FileRangeCheckpoint.from_dict(wire)
        self.assertEqual(restored, candidate)
        wire["file"]["location"]["path"] = "other.bin"
        self.assertEqual(restored.version.location, self.location)
        self.assertEqual(restored.next_window(64 * 1024 * 1024), (restored.next_offset, restored.stop))
        self.assertTrue(restored.advance(restored.next_offset, restored.stop).complete)
        for start, stop in ((True, candidate.stop), (candidate.next_offset - 1, candidate.stop),
                            (candidate.next_offset + 1, candidate.stop), (candidate.next_offset, candidate.next_offset),
                            (candidate.next_offset, candidate.stop + 1), (candidate.next_offset, 1.5)):
            with self.subTest(start=start, stop=stop), self.assertRaises(ValueError):
                candidate.advance(start, stop)
        for amount in (True, 0, -1, 64 * 1024 * 1024 + 1, 1.5):
            with self.subTest(amount=amount), self.assertRaises(ValueError):
                candidate.next_window(amount)

    def test_cross_client_identity_is_exact_for_valid_unicode(self):
        for path in ("images/a b.png", "\u00a0", "tail\u00a0", "emoji/\U0001f600.png"):
            location = FileLocation("stages", "lake", "media", "incoming", path)
            original = FileRangeCheckpoint.begin(FileVersion(location, "opaque-version", 10))
            self.assertEqual(FileRangeCheckpoint.from_dict(json.loads(json.dumps(original.to_dict()))), original)
        for path in (" leading.png", "trailing.png ", "emoji/\ud800", "x\u0085", "x" * 4097):
            with self.subTest(path=repr(path)), self.assertRaises(ValueError):
                FileLocation("stages", "lake", "media", "incoming", path)
        for version in ("", "null", "v\ud800", "v" * 4097):
            with self.subTest(version=repr(version)), self.assertRaises(ValueError):
                FileVersion(self.location, version, 1)
        for value in ("", "tag\u0085", "tag\ud800"):
            with self.subTest(value=repr(value)), self.assertRaises(ValueError):
                FileVersion(self.location, "v1", 1, value)

    def test_bad_checkpoint_encoding_fails_locally(self):
        version = FileVersion(self.location, "v1", 100, None, None)
        base = FileRangeCheckpoint.begin(version, start=1).to_dict()
        mutations = (
            lambda value: value.update(checkpoint_version=True),
            lambda value: value.update(checkpoint_version=2),
            lambda value: value.update(next_offset=101),
            lambda value: value.update(next_offset=True),
            lambda value: value["file"].update(version="null"),
            lambda value: value["file"].update(size=2**63),
            lambda value: value["file"].update(size=True),
            lambda value: value["file"].update(etag=17),
            lambda value: value["file"].update(content_type=False),
            lambda value: value["file"]["location"].update(path="../other"),
            lambda value: value["file"]["location"].update(unexpected=True),
            lambda value: value["file"].update(access_grant="not-a-field"),
            lambda value: value["range"].update(start=0.5),
            lambda value: value["range"].update(stop=1),
            lambda value: value["range"].pop("start"),
            lambda value: value.update(file=None),
        )
        for mutate in mutations:
            value = copy.deepcopy(base)
            mutate(value)
            with self.subTest(value=value), self.assertRaises(ValueError):
                FileRangeCheckpoint.from_dict(value)

    def test_completed_and_empty_checkpoints_do_not_open_grants(self):
        fixture = FileFixture(10)
        with fixture.worker() as worker:
            coord = fixture.coord(worker)
            with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[worker], allow_insecure=True)
                version = FileVersion(self.location, "observed", 10)
                complete = FileRangeCheckpoint.begin(version).advance(0, 10)
                empty = FileRangeCheckpoint.begin(FileVersion(self.location, "empty-observed", 0))
                for done in (complete, empty):
                    self.assertTrue(done.complete)
                    with files.open_checkpoint(done) as chunks:
                        self.assertEqual(list(chunks), [])
                self.assertEqual(coord.requests, [])
                self.assertEqual(fixture.requests, [])

    def test_truncated_range_does_not_advance_or_replay(self):
        fixture = FileFixture(256 * 1024)
        with fixture.worker() as worker:
            coord = fixture.coord(worker)
            with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[worker], allow_insecure=True, chunk_bytes=32 * 1024)
                # This fixture's public HEAD path is explicitly fixed.
                version = files.stat(FileLocation("stages", "lake", "data", "incoming", "images/item.png"))
                checkpoint = FileRangeCheckpoint.begin(version)
                fixture.response_mode = "short"
                with self.assertRaises(ProtocolError):
                    with files.open_checkpoint(checkpoint) as chunks:
                        for _ in chunks:
                            pass
                self.assertEqual(checkpoint.next_offset, 0)
                self.assertFalse(checkpoint.complete)
                self.assertEqual([request[3]["operation"] for request in coord.requests], ["head", "read"])

    def test_real_same_size_new_generation_cannot_resume_old_checkpoint(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "file.bin"
            original = b"A" * 8192
            path.write_bytes(original)
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord) as url, Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True, chunk_bytes=1024)
                    observed = files.stat(self.location)
                    checkpoint = FileRangeCheckpoint.begin(observed)
                    with files.open_checkpoint(checkpoint, max_bytes=4096) as chunks:
                        self.assertEqual(b"".join(chunks), original[:4096])
                    # Receiving bytes itself did not acknowledge any work.
                    self.assertEqual(checkpoint.next_offset, 0)
                    checkpoint = checkpoint.advance(0, 4096)
                    # A real equal-content rewrite can receive a new provider
                    # version with unchanged size and ETag (as in versioned S3).
                    replacement = path.with_suffix(".replacement")
                    replacement.write_bytes(original)
                    replacement.replace(path)
                    self.assertEqual(path.stat().st_size, observed.size)
                    fixture.version = "new-provider-generation"
                    restored = FileRangeCheckpoint.from_dict(json.loads(json.dumps(checkpoint.to_dict())))
                    with self.assertRaises(RequestError) as failure:
                        with files.open_checkpoint(restored) as chunks:
                            next(chunks)
                    self.assertEqual(failure.exception.status, 412)
                    self.assertEqual(restored.next_offset, 4096)
                    self.assertEqual(fixture.ranges, [(0, 4096)])
                    self.assertEqual(fixture.bytes_served, 4096)
                    self.assertEqual(fixture.rejected, 1)
                    self.assertEqual([request[3]["operation"] for request in coord.requests],
                                     ["head", "read", "read"])

    def test_sparse_100_gib_tls_resume_in_independent_process(self):
        root = Path(__file__).parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = str(tls / "localhost-cert.pem"), str(tls / "localhost-key.pem")
        window = 128 * 1024
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            source, sink, state = base / "source.bin", base / "consumed.bin", base / "checkpoint.json"
            with source.open("wb") as original:
                original.truncate(64 * 1024 ** 2)
            if not hasattr(source.stat(), "st_blocks") or source.stat().st_blocks * 512 > 4 * 1024 ** 2:
                self.skipTest("Sparse allocation unavailable on this filesystem")
            block = bytes(range(256)) * 2048
            with source.open("r+b") as original:
                original.seek(self.large_offset)
                original.write(block)
            observed = source.stat()
            self.assertEqual(observed.st_size, self.large_offset + len(block))
            self.assertLess(observed.st_blocks * 512, 4 * 1024 ** 2)
            fixture = SparseRangeFixture(source, self.location)
            with fixture.worker(tls=(cert, key)) as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord, tls=(cert, key)) as url:
                    with Client(url, token="checkpoint-owner", ca_file=cert) as client:
                        files = FileClient(client, worker_origins=[worker], ca_file=cert, chunk_bytes=64 * 1024)
                        first = FileRangeCheckpoint.begin(files.stat(self.location),
                                                         start=self.large_offset + 5, stop=observed.st_size - 7)
                        with sink.open("wb") as output:
                            checkpoint = _consume_window(files, first, output, max_bytes=window)
                        _write_checkpoint(state, checkpoint)
                    wire = json.loads(state.read_text())
                    self.assertEqual(wire["next_offset"], first.start + window)
                    self.assertNotIn(url, state.read_text())
                    self.assertNotIn(worker, state.read_text())
                    for sensitive in ("checkpoint-owner", "range-fixture-grant", "fixture-signature"):
                        self.assertNotIn(sensitive, state.read_text())
                    result = subprocess.run([sys.executable, "-c", _RESUME, url, worker, cert, str(state), str(sink),
                                             str(window)], capture_output=True, text=True, timeout=30, check=True)
                    proof = json.loads(result.stdout)
                    self.assertNotEqual(proof["pid"], os.getpid())
                    self.assertTrue(proof["completed"])
                    self.assertLess(proof["peak_python_bytes"], 8 * 1024 ** 2)
                    restored = FileRangeCheckpoint.from_dict(json.loads(state.read_text()))
                    self.assertEqual(restored, first.advance(first.start, first.stop))
                    expected = block[5:-7]
                    self.assertEqual(sink.stat().st_size, len(expected))
                    self.assertEqual(hashlib.sha256(sink.read_bytes()).digest(), hashlib.sha256(expected).digest())
                    cursor = first.start
                    expected_ranges = []
                    while cursor < first.stop:
                        stop = min(first.stop, cursor + window)
                        expected_ranges.append((cursor, stop))
                        cursor = stop
                    self.assertEqual(fixture.ranges, expected_ranges)
                    self.assertEqual(fixture.bytes_served, len(expected))
                    self.assertEqual(fixture.rejected, 0)
                    self.assertEqual([request[3]["operation"] for request in coord.requests],
                                     ["head"] + ["read"] * len(expected_ranges))
                    self.assertTrue(all(request[2].get("Authorization") == "Bearer checkpoint-owner"
                                        for request in coord.requests))
                    print("FILE checkpoint proof:", json.dumps({
                        "logical_size": observed.st_size, "physical_bytes": observed.st_blocks * 512,
                        "range_bytes": len(expected), "ranges": len(expected_ranges),
                        "child_peak_python_bytes": proof["peak_python_bytes"],
                        "verified_sha256": hashlib.sha256(expected).hexdigest()
                    }, sort_keys=True))


if __name__ == "__main__":
    unittest.main()
