"""Real bounded TLS media consumption and application-owned local recovery."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import tracemalloc
import unittest
from unittest.mock import patch
import wave

from pangrova import Client
from pangrova.files import FileClient, FileLocation, FileRangeCheckpoint
from test_client import coordinator
from test_files import FileFixture
from test_seekable_file import SparseRangeFixture, media_corpus

ROOT = Path(__file__).resolve().parents[3]
EXAMPLES = ROOT / "examples/python"
sys.path.insert(0, str(EXAMPLES))
import stream_file


def digest(source):
    result = hashlib.sha256()
    while chunk := source.read(64 * 1024):
        result.update(chunk)
    return result.digest()


class CheckpointedFileExampleTest(unittest.TestCase):
    location = FileLocation("stages", "lake", "data", "incoming", "images/item.png")

    def test_real_media_download_restarts_in_a_fresh_process(self):
        location = FileLocation("stages", "lake", "data", "incoming", "audio/sample.wav")
        tls_dir = ROOT / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        tls = tuple(str(tls_dir / filename) for filename in ("localhost-cert.pem", "localhost-key.pem"))
        width = 64 * 1024
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            media = base / "sample.wav"
            media.write_bytes(media_corpus()["audio/sample.wav"])
            fixture = SparseRangeFixture(media, location)
            work = base / "download"
            state = work / "checkpoint.json"
            with fixture.worker(tls) as worker:
                with coordinator(fixture.coordinator(worker), tls) as url:
                    with Client(url, token="fixture-token", ca_file=tls[0]) as client:
                        files = FileClient(client, worker_origins=[worker], ca_file=tls[0], chunk_bytes=16 * 1024)
                        persist = stream_file.durable_receipt

                        def interrupt_after_commit(path, candidate):
                            persist(path, candidate)
                            if candidate.next_offset == width:
                                raise InterruptedError("application paused after confirmed window")

                        tracemalloc.start()
                        try:
                            with patch.object(stream_file, "durable_receipt", interrupt_after_commit):
                                with self.assertRaises(InterruptedError):
                                    stream_file.download_checkpointed(files, location, work, window_bytes=width)
                            _, peak = tracemalloc.get_traced_memory()
                        finally:
                            tracemalloc.stop()
                        self.assertLess(peak, 2 * 1024 * 1024)
                        self.assertFalse((work / "payload").exists())
                        confirmed = FileRangeCheckpoint.from_dict(json.loads(state.read_text(encoding="utf-8")))
                        self.assertEqual(width, confirmed.next_offset)
                        self.assertEqual(width, (work / "payload.part").stat().st_size)
                        # Model an ordinary stop after receiving/writing a chunk
                        # but before its whole window was durably acknowledged.
                        with files.open_checkpoint(confirmed, max_bytes=width) as chunks:
                            chunk = next(chunks)
                            with (work / "payload.part").open("ab") as sink:
                                sink.write(chunk)
                                sink.flush()
                                os.fsync(sink.fileno())

                    env = dict(os.environ, PANGROVA_URL=url, PANGROVA_TOKEN="fixture-token",
                               PANGROVA_REST_CA=tls[0], PANGROVA_FILE_CA=tls[0])
                    cmd = [sys.executable, str(EXAMPLES / "stream_file.py"),
                           "--kind", location.kind, "--catalog", location.catalog, "--schema", location.schema,
                           "--space", location.space, "--path", location.path, "--worker-origin", worker,
                           "resume-download", "--directory", str(work), "--window-bytes", str(width)]
                    result = subprocess.run(cmd, env=env, timeout=30, capture_output=True, text=True)
                    self.assertEqual(0, result.returncode, result.stderr)
                    self.assertEqual((width, width * 2), fixture.ranges[1])
                    self.assertEqual((width, width * 2), fixture.ranges[2])
                    self.assertFalse((work / "payload.part").exists())
                    with (work / "payload").open("rb") as saved, media.open("rb") as original:
                        self.assertEqual(digest(original), digest(saved))
                    with wave.open(str(work / "payload"), "rb") as audio:
                        self.assertEqual(16_000, audio.getframerate())
                        self.assertEqual(262_144, audio.getnframes())
                    complete = FileRangeCheckpoint.from_dict(json.loads(state.read_text(encoding="utf-8")))
                    self.assertTrue(complete.complete)
                    self.assertEqual(confirmed.version, complete.version)
                    calls = len(fixture.ranges)
                    # Completed local output can be discovered without a new range.
                    result = subprocess.run(cmd, env=env, timeout=30, capture_output=True, text=True)
                    self.assertEqual(0, result.returncode, result.stderr)
                    self.assertEqual(calls, len(fixture.ranges))

    def test_empty_current_file_is_conditionally_observed_before_publication(self):
        fixture = FileFixture(0)
        with tempfile.TemporaryDirectory() as tmp, fixture.worker() as worker:
            work = Path(tmp) / "download"
            with coordinator(fixture.coord(worker)) as url, Client(url, allow_insecure=True) as client:
                files = FileClient(client, worker_origins=[worker], allow_insecure=True)
                version = stream_file.download_checkpointed(files, self.location, work)
                self.assertEqual(0, version.size)
                self.assertEqual(b"", (work / "payload").read_bytes())
                self.assertEqual(1, sum(record[0] == "GET" for record in fixture.requests))
                with self.assertRaises(FileExistsError):
                    stream_file.download_checkpointed(files, self.location, work)
