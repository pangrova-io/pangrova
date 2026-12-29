"""Real file-backed loopback range adapter contract, including a sparse 100 GiB ZIP64 media corpus."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import struct
import ssl
import tempfile
import threading
import tracemalloc
import unittest
from urllib.parse import parse_qs, urlsplit
import wave
import zipfile
import zlib

from pangrova import Client, PangrovaError, RequestError
from pangrova.files import FileClient, FileLocation
from test_client import CoordinatorFixture, coordinator


class SparseRangeFixture:
    """Read actual local file extents via HTTP; no virtual response-body generator."""
    def __init__(self, path: Path, location: FileLocation):
        self.path = path
        self.location = location
        self.size = path.stat().st_size
        self.version = "file-backed-version"
        self.etag = '"file-backed-etag"'
        self.ranges = []
        self.bytes_served = 0
        self.rejected = 0
        self.replace_after = None
        self.before_range = None

    @contextmanager
    def worker(self, tls=None):
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                payload = json.dumps({"path": owner.location.path, "size": owner.size,
                                      "providerVersion": owner.version, "etag": owner.etag,
                                      "contentType": "application/octet-stream",
                                      "lastModified": "2026-11-30T00:00:00Z"}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_GET(self):
                query = parse_qs(urlsplit(self.path).query)
                if query.get("version") != [owner.version] or self.headers.get("If-Match") != owner.etag:
                    owner.rejected += 1
                    self.send_error(412)
                    return
                if self.headers.get("Authorization") is not None:
                    self.send_error(400)
                    return
                first, last = self.headers["Range"].removeprefix("bytes=").split("-")
                start, stop = int(first), int(last) + 1
                if not 0 <= start < stop <= owner.size:
                    self.send_error(416)
                    return
                owner.ranges.append((start, stop))
                if owner.before_range is not None:
                    owner.before_range(start, stop)
                if len(owner.ranges) == owner.replace_after:
                    owner.version = "changed-current-version"
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{stop-1}/{owner.size}")
                self.send_header("Content-Length", str(stop - start))
                self.send_header("ETag", owner.etag)
                self.end_headers()
                with owner.path.open("rb") as source:
                    source.seek(start)
                    remaining = stop - start
                    while remaining:
                        chunk = source.read(min(64 * 1024, remaining))
                        if not chunk:
                            raise AssertionError("Unexpected local sparse-file EOF")
                        owner.bytes_served += len(chunk)
                        self.wfile.write(chunk)
                        remaining -= len(chunk)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if tls is not None:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*tls)
            server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield (f"https://localhost:{server.server_port}" if tls is not None
                   else f"http://127.0.0.1:{server.server_port}")
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def coordinator(self, origin):
        fixture = CoordinatorFixture()

        def response(method, path, body):
            return 200, {"workerUrl": origin, "descriptor": "range-fixture-grant", "signature": "fixture-signature",
                         "path": body["path"], "operation": body["operation"],
                         "expiresAtEpochMillis": int((datetime.now(timezone.utc)
                                                      + timedelta(minutes=5)).timestamp() * 1000)}
        fixture.override = response
        return fixture


def media_corpus():
    """Small genuine PNG, PCM WAV and UTF-8 document, not arbitrary mislabeled bytes."""
    def chunk(kind, payload):
        return struct.pack(">I", len(payload)) + kind + payload + struct.pack(">I", zlib.crc32(kind + payload))

    image = (b"\x89PNG\r\n\x1a\n"
             + chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0))
             + chunk(b"IDAT", zlib.compress(b"\x00\xff\x00\x00"))
             + chunk(b"IEND", b""))
    audio = io.BytesIO()
    with wave.open(audio, "wb") as writer:
        writer.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        writer.writeframes(b"\x00\x10\x00\xf0" * (128 * 1024))
    return {"images/pixel.png": image, "audio/sample.wav": audio.getvalue(),
            "documents/description.txt": "Pangrova 多模态数据\n".encode("utf-8")}


class SeekableFileTest(unittest.TestCase):
    location = FileLocation("stages", "lake", "media", "landing", "corpus.zip")

    def test_real_100_gib_sparse_zip64_media_loads_only_exact_range_windows(self):
        logical_prefix = 100 * 1024 ** 3
        window = 256 * 1024
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "corpus.zip"
            # Prove this actual filesystem supports sparse allocation before
            # constructing a large logical object. No CI host disk exhaustion.
            with path.open("wb") as source:
                source.truncate(64 * 1024 ** 2)
            probe = path.stat()
            if not hasattr(probe, "st_blocks") or probe.st_blocks * 512 > 4 * 1024 ** 2:
                self.skipTest("Sparse allocation unavailable on this filesystem")
            with path.open("wb") as source:
                source.truncate(logical_prefix)
            corpus = media_corpus()
            # ZIP supports an arbitrary prefix; real local file headers and the
            # ZIP64 central directory are appended beyond the 32-bit offsets.
            with zipfile.ZipFile(path, "a", compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
                for name, data in corpus.items():
                    archive.writestr(name, data)
            observed = path.stat()
            self.assertGreater(observed.st_size, logical_prefix)
            self.assertLess(observed.st_blocks * 512, 4 * 1024 ** 2)
            with zipfile.ZipFile(path) as local:
                self.assertTrue(all(info.header_offset >= logical_prefix for info in local.infolist()))
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker:
                coord = fixture.coordinator(worker)
                with coordinator(coord) as url, Client(url, allow_insecure=True, token="coordinator-only") as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True,
                                       chunk_bytes=64 * 1024)
                    version = files.stat(self.location)
                    self.assertEqual(version.size, observed.st_size)
                    tracemalloc.start()
                    try:
                        with files.open_seekable(version, window_bytes=window,
                                                 max_read_bytes=1024 * 1024) as stream:
                            # Unbounded operations fail before network or allocation.
                            with self.assertRaisesRegex(ValueError, "byte bound"):
                                stream.read()
                            with self.assertRaisesRegex(ValueError, "byte bound"):
                                stream.readall()
                            self.assertEqual(fixture.ranges, [])
                            # A genuine stdlib ZIP64 loader seeks and reads the
                            # central directory and actual media at >100 GiB.
                            with zipfile.ZipFile(stream) as archive:
                                self.assertEqual(set(archive.namelist()), set(corpus))
                                self.assertTrue(all(info.header_offset >= logical_prefix
                                                    for info in archive.infolist()))
                                for name, original in corpus.items():
                                    digest = hashlib.sha256()
                                    with archive.open(name) as entry:
                                        while block := entry.read(64 * 1024):
                                            digest.update(block)
                                    self.assertEqual(digest.digest(), hashlib.sha256(original).digest())
                                with archive.open("audio/sample.wav") as entry, wave.open(entry, "rb") as decoded:
                                    self.assertEqual(decoded.getframerate(), 16000)
                                    self.assertEqual(decoded.getnframes(), 262144)
                                    self.assertEqual(decoded.readframes(2), b"\x00\x10\x00\xf0")
                            stream.seek(observed.st_size + 5)
                            self.assertEqual(stream.read(1), b"")
                        _, peak = tracemalloc.get_traced_memory()
                    finally:
                        tracemalloc.stop()
                    self.assertLess(peak, 8 * 1024 ** 2)
                    self.assertTrue(fixture.ranges)
                    self.assertGreaterEqual(min(start for start, _ in fixture.ranges),
                                            logical_prefix - window)
                    self.assertTrue(all(stop - start <= window for start, stop in fixture.ranges))
                    self.assertLess(fixture.bytes_served, 2 * 1024 ** 2)
                    self.assertEqual(fixture.bytes_served, sum(stop - start for start, stop in fixture.ranges))
                    self.assertEqual([request[3]["operation"] for request in coord.requests],
                                     ["head"] + ["read"] * len(fixture.ranges))

    def test_single_window_immutable_read_needs_only_the_result_allocation(self):
        window = 4 * 1024 * 1024
        data = bytes(range(256)) * (window // 256 + 1)
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "frames.bin"
            path.write_bytes(data)
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True)
                    with files.open_seekable(files.stat(self.location), window_bytes=window,
                                             max_read_bytes=window) as stream:
                        # A decoder can first inspect a header, then request a
                        # contiguous frame within the exact same fetched window.
                        self.assertEqual(stream.read(17), data[:17])
                        tracemalloc.start()
                        try:
                            frame = stream.read(window - 17)
                            _, peak = tracemalloc.get_traced_memory()
                        finally:
                            tracemalloc.stop()
                        self.assertEqual(stream.tell(), window)
                        self.assertEqual(fixture.ranges, [(0, window)])
                        self.assertEqual(stream.read(256), data[window:])
                        self.assertEqual(fixture.ranges, [(0, window), (window, window + 256)])
                        self.assertIsInstance(frame, bytes)
                        self.assertEqual(frame, data[17:window])
                        self.assertLess(peak, window + 512 * 1024)

    def test_seek_readinto_cache_and_limits_use_exact_new_windows(self):
        data = b"ab\ncdEFGHijklmnop"
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "file.bin"
            path.write_bytes(data)
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True, chunk_bytes=2)
                    version = files.stat(self.location)
                    with files.open_seekable(version, window_bytes=4, max_read_bytes=6) as stream:
                        self.assertTrue(stream.seekable())
                        self.assertTrue(stream.readable())
                        self.assertFalse(stream.writable())
                        self.assertEqual(stream.read(2), data[:2])
                        stream.seek(0)
                        self.assertEqual(stream.readline(3), b"ab\n")
                        self.assertEqual(stream.tell(), 3)
                        self.assertEqual(fixture.ranges, [(0, 4)])
                        target = bytearray(12)
                        self.assertEqual(stream.readinto(target), 6)
                        self.assertEqual(target[:6], data[3:9])
                        self.assertEqual(stream.tell(), 9)
                        self.assertEqual(fixture.ranges, [(0, 4), (4, 8), (8, 12)])
                        with self.assertRaisesRegex(ValueError, "byte bound"):
                            stream.read(7)
                        with self.assertRaises(io.UnsupportedOperation):
                            stream.readlines()
                        with self.assertRaises(ValueError):
                            stream.seek(-1)
                        self.assertEqual(stream.seek(-2, io.SEEK_END), len(data) - 2)
                        self.assertEqual(stream.read(), data[-2:])
                        self.assertEqual(stream.readinto(target), 0)
                    with self.assertRaisesRegex(ValueError, "closed"):
                        stream.read(1)

    def test_default_line_iteration_is_bounded_by_each_line_not_the_file(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "lines.txt"
            path.write_bytes(b"a\nbcd\n12345\nABCDEFG\nz")
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True, chunk_bytes=2)
                    with files.open_seekable(files.stat(self.location), window_bytes=4, max_read_bytes=6) as stream:
                        self.assertEqual(next(stream), b"a\n")
                        self.assertEqual(fixture.ranges, [(0, 4)])
                        self.assertEqual(stream.readline(), b"bcd\n")
                        self.assertEqual(next(stream), b"12345\n")
                        self.assertEqual(stream.tell(), 12)
                        with self.assertRaisesRegex(ValueError, "line exceeds the configured byte bound"):
                            next(stream)
                        self.assertEqual(stream.tell(), 12)
                        self.assertEqual(fixture.ranges, [(0, 4), (4, 8), (8, 12), (12, 16), (16, 20)])
                        self.assertEqual(stream.readline(6), b"ABCDEF")
                        self.assertEqual(stream.readline(), b"G\n")
                        self.assertEqual(next(stream), b"z")
                        self.assertEqual(stream.readline(), b"")
                        with self.assertRaises(StopIteration):
                            next(stream)
                        self.assertEqual(stream.tell(), fixture.size)
                        stream.seek(fixture.size - 6)
                        self.assertEqual(stream.readline(0), b"")
                        self.assertEqual(stream.tell(), fixture.size - 6)
                        self.assertTrue(all(stop - start <= 4 for start, stop in fixture.ranges))

    def test_default_line_read_requires_unchanged_version_across_windows(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "lines.txt"
            path.write_bytes(b"abcde\nz")
            fixture = SparseRangeFixture(path, self.location)
            fixture.replace_after = 1
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True, chunk_bytes=2)
                    with files.open_seekable(files.stat(self.location), window_bytes=4, max_read_bytes=6) as stream:
                        with self.assertRaises(RequestError) as failure:
                            stream.readline()
                        self.assertEqual(failure.exception.status, 412)
                        self.assertEqual(stream.tell(), 0)
                        self.assertEqual(fixture.ranges, [(0, 4)])
                        with self.assertRaises(RequestError):
                            stream.readline(1)
                        self.assertEqual(stream.tell(), 0)

    def test_version_change_in_second_window_never_advances_or_reopens_latest(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "file.bin"
            path.write_bytes(b"abcdefgh")
            fixture = SparseRangeFixture(path, self.location)
            fixture.replace_after = 1
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True, chunk_bytes=2)
                    version = files.stat(self.location)
                    with files.open_seekable(version, window_bytes=4, max_read_bytes=8) as stream:
                        # The first window was acquired; second refuses the original version.
                        with self.assertRaises(RequestError) as failure:
                            stream.read(8)
                        self.assertEqual(failure.exception.status, 412)
                        self.assertEqual(stream.tell(), 0)
                        self.assertEqual(fixture.ranges, [(0, 4)])
                        with self.assertRaises(RequestError):
                            stream.read(1)
                        self.assertEqual(stream.tell(), 0)
                        self.assertEqual(fixture.rejected, 2)

    def test_readinto_failure_preserves_cursor_and_cached_bytes_are_not_new_grants(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "file.bin"
            path.write_bytes(b"abcdefgh")
            fixture = SparseRangeFixture(path, self.location)
            fixture.replace_after = 1
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True, chunk_bytes=2)
                    version = files.stat(self.location)
                    with files.open_seekable(version, window_bytes=4, max_read_bytes=8) as stream:
                        self.assertEqual(stream.read(2), b"ab")
                        self.assertEqual(stream.seek(0), 0)
                        # The already acquired four bytes remain a local observation;
                        # no assertion of fresh authorization is made on cache hit.
                        self.assertEqual(stream.read(2), b"ab")
                        self.assertEqual(fixture.ranges, [(0, 4)])
                        stream.seek(0)
                        target = bytearray(8)
                        with self.assertRaises(RequestError):
                            stream.readinto(target)
                        self.assertEqual(stream.tell(), 0)
                        self.assertEqual(fixture.ranges, [(0, 4)])
                        # The failed multi-window read discarded its cached window.
                        with self.assertRaises(RequestError):
                            stream.read(1)
                        self.assertEqual(stream.tell(), 0)

    def test_none_size_uses_default_read_and_readline_bounds_on_a_file_slice(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "lines.bin"
            path.write_bytes(b"|a\nbcd!|")
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True)
                    version = files.stat(self.location)
                    with files.open_seekable(version, start=1, stop=7, window_bytes=2, max_read_bytes=3) as stream:
                        for args in ((), (None,), (-1,), (-2,)):
                            with self.subTest(args=args), self.assertRaisesRegex(ValueError, "byte bound"):
                                stream.read(*args)
                        self.assertEqual((stream.read(0), stream.readline(0)), (b"", b""))
                        self.assertEqual((stream.tell(), fixture.ranges), (0, []))
                        for args in ((), (-1,), (-2,), (None,)):
                            stream.seek(0)
                            self.assertEqual(stream.readline(*args), b"a\n")
                        with self.assertRaisesRegex(ValueError, "line exceeds"):
                            stream.readline(None)
                        self.assertEqual(stream.tell(), 2)
                        self.assertEqual(stream.read(1), b"b")
                        self.assertEqual(stream.read(None), b"cd!")
                        self.assertEqual(stream.read(None), b"")
                        self.assertEqual(stream.readline(None), b"")
                        self.assertEqual(stream.tell(), 6)
                    self.assertTrue(all(1 <= start < stop <= 7 for start, stop in fixture.ranges))

    def test_empty_file_and_out_of_range_seeks_never_request_body(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "empty.bin"
            path.touch()
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True)
                    version = files.stat(self.location)
                    with files.open_seekable(version) as stream:
                        self.assertEqual(stream.read(), b"")
                        self.assertEqual(stream.readinto(bytearray(4)), 0)
                        self.assertEqual(stream.seek(200, io.SEEK_END), 200)
                        self.assertEqual(stream.read(4), b"")
                        with self.assertRaisesRegex(ValueError, "seek origin"):
                            stream.seek(0, 123)
                        self.assertEqual(stream.tell(), 200)
                    self.assertEqual(fixture.ranges, [])

    def test_reader_rejects_invalid_bounds_and_closed_client_even_with_buffered_bytes(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "file.bin"
            path.write_bytes(b"abcd")
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True)
                    version = files.stat(self.location)
                    for options in ({"window_bytes": 0}, {"max_read_bytes": 9 * 1024 ** 2},
                                    {"window_bytes": True}):
                        with self.assertRaisesRegex(ValueError, "read bounds"):
                            files.open_seekable(version, **options)
                    with files.open_seekable(version, window_bytes=4, max_read_bytes=4) as stream:
                        self.assertEqual(stream.read(1), b"a")
                        client.close()
                        with self.assertRaises(PangrovaError):
                            stream.read(1)
                    self.assertEqual(fixture.ranges, [(0, 4)])

    def test_selected_audio_member_has_relative_offsets_and_never_fetches_its_neighbors(self):
        data = media_corpus()["audio/sample.wav"]
        start = 19
        stop = start + len(data)
        window = 256
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "shard.bin"
            path.write_bytes(b"x" * start + data + b"next member")
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True)
                    version = files.stat(self.location)
                    with files.open_seekable(version, start=start, stop=stop,
                                             window_bytes=window, max_read_bytes=window) as member:
                        self.assertEqual(member.tell(), 0)
                        with wave.open(member, "rb") as wav:
                            self.assertEqual((wav.getframerate(), wav.getnframes()), (16000, 262144))
                            wav.setpos(wav.getnframes() - 2)
                            self.assertEqual(wav.readframes(2), b"\x00\x10\x00\xf0")
                        self.assertEqual(member.tell(), len(data))
                        self.assertEqual(member.seek(-2, io.SEEK_END), len(data) - 2)
                        target = bytearray(b"abcd")
                        self.assertEqual(member.readinto(target), 2)
                        self.assertEqual(target, b"\x00\xf0cd")
                        self.assertEqual(member.read(1), b"")
                        self.assertEqual(member.seek(100, io.SEEK_END), len(data) + 100)
                        self.assertEqual(member.read(), b"")
                    self.assertEqual(fixture.ranges, [(start, start + window), (stop - len(data) % window, stop)])
                    self.assertLess(fixture.bytes_served, window * 2)

    def test_slice_bounds_are_local_and_changed_parent_is_not_reopened(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "shard.bin"
            path.write_bytes(b"x0\n1\n2\nz")
            fixture = SparseRangeFixture(path, self.location)
            with fixture.worker() as worker, coordinator(fixture.coordinator(worker)) as url:
                with Client(url, allow_insecure=True) as client:
                    files = FileClient(client, worker_origins=[worker], allow_insecure=True)
                    version = files.stat(self.location)
                    for start, stop in ((-1, 0), (4, 3), (0, version.size + 1), (True, 4), (1, 4.0)):
                        with self.assertRaises(ValueError):
                            files.open_seekable(version, start=start, stop=stop)
                    with files.open_seekable(version, start=3, stop=3) as empty:
                        self.assertEqual((empty.read(), empty.seek(0, io.SEEK_END)), (b"", 0))
                    self.assertEqual(fixture.ranges, [])
                    fixture.replace_after = 1
                    with files.open_seekable(version, start=1, stop=7, window_bytes=2) as member:
                        self.assertEqual(member.readline(), b"0\n")
                        with self.assertRaises(RequestError) as failure:
                            member.read(4)
                        self.assertEqual(failure.exception.status, 412)
                        self.assertEqual(member.tell(), 2)
                    self.assertEqual(fixture.ranges, [(1, 3)])
                    self.assertEqual(fixture.rejected, 1)
