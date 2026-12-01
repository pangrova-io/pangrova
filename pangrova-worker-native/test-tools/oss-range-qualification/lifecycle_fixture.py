"""Stall HTTPS while another credential generation shares the task grant."""

import http.server
import os
from pathlib import Path
import tempfile
import subprocess
import selectors
import sys
import threading
import urllib.parse

from loopback_tls import server
from signature_oracle import verify

admitted, release = threading.Event(), threading.Event()
seen = []
seen_stat = []
joined_owner = sys.argv[2] == "joined-owner"
deadline_narrow = sys.argv[2] == "deadline-narrow"
cname = sys.argv[2].startswith("cname-")


class Service(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        prefix = "/warehouse/" if cname else "/fixture-bucket/warehouse/"
        path = urllib.parse.unquote(url.path)
        key = path[len(prefix) : -len(".parquet")]
        version = "new" if key == "rotated" else "old"
        token = "rotated-sts" if key == "rotated" else "fixture-sts"
        try:
            expected_host = "fixture-bucket.localhost" if cname else "127.0.0.1"
            assert self.headers["Host"].split(":")[0] == expected_host
            assert path.startswith(prefix) and path.endswith(".parquet")
            assert key in ("blocked", "rotated", "timed")
            verify(
                self.headers,
                self.path,
                "fixture-bucket",
                f"warehouse/{key}.parquet",
                version,
                token,
            )
            assert self.headers["Range"] == "bytes=0-3"
        except Exception as error:
            print(
                "invalid exact lifecycle request:",
                type(error).__name__,
                file=sys.stderr,
            )
            self.send_error(400)
            return
        seen.append(key)
        self.send_response(206)
        self.send_header("Content-Length", "4")
        self.send_header("Content-Range", "bytes 0-3/4")
        self.send_header("x-oss-version-id", version)
        self.end_headers()
        self.wfile.write(b"\x01")
        self.wfile.flush()
        if key == "rotated":
            self.wfile.write(b"\x02\x03\x04")
        else:
            if key == "blocked":
                admitted.set()
            release.wait(30)
            if deadline_narrow:
                # Resume the genuine original response after the task deadline
                # was narrowed. A stopped client may already have joined.
                try:
                    self.wfile.write(b"\x02\x03\x04")
                    self.wfile.flush()
                except OSError:
                    pass

    def do_HEAD(self):
        if not joined_owner:
            self.send_error(501)
            return
        url = urllib.parse.urlsplit(self.path)
        path = urllib.parse.unquote(url.path)
        try:
            assert path == "/fixture-bucket/warehouse/blocked.parquet"
            assert self.headers["Host"].split(":")[0] == "127.0.0.1"
            verify(self.headers, self.path, "fixture-bucket", "warehouse/blocked.parquet",
                   "old", method="HEAD")
        except Exception as error:
            print("invalid joined owner metadata request:", type(error).__name__, file=sys.stderr)
            self.send_error(400)
            return
        seen_stat.append("blocked")
        self.send_response(200)
        self.send_header("Content-Length", "4")
        self.send_header("x-oss-version-id", "old")
        self.send_header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
        self.send_header("ETag", '"old-etag"')
        self.send_header("Connection", "close")
        self.end_headers()

    def log_message(self, *args):
        pass


if joined_owner:
    # The marker comes only from the TLS server after an actual signed GET
    # reached it and the first byte was written. No sleep-based inference.
    with server(Service) as (port, ca), tempfile.TemporaryDirectory() as temp:
        ready = Path(temp) / "entered"
        env = {
            **os.environ,
            "PANGROVA_JOINED_OWNER_FIXTURE_PORT": port,
            "PANGROVA_JOINED_OWNER_FIXTURE_CA": ca,
            "PANGROVA_JOINED_OWNER_FIXTURE_SCENARIO": "1",
            "PANGROVA_JOINED_OWNER_FIXTURE_READY": str(ready),
        }
        with subprocess.Popen([sys.argv[1], *sys.argv[3:]], env=env) as proc:
            try:
                assert admitted.wait(10), "joined owner transfer never reached server"
                ready.touch()
                assert proc.wait(12) == 0, proc.returncode
                assert seen_stat == ["blocked"] and seen == ["blocked"], (seen_stat, seen)
                print("PASS joined owner actual signed HEAD=1 and blocked GET=1, no post-cancel I/O")
            finally:
                release.set()
                if proc.poll() is None:
                    proc.kill()
    sys.exit(0)


if deadline_narrow:
    with (
        server(Service) as (port, ca),
        subprocess.Popen([sys.argv[1], port, ca, sys.argv[2]], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, text=True) as proc,
    ):
        try:
            assert admitted.wait(10), "exact range never reached the TLS server"
            proc.stdin.write("narrow\n")
            proc.stdin.flush()
            with selectors.DefaultSelector() as ready:
                ready.register(proc.stdout, selectors.EVENT_READ)
                assert ready.select(10), "task deadline observation never completed"
                assert proc.stdout.readline().strip() == "narrowed"
            release.set()
            output, _ = proc.communicate(timeout=12)
            print(output, end="")
            assert proc.returncode == 0, proc.returncode
            assert seen == ["blocked"], seen
        finally:
            release.set()
            if proc.poll() is None:
                proc.kill()
    sys.exit(0)


with (
    server(Service) as (port, ca),
    subprocess.Popen(
        [sys.argv[1], port, ca, sys.argv[2]], stdin=subprocess.PIPE, text=True
    ) as proc,
):
    try:
        assert admitted.wait(10), "old transfer never reached server"
        proc.stdin.write("rotate\n")
        proc.stdin.flush()
        assert proc.wait(12) == 0, proc.returncode
        assert seen == ["blocked", "rotated", "timed"], seen
    finally:
        release.set()
        if proc.poll() is None:
            proc.kill()
