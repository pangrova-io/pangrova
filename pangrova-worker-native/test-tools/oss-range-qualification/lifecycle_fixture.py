"""Stall HTTPS while another credential generation shares the task grant."""

import http.server
import subprocess
import sys
import threading
import urllib.parse

from loopback_tls import server
from signature_oracle import verify

admitted, release = threading.Event(), threading.Event()
seen = []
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

    def log_message(self, *args):
        pass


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
