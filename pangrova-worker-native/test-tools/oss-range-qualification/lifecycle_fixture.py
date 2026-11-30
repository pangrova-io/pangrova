"""Stall HTTPS while another credential generation shares the task grant."""

import http.server
import subprocess
import sys
import threading
import urllib.parse

from loopback_tls import server

admitted, release = threading.Event(), threading.Event()
seen = []


class Service(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        q = urllib.parse.parse_qs(url.query)
        prefix = "/fixture-bucket/warehouse owned/"
        path = urllib.parse.unquote(url.path)
        key = path[len(prefix) :]
        version = "new" if key == "rotated" else "old"
        token = "rotated-sts" if key == "rotated" else "fixture-sts"
        if (
            not path.startswith(prefix)
            or key not in ("blocked", "rotated", "timed")
            or q.get("versionId") != [version]
            or q.get("x-oss-security-token") != [token]
            or q.get("x-oss-signature-version") != ["OSS4-HMAC-SHA256"]
            or self.headers.get("Range") != "bytes=0-3"
        ):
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
