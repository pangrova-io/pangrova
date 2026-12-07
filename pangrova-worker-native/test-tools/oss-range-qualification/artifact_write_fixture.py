"""Positive official OSS versioned PUT receipt and exact historical GET."""
import base64
import hashlib
import http.server
import subprocess
import sys
import urllib.parse

from loopback_tls import server
from signature_oracle import verify


def run(probe):
    key = "warehouse/generation/asset.bin"
    writes, reads, versions = [], [], {}
    expected_versions = ("ack-original", "ack-new")

    class Service(http.server.BaseHTTPRequestHandler):
        def log_message(self, _format, *args):
            pass

        def do_PUT(self):
            request = urllib.parse.urlsplit(self.path)
            assert urllib.parse.unquote(request.path) == "/fixture-bucket/" + key
            verify(self.headers, self.path, "fixture-bucket", key, None, method="PUT")
            assert self.headers["Content-Length"] == "4"
            assert self.headers["Content-Type"] == "application/octet-stream"
            payload = self.rfile.read(4)
            assert self.headers["Content-MD5"] == base64.b64encode(hashlib.md5(payload).digest()).decode()
            version = expected_versions[len(writes)]
            writes.append(payload)
            versions[version] = payload
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.send_header("x-oss-version-id", version)
            self.send_header("Connection", "close")
            self.end_headers()

        def do_GET(self):
            request = urllib.parse.urlsplit(self.path)
            assert urllib.parse.unquote(request.path) == "/fixture-bucket/" + key
            version = dict(urllib.parse.parse_qsl(request.query))["versionId"]
            verify(self.headers, self.path, "fixture-bucket", key, version)
            assert self.headers["Range"] == "bytes=0-3"
            reads.append(version)
            self.send_response(206)
            self.send_header("Content-Length", "4")
            self.send_header("Content-Range", "bytes 0-3/4")
            self.send_header("x-oss-version-id", version)
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(versions[version])

    with server(Service) as (port, ca):
        result = subprocess.run([probe, port, ca, "artifact-write"], check=True,
                                capture_output=True, text=True, timeout=90)
    assert writes == [b"old!", b"new!"] and reads == list(expected_versions)
    assert result.stdout.strip() == "OSS_ARTIFACT_WRITE_RESULT 2 8"
    print("Private OSS original PUT acknowledgement, exact historical versions, joined SDK lifetime PASS")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: artifact_write_fixture.py PROBE")
    run(sys.argv[1])
