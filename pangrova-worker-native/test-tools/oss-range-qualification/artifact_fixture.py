"""Positive private exact OSS artifact stream, original versions and joined accounting."""

import http.server
import subprocess
import sys
import urllib.parse

from loopback_tls import server
from signature_oracle import verify


def run(probe):
    window = 4 * 1024 * 1024
    size = 2 * window + 17
    reads = []
    versions = {"old": b"a", "current": b"b"}
    key = "warehouse/generation/asset.bin"

    class Service(http.server.BaseHTTPRequestHandler):
        def log_message(self, _format, *args):
            pass

        def do_GET(self):
            request = urllib.parse.urlsplit(self.path)
            if urllib.parse.unquote(request.path) != "/fixture-bucket/" + key:
                self.send_error(404)
                return
            version = dict(urllib.parse.parse_qsl(request.query)).get("versionId")
            if version not in versions:
                self.send_error(404)
                return
            verify(self.headers, self.path, "fixture-bucket", key, version)
            byte_range = self.headers["Range"]
            assert byte_range.startswith("bytes=")
            first, last = map(int, byte_range.removeprefix("bytes=").split("-"))
            assert 0 <= first <= last < size
            count = last - first + 1
            assert count <= window
            reads.append((version, first, last))
            self.send_response(206)
            self.send_header("Content-Length", str(count))
            self.send_header("Content-Range", f"bytes {first}-{last}/{size}")
            self.send_header("x-oss-version-id", version)
            self.send_header("Connection", "close")
            self.end_headers()
            while count:
                chunk = min(count, 64 * 1024)
                self.wfile.write(versions[version] * chunk)
                count -= chunk

    with server(Service) as (port, ca):
        result = subprocess.run([probe, port, ca, "artifact-read"], check=True,
                                capture_output=True, text=True, timeout=90)
    ranges = [(0, window - 1), (window, 2 * window - 1), (2 * window, size - 1)]
    expected = [(version, first, last) for version in ("old", "current") for first, last in ranges]
    assert reads == expected, reads
    assert result.stdout.strip() == f"OSS_ARTIFACT_RESULT 6 {2 * size}"
    print("Private OSS artifact 2 immutable versions, full SHA-256 and ordered ranges on signed GETs PASS")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: artifact_fixture.py PROBE")
    run(sys.argv[1])
