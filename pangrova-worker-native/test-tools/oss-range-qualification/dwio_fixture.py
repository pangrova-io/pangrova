"""Positive private OSS SDK + real Velox Parquet scan qualification on loopback TLS."""

import collections
import http.server
import pathlib
import subprocess
import sys
import tempfile
import urllib.parse

from loopback_tls import server
from signature_oracle import verify


def run(probe):
    seen = collections.defaultdict(lambda: [0, 0])

    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        old, current = root / "original.parquet", root / "current.parquet"
        subprocess.run([probe, "write", str(old), str(current)], check=True, timeout=90)
        original, latest = old.read_bytes(), current.read_bytes()
        assert original != latest and 0 < len(original) <= 8 * 1024 * 1024
        objects = {
            format_name: {"old": original, "current": latest}
            for format_name in ("iceberg", "paimon")
        }

        class Service(http.server.BaseHTTPRequestHandler):
            def log_message(self, _format, *args):
                # Never log presigned URL or its query parameters.
                pass

            def do_GET(self):
                request = urllib.parse.urlsplit(self.path)
                components = urllib.parse.unquote(request.path).split("/")
                if len(components) != 5 or components[:3] != ["", "fixture-bucket", "warehouse"]:
                    self.send_error(404)
                    return
                format_name, filename = components[3:]
                if format_name not in objects or filename != "data.parquet":
                    self.send_error(404)
                    return
                version = dict(urllib.parse.parse_qsl(request.query)).get("versionId")
                if version not in objects[format_name]:
                    self.send_error(404)
                    return
                verify(self.headers, self.path, "fixture-bucket", f"warehouse/{format_name}/data.parquet", version)
                # This workload selects the actual original version, not the current object.
                assert version == "old"
                body = objects[format_name][version]
                byte_range = self.headers["Range"]
                assert byte_range.startswith("bytes=")
                first, last = map(int, byte_range.removeprefix("bytes=").split("-"))
                assert 0 <= first <= last < len(body)
                payload = body[first : last + 1]
                seen[format_name][0] += 1
                seen[format_name][1] += len(payload)
                self.send_response(206)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Content-Range", f"bytes {first}-{last}/{len(body)}")
                self.send_header("x-oss-version-id", version)
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(payload)

        with server(Service) as (port, ca):
            result = subprocess.run(
                [probe, "scan", f"https://127.0.0.1:{port}", ca, str(len(original))],
                check=True, capture_output=True, text=True, timeout=90
            )
        reported = {}
        for line in result.stdout.splitlines():
            if line.startswith("OSS_DWIO_RESULT "):
                _, format_name, rows, calls, size = line.split()
                assert format_name not in reported and int(rows) == 6
                reported[format_name] = [int(calls), int(size)]
        assert set(reported) == set(seen) == set(objects)
        assert all(count > 0 and size > 0 for count, size in reported.values())
        assert reported == dict(seen)
        print("Private linked OSS Iceberg/Paimon retained DWIO original rows and exact wire accounting PASS")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: dwio_fixture.py PROBE")
    run(sys.argv[1])
