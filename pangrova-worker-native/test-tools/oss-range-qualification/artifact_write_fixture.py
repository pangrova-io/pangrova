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


def run_encrypted_stage(probe):
    # Normal original receipts on two distinct allocations. Exact HEAD is the
    # independent encryption observation; the initial PUT returns its version.
    objects = {
        "warehouse/stage/aes.lance": ("stage-ack-0", b"aes!", "AES256", None),
        "warehouse/stage/kms.lance": ("stage-ack-1", b"kms!", "KMS", "fixture-kms-key"),
    }
    stored = {}
    operations = []

    class Service(http.server.BaseHTTPRequestHandler):
        def log_message(self, _format, *args):
            pass

        def target(self):
            request = urllib.parse.urlsplit(self.path)
            path = urllib.parse.unquote(request.path)
            assert path.startswith("/fixture-bucket/")
            key = path.removeprefix("/fixture-bucket/")
            return key, objects[key], dict(urllib.parse.parse_qsl(request.query))

        def do_PUT(self):
            key, (version, payload, algorithm, key_id), _ = self.target()
            verify(self.headers, self.path, "fixture-bucket", key, None, method="PUT")
            assert self.headers["x-oss-server-side-encryption"] == algorithm
            assert self.headers["x-oss-server-side-encryption-key-id"] == key_id
            assert self.headers["Content-Length"] == "4"
            content = self.rfile.read(4)
            assert content == payload
            assert self.headers["Content-MD5"] == base64.b64encode(hashlib.md5(content).digest()).decode()
            assert key not in stored
            stored[key] = (version, content, algorithm, key_id)
            operations.append(("PUT", key))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.send_header("x-oss-version-id", version)
            self.send_header("x-oss-server-side-encryption", algorithm)
            self.send_header("Connection", "close")
            self.end_headers()

        def do_HEAD(self):
            key, _, query = self.target()
            version, content, algorithm, key_id = stored[key]
            assert query["versionId"] == version
            verify(self.headers, self.path, "fixture-bucket", key, version, method="HEAD")
            operations.append(("HEAD", key))
            self.send_response(200)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("x-oss-version-id", version)
            self.send_header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
            self.send_header("ETag", '"fixture-etag"')
            self.send_header("x-oss-server-side-encryption", algorithm)
            if key_id is not None:
                self.send_header("x-oss-server-side-encryption-key-id", key_id)
            self.send_header("Connection", "close")
            self.end_headers()

        def do_GET(self):
            key, _, query = self.target()
            version, content, _, _ = stored[key]
            assert query["versionId"] == version
            verify(self.headers, self.path, "fixture-bucket", key, version)
            assert self.headers["Range"] == "bytes=0-3"
            operations.append(("GET", key))
            self.send_response(206)
            self.send_header("Content-Length", "4")
            self.send_header("Content-Range", "bytes 0-3/4")
            self.send_header("x-oss-version-id", version)
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(content)

    with server(Service) as (port, ca):
        result = subprocess.run([probe, port, ca, "encrypted-stage-write"], check=True,
                                capture_output=True, text=True, timeout=90)
    expected = [(operation, key) for operation in ("PUT",) for key in objects]
    expected += [(operation, key) for key in objects for operation in ("HEAD", "GET")]
    assert stored == objects and operations == expected
    assert result.stdout.strip() == "OSS_ENCRYPTED_STAGE_RESULT 2 8"
    print("Private OSS explicit AES256/KMS PUT and independent exact HEAD/range PASS")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: artifact_write_fixture.py PROBE")
    run(sys.argv[1])
    run_encrypted_stage(sys.argv[1])
