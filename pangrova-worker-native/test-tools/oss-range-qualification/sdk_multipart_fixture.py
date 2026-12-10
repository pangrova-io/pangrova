"""Official C++ SDK direct multipart component over verified loopback TLS.

This is an ordinary provider-wire fixture, not cloud or durable Native task
qualification. The first provider upload and ETag are actually returned by
the SDK and reopened by a distinct client; completion is never replayed.
"""

import hashlib
import http.server
import pathlib
import subprocess
import sys
import tempfile
import time
import urllib.parse
import xml.etree.ElementTree as ET

from loopback_tls import server


def run(probe, range_readback=False):
    bucket, key = "test-bucket", "native/component-multipart.bin"
    upload_id = "component-original-upload"
    abort_key, abort_upload_id = "native/component-aborted.bin", "component-aborted-upload"
    version = "component-original-v1"
    expected = (b"a" * (8 * 1024 * 1024), b"b" * 137)
    parts = {}
    completed = []
    operations = []

    class Service(http.server.BaseHTTPRequestHandler):
        def log_message(self, _format, *args):
            pass

        def scope(self):
            target = urllib.parse.urlsplit(self.path)
            assert self.headers.get("Authorization", "").startswith("OSS4-HMAC-SHA256")
            return urllib.parse.unquote(target.path), dict(urllib.parse.parse_qsl(target.query, keep_blank_values=True))

        def body(self):
            if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                result = bytearray()
                while True:
                    count = int(self.rfile.readline().strip(), 16)
                    if count == 0:
                        assert self.rfile.readline() == b"\r\n"
                        return bytes(result)
                    assert len(result) + count <= len(expected[0])
                    result.extend(self.rfile.read(count))
                    assert self.rfile.read(2) == b"\r\n"
            return self.rfile.read(int(self.headers.get("Content-Length", "0")))

        def reply(self, payload=b"", status=200, **headers):
            self.send_response(status)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Content-Type", "application/xml")
            self.send_header("Connection", "close")
            for name, value in headers.items():
                self.send_header(name.replace("_", "-"), value)
            self.end_headers()
            if payload:
                self.wfile.write(payload)

        def do_GET(self):
            if range_readback and self.headers.get("Range"):
                target = urllib.parse.urlsplit(self.path)
                params = dict(urllib.parse.parse_qsl(target.query, keep_blank_values=True))
                assert urllib.parse.unquote(target.path) == "/" + bucket + "/" + key
                assert params.get("versionId") == version and len(completed) == 1
                assert params.get("x-oss-signature-version") == "OSS4-HMAC-SHA256" and params.get("x-oss-signature")
                first, last = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
                total = len(completed[0])
                assert (first, last) in ((0, len(expected[0]) - 1), (len(expected[0]), total - 1))
                if "exact-range-0" in operations and first == 0:
                    operations.append("cancel-in-flight")
                    self.send_response(206)
                    self.send_header("Content-Length", str(last + 1))
                    self.send_header("Content-Range", f"bytes 0-{last}/{total}")
                    self.send_header("x-oss-version-id", version)
                    self.send_header("Connection", "close")
                    self.end_headers()
                    # A slow but valid response. The real provider must observe
                    # cancellation without waiting for the complete 8 MiB body.
                    block = 16 * 1024
                    self.wfile.write(completed[0][:block])
                    self.wfile.flush()
                    pathlib.Path(str(receipt) + ".reading").touch()
                    for offset in range(block, last + 1, block):
                        time.sleep(0.01)
                        try:
                            self.wfile.write(completed[0][offset:min(offset + block, last + 1)])
                        except (BrokenPipeError, ConnectionResetError):
                            return
                    return
                operations.append(f"exact-range-{first}")
                self.reply(completed[0][first:last + 1], status=206,
                           Content_Range=f"bytes {first}-{last}/{total}", x_oss_version_id=version)
                return
            path, params = self.scope()
            if "versioning" in params:
                assert path.rstrip("/") == "/" + bucket
                operations.append("versioning")
                self.reply(b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
                return
            assert path == "/" + bucket + "/" + key
            assert params == {"versionId": version} and len(completed) == 1
            operations.append("exact-get")
            self.reply(completed[0], x_oss_version_id=version)

        def do_POST(self):
            path, params = self.scope()
            if path == "/" + bucket + "/" + abort_key:
                assert "uploads" in params and len(completed) == 1
                assert self.headers["x-oss-server-side-encryption"] == "AES256"
                operations.append("initiate-abort")
                self.body()
                self.reply(
                    f"<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{abort_key}</Key>"
                    f"<UploadId>{abort_upload_id}</UploadId></InitiateMultipartUploadResult>".encode()
                )
                return
            assert path == "/" + bucket + "/" + key
            if "uploads" in params:
                assert not parts and not completed and self.headers["x-oss-server-side-encryption"] == "AES256"
                operations.append("initiate")
                self.body()
                self.reply(
                    f"<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key>"
                    f"<UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>".encode()
                )
                return
            assert params.get("uploadId") == upload_id and len(parts) == 2 and not completed
            operations.append("complete")
            xml = ET.fromstring(self.body())
            observed = [(int(part.findtext("PartNumber")), part.findtext("ETag").strip('"'))
                        for part in xml.findall("Part")]
            assert observed == [(number, receipt[1]) for number, receipt in parts.items()]
            completed.append(b"".join(value[0] for value in parts.values()))
            self.reply(
                f"<CompleteMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key>"
                "<ETag>component-completion</ETag></CompleteMultipartUploadResult>".encode(),
                x_oss_version_id=version,
            )

        def do_PUT(self):
            path, params = self.scope()
            assert path == "/" + bucket + "/" + key and params.get("uploadId") == upload_id
            number = int(params["partNumber"])
            assert number == len(parts) + 1
            payload = self.body()
            assert payload == expected[number - 1]
            etag = hashlib.md5(payload).hexdigest()
            parts[number] = (payload, etag)
            operations.append(f"part-{number}")
            self.reply(ETag=f'"{etag}"')

        def do_DELETE(self):
            path, params = self.scope()
            assert path == "/" + bucket + "/" + abort_key
            assert params == {"uploadId": abort_upload_id}
            operations.append("abort")
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()

    with tempfile.TemporaryDirectory() as tmp, server(Service) as (port, ca):
        receipt = pathlib.Path(tmp) / "original-receipt"
        result = subprocess.run([probe, f"https://127.0.0.1:{port}", ca, str(receipt)],
                                check=True, capture_output=True, text=True, timeout=90)
        assert receipt.read_text().splitlines() == [upload_id, parts[1][1]]
    reads = ["exact-range-0", f"exact-range-{len(expected[0])}", "cancel-in-flight"] if range_readback else ["exact-get"]
    assert operations == ["versioning", "initiate", "part-1", "part-2", "complete", *reads,
                          "versioning", "initiate-abort", "abort"]
    assert completed == [b"".join(expected)]
    assert result.stdout.strip() == f"OSS_MULTIPART_COMPONENT {version} {sum(map(len, expected))}"
    print("Official OSS SDK multipart original ACK, exact independent GET and original abort PASS")


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3) or (len(sys.argv) == 3 and sys.argv[2] != "range-readback"):
        raise SystemExit("Usage: sdk_multipart_fixture.py PROBE [range-readback]")
    run(sys.argv[1], len(sys.argv) == 3)
