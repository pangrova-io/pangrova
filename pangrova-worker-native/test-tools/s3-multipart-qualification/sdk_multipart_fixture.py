"""Ordinary positive S3 multipart wire fixture for the actual pinned AWS C++ SDK."""
import base64
import http.server
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
from urllib.parse import parse_qs, urlsplit
import xml.etree.ElementTree as ET
import zlib

BUCKET = "fixture-bucket"
OWNER = "123456789012"
FIRST = "generation/original.bin"
CANCELED = "generation/canceled.bin"
KMS = "generation/kms.bin"
KMS_ARN = "arn:aws:kms:us-east-1:123456789012:key/fixture-key"
NS = ' xmlns="http://s3.amazonaws.com/doc/2006-03-01/"'


def check(condition, description):
    if not condition:
        raise AssertionError(description)


def crc32(body):
    return base64.b64encode(zlib.crc32(body).to_bytes(4, "big")).decode("ascii")


class Fixture(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def reply(self, status, body=b"", headers=()):
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, str(value))
        self.send_header("Content-Type", "application/xml")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def original_request(self):
        parsed = urlsplit(self.path)
        check(self.headers["x-amz-expected-bucket-owner"] == OWNER, "original expected bucket owner")
        check(parsed.path.startswith("/" + BUCKET), "ordinary path-style bucket")
        query = parse_qs(parsed.query, keep_blank_values=True)
        key = parsed.path.removeprefix("/" + BUCKET).lstrip("/")
        return key, query

    def exact_original(self):
        parsed = urlsplit(self.path)
        check(parsed.path.startswith("/" + BUCKET + "/generation/"), "ordinary original key")
        key = parsed.path.removeprefix("/" + BUCKET + "/")
        version = parse_qs(parsed.query)["versionId"][0]
        return key, version, self.server.versions[(key, version)]

    def do_HEAD(self):
        key, version, data = self.exact_original()
        policy = "x-amz-expected-bucket-owner" in self.headers
        if policy:
            self.original_request()
            check(self.headers.get("If-Match") == '"complete-original"', "original policy ETag")
            operation = f"policy:{key}:{version}"
        else:
            operation = f"head:{key}:{version}"
        self.server.operations.append(operation)
        self.send_response(200)
        if policy:
            self.send_header("x-amz-server-side-encryption", "aws:kms" if key == KMS else "AES256")
            if key == KMS and self.server.operations.count(operation) == 1:
                self.send_header("x-amz-server-side-encryption-aws-kms-key-id", KMS_ARN)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("x-amz-version-id", version)
        self.send_header("ETag", '"complete-original"')
        self.send_header("Last-Modified", "Wed, 09 Dec 2026 10:00:00 GMT")
        self.end_headers()

    def do_GET(self):
        if "versionId" in parse_qs(urlsplit(self.path).query):
            key, version, data = self.exact_original()
            start, end = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
            self.server.operations.append(f"get:{key}:{version}:{start}-{end}")
            self.reply(206, data[start:end+1], [("Content-Range", f"bytes {start}-{end}/{len(data)}"),
                                               ("x-amz-version-id", version), ("ETag", '"complete-original"')])
            return
        try:
            key, query = self.original_request()
            if "versioning" in query:
                self.server.operations.append("versioning")
                self.reply(200, f"<VersioningConfiguration{NS}><Status>Enabled</Status>"
                                f"</VersioningConfiguration>".encode())
                return
            check(key == CANCELED, "expected canceled object")
            check(query.get("uploadId") == ["upload-canceled"], "same aborted upload")
            check(query.get("max-parts") == ["1"], "bounded original post-abort observation")
            check(self.server.canceled, "abort acknowledged before absence observation")
            self.server.operations.append("observe-aborted")
            self.reply(404, b"<Error><Code>NoSuchUpload</Code><Message>Upload no longer exists</Message></Error>")
        except AssertionError as failure:
            self.server.errors.append(str(failure))
            self.reply(500)

    def do_POST(self):
        try:
            key, query = self.original_request()
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            encryption = "aws:kms" if key == KMS else "AES256"
            # The AES256 provider proves its policy only on version-pinned HEAD.
            policy = [] if key == FIRST else [("x-amz-server-side-encryption", encryption)]
            if key == KMS:
                policy.append(("x-amz-server-side-encryption-aws-kms-key-id", KMS_ARN))
            if "uploads" in query:
                check(key in (FIRST, KMS, CANCELED), "exact original object")
                check(self.headers.get("x-amz-server-side-encryption") == encryption, "explicit encryption")
                if key == KMS:
                    check(self.headers.get("x-amz-server-side-encryption-aws-kms-key-id") == KMS_ARN,
                          "exact declared KMS key")
                check(self.headers.get("x-amz-checksum-algorithm") == "CRC32", "original CRC32")
                check(self.headers.get("x-amz-checksum-type") == "FULL_OBJECT", "whole object checksum")
                upload = {FIRST: "upload-original", KMS: "upload-kms", CANCELED: "upload-canceled"}[key]
                self.server.operations.append(f"init:{key}")
                xml = (f"<InitiateMultipartUploadResult{NS}><Bucket>{BUCKET}</Bucket>"
                       f"<Key>{key}</Key><UploadId>{upload}</UploadId></InitiateMultipartUploadResult>")
                self.reply(200, xml.encode(), policy)
                return
            expected_upload = "upload-kms" if key == KMS else "upload-original"
            check(key in (FIRST, KMS) and query.get("uploadId") == [expected_upload], "original completion")
            check(self.headers.get("if-none-match") == "*", "original new immutable object")
            check(self.headers.get("x-amz-checksum-type") == "FULL_OBJECT", "full object checksum completion")
            expected_size = 137 if key == KMS else 8 * 1024 * 1024 + 137
            check(self.headers.get("x-amz-mp-object-size") == str(expected_size), "exact object size")
            document = ET.fromstring(body)
            entries = [(entry.findtext("{*}PartNumber"), entry.findtext("{*}ETag"))
                       for entry in document.findall("{*}Part")]
            expected_entries = [("1", '"part-1"')] if key == KMS else [("1", '"part-1"'), ("2", '"part-2"')]
            check(entries == expected_entries, "ordered original ETag receipts")
            check(self.server.parts.get(key) == ([1] if key == KMS else [1, 2]), "actual joined original parts")
            for entry in document.findall("{*}Part"):
                number = int(entry.findtext("{*}PartNumber"))
                check(entry.findtext("{*}ChecksumCRC32") == crc32(self.server.part_bodies[key][number]),
                      "original part CRC32 in completion")
            self.server.operations.append(f"complete:{key}")
            xml = (f"<CompleteMultipartUploadResult{NS}><Location>fixture</Location><Bucket>{BUCKET}</Bucket>"
                   f"<Key>{key}</Key><ETag>&quot;complete-original&quot;</ETag></CompleteMultipartUploadResult>")
            version = "kms-provider-version" if key == KMS else "original-provider-version"
            self.server.versions[(key, version)] = b"".join(self.server.part_bodies[key][part] for part in self.server.parts[key])
            self.reply(200, xml.encode(), policy + [("x-amz-version-id", version)])
        except AssertionError as failure:
            self.server.errors.append(str(failure))
            self.reply(500)

    def do_PUT(self):
        try:
            key, query = self.original_request()
            expected_upload = "upload-kms" if key == KMS else "upload-original"
            check(key in (FIRST, KMS) and query.get("uploadId") == [expected_upload], "original upload target")
            number = int(query["partNumber"][0])
            expected = b"k" * 137 if key == KMS else (b"a" * (8 * 1024 * 1024) if number == 1 else b"b" * 137)
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            check(body == expected, "actual exact SDK part body")
            checksum = crc32(body)
            check(self.headers.get("x-amz-checksum-crc32") == checksum, "actual CRC32 request")
            self.server.parts.setdefault(key, []).append(number)
            self.server.part_bodies.setdefault(key, {})[number] = body
            self.server.operations.append(f"part:{key}:{number}")
            self.reply(200, headers=(("ETag", f'"part-{number}"'),
                                     ("x-amz-checksum-crc32", checksum)))
        except AssertionError as failure:
            self.server.errors.append(str(failure))
            self.reply(500)

    def do_DELETE(self):
        try:
            key, query = self.original_request()
            check(key == CANCELED and query.get("uploadId") == ["upload-canceled"], "original abort")
            self.server.canceled = True
            self.server.operations.append("abort")
            self.reply(204)
        except AssertionError as failure:
            self.server.errors.append(str(failure))
            self.reply(500)


def main(binary, readback):
    with tempfile.TemporaryDirectory(prefix="pangrova-s3-multipart-") as directory:
        cert = Path(directory) / "certificate.pem"
        ca = Path(directory) / "ca.pem"
        ca_key = Path(directory) / "ca.key"
        csr = Path(directory) / "server.csr"
        ext = Path(directory) / "server.ext"
        key = Path(directory) / "key.pem"
        # A private trust root and a normal signed endpoint certificate are
        # trusted by both actual SDKs only for this fixture process.
        ext.write_text("subjectAltName=DNS:localhost,IP:127.0.0.1\n"
                       "basicConstraints=critical,CA:FALSE\n"
                       "keyUsage=critical,digitalSignature,keyEncipherment\n"
                       "extendedKeyUsage=serverAuth\n")
        for command in [
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", "/CN=Pangrova local fixture CA", "-addext", "basicConstraints=critical,CA:TRUE",
             "-keyout", str(ca_key), "-out", str(ca)],
            ["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
             "-keyout", str(key), "-out", str(csr)],
            ["openssl", "x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key),
             "-CAcreateserial", "-days", "1", "-extfile", str(ext), "-out", str(cert)]]:
            subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Fixture)
        server.operations = []
        server.errors = []
        server.parts = {}
        server.part_bodies = {}
        server.versions = {}
        server.canceled = False
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            # Both production clients use the same Worker process trust setting.
            env = dict(os.environ, AWS_EC2_METADATA_DISABLED="true", PANGROVA_NATIVE_S3_CA_BUNDLE=str(ca))
            command = [binary, f"https://127.0.0.1:{server.server_port}"]
            invalid = subprocess.run(command, env=dict(env, PANGROVA_NATIVE_S3_CA_BUNDLE="relative.pem"),
                                     capture_output=True, timeout=15)
            check(invalid.returncode == 2 and b"Invalid Native S3 Worker CA bundle" in invalid.stderr,
                  "SDK accepted an invalid Worker trust path")
            result = subprocess.run(command, env=env, timeout=45)
            check(not server.errors, server.errors)
            check(result.returncode == 0, f"actual SDK returned {result.returncode}")
            expected = ["versioning", f"init:{FIRST}", f"part:{FIRST}:1", f"part:{FIRST}:2", f"complete:{FIRST}",
                        f"policy:{FIRST}:original-provider-version",
                        "versioning", f"init:{KMS}", f"part:{KMS}:1", f"complete:{KMS}",
                        f"policy:{KMS}:kms-provider-version",
                        f"policy:{KMS}:kms-provider-version",
                        "versioning", f"init:{CANCELED}", "abort", "observe-aborted"]
            if readback:
                expected += [f"head:{FIRST}:original-provider-version",
                             f"get:{FIRST}:original-provider-version:0-{8 * 1024 * 1024 - 1}",
                             f"get:{FIRST}:original-provider-version:{8 * 1024 * 1024}-{8 * 1024 * 1024 + 136}",
                             f"head:{KMS}:kms-provider-version", f"get:{KMS}:kms-provider-version:0-136"]
            check(server.operations == expected, f"actual ordered SDK operations: {server.operations}")
            print("PASS actual S3 wire operations: versioning3 init3 parts3 complete2 abort1 observe1 (AES256 and KMS)")
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


if __name__ == "__main__":
    main(sys.argv[1], "--readback" in sys.argv[2:])
