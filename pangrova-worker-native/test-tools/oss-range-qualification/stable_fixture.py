#!/usr/bin/env python3
"""Real TLS, official SDK signature verification, one exact retained version per GET."""

import http.server
import os
import subprocess
import sys
import time
import urllib.parse
from loopback_tls import server
from signature_oracle import verify

size = (1 << 37) + 5
span = f"{size - 4}-{size - 1}"
seen, seen_stat, bad = [], [], []
joined_owner = len(sys.argv) > 2 and sys.argv[2] == "joined-owner"
reopen_source = sys.argv[2:] == ["reopen-source"]


class Service(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        path = urllib.parse.unquote(url.path)
        try:
            if self.headers["Host"].split(":")[0] == "fixture-bucket.localhost":
                assert path in ("/warehouse/virtual.parquet", "/warehouse/cname-historical.parquet")
                key = path[len("/warehouse/") : -len(".parquet")]
            else:
                prefix = "/fixture-bucket/warehouse/"
                assert path.startswith(prefix) and path.endswith(".parquet")
                key = path[len(prefix) : -len(".parquet")]
            assert key != "forbidden"
            version = dict(urllib.parse.parse_qsl(url.query))["versionId"]
            historical = key in ("historical", "cname-historical")
            expected = version if historical else "version+/=7"
            assert not historical or version in ("old", "new")
            verify(
                self.headers,
                self.path,
                "fixture-bucket",
                f"warehouse/{key}.parquet",
                expected,
            )
            assert self.headers["Range"] == (
                "bytes=0-3" if historical else f"bytes={span}"
            )
            seen.append((key, version))
        except Exception as error:
            # Do not print the signed URL or fixture credentials.
            bad.append((path, type(error).__name__))
            self.send_error(400)
            return
        count = 4
        response = 206
        body = b"abcd"
        content_range = f"bytes {span}/{size}"
        if historical:
            content_range = "bytes 0-3/4"
            body = b"old!" if version == "old" else b"new!"
        elif key == "ignored":
            response, count, content_range = 200, size, None
        elif key == "forged-200":
            response = 200
        elif key == "wrong-range":
            content_range = "bytes 0-3/4"
        elif key == "wrong-version":
            version = "latest"
        elif key == "wrong-size":
            count = 5
        elif key == "short":
            body = b"abc"
        elif key == "range416":
            response, count, content_range = 416, size, None
        elif key == "error-body":
            response, count, content_range = 503, size, None
        elif key == "denied":
            response, count = 403, size
        elif key == "redirect":
            response = 302
        elif key == "other203":
            response = 203
        self.send_response(response)
        if key == "redirect":
            self.send_header("Location", "https://127.0.0.1:1/forbidden")
        if key == "duplicate-range":
            self.send_header("Content-Range", content_range)
        if key == "duplicate-version":
            self.send_header("x-oss-version-id", "another-version")
        if key == "oversized-headers":
            self.send_header("X-Fill", "H" * 17000)
        if key == "chunked":
            self.send_header("Transfer-Encoding", "chunked")
        if key == "encoded":
            self.send_header("Content-Encoding", "gzip")
        if key == "duplicate-encoding":
            self.send_header("Content-Encoding", "identity")
            self.send_header("Content-Encoding", "identity")
        self.send_header("Content-Length", str(count))
        self.send_header("Connection", "close")
        if content_range:
            self.send_header("Content-Range", content_range)
        if key != "missing-version":
            self.send_header("x-oss-version-id", version)
        self.end_headers()
        try:
            if key in ("valid", "virtual", "unicode-雪", "historical", "cname-historical", "short"):
                self.wfile.write(body)
            else:
                # Invalid header/status responses must return before any body.
                # Withhold even a huge declared body, rather than allocating it.
                time.sleep(4)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_HEAD(self):
        # Real SDK presigned HEAD of an already-selected version. HEAD has
        # no body even for the large retained object.
        url = urllib.parse.urlsplit(self.path)
        path = urllib.parse.unquote(url.path)
        try:
            if self.headers["Host"].split(":")[0] == "fixture-bucket.localhost":
                assert path == "/warehouse/cname-historical.parquet"
                key = "cname-historical"
            else:
                prefix = "/fixture-bucket/warehouse/"
                assert path.startswith(prefix) and path.endswith(".parquet")
                key = path[len(prefix) : -len(".parquet")]
            version = dict(urllib.parse.parse_qsl(url.query))["versionId"]
            historical = key in ("historical", "cname-historical")
            assert key in (
                "valid", "historical", "cname-historical", "stat-absent-etag",
                "stat-missing", "stat-denied", "stat-wrong-size", "stat-no-modified",
            )
            expected = version if historical else "version+/=7"
            assert not historical or version in ("old", "new")
            verify(self.headers, self.path, "fixture-bucket",
                   f"warehouse/{key}.parquet", expected, method="HEAD")
            seen_stat.append((key, version))
        except Exception as error:
            bad.append((path, type(error).__name__))
            self.send_error(400)
            return
        if key in ("stat-missing", "stat-denied"):
            self.send_response(404 if key == "stat-missing" else 403)
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Length", str(4 if historical else size + (key == "stat-wrong-size")))
        self.send_header("x-oss-version-id", version)
        self.send_header("Connection", "close")
        if key != "stat-no-modified":
            self.send_header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
        if key != "stat-absent-etag":
            self.send_header("ETag", f'"{version}-etag"')
        self.end_headers()

    def log_message(self, *args):
        pass


with server(Service) as (port, ca):
    env = {
        **os.environ,
        "NO_PROXY": "",
        "no_proxy": "",
        "https_proxy": "http://127.0.0.1:1",
        "HTTPS_PROXY": "http://127.0.0.1:1",
        "ALL_PROXY": "http://127.0.0.1:1",
        "OSS_ACCESS_KEY_ID": "ambient-must-not-be-used",
        "OSS_ACCESS_KEY_SECRET": "unused",
        "OSS_SDK_LOG_LEVEL": "all",
    }
    command = [sys.argv[1], port, ca]
    if joined_owner:
        env.update({
            "PANGROVA_JOINED_OWNER_FIXTURE_PORT": port,
            "PANGROVA_JOINED_OWNER_FIXTURE_CA": ca,
            "PANGROVA_JOINED_OWNER_FIXTURE_SCENARIO": "0",
        })
        command = [sys.argv[1], *sys.argv[3:]]
    elif reopen_source:
        command.append("reopen-source")
    result = subprocess.run(command, env=env, capture_output=True, timeout=75)
    assert not any(
        value in result.stdout + result.stderr
        for value in (
            b"fixture-secret",
            b"fixture-sts",
            b"x-oss-signature=",
            b"fixture-access",
        )
    ), "unsafe SDK log"
    assert result.returncode == 0, (result.returncode, bad, seen)
    print(result.stdout.decode().rstrip())
if reopen_source:
    assert not bad and not seen_stat and seen == [("historical", "old")] * 2, (bad, seen_stat, seen)
    print("PASS two independent source readers on one lease issued two GETs for the same old version")
    sys.exit(0)
if joined_owner:
    assert not bad and seen == [("historical", "old")], (bad, seen)
    assert seen_stat == [("historical", "old")] * 2, seen_stat
    print("PASS joined owner actual signed HEADs=2, GETs=1, selected old revision")
    sys.exit(0)
assert not bad and len(seen) == 27, (bad, seen, seen_stat)
assert seen_stat == [
    ("valid", "version+/=7"),
    ("historical", "old"), ("historical", "new"), ("historical", "old"),
    ("cname-historical", "old"), ("cname-historical", "new"), ("cname-historical", "old"),
    ("stat-absent-etag", "version+/=7"),
    ("stat-missing", "version+/=7"), ("stat-denied", "version+/=7"),
    ("stat-wrong-size", "version+/=7"), ("stat-no-modified", "version+/=7"),
], seen_stat
assert seen[-6:-3] == [
    ("cname-historical", "old"),
    ("cname-historical", "new"),
    ("cname-historical", "old"),
]
assert seen[-3:] == [
    ("historical", "old"),
    ("historical", "new"),
    ("historical", "old"),
]
print(
    "PASS 27 actual V4 GETs and 12 HEADs, including explicit CNAME historical reads and positive metadata, no retry/redirect/latest lookup."
)
