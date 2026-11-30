#!/usr/bin/env python3
"""Use only loopback; synthetic credentials, no external writes or SDK response mocks."""

import http.server
import os
import subprocess
import sys
import urllib.parse

from loopback_tls import server

size = (1 << 37) + 5
span = f"{size - 4}-{size - 1}"
seen, bad = [], []


class Service(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        route = urllib.parse.urlsplit(self.path)
        parts = urllib.parse.unquote(route.path).strip("/").split("/")
        try:
            if len(parts) == 2:
                warehouse, key = parts
                assert (
                    key == "virtual"
                    and self.headers["Host"].split(":")[0] == "fixture-bucket.localhost"
                )
                bucket = "fixture-bucket"
            else:
                bucket, warehouse, key = parts
            assert warehouse == "warehouse owned"
            assert bucket == "fixture-bucket" and key not in seen
            seen.append(key)
            q = urllib.parse.parse_qs(route.query)
            assert q.get("versionId") == ["version+/=7"]
            assert q.get("x-oss-security-token") == ["fixture-sts"]
            assert q.get("x-oss-signature-version") == ["OSS4-HMAC-SHA256"]
            assert q["x-oss-credential"][0].startswith("fixture-access/") and q[
                "x-oss-credential"
            ][0].endswith("/cn-hangzhou/oss/aliyun_v4_request")
            assert (
                1 <= int(q["x-oss-expires"][0]) <= 60
                and len(q["x-oss-signature"][0]) == 64
            )
            assert self.headers.get("Range") == f"bytes={span}"
            assert self.headers.get("x-oss-range-behavior") == "standard"
        except Exception as e:
            bad.append((route.path, repr(e)))
            self.send_error(400)
            return
        count = 4
        response = 206
        body = b"abcd"
        content_range = f"bytes {span}/{size}"
        version = "version+/=7"
        if key == "ignored":
            response, count, content_range = 200, size, None
        elif key == "forged-200":
            response = 200
        elif key == "wrong-range":
            content_range = "bytes 0-3/4"
        elif key == "wrong-version":
            version = "latest"
        elif key == "wrong-size":
            count, body = 5, b"abcde"
        elif key == "short":
            body = b"abc"
        elif key == "range416":
            response, count, content_range, body = 416, 0, None, b""
        elif key == "error-body":
            response, count, content_range = 503, 1024 * 1024, None
        if key == "denied":
            response = 403
        if key == "redirect":
            response = 302
        if key == "other203":
            response = 203
        self.send_response(response)
        if key == "redirect":
            self.send_header("Location", "http://127.0.0.1:1/forbidden")
        if key == "duplicate-range":
            self.send_header("Content-Range", content_range)
        if key == "oversized-headers":
            self.send_header("X-Fill", "H" * 17000)
        if key == "chunked":
            self.send_header("Transfer-Encoding", "chunked")
        if key == "encoded":
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(count))
        self.send_header("Connection", "close")
        if content_range:
            self.send_header("Content-Range", content_range)
        self.send_header("x-oss-version-id", version)
        self.end_headers()
        try:
            if key == "error-body":
                for _ in range(count // 8192):
                    self.wfile.write(b"E" * 8192)
            else:
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *args):
        pass


with server(Service) as (port, ca):
    env = {
        **os.environ,
        "NO_PROXY": "",
        "no_proxy": "",
        "https_proxy": "http://127.0.0.1:1",
        "HTTPS_PROXY": "http://127.0.0.1:1",
        "OSS_ACCESS_KEY_ID": "ambient-must-not-be-used",
        "OSS_ACCESS_KEY_SECRET": "unused",
        "OSS_SDK_LOG_LEVEL": "all",
    }
    ret = subprocess.run(
        [sys.argv[1], port, ca], env=env, capture_output=True, timeout=55
    )
    assert not any(
        x in ret.stdout + ret.stderr
        for x in (
            b"fixture-secret",
            b"fixture-sts",
            b"x-oss-signature=",
            b"fixture-access",
        )
    ), "unsafe SDK log"
    assert ret.returncode == 0, (ret.returncode, bad, seen)
    print(ret.stdout.decode().rstrip())
assert not bad and len(seen) == 17, (bad, seen)
