#!/usr/bin/env python3
"""TLS loopback component measurement, not cloud or Worker throughput."""

import hashlib
import http.server
import os
import pathlib
import re
import statistics
import subprocess
import sys
import tempfile
import urllib.parse

from loopback_tls import server
from signature_oracle import verify

mib = 1024**2
total = 64 * mib
seen = 0


class Server(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        global seen
        url = urllib.parse.urlsplit(self.path)
        q = urllib.parse.parse_qs(url.query)
        if (
            urllib.parse.unquote(url.path) != "/fixture-bucket/warehouse/bench.parquet"
            or q.get("versionId") != ["bench-v1"]
            or q.get("x-oss-signature-version") != ["OSS4-HMAC-SHA256"]
        ):
            self.send_error(400)
            return
        try:
            verify(
                self.headers,
                self.path,
                "fixture-bucket",
                "warehouse/bench.parquet",
                "bench-v1",
            )
        except Exception:
            self.send_error(400)
            return
        r = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
        if not r:
            self.send_error(400)
            return
        start, end = map(int, r.groups())
        if not 0 <= start <= end < total:
            self.send_error(416)
            return
        n = end - start + 1
        self.send_response(206)
        self.send_header("Content-Length", str(n))
        self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
        self.send_header("x-oss-version-id", "bench-v1")
        self.send_header("Connection", "close")
        self.end_headers()
        seen += 1
        with data.open("rb") as f:
            f.seek(start)
            while n:
                chunk = f.read(min(n, 64 * 1024))
                self.wfile.write(chunk)
                n -= len(chunk)

    def log_message(self, *args):
        pass


with tempfile.TemporaryDirectory() as d:
    data = pathlib.Path(d) / "source.bin"
    expected = hashlib.sha256()
    with data.open("wb") as f:
        for _ in range(total // mib):
            b = os.urandom(mib)
            expected.update(b)
            f.write(b)
    with server(Server) as (port, ca):
        for chunk in (mib, 8 * mib):
            elapsed, rss = [], []
            before = seen
            for _ in range(3):
                out = subprocess.check_output(
                    [sys.argv[1], port, ca, str(chunk)],
                    text=True,
                    timeout=60,
                )
                c, sec, kib, digest = out.strip().split()
                assert int(c) == chunk and digest == expected.hexdigest()
                elapsed.append(float(sec))
                rss.append(int(kib))
            assert seen - before == 3 * (total // chunk)
            rates = [(total / mib) / x for x in elapsed]
            print(
                f"{chunk // mib} MiB/request: 3 x 64 MiB verified SHA-256, {total // chunk} GETs/pass; median {statistics.median(rates):.1f} MiB/s, range {min(rates):.1f}-{max(rates):.1f}; process peak RSS {min(rss) / 1024:.1f}-{max(rss) / 1024:.1f} MiB"
            )
