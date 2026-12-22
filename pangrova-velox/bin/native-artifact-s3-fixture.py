"""Private versioned S3 wire used by the real Native ArtifactBuild tests."""

from hashlib import md5
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

BUCKET = "fixture-bucket"
LAST_MODIFIED = "Wed, 21 Oct 2015 07:28:00 GMT"


class VersionedArtifactS3(BaseHTTPRequestHandler):
    """Retains each provider acknowledgment; never interprets a caller version as valid by itself."""

    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def respond(self, status, body=b"", headers=()):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for key, value in headers:
            self.send_header(key, value)
        self.end_headers()
        if body:
            self.wfile.write(body)

    def route(self):
        url = urlsplit(self.path)
        prefix = "/" + BUCKET + "/warehouse/"
        return url.path.removeprefix(prefix) if url.path.startswith(prefix) else "", parse_qs(url.query)

    def do_PUT(self):
        key, query = self.route()
        length = int(self.headers.get("Content-Length", "0"))
        if not key or query or not 0 < length <= 8 * 1024 * 1024 or self.headers.get("If-None-Match") != "*":
            self.close_connection = True
            self.respond(400)
            return
        payload = self.rfile.read(length)
        version = uuid4().hex
        etag = '"' + md5(payload, usedforsecurity=False).hexdigest() + '"'
        with self.server.artifact_lock:
            conflict = key in self.server.artifact_keys
            if not conflict:
                self.server.artifact_keys.add(key)
                self.server.artifact_originals[key, version] = payload, etag
        if conflict:
            self.respond(412, b"<Error><Code>PreconditionFailed</Code></Error>")
        else:
            self.respond(200, headers=(("ETag", etag), ("x-amz-version-id", version)))

    def do_GET(self):
        key, query = self.route()
        version = query.get("versionId", [""])[0]
        with self.server.artifact_lock:
            original = self.server.artifact_originals.get((key, version))
        if original is None:
            self.respond(404, b"<Error><Code>NoSuchVersion</Code></Error>")
            return
        payload, etag = original
        match = self.headers.get("If-Match")
        if match is not None and match != etag:
            self.respond(412)
            return
        try:
            start, end = map(int, self.headers.get("Range", "").removeprefix("bytes=").split("-"))
        except ValueError:
            self.respond(416)
            return
        if not 0 <= start <= end < len(payload):
            self.respond(416)
            return
        self.respond(206, payload[start:end + 1], (
            ("Content-Range", f"bytes {start}-{end}/{len(payload)}"),
            ("Last-Modified", LAST_MODIFIED),
            ("ETag", etag),
            ("x-amz-version-id", version),
        ))
