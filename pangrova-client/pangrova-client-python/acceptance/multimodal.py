"""Strict opt-in storage acceptance against an independently deployed Pangrova cluster.

Only real public Stage/SQL/Flight results are accepted. The operator provides
an isolated versioned Stage and an empty managed Lance import table.
No model, inference runtime, ML training framework or provider is required.
"""

from __future__ import annotations

import argparse
from collections import Counter
from contextlib import contextmanager
import math
import platform
import resource
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import ssl
import struct
import sys
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPSHandler, HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import UUID
import zlib


PHASE_TIMEOUT = 240


@dataclass(frozen=True)
class Item:
    name: str
    mime: str
    data: bytes

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.data).hexdigest()


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def identifier(value):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
        raise argparse.ArgumentTypeError("Use lowercase unquoted test identifiers")
    return value


def qualified(value):
    parts = value.split(".")
    if len(parts) != 3:
        raise argparse.ArgumentTypeError("Use catalog.schema.table or catalog.schema.stage")
    return ".".join(identifier(part) for part in parts)


def uuid_value(value):
    try:
        return str(UUID(value))
    except ValueError as error:
        raise argparse.ArgumentTypeError("A valid UUID is required") from error


def png(shape: str) -> bytes:
    """Real deterministic 224x224 RGB PNG, no model fixture or synthetic vector."""
    if shape not in ("red", "blue", "green"):
        raise ValueError("Unknown fixture shape")
    size = 224
    color = {"red": (255, 0, 0), "blue": (0, 0, 255), "green": (0, 128, 0)}[shape]
    rows = bytearray()
    for y in range(size):
        rows.append(0)
        for x in range(size):
            if shape == "red":
                selected = 32 <= x <= 192 and 32 <= y <= 192
            elif shape == "blue":
                selected = (x - 112) ** 2 + (y - 112) ** 2 <= 80 ** 2
            else:
                selected = 32 <= y <= 192 and abs(x - 112) <= (y - 32) / 2
            rows.extend(color if selected else (255, 255, 255))

    def chunk(kind, body):
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", zlib.crc32(kind + body) & 0xFFFFFFFF)

    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(rows, 9)) + chunk(b"IEND", b""))


def pdf(text: str) -> bytes:
    """Real single-page PDF with an exact xref table and extractable ASCII text."""
    if not re.fullmatch(r"[A-Za-z0-9 .,:;-]+", text):
        raise ValueError("PDF fixture uses fixed ASCII text")
    stream = b"BT /F1 12 Tf 72 720 Td (" + text.encode("ascii") + b") Tj ET\n"
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
        b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Length " + str(len(stream)).encode("ascii") + b" >>\nstream\n" + stream + b"endstream",
    ]
    data = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = [0]
    for number, body in enumerate(objects, 1):
        offsets.append(len(data))
        data.extend(str(number).encode("ascii") + b" 0 obj\n" + body + b"\nendobj\n")
    xref = len(data)
    data.extend(b"xref\n0 6\n0000000000 65535 f \n")
    for offset in offsets[1:]:
        data.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    data.extend(f"trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode("ascii"))
    return bytes(data)


def corpus() -> tuple[Item, ...]:
    return (
        Item("images/red-square.png", "image/png", png("red")),
        Item("images/blue-circle.png", "image/png", png("blue")),
        Item("documents/specification.pdf", "application/pdf", pdf("Geometry specification. Red square.")),
        Item("documents/report.pdf", "application/pdf", pdf("Inspection report. Blue circle.")),
        Item("text/description.txt", "text/plain", b"Known red square annotation.\n"),
        Item("text/labels.txt", "text/plain", b"crimson=red; azure=blue\n"),
        Item("text/review.txt", "text/plain", b"Review passed on both geometry samples.\n"),
    )


class PilotMetrics:
    """Observed diagnostic timings, never synthetic performance claims."""

    def __init__(self):
        self.phases = []
        self.streams = []
        self.projection = []

    @contextmanager
    def phase(self, name):
        start = monotonic()
        yield
        self.phases.append({"phase": name, "elapsedSeconds": monotonic() - start})

    def report(self, deployment):
        import pyarrow
        durations = sorted(sample["elapsedSeconds"] for sample in self.streams)
        def percentile(fraction):
            return durations[max(0, math.ceil(len(durations) * fraction) - 1)] if durations else None
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss_bytes = rss if sys.platform == "darwin" else rss * 1024
        return {
            "schemaVersion": 1, "qualification": "live-small-corpus-diagnostic-only",
            "gitRevision": deployment["gitRevision"], "imageDigest": deployment["imageDigest"],
            "environment": {"platform": platform.platform(), "python": platform.python_version(),
                            "pyarrow": pyarrow.__version__, "workerCount": len(deployment["workers"])},
            "clientPeakRssBytes": rss_bytes,
            "phases": self.phases, "fileStreams": self.streams,
            "fileStreamLatency": {"sampleCount": len(durations), "p50Seconds": percentile(0.50),
                                  "p95Seconds": percentile(0.95)},
            "projectionComparison": self.projection,
            "limits": "Tiny fixture; no representative throughput, tail-latency or Worker RSS claim",
        }


def connect():
    from pangrova import Client
    token = os.environ.get("PANGROVA_TOKEN")
    username, password = os.environ.get("PANGROVA_USERNAME"), os.environ.get("PANGROVA_PASSWORD")
    require(bool(token and not username and not password or not token and username and password),
            "Configure exactly one authenticated SDK mechanism")
    return Client(os.environ["PANGROVA_URL"], token=token, username=username, password=password,
                  ca_file=os.environ.get("PANGROVA_REST_CA"),
                  flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
                  flight_certificate_file=os.environ.get("PANGROVA_FLIGHT_CERT"),
                  flight_key_file=os.environ.get("PANGROVA_FLIGHT_KEY"),
                  allow_insecure=os.environ.get("PANGROVA_ALLOW_INSECURE") == "1", timeout=30,
                  query_timeout=float(os.environ.get("PANGROVA_QUERY_TIMEOUT", str(PHASE_TIMEOUT))))


def read_query(client, statement, parameters=(), *, workers=None, decode_batch=None):
    query = client.submit(statement, parameters)
    with query.batches() as stream:
        rows = [row for batch in stream
                for row in (batch.to_pylist() if decode_batch is None else decode_batch(batch))]
        require(stream.terminal_status.state == "FINISHED", "Terminal SQL success absent after EOF")
    require(query.wait("DRAINED").drained, "Query did not physically drain")
    if workers is not None:
        profile = query.profile()
        require(profile.get("queryId") == query.query_id and profile.get("success") is True
                and profile.get("telemetryAvailable") is True, "Actual query profile is unavailable")
        attempts = profile.get("attempts")
        require(isinstance(attempts, list) and bool(attempts), "No actual Worker attempt evidence")
        actual_workers = {attempt["workerId"] for attempt in attempts}
        require(actual_workers <= workers, "Query executed on an unqualified Worker")
    return query.query_id, rows


def sql(client, statement, parameters=()):
    return read_query(client, statement, parameters)[1]


def verify_deployment(path):
    evidence = json.loads(path.read_text(encoding="utf-8"))
    require(evidence.get("gitRevision") == os.environ["PANGROVA_ACCEPTANCE_REVISION"],
            "Deployment source revision differs from installed wheel checkout")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", evidence.get("imageDigest", "")) is not None,
            "An exact deployment image digest is required")
    require(evidence.get("coordinator") == os.environ["PANGROVA_URL"],
            "Deployment evidence does not describe the configured Coordinator")
    workers = evidence.get("workers")
    require(isinstance(workers, list) and len(workers) >= 2,
            "At least two independent Workers are required")
    ids, endpoints = {item["id"] for item in workers}, {item["endpoint"] for item in workers}
    require(len(ids) == len(workers) == len(endpoints) and all(ids) and all(endpoints),
            "Worker identities and endpoints must be distinct")
    return ids, evidence


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def put_versioned(files, location, item, upload_hosts):
    # Public SDK signs one exact operation. The fixture sends its tiny known
    # bytes only to the explicit approved HTTPS provider, without user auth.
    grant = files.presign(location, read=False, ttl_seconds=120)
    url = grant.url
    parsed = urlsplit(url)
    require(parsed.hostname in upload_hosts, "Stage PUT target is not an approved HTTPS test object-store host")
    require(grant.expires_at > datetime.now(timezone.utc), "Stage PUT capability expired")
    context = ssl.create_default_context(cafile=os.environ.get("PANGROVA_STAGE_CA"))
    opener = build_opener(ProxyHandler({}), HTTPSHandler(context=context), NoRedirect())
    try:
        with opener.open(Request(url, item.data, {"Content-Type": item.mime}, method="PUT"), timeout=30) as reply:
            require(reply.status in (200, 201, 204), "Stage PUT failed")
            version = reply.headers.get("x-amz-version-id")
    except HTTPError as error:
        # Never include the signed URL or provider response body in logs.
        raise AssertionError("Authorized Stage PUT failed, HTTP " + str(error.code)) from None
    require(isinstance(version, str) and version and version != "null",
            "Source backend did not return an immutable version receipt")
    return version


def stage_import(client, request):
    from pangrova.stage import StageClient
    jobs = StageClient(client)
    status = jobs.submit_import(request)
    if not status.terminal:
        status = jobs.wait(request.import_id, timeout=PHASE_TIMEOUT)
    require(status.state == "PUBLISHED",
            "Stage import did not converge to publication" +
            (" (code=" + status.failure_code + ")" if status.failure_code else ""))
    return status.manifest_sha256


def source_metadata(client, table, workers):
    # This first-cohort importer writes one managed FILE column. Source
    # provenance is durable job metadata, not invented public table columns.
    return read_query(client, f"""SELECT attachment.uri AS file_uri,
        attachment.mime_type AS mime_type, attachment.size AS size_bytes,
        attachment.checksum AS checksum FROM {table}""", workers=workers)


def verify_rows(rows, expected):
    from pangrova.files import ManagedFileReference

    require(len(rows) == len(expected), "Stage import returned unexpected row cardinality")
    by_digest = {item.sha256: item for item in expected}
    observed = {}
    for row in rows:
        checksum = row["checksum"]
        require(checksum in by_digest and checksum not in observed, "Managed FILE duplicated or substituted")
        item = by_digest[checksum]
        require(row["mime_type"] == item.mime and row["size_bytes"] == len(item.data),
                "Managed FILE differs from expected MIME/size/checksum")
        try:
            reference = ManagedFileReference(row["file_uri"], row["mime_type"], row["size_bytes"], checksum)
        except ValueError:
            raise AssertionError("Stage import did not expose a canonical governed FILE identity") from None
        observed[checksum] = reference.uri
    return observed


def verify_source(files, location, item, provider_version, metrics):
    entry = files.metadata(location)
    observed = entry.require_version()
    require(entry.immutable_version_id == provider_version and observed.version == provider_version and observed.size == len(item.data),
            "Stage provider version or size differs from the upload receipt")
    digest = hashlib.sha256()
    transferred = count = maximum = 0
    started = monotonic()
    with files.open_range(observed) as chunks:
        for chunk in chunks:
            digest.update(chunk)
            transferred += len(chunk)
            count += 1
            maximum = max(maximum, len(chunk))
    duration = monotonic() - started
    require(transferred == observed.size and digest.hexdigest() == item.sha256,
            "Stage conditional stream differs from source bytes")
    metrics.streams.append({"mediaType": item.mime, "bytes": transferred, "chunks": count,
                            "maxChunkBytes": maximum, "elapsedSeconds": duration,
                            "bytesPerSecond": transferred / duration if duration > 0 else None})
    return entry


def stage_replay(client, args, workers, items, metrics):
    from pangrova.stage import StageImportRequest, StageSource
    from pangrova.files import FileClient, FileLocation, iter_managed_file_references
    files = FileClient(client, worker_origins=args.worker_origin,
                       ca_file=os.environ.get("PANGROVA_FILE_CA"),
                       allow_insecure=os.environ.get("PANGROVA_ALLOW_INSECURE") == "1")
    stage = tuple(args.stage.split("."))

    def location(path):
        return FileLocation("stages", *stage, path)

    prefix = "pilot-" + args.run_id
    expected = {prefix + "/" + item.name: item for item in items}
    catalog, schema, destination_name = args.destination.split(".")
    columns = client.describe_table((catalog, schema), destination_name)
    require({column.get("column_name") for column in columns} == {"attachment"},
            "Managed Stage import destination must have only the fixture FILE column")
    require(sql(client, f"SELECT COUNT(*) AS n FROM {args.destination}") == [{"n": 0}],
            "Stage import destination must be empty and isolated")
    versions = {}
    for path, item in expected.items():
        with metrics.phase("stage_put"):
            version = put_versioned(files, location(path), item, args.upload_host)
        versions[path] = verify_source(files, location(path), item, version, metrics)
    request = StageImportRequest.expected_exact(args.run_id, args.stage_id, args.destination_id,
                                                tuple(StageSource.from_entry(entry) for entry in versions.values()))
    with metrics.phase("stage_import_publish"):
        manifest = stage_import(client, request)
    with metrics.phase("managed_metadata_sql"):
        _, original = source_metadata(client, args.destination, workers)
    identities = verify_rows(original, items)
    replacement_path = prefix + "/images/red-square.png"
    replacement = Item("images/red-square.png", "image/png", png("green"))
    replacement_version = put_versioned(files, location(replacement_path), replacement, args.upload_host)
    require(replacement_version != versions[replacement_path].immutable_version_id, "Source overwrite reused an immutable version")
    replacement_entry = verify_source(files, location(replacement_path), replacement, replacement_version, metrics)
    # Original exact request is an idempotency replay, even after replacement.
    with metrics.phase("stage_import_replay"):
        require(stage_import(client, request) == manifest, "Exact Stage replay changed its manifest")
    _, replayed = source_metadata(client, args.destination, workers)
    require(verify_rows(replayed, items) == identities, "Exact Stage replay changed managed FILE identities")
    followup = StageImportRequest.expected_exact(args.overwrite_import_id, args.stage_id, args.destination_id,
                                                 (StageSource.from_entry(replacement_entry),))
    with metrics.phase("stage_import_replacement"):
        require(stage_import(client, followup) != manifest, "New source version reused old manifest")
    _, current = source_metadata(client, args.destination, workers)
    combined = verify_rows(current, (*items, replacement))
    require(all(combined[digest] == uri for digest, uri in identities.items()),
            "New import changed previous managed FILE identities")
    require(sql(client, f"SELECT COUNT(*) AS n FROM {args.destination}") == [{"n": len(items) + 1}],
            "Stage replay duplicated rows or lost source versions")


    expected_metadata = {item.sha256: (item.mime, len(item.data)) for item in (*items, replacement)}

    # Same deployed resources, same public SQL and result path. Compare
    # selected fields + server filter to the equivalent client-side subset
    # from a full metadata struct. The tiny diagnostic is not a benchmark.
    for _ in range(args.projection_repeats):
        started = monotonic()
        _, baseline = read_query(client, f"SELECT attachment FROM {args.destination}", workers=workers,
                                 decode_batch=lambda batch: iter_managed_file_references(batch.column("attachment")))
        full_duration = monotonic() - started
        started = monotonic()
        _, selected = read_query(client, f"""SELECT attachment.mime_type AS mime_type,
            attachment.size AS size_bytes, attachment.checksum AS checksum
            FROM {args.destination} WHERE attachment.mime_type = ?""",
            ["image/png"], workers=workers)
        selected_duration = monotonic() - started
        require(len(baseline) == len(combined) and all(reference is not None for reference in baseline)
                and {reference.checksum: reference.uri for reference in baseline} == combined
                and {reference.checksum: (reference.mime_type, reference.size)
                     for reference in baseline} == expected_metadata,
                "Full FILE structs differ from projected immutable content identities")
        expected = Counter((reference.mime_type, reference.size, reference.checksum)
                           for reference in baseline if reference.mime_type == "image/png")
        actual = Counter((row["mime_type"], row["size_bytes"], row["checksum"]) for row in selected)
        require(actual == expected and len(selected) == 3, "Projection/filter differs from full metadata baseline")
        metrics.projection.append({"baselineRows": len(baseline), "filteredRows": len(selected),
                                   "baselineElapsedSeconds": full_duration,
                                   "filteredElapsedSeconds": selected_duration,
                                   "equivalent": True})


def failure_detail(error):
    if type(error) is AssertionError:
        return str(error)
    kind = type(error).__name__
    code = getattr(error, "code", None)
    if code is None and isinstance(getattr(error, "error", None), dict):
        code = error.error.get("code") or error.error.get("errorCode")
    if isinstance(code, str) and re.fullmatch(r"[A-Z0-9_-]{1,80}", code):
        kind += " code=" + code
    status = getattr(error, "status", None)
    if type(status) is int:
        kind += " HTTP=" + str(status)
    return kind


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", required=True, type=qualified)
    parser.add_argument("--destination", required=True, type=qualified)
    parser.add_argument("--stage-id", type=uuid_value, required=True,
                        help="Operator-verified exact Stage incarnation UUID")
    parser.add_argument("--destination-id", type=uuid_value, required=True,
                        help="Operator-verified exact table-control UUID")
    parser.add_argument("--worker-origin", action="append", required=True,
                        help="Explicit Worker FILE data-plane origin")
    parser.add_argument("--run-id", required=True, type=uuid_value)
    parser.add_argument("--overwrite-import-id", required=True, type=uuid_value)
    parser.add_argument("--deployment-evidence", required=True, type=Path)
    parser.add_argument("--upload-host", action="append", required=True,
                        help="Explicit approved HTTPS host for versioned Stage PUT")
    parser.add_argument("--metrics", type=Path, help="New local JSON diagnostics path (optional)")
    parser.add_argument("--projection-repeats", type=int, default=3)
    args = parser.parse_args()
    require(1 <= args.projection_repeats <= 10, "Projection repeats must be 1–10")
    if args.metrics is not None:
        require(not args.metrics.exists(), "Metrics path must be new")
    require(args.run_id != args.overwrite_import_id, "Import UUIDs must be distinct")
    workers, deployment = verify_deployment(args.deployment_evidence)
    require(deployment.get("stage") == args.stage
            and deployment.get("destinationTable") == args.destination
            and deployment.get("stageId") == args.stage_id
            and deployment.get("destinationControlId") == args.destination_id,
            "Operator-provisioned isolated Stage/destination identity differs from deployment evidence")
    require(all(re.fullmatch(r"[A-Za-z0-9.-]+", host) for host in args.upload_host),
            "Exact HTTPS upload host names required")
    items = corpus()
    print("PILOT fixture bytes=" + str(sum(len(item.data) for item in items)) + " objects=" + str(len(items)), flush=True)
    metrics = PilotMetrics()
    with connect() as client:
        info = client.server_info()
        require(info.get("server_name") == "Pangrova" and info.get("api_version", 0) >= 2,
                "Authenticated Pangrova REST v2 unavailable")
        stage_replay(client, args, workers, items, metrics)
    if args.metrics is not None:
        with args.metrics.open("x", encoding="utf-8") as output:
            json.dump(metrics.report(deployment), output, indent=2)
            output.write("\n")
    print("LIVE MULTIMODAL STORAGE ACCEPTANCE PASSED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        detail = failure_detail(error)
        print("LIVE MULTIMODAL STORAGE ACCEPTANCE FAILED: " + detail, file=sys.stderr)
        raise SystemExit(1)
