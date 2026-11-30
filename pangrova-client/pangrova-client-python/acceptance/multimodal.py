"""Strict opt-in storage acceptance against an independently deployed Pangrova cluster.

Only real public Stage/SQL/Flight results are accepted. The operator provides
an isolated versioned Stage and an empty managed Lance import table.
No model, inference runtime, ML training framework or provider is required.
"""

from __future__ import annotations

import argparse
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


def read_query(client, statement, parameters=(), *, workers=None):
    query = client.submit(statement, parameters)
    with query.batches() as stream:
        rows = [row for batch in stream for row in batch.to_pylist()]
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


def put_versioned(client, stage, path, item, upload_hosts):
    # Actual public Stage authority signs an exact object operation; no backend
    # credential is read or stored by the acceptance client.
    endpoint = "/v1/stages/" + stage.replace(".", "/") + "/files/presign"
    _, grant = client._request_json("POST", endpoint, body={"path": path, "read": False, "ttlSeconds": 120})
    require(grant.get("path") == path and grant.get("mode") == "presigned-write",
            "Stage PUT capability differs from requested source path")
    url = grant.get("url")
    require(isinstance(url, str), "Missing signed Stage PUT URL")
    parsed = urlsplit(url)
    require(parsed.scheme == "https" and parsed.hostname in upload_hosts and parsed.username is None
            and parsed.password is None and not parsed.fragment,
            "Stage PUT target is not an approved HTTPS test object-store host")
    require(type(grant.get("expiresAtEpochMillis")) is int
            and grant["expiresAtEpochMillis"] > int(datetime.now(timezone.utc).timestamp() * 1000),
            "Stage PUT capability expired")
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
    _, state = client._request_json("POST", "/v1/stage-imports", body=request, accepted=(202,))
    return wait_import(client, request["importId"], len(request["sourcePaths"]), state)


def wait_import(client, import_id, source_count, state):
    deadline = monotonic() + PHASE_TIMEOUT
    while True:
        require(state.get("importId") == import_id and state.get("sourceCount") == source_count,
                "Stage import job identity or cardinality mismatch")
        phase = state.get("phase")
        if phase == "PUBLISHED":
            require(state.get("discoveredCount") == source_count and state.get("verifiedCount") == source_count,
                    "Stage import published without complete source evidence")
            snapshot = str(state.get("snapshotId"))
            require(snapshot.isdecimal() and int(snapshot) > 0, "Published Lance snapshot identity absent")
            return snapshot
        require(phase in {"DISCOVERING", "COPYING", "WRITING"}, "Stage import did not converge to publication")
        require(monotonic() < deadline, "Stage import publication deadline exceeded")
        sleep(0.5)
        _, state = client._request_json("GET", "/v1/stage-imports/" + import_id)


def source_metadata(client, table, import_id, workers, *, snapshot=None):
    source = table if snapshot is None else table + " FOR SYSTEM_VERSION AS OF " + snapshot
    return read_query(client, f"""SELECT source_row_id, source_stage_id, source_path, source_version,
        attachment.uri AS file_uri, attachment.mime_type AS mime_type,
        attachment.size AS size_bytes, attachment.checksum AS checksum
        FROM {source} WHERE import_id = ?""", [import_id], workers=workers)


def verify_rows(rows, expected, versions):
    require(len(rows) == len(expected), "Stage import returned unexpected row cardinality")
    observed = {}
    row_ids, stage_ids = set(), set()
    for row in rows:
        path = row["source_path"]
        require(path in expected and path not in observed, "Stage source row duplicated or substituted")
        item = expected[path]
        require(row["source_version"] == versions[path] and row["mime_type"] == item.mime
                and row["size_bytes"] == len(item.data) and row["checksum"] == item.sha256,
                "Stage row differs from exact version/bytes/MIME/checksum receipt")
        uri = row["file_uri"]
        require(isinstance(uri, str) and uri.startswith("pangrova-blob://v2/")
                and uri.endswith("/" + item.sha256),
                "Stage import did not expose a governed checksum-bound FILE identity")
        require(isinstance(row["source_row_id"], str) and row["source_row_id"], "Missing durable source row ID")
        row_ids.add(row["source_row_id"])
        stage_ids.add(row["source_stage_id"])
        observed[path] = (row["source_row_id"], row["source_stage_id"], uri)
    require(len(row_ids) == len(expected) and len(stage_ids) == 1 and None not in stage_ids,
            "Stage row or incarnation identity mismatch")
    return observed


def destination_target(args):
    catalog, schema, table = args.destination.split(".")
    target = {"destinationCatalog": catalog, "destinationSchema": schema, "destinationTable": table}
    if args.destination_id is not None:
        target["destinationTableId"] = args.destination_id
    return target


def stage_replay(client, args, workers, items):
    prefix = "pilot-" + args.run_id
    expected = {prefix + "/" + item.name: item for item in items}
    catalog, schema, destination_name = args.destination.split(".")
    columns = client.describe_table((catalog, schema), destination_name)
    require({column.get("column_name") for column in columns} ==
            {"import_id", "source_row_id", "source_stage_id", "source_path", "source_version", "attachment"},
            "Managed Stage import destination schema differs from fixed pilot contract")
    require(sql(client, f"SELECT COUNT(*) AS n FROM {args.destination}") == [{"n": 0}],
            "Stage import destination must be empty and isolated")
    versions = {path: put_versioned(client, args.stage, path, item, args.upload_host)
                for path, item in expected.items()}
    catalog, schema, name = args.stage.split(".")
    request = {"importId": args.run_id, "stageCatalog": catalog, "stageSchema": schema, "stageName": name,
               **destination_target(args), "sourcePaths": list(expected)}
    snapshot = stage_import(client, request)
    _, original = source_metadata(client, args.destination, args.run_id, workers)
    identities = verify_rows(original, expected, versions)
    replacement_path = prefix + "/images/red-square.png"
    replacement = Item("images/red-square.png", "image/png", png("green"))
    replacement_version = put_versioned(client, args.stage, replacement_path, replacement, args.upload_host)
    require(replacement_version != versions[replacement_path], "Source overwrite reused an immutable version")
    require(stage_import(client, request) == snapshot, "Exact Stage replay changed published snapshot")
    _, replayed = source_metadata(client, args.destination, args.run_id, workers)
    require(verify_rows(replayed, expected, versions) == identities, "Exact Stage replay changed managed FILE identities")
    # A new import of overwritten source must reference the new immutable
    # source version, without changing the old managed FILE rows/snapshot.
    followup = dict(request, importId=args.overwrite_import_id, sourcePaths=[replacement_path])
    later_snapshot = stage_import(client, followup)
    require(later_snapshot != snapshot, "New source version did not publish a different snapshot")
    _, new_rows = source_metadata(client, args.destination, args.overwrite_import_id, workers)
    current = verify_rows(new_rows, {replacement_path: replacement}, {replacement_path: replacement_version})
    require(current[replacement_path][0] != identities[replacement_path][0]
            and current[replacement_path][2] != identities[replacement_path][2],
            "New version reused old row or FILE identity")
    _, historical = source_metadata(client, args.destination, args.run_id, workers, snapshot=snapshot)
    require(verify_rows(historical, expected, versions) == identities,
            "Historical Lance snapshot changed after overwrite")
    require(sql(client, f"SELECT COUNT(*) AS n FROM {args.destination}") == [{"n": len(items) + 1}],
            "Stage replay duplicated rows or lost source versions")
    return {"snapshot": snapshot, "later_snapshot": later_snapshot, "expected": expected, "versions": versions,
            "identities": identities}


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
    parser.add_argument("--destination-id", type=uuid_value,
                        help="Optional exact table-control UUID; server verifies it agrees with names")
    parser.add_argument("--run-id", required=True, type=uuid_value)
    parser.add_argument("--overwrite-import-id", required=True, type=uuid_value)
    parser.add_argument("--deployment-evidence", required=True, type=Path)
    parser.add_argument("--upload-host", action="append", required=True,
                        help="Explicit approved HTTPS host for versioned Stage PUT")
    args = parser.parse_args()
    require(args.run_id != args.overwrite_import_id, "Import UUIDs must be distinct")
    workers, deployment = verify_deployment(args.deployment_evidence)
    require(deployment.get("stage") == args.stage
            and deployment.get("destinationTable") == args.destination
            and (args.destination_id is None or deployment.get("destinationControlId") == args.destination_id),
            "Operator-provisioned isolated Stage/destination identity differs from deployment evidence")
    require(all(re.fullmatch(r"[A-Za-z0-9.-]+", host) for host in args.upload_host),
            "Exact HTTPS upload host names required")
    items = corpus()
    print("PILOT fixture bytes=" + str(sum(len(item.data) for item in items)) + " objects=" + str(len(items)), flush=True)
    with connect() as client:
        info = client.server_info()
        require(info.get("server_name") == "Pangrova" and info.get("api_version", 0) >= 2,
                "Authenticated Pangrova REST v2 unavailable")
        stage_replay(client, args, workers, items)
    print("LIVE MULTIMODAL STORAGE ACCEPTANCE PASSED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        detail = failure_detail(error)
        print("LIVE MULTIMODAL STORAGE ACCEPTANCE FAILED: " + detail, file=sys.stderr)
        raise SystemExit(1)
