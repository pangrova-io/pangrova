"""Strict opt-in P2 acceptance against a deployed same-source Pangrova cluster.

Only real public SQL/API/Flight results are accepted. Unsupported paths fail,
including the current managed Lance generated-column/training restrictions.
The operator provides an isolated versioned Stage, an empty managed Lance
import table, a signed qualification and complete Worker logs. No deployment
or private authority is manufactured by this driver.
"""

from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import ssl
import stat
import struct
import sys
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPSHandler, HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import UUID, uuid5
import zlib


CLIP_ARTIFACT_SHA256 = "35cb9077eb46de00e60ed518c1a6e760e0eefb7d77d1ab048139f9f18fb9377b"
CLIP_DIMENSION = 512
MAX_LOG_BYTES = 64 * 1024 * 1024
PHASE_TIMEOUT = 240
IMAGE_QUERY = {"red": "a red square on white background", "blue": "a blue circle on white background"}


@dataclass(frozen=True)
class Item:
    name: str
    mime: str
    data: bytes
    label: str
    caption: str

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


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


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
        Item("images/red-square.png", "image/png", png("red"), "red",
             "crimson red square geometric sample"),
        Item("images/blue-circle.png", "image/png", png("blue"), "blue",
             "azure blue circle geometric sample"),
        Item("documents/specification.pdf", "application/pdf", pdf("Geometry specification. Red square."),
             "specification", "geometry specification"),
        Item("documents/report.pdf", "application/pdf", pdf("Inspection report. Blue circle."),
             "report", "inspection report"),
        Item("text/description.txt", "text/plain", b"Known red square annotation.\n", "description",
             "red square annotation"),
        Item("text/labels.txt", "text/plain", b"crimson=red; azure=blue\n", "labels",
             "fixture taxonomy"),
        Item("text/review.txt", "text/plain", b"Review passed on both geometry samples.\n", "review",
             "fixture review"),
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


def read_query(client, statement, parameters=(), *, workers=None, required_operators=(),
               model_preflight=False, observed_workers=None):
    query = client.submit(statement, parameters)
    with query.batches() as stream:
        rows = [row for batch in stream for row in batch.to_pylist()]
        require(stream.terminal_status.state == "FINISHED", "Terminal SQL success absent after EOF")
    require(query.wait("DRAINED").drained, "Query did not physically drain")
    if workers is not None or required_operators or model_preflight:
        profile = query.profile()
        require(profile.get("queryId") == query.query_id and profile.get("success") is True
                and profile.get("telemetryAvailable") is True, "Actual query profile is unavailable")
        attempts = profile.get("attempts")
        require(isinstance(attempts, list) and bool(attempts), "No actual Worker attempt evidence")
        if workers is not None:
            actual_workers = {attempt["workerId"] for attempt in attempts}
            require(actual_workers <= workers, "Query executed on an unqualified Worker")
            if observed_workers is not None:
                observed_workers.update(actual_workers)
        validate_retrieval_profile(attempts, required_operators, model_preflight)
    return query.query_id, rows


def validate_retrieval_profile(attempts, required_operators, model_preflight):
    successful = [attempt for attempt in attempts if attempt.get("reportState") == "FINISHED"]
    operators = [operator for attempt in successful for operator in attempt.get("operators", [])]
    for name in required_operators:
        require(any(operator.get("operatorType") == name
                    and type(operator.get("outputRows")) is int and operator["outputRows"] > 0
                    for operator in operators),
                "Actual successful query profile lacks nonempty " + name + " operator")
    if model_preflight:
        preflight = [attempt for attempt in attempts if attempt.get("stageId") == 1_000_000_000]
        require(len(preflight) == 1 and preflight[0].get("reportState") == "FINISHED",
                "Exact one-task model query preflight evidence is absent")
        delivery = preflight[0].get("nativeResultDelivery")
        require(isinstance(delivery, dict) and type(delivery.get("payloadBatches")) is int
                and delivery["payloadBatches"] > 0 and delivery.get("transportCompleteNanos") is not None,
                "Model query preflight did not prove completed Native result delivery")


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
    replacement = Item("images/red-square.png", "image/png", png("green"), "green", "overwritten source")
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


def log_positions(arguments, workers):
    positions = {}
    for entry in arguments:
        worker, separator, value = entry.partition("=")
        require(separator and worker in workers and worker not in positions,
                "Each Worker must have exactly one independently collected log")
        path = Path(value)
        metadata = path.stat()
        require(stat.S_ISREG(metadata.st_mode), "Worker log must be a regular file")
        positions[worker] = (path, metadata.st_ino, metadata.st_size)
    require(set(positions) == workers, "Complete log coverage for every deployed Worker is required")
    return positions


def blob_events(positions, query_id):
    events = []
    token = re.compile(r"(?:^|\s)queryId=" + re.escape(query_id) + r"(?=\s|$)")
    for worker, (path, inode, offset) in positions.items():
        with path.open("rb") as stream:
            now = os.fstat(stream.fileno())
            require(now.st_ino == inode and offset <= now.st_size <= offset + MAX_LOG_BYTES,
                    "Worker log rotated, truncated or exceeded bounded observation window")
            stream.seek(offset)
            text = stream.read(MAX_LOG_BYTES + 1).decode("utf-8", errors="strict")
        for line in text.splitlines():
            if "event=ai_blob_read " in line and token.search(line):
                match = re.search(r"\bchecksum=([0-9a-f]{64}) size=(\d+)\b", line)
                require(match is not None, "Malformed governed blob read event")
                events.append((worker, match[1], int(match[2])))
    return events


def validate_vector(vector):
    require(isinstance(vector, (list, tuple)) and len(vector) == CLIP_DIMENSION
            and all(type(value) in (int, float) and math.isfinite(value) for value in vector),
            "Actual CLIP result is not finite FP32 VECTOR(512)")
    norm = math.sqrt(sum(value * value for value in vector))
    require(abs(norm - 1.0) < 0.001, "Actual CLIP projection is not normalized")


def metadata_zero_payload(client, args, workers, stage):
    positions = log_positions(args.worker_log, workers)
    source = args.destination + " FOR SYSTEM_VERSION AS OF " + stage["snapshot"]
    metadata_workers = set()
    query_id, rows = read_query(client, f"SELECT source_path, attachment.checksum AS checksum "
                                f"FROM {source} WHERE import_id = ?", [args.run_id], workers=workers,
                                observed_workers=metadata_workers)
    require(len(rows) == len(stage["expected"]) and {row["source_path"]: row["checksum"] for row in rows}
            == {path: item.sha256 for path, item in stage["expected"].items()},
            "Metadata-only projection differs from pinned Stage manifest")
    red_path = next(path for path, item in stage["expected"].items() if item.label == "red")
    red_item = stage["expected"][red_path]
    positive_ids, positive_events = [], []
    # An absent event is evidence only when each Worker participating in the
    # metadata query also demonstrates the real payload-call instrumentation.
    # Repeating this tiny read is bounded; no placement guarantee is invented.
    for _ in range(max(4, 2 * len(metadata_workers))):
        positive_id, positive = read_query(client, f"SELECT AI_EMBED({sql_literal(args.model)}, attachment, 'DOCUMENT') "
                                           f"AS embedding FROM {source} WHERE import_id = ? AND source_path = ?",
                                           [args.run_id, red_path], workers=workers)
        positive_ids.append(positive_id)
        require(len(positive) == 1, "Governed FILE positive control did not yield one row")
        validate_vector(positive[0]["embedding"])
        deadline = monotonic() + 30
        while True:
            read_events = blob_events(positions, positive_id)
            if read_events:
                break
            require(monotonic() < deadline, "No positive governed payload-read event; instrumentation not qualified")
            sleep(0.2)
        require(all(checksum == red_item.sha256 and size == len(red_item.data)
                    for _, checksum, size in read_events), "Positive control read an unexpected payload")
        positive_events.extend(read_events)
        if metadata_workers <= {worker for worker, _, _ in positive_events}:
            break
    require(metadata_workers <= {worker for worker, _, _ in positive_events},
            "Not every metadata-query Worker has a real positive payload-read observation")
    metadata_events = blob_events(positions, query_id)
    require(not metadata_events, "Metadata-only query opened governed FILE payload")
    print(json.dumps({"metric": "governed_blob_read_events", "metadata_query_id": query_id,
                      "metadata_events": 0, "metadata_declared_payload_bytes": 0,
                      "positive_query_ids": positive_ids, "positive_events": len(positive_events),
                      "positive_declared_payload_bytes": sum(event[2] for event in positive_events)}), flush=True)

def qualify_model(client, args):
    evidence = json.loads(args.qualification.read_text(encoding="utf-8"))
    require(evidence.get("modelName") == args.model and evidence.get("provider") == "local-clip"
            and evidence.get("immutableProviderRevisionSha256") == CLIP_ARTIFACT_SHA256
            and evidence.get("metric") == "L2" and evidence.get("dimension") == CLIP_DIMENSION,
            "Qualification is not for exact pinned local CLIP L2 deployment")
    models = sql(client, "SHOW EMBEDDING MODELS")
    matched = [row for row in models if row.get("name") == args.model]
    require(len(matched) == 1 and matched[0].get("provider") == "local-clip"
            and matched[0].get("dimension") == CLIP_DIMENSION
            and matched[0].get("deployment_version") == evidence.get("deploymentVersion")
            and matched[0].get("deployment_signature_sha256") == evidence.get("deploymentSignatureSha256"),
            "Preprovisioned catalog model is absent or differs from qualification")
    _, identity = client._request_json("GET", "/v1/embedding-space-qualifications/" + args.model)
    for field in ("modelName", "modelIncarnation", "configurationVersion", "deploymentVersion",
                  "deploymentSignatureSha256", "provider", "dimension"):
        require(field in identity and identity[field] == evidence.get(field),
                "Signed qualification does not match current catalog/Worker identity")
    _, receipt = client._request_json("POST", "/v1/embedding-space-qualifications", body=evidence)
    require(re.fullmatch(r"[0-9a-f]{64}", receipt.get("evidenceSha256", "")) is not None,
            "No durable provider qualification digest")
    print("QUALIFICATION " + receipt["evidenceSha256"], flush=True)


def case_for(expected, field):
    return "CASE source_path " + " ".join(
        "WHEN " + sql_literal(path) + " THEN " + sql_literal(getattr(item, field))
        for path, item in expected.items()) + " ELSE NULL END"


def wait_index(client, table, name):
    deadline = monotonic() + PHASE_TIMEOUT
    while True:
        rows = sql(client, "SHOW INDEXES FROM " + table)
        matched = [row for row in rows if row.get("index_name") == name]
        if len(matched) == 1 and matched[0].get("state") == "READY":
            return
        require(monotonic() < deadline, "Index did not publish an exact READY generation")
        sleep(0.5)


def generated_retrieval(client, args, workers, stage):
    # Stage import publishes a fixed FILE-reference schema. This derived
    # managed Lance table binds those exact imported image references and
    # fixture annotations without reading or replacing image payloads.
    catalog, schema, _ = args.destination.split(".")
    table = f"{catalog}.{schema}.pilot_generated_{UUID(args.run_id).hex}"
    source = args.destination + " FOR SYSTEM_VERSION AS OF " + stage["snapshot"]
    images = {path: item for path, item in stage["expected"].items() if item.mime.startswith("image/")}
    sql(client, f"CREATE TABLE {table} (source_row_id VARCHAR, source_path VARCHAR, label VARCHAR, "
        f"caption VARCHAR, attachment FILE, embedding VECTOR(512) GENERATED ALWAYS AS "
        f"(ai_embed({sql_literal(args.model)}, attachment)) EMBEDDING MODE ASYNC)")
    sql(client, f"INSERT INTO {table} (source_row_id, source_path, label, caption, attachment) "
        f"SELECT source_row_id, source_path, {case_for(images, 'label')}, {case_for(images, 'caption')}, attachment "
        f"FROM {source} WHERE import_id = ? AND attachment.mime_type = 'image/png'", [args.run_id])
    deadline = monotonic() + PHASE_TIMEOUT
    while True:
        _, rows = read_query(client, f"SELECT source_path, embedding FROM {table}", workers=workers,
                             required_operators=("GeneratedValuesOverlay",))
        if len(rows) == len(images) and all(row.get("embedding") is not None for row in rows):
            break
        require(monotonic() < deadline, "Generated sidecar did not publish complete visible vectors")
        sleep(0.5)
    require({row["source_path"] for row in rows} == set(images), "Generated sidecar image coverage mismatch")
    for row in rows:
        validate_vector(row["embedding"])
    vector_index = "pilot_vec"
    fts_index = "pilot_fts"
    sql(client, f"CREATE INDEX {vector_index} ON {table}(embedding) USING VECTOR "
        "WITH ('algorithm'='DISK_ANN','metric'='L2','source_mode'='generated')")
    sql(client, f"CREATE INDEX {fts_index} ON {table}(caption) USING INVERTED WITH ('analyzer'='standard-v1')")
    wait_index(client, table, vector_index)
    wait_index(client, table, fts_index)
    for label, query in IMAGE_QUERY.items():
        literal = sql_literal(query)
        vector = f"SELECT label FROM {table} ORDER BY L2_DISTANCE(embedding,{literal}) ASC LIMIT 1"
        _, result = read_query(client, vector, workers=workers, model_preflight=True)
        require(result == [{"label": label}], "Indexed cross-modal retrieval violated exact CLIP oracle")
        filtered = (f"SELECT label FROM {table} WHERE label={sql_literal(label)} "
                    f"ORDER BY L2_DISTANCE(embedding,{literal}) ASC LIMIT 1")
        require(read_query(client, filtered, workers=workers,
                           required_operators=("FilteredArtifactRetrieval",), model_preflight=True)[1]
                == [{"label": label}],
                "Filtered indexed ANN returned wrong label")
        keyword = "crimson" if label == "red" else "azure"
        fts = f"SELECT label FROM {table} WHERE MATCH(caption,{sql_literal(keyword)})"
        require(read_query(client, fts, workers=workers)[1] == [{"label": label}], "FTS fixture oracle mismatch")
        # The scalar-filtered BM25 route establishes real Native indexed FTS,
        # separately from ordinary MATCH correctness and positive hybrid.
        filtered_fts = (f"SELECT label FROM {table} WHERE label={sql_literal(label)} "
                        f"AND MATCH(caption,{sql_literal(keyword)}) "
                        f"ORDER BY BM25_SCORE(caption,{sql_literal(keyword)}) DESC LIMIT 1")
        require(read_query(client, filtered_fts, workers=workers,
                           required_operators=("FilteredBm25Retrieval",))[1] == [{"label": label}],
                "Filtered Native BM25 fixture oracle mismatch")
        hybrid = (fts + f" ORDER BY L2_DISTANCE(embedding,{literal}) ASC LIMIT 1 RERANK BY rrf(60)")
        require(read_query(client, hybrid, workers=workers,
                           required_operators=("RetrievalMerge",), model_preflight=True)[1] == [{"label": label}],
                "Hybrid FTS + vector oracle mismatch")


def read_loader(spec, checkpoint, rank, stop_after_first=False):
    from pangrova.pytorch import TrainingIterableDataset
    from pangrova.training_client import TrainingClientReader
    from torch.utils.data import DataLoader
    dataset = TrainingIterableDataset(spec, checkpoint, TrainingClientReader(connect),
                                      rank=rank, prefetch_batches=1)
    loader = DataLoader(dataset, batch_size=None, num_workers=spec.worker_count, prefetch_factor=1,
                        multiprocessing_context="spawn")
    rows = []
    iterator = iter(loader)
    try:
        for positioned in iterator:
            rows.extend(tuple(row[column] for column in spec.columns) for row in positioned.payload.to_pylist())
            checkpoint = checkpoint.acknowledge(positioned.cursor)
            if stop_after_first:
                break
    finally:
        del iterator
        del loader
    return rows, checkpoint


def same_snapshot_training(client, args, stage):
    from pangrova.training import TrainingCheckpoint, TrainingReadRequest, TrainingSpec
    from pangrova.training_client import get_training_manifest, open_training_range
    from pangrova.errors import RequestError
    catalog, schema, _ = args.destination.split(".")
    name = "pilot_training_" + UUID(args.run_id).hex
    fqn = f"{catalog}.{schema}.{name}"
    expected = stage["expected"]
    query = (f"SELECT source_path, {case_for(expected, 'label')} AS label FROM {args.destination} "
             f"WHERE import_id={sql_literal(args.run_id)}")
    retention = int(datetime.now(timezone.utc).timestamp() * 1000) + 24 * 3_600_000
    definition = {"source_snapshots": {args.destination: stage["snapshot"]}, "source_query": query,
                  "feature_versions": {}, "label": "label", "split": {"kind": "ALL"},
                  "schema": {"source_path": "VARCHAR", "label": "VARCHAR"},
                  "lineage": [{"source": args.destination}], "retention_until_epoch_ms": retention}
    # Exact same-Lance snapshot is mandatory. Do not copy to an unrelated
    # Iceberg table and report same-snapshot multimodal acceptance.
    sql(client, f"CREATE TRAINING DATASET {fqn} VERSION 1 AS ?", [json.dumps(definition)])
    sql(client, f"ALTER TRAINING DATASET {fqn} PUBLISH VERSION 1")
    path = f"/v1/training-datasets/{catalog}/{schema}/{name}/versions/1"
    deadline = monotonic() + PHASE_TIMEOUT
    while True:
        _, metadata = client._request_json("GET", path)
        if metadata.get("state") == "PUBLISHED":
            break
        require(metadata.get("state") in {"DEFINED", "PUBLISHING"} and monotonic() < deadline,
                "Same-Lance-snapshot training dataset did not publish")
        sleep(0.5)
    manifest = get_training_manifest(client, catalog, schema, name, 1)
    require(manifest.columns == ("source_path", "label") and manifest.rows("all") == len(expected),
            "Published training manifest differs from pinned Stage rows")
    # Publish before another exact source-version mutation. Reads must retain
    # old source/labels despite the new Lance commit after dataset publication.
    red_path = next(path for path, item in expected.items() if item.label == "red")
    replacement = Item("images/red-square.png", "image/png", png("blue"), "blue", "post-publication overwrite")
    new_version = put_versioned(client, args.stage, red_path, replacement, args.upload_host)
    require(new_version != stage["versions"][red_path], "Post-publication overwrite reused source version")
    stage_catalog, stage_schema, stage_name = args.stage.split(".")
    new_import_id = str(uuid5(UUID(args.run_id), "training-post-publication"))
    new_snapshot = stage_import(client, {"importId": new_import_id, "stageCatalog": stage_catalog,
        "stageSchema": stage_schema, "stageName": stage_name, **destination_target(args),
        "sourcePaths": [red_path]})
    require(new_snapshot not in {stage["snapshot"], stage["later_snapshot"]},
            "Post-publication source commit did not create a new snapshot")
    require(get_training_manifest(client, catalog, schema, name, 1) == manifest,
            "Training manifest identity changed after publication and source mutation")
    spec = TrainingSpec(manifest, "all", ("source_path", "label"), world_size=2, worker_count=2, epoch=0)
    initial = TrainingCheckpoint.initial(spec)
    first, checkpoint = read_loader(spec, initial, 0, stop_after_first=True)
    require(0 < len(first) < len(expected), "Checkpoint interruption did not split training traversal")
    # Actual serialization roundtrip; no live connection or ticket persisted.
    restored = TrainingCheckpoint.from_dict(json.loads(json.dumps(checkpoint.to_dict())))
    remaining, checkpoint = read_loader(spec, restored, 0)
    other_rank, done = read_loader(spec, checkpoint, 1)
    require(Counter(first + remaining + other_rank) == Counter((path, item.label) for path, item in expected.items()),
            "Two ranks × two spawned workers lost or duplicated pinned training rows")
    require(all(value == spec.bounds(shard)[1] for shard, value in enumerate(done.positions)),
            "Final acknowledgements did not reach all fixed shard ends")
    require(get_training_manifest(client, catalog, schema, name, 1) == manifest,
            "Immutable training identity changed after Stage overwritten source")
    sql(client, f"ALTER TRAINING DATASET {fqn} RETIRE VERSION 1")
    _, retired = client._request_json("GET", path)
    require(retired.get("state") in {"RETIRING", "RETIRED"}, "Retirement did not close new admission")
    try:
        with open_training_range(client, TrainingReadRequest(manifest, "all", 0, 0, 1, ("label",))):
            raise AssertionError("Retired dataset still admits new reads")
    except RequestError as error:
        require(error.status in (404, 409, 410), "Unexpected retired training range response")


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
    parser.add_argument("--model", required=True, type=identifier)
    parser.add_argument("--qualification", required=True, type=Path,
                        help="Operator-signed exact catalog model qualification JSON; no private key")
    parser.add_argument("--deployment-evidence", required=True, type=Path)
    parser.add_argument("--upload-host", action="append", required=True,
                        help="Explicit approved HTTPS host for versioned Stage PUT")
    parser.add_argument("--worker-log", action="append", required=True,
                        help="Independent complete Worker log, workerId=/absolute/path (one for every Worker)")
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
    failures = []

    def phase(name, operation):
        try:
            value = operation()
            print("PASS " + name, flush=True)
            return True, value
        except Exception as error:
            # Never log server error detail, signed URL, credentials or Flight tickets.
            detail = failure_detail(error)
            failures.append(name)
            print("FAIL " + name + ": " + detail, file=sys.stderr, flush=True)
            return False, None

    with connect() as client:
        info = client.server_info()
        require(info.get("server_name") == "Pangrova" and info.get("api_version", 0) >= 2,
                "Authenticated Pangrova REST v2 unavailable")
        stage_ok, stage = phase("Stage versioned import, overwrite, replay and historical Lance retention",
                                lambda: stage_replay(client, args, workers, items))
        model_ok, _ = phase("Exact signed local CLIP deployment qualification",
                            lambda: qualify_model(client, args))
        if stage_ok:
            phase("Metadata-only projection with zero governed payload reads and actual positive control",
                  lambda: metadata_zero_payload(client, args, workers, stage))
            if model_ok:
                phase("Generated Lance sidecar, DISK_ANN, FTS and hybrid exact oracle",
                      lambda: generated_retrieval(client, args, workers, stage))
            else:
                failures.append("Generated Lance retrieval prerequisite")
                print("FAIL Generated Lance retrieval: exact qualification absent", file=sys.stderr)
            phase("Same-Lance-snapshot training publication, PyTorch resume and retirement",
                  lambda: same_snapshot_training(client, args, stage))
        else:
            failures.append("Stage-dependent retrieval and training prerequisites")
            print("FAIL Stage-dependent retrieval and training: exact source publication absent", file=sys.stderr)
    require(not failures, "Unqualified pilot phases: " + ", ".join(failures))
    print("LIVE P2 MULTIMODAL PILOT ACCEPTANCE PASSED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        detail = failure_detail(error)
        print("LIVE P2 MULTIMODAL PILOT ACCEPTANCE FAILED: " + detail, file=sys.stderr)
        raise SystemExit(1)
