"""Prepare, but never submit, an exact Stage import from a verified corpus report."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re

from pangrova.files import FileLocation, FileSpace, FileVersion
from pangrova.stage import StageImportRequest, StageSource

from multimodal_corpus import MAX_FILES


MAX_REPORT_BYTES = 64 * 1024 ** 2


def prepare_request(report: Path, space: FileSpace, import_id: str, stage_id: str,
                    destination_table_id: str) -> StageImportRequest:
    """Restore positive immutable expectations; the operator supplies the administrative UUIDs."""
    with report.open("rb") as source:
        raw = source.read(MAX_REPORT_BYTES + 1)
    if len(raw) > MAX_REPORT_BYTES:
        raise ValueError("Corpus report exceeds 64 MiB")
    payload = json.loads(raw)
    if (type(payload) is not dict or set(payload) != {"qualification", "stage", "prefix", "objects"}
            or payload["qualification"] != "verified-conditional-current-file-plane"
            or space.kind != "stages"
            or payload["stage"] != {"catalog": space.catalog, "schema": space.schema, "space": space.space}
            or type(payload["objects"]) is not list or not 1 <= len(payload["objects"]) <= MAX_FILES):
        raise ValueError("A complete verified report for the selected Stage is required")
    prefix = payload["prefix"]
    FileLocation(space.kind, space.catalog, space.schema, space.space, prefix)
    sources = []
    for item in payload["objects"]:
        if (type(item) is not dict or set(item) != {"path", "providerVersion", "immutableVersionId", "size",
                                                 "etag", "mimeType", "sha256", "inspection"}
                or type(item["sha256"]) is not str or re.fullmatch(r"[0-9a-f]{64}", item["sha256"]) is None
                or type(item["inspection"]) is not dict):
            raise ValueError("Malformed corpus object receipt")
        location = FileLocation(space.kind, space.catalog, space.schema, space.space, item["path"])
        version = FileVersion(location, item["providerVersion"], item["size"], item["etag"], item["mimeType"])
        if (not location.path.startswith(prefix + "/") or item["immutableVersionId"] is None
                or item["immutableVersionId"] != version.version):
            raise ValueError("Corpus source lacks the original observed immutable Stage version")
        sources.append(StageSource(location.path, item["immutableVersionId"], version.size))
    return StageImportRequest.expected_exact(import_id, stage_id, destination_table_id, sources)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--stage", required=True)
    parser.add_argument("--stage-id", required=True, help="Administrative UUID of this exact Stage incarnation")
    parser.add_argument("--destination-table-id", required=True, help="Administrative destination table-control UUID")
    parser.add_argument("--import-id", required=True, help="New caller-owned import UUID; preserve for reconciliation")
    parser.add_argument("--request", type=Path, required=True, help="New private request path; no submission")
    args = parser.parse_args()
    space = FileSpace("stages", args.catalog, args.schema, args.stage)
    request = prepare_request(args.report, space, args.import_id, args.stage_id, args.destination_table_id)
    descriptor = os.open(args.request, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(request.to_wire(), output, ensure_ascii=False, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    print(f"Prepared {len(request.selection.sources)} exact Stage source expectations; not submitted")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        raise SystemExit("Stage request preparation failed: " + type(error).__name__) from None
