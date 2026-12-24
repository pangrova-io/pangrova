"""Prepare, but never submit, an exact Stage import from a verified corpus report."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from pangrova.files import FileSpace
from pangrova.stage import StageImportRequest, StageSource

from multimodal_corpus import MAX_REPORT_BYTES, read_corpus_report


def prepare_request(report: Path, space: FileSpace, import_id: str, stage_id: str,
                    destination_table_id: str) -> StageImportRequest:
    """Restore positive immutable expectations; the operator supplies the administrative UUIDs."""
    sources = []
    for member in read_corpus_report(report, space, max_report_bytes=MAX_REPORT_BYTES):
        if member.immutable_version_id is None:
            raise ValueError("Corpus source lacks the original observed immutable Stage version")
        sources.append(StageSource(member.version.location.path, member.immutable_version_id, member.version.size))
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
