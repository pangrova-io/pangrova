"""Qualify a source-verified FILE corpus through its original retained SNAPSHOT Dataset.

The caller supplies an authorized exact Stage declaration and an already
verified corpus report. This is a bounded opt-in deployment procedure, not a
production-scale benchmark, an authorization grant or a source license check.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import time

from pangrova.dataset import DatasetSourceVersion
from pangrova.dataset_client import get_dataset_version_status, get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_external_media import iter_external_media_selections, read_external_media_window
from pangrova.dataset_media_declaration import (
    append_media_declaration, build_media_declaration, canonical_declaration, publish_paged_media,
)
from pangrova.files import FileSpace

from multimodal_corpus import MAX_FILES, read_corpus_report
from multimodal_publish_index import (
    _SCHEMA, _connect, _positive_token, _qualified, _read_expected_rows, _rows, _sql, verify_snapshot,
)

_MAX_DECLARATION_BYTES = 16 * 1024 * 1024
_MAX_MEDIA_BYTES = 512 * 1024 * 1024
_WINDOW_BYTES = 64 * 1024
_PROOF_FORMAT = "dataset-proof-external-s3-v2"


def _unique_fields(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("Repeated retained case declaration field")
        result[key] = value
    return result


def _load(path, bound):
    if path.is_symlink() or not path.is_file():
        raise ValueError("The case declaration/receipt must be a regular file")
    with path.open("rb") as source:
        raw = source.read(bound + 1)
    if len(raw) > bound:
        raise ValueError("Retained case declaration/receipt exceeds its input budget")
    return json.loads(raw, object_pairs_hook=_unique_fields)


def prepare_pages(report, space, prefix, declarations, *, captions=None, max_media_bytes=64 * 1024 * 1024):
    """Bind the original FILE observation to separately supplied exact provider ownership."""
    if type(max_media_bytes) is not int or not 1 <= max_media_bytes <= _MAX_MEDIA_BYTES:
        raise ValueError("The bounded case media budget must be between 1 and 512 MiB")
    expected = _rows(report, space, prefix, captions)
    source = {member.relative: member for member in read_corpus_report(report, space, expected_prefix=prefix)}
    if set(source) != set(expected) or any(member.immutable_version_id is None for member in source.values()):
        raise ValueError("Every original case object needs an exact immutable Stage version")
    for sample_id, member in source.items():
        row = expected[sample_id]
        if row[2:] != (member.version.location.path, member.version.version, member.version.size,
                       member.version.etag, member.sha256, member.version.content_type):
            raise ValueError("Case report changed while preparing the original declaration")
    if sum(member.version.size for member in source.values()) > max_media_bytes:
        raise ValueError("The bounded case exceeds its media byte budget")
    values = _load(declarations, _MAX_DECLARATION_BYTES)
    if type(values) is not list or not 1 <= len(values) <= MAX_FILES:
        raise ValueError("The case requires the complete original media declaration")
    for declaration in values:
        # Reuse the original SDK's canonical identity/extent validation before any service action.
        canonical_declaration({"members": [declaration]})
    ids = [item["memberId"] for item in values]
    if len(set(ids)) != len(ids) or set(ids) != set(expected):
        raise ValueError("Declaration must contain each original sample ID exactly once")
    stages, provider_keys = set(), set()
    for item in values:
        member = source[item["memberId"]]
        obj = item["object"]
        stages.add(tuple(item[key] for key in ("stageId", "stageRevision", "profileName",
                                              "profileIncarnation", "profileRevision")) + (obj["scopeSha256"],))
        provider_key = (obj["scopeSha256"], obj["objectKey"], obj["versionId"])
        if (item["path"] != member.version.location.path or obj["versionId"] != member.immutable_version_id
                or obj["sizeBytes"] != member.version.size or item["objectSha256"] != member.sha256
                or item["offset"] != 0 or item["length"] != member.version.size or provider_key in provider_keys):
            raise ValueError("Original case member does not match its exact immutable FILE observation")
        provider_keys.add(provider_key)
    if len(stages) != 1:
        raise ValueError("The case must use one original Stage/profile identity")
    ordered = sorted(values, key=lambda item: item["memberId"].encode("utf-8"))
    pages = [{"members": ordered[start:start + 8]} for start in range(0, len(ordered), 8)]
    return expected, pages


def _identities(table, snapshot, dataset, version, retention):
    _qualified(table)
    key = (*_qualified(dataset), int(_positive_token(version)))
    _positive_token(snapshot)
    if table == dataset:
        raise ValueError("Use distinct case index and Dataset names")
    if type(retention) is not int or not time.time_ns() // 1_000_000 < retention <= 253402300799999:
        raise ValueError("The exact declared retention horizon must be in the future")
    return key


def read_retained_case(factory, table, snapshot, dataset, version, retention, expected, header, known=None):
    """Independently replay all source descriptors and every retained byte, without current Stage reads."""
    key = _identities(table, snapshot, dataset, version, retention)
    with factory() as client:
        verify_snapshot(client, table, snapshot, expected)
    with factory() as client:
        manifest = get_snapshot_dataset_manifest(client, *key)
        if (manifest.source_versions != (DatasetSourceVersion(table, "ICEBERG", snapshot),)
                or manifest.columns != tuple(_SCHEMA) or manifest.retention_until_epoch_ms != retention):
            raise ValueError("Published snapshot changed its exact source, projection or retention")
        if known is not None and known["manifest_sha256"] != manifest.manifest_sha256:
            raise ValueError("Published snapshot changed its immutable manifest")
        rows = []
        with open_snapshot_dataset(client, manifest) as stream:
            for batch in stream:
                if len(rows) + batch.num_rows > len(expected):
                    raise ValueError("Snapshot Flight delivered too many case descriptors")
                rows.extend(batch.to_pylist())
            if stream.terminal_status is None or stream.terminal_status.state != "FINISHED":
                raise RuntimeError("Snapshot Flight did not reach terminal success")
        _read_expected_rows(rows, expected)
    # A different SDK session discovers the authorized original roster and reads
    # bytes through the original Dataset root, not a FILE location or current object.
    seen, root, total = set(), None, 0
    with factory() as client:
        reopened = get_snapshot_dataset_manifest(client, *key)
        if reopened != manifest:
            raise ValueError("Independent consumer discovered different snapshot identity")
        for selection in iter_external_media_selections(client, reopened):
            if (selection.proof_format != _PROOF_FORMAT or selection.member_count != len(expected)
                    or root is not None and root != selection.media_root_sha256):
                raise ValueError("Retained roster changed its original proof root or cardinality")
            root = selection.media_root_sha256
            if known is not None and known["media_root_sha256"] != root:
                raise ValueError("Replayed retained proof differs from the original publication")
            for member in selection.members:
                row = expected.get(member.member_id)
                if (row is None or member.member_id in seen or member.offset != 0
                        or member.length != row[4] or member.object_sha256 != row[6]):
                    raise ValueError("Retained media roster differs from the exact original case")
                digest = hashlib.sha256()
                for start in range(0, member.length, _WINDOW_BYTES):
                    count = min(_WINDOW_BYTES, member.length - start)
                    data = read_external_media_window(client, selection, member.member_id, offset=start, length=count)
                    if len(data) != count:
                        raise ValueError("Retained case window length changed")
                    digest.update(data)
                if digest.hexdigest() != row[6]:
                    raise ValueError("Retained case bytes differ from its independent original FILE digest")
                seen.add(member.member_id)
                total += member.length
    if root is None or seen != set(expected):
        raise ValueError("Retained media did not cover the exact original case")
    record = {"qualification": "retained-case-snapshot-replay-v1", "dataset": dataset, "version": int(version),
              "source": table, "snapshot": snapshot, "retention_until_epoch_ms": retention,
              "declaration_root_sha256": header["rootSha256"], "manifest_sha256": manifest.manifest_sha256,
              "media_root_sha256": root, "row_count": len(rows), "media_bytes": total}
    if known is not None and known != record:
        raise ValueError("Replayed case receipt differs from the original verified publication")
    return record


def publish_retained_case(factory, table, snapshot, dataset, version, retention, expected, prepared, *, resume=False):
    key = _identities(table, snapshot, dataset, version, retention)
    with factory() as client:
        verify_snapshot(client, table, snapshot, expected)
        definition = {"source_snapshots": {table: snapshot}, "source_query": f"SELECT * FROM {table}",
                      "schema": _SCHEMA, "lineage": [table], "read_strategy": "SNAPSHOT",
                      "retention_until_epoch_ms": retention, "external_media": prepared.header}
        literal = "'" + json.dumps(definition, ensure_ascii=False).replace("'", "''") + "'"
        state = "DEFINED"
        if not resume:
            _sql(client, f"CREATE TRAINING DATASET {dataset} VERSION {version} AS {literal}")
        else:
            status = get_dataset_version_status(client, *key)
            if (status.read_strategy != "SNAPSHOT" or status.columns != tuple(_SCHEMA)
                    or status.source_versions != (DatasetSourceVersion(table, "ICEBERG", snapshot),)
                    or status.retention_until_epoch_ms != retention
                    or status.state not in ("DEFINED", "PUBLISHING", "PUBLISHED")):
                raise ValueError("Cannot resume a different or terminal failed original case")
            state = status.state
        # Only the original unsealed owner may accept exact idempotent page retries.
        if state == "DEFINED":
            for ordinal, declaration, siblings in prepared.pages():
                append_media_declaration(client, *key, prepared.header, ordinal, declaration, siblings)
        # The SDK also verifies the original header and already verified progress.
        # A PUBLISHED reply must prove the entire original root; it never creates again.
        publish_paged_media(client, *key, prepared.header)
    return read_retained_case(factory, table, snapshot, dataset, version, retention, expected, prepared.header)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("publish", "resume", "replay"))
    for field in ("table", "stage", "prefix", "dataset", "version", "snapshot"):
        parser.add_argument("--" + field, required=True)
    for field in ("report", "declarations", "publication"):
        parser.add_argument("--" + field, required=True, type=Path)
    parser.add_argument("--captions", type=Path)
    parser.add_argument("--retention-until-epoch-ms", required=True, type=int)
    parser.add_argument("--max-media-bytes", type=int, default=64 * 1024 * 1024)
    args = parser.parse_args()
    expected, pages = prepare_pages(args.report, FileSpace("stages", *_qualified(args.stage)), args.prefix,
                                    args.declarations, captions=args.captions, max_media_bytes=args.max_media_bytes)
    params = (args.table, args.snapshot, args.dataset, args.version, args.retention_until_epoch_ms, expected)
    with build_media_declaration(pages) as prepared:
        if args.operation in ("publish", "resume"):
            if args.publication.exists() or args.publication.is_symlink():
                parser.error("publish/resume requires a new private receipt path")
            record = publish_retained_case(_connect, *params, prepared, resume=args.operation == "resume")
            descriptor = os.open(args.publication, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(descriptor, "w", encoding="utf-8") as output:
                json.dump(record, output, sort_keys=True)
                output.write("\n")
                output.flush()
                os.fsync(output.fileno())
        else:
            known = _load(args.publication, 8192)
            if (type(known) is not dict or set(known) != {
                    "qualification", "dataset", "version", "source", "snapshot", "retention_until_epoch_ms",
                    "declaration_root_sha256", "manifest_sha256", "media_root_sha256", "row_count", "media_bytes"}
                    or known["qualification"] != "retained-case-snapshot-replay-v1"
                    or (known["dataset"], known["version"], known["source"], known["snapshot"],
                        known["retention_until_epoch_ms"], known["declaration_root_sha256"], known["row_count"])
                    != (args.dataset, int(_positive_token(args.version)), args.table, args.snapshot,
                        args.retention_until_epoch_ms, prepared.header["rootSha256"], len(expected))
                    or any(type(known[field]) is not str or re.fullmatch("[0-9a-f]{64}", known[field]) is None
                           for field in ("manifest_sha256", "media_root_sha256"))):
                raise ValueError("Saved retained case receipt does not match the exact replay inputs")
            record = read_retained_case(_connect, *params, prepared.header, known)
    print(json.dumps({key: record[key] for key in ("qualification", "row_count", "media_bytes",
                                                  "manifest_sha256", "media_root_sha256")}, sort_keys=True))


if __name__ == "__main__":
    main()
