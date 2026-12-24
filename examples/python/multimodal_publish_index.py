"""Index a verified FILE corpus and qualify its materialized Dataset metadata.

Requires a separately provisioned, isolated Iceberg schema with real write access,
Dataset lifecycle and Arrow Flight. No server-side action happens until a user
invokes this script. Published metadata is not historical retention of Stage data.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import time

from pangrova import Client
from pangrova.dataset import DatasetRangeRequest, DatasetSourceVersion
from pangrova.dataset_client import get_dataset_version_status, get_materialized_dataset_manifest, iter_dataset_range
from pangrova.files import FileSpace

from multimodal_corpus import MAX_FILES, read_corpus_report
from multimodal_shard import COLUMNS, MAX_CAPTION_BYTES


_SCHEMA = {column: "BIGINT" if column == "media_size" else "VARCHAR" for column in COLUMNS}
_MAX_CAPTIONS_INPUT_BYTES = 4 * 1024 * 1024
_MAX_I64 = (1 << 63) - 1


def _qualified(value):
    names = value.split(".")
    if len(names) != 3 or not all(re.fullmatch("[a-z][a-z0-9_]{0,62}", name) for name in names):
        raise ValueError("Use an exact unquoted lowercase catalog.schema.name")
    return tuple(names)


def _positive_token(value):
    if re.fullmatch("[1-9][0-9]{0,18}", value) is None or int(value) > _MAX_I64:
        raise ValueError("Use an exact canonical positive signed-64-bit decimal identifier")
    return value


def _connect():
    return Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
                  ca_file=os.getenv("PANGROVA_REST_CA"), flight_ca_file=os.getenv("PANGROVA_FLIGHT_CA"),
                  flight_certificate_file=os.getenv("PANGROVA_FLIGHT_CERT"),
                  flight_key_file=os.getenv("PANGROVA_FLIGHT_KEY"))


def _sql(client, statement, parameters=()):
    result = []
    with client.submit(statement, parameters) as query:
        with query.batches() as stream:
            for batch in stream:
                if len(result) + batch.num_rows > MAX_FILES:
                    raise ValueError("Observed index exceeds the example's bounded size")
                result.extend(batch.to_pylist())
            if stream.terminal_status is None or stream.terminal_status.state != "FINISHED":
                raise RuntimeError("Query did not finish successfully")
        if not query.wait("DRAINED").drained:
            raise RuntimeError("Result is not yet drained")
    return result


def _caption_pairs(pairs):
    result = {}
    for name, caption in pairs:
        if name in result:
            raise ValueError("An object cannot have two caption receipts")
        result[name] = caption
    return result


def _rows(report, stage, prefix, captions_path=None):
    captions = {}
    if captions_path is not None:
        with captions_path.open("rb") as source:
            payload = source.read(_MAX_CAPTIONS_INPUT_BYTES + 1)
        if len(payload) > _MAX_CAPTIONS_INPUT_BYTES:
            raise ValueError("Caption manifest exceeds 4 MiB")
        captions = json.loads(payload, object_pairs_hook=_caption_pairs)
        if type(captions) is not dict or any(type(text) is not str or not text.strip()
                or len(text.encode("utf-8")) > MAX_CAPTION_BYTES for text in captions.values()):
            raise ValueError("Caption receipts require nonempty bounded strings")
    rows = {}
    for member in read_corpus_report(report, stage, expected_prefix=prefix):
        rows[member.relative] = (member.relative, captions.pop(member.relative, ""), member.version.location.path,
                                 member.version.version, member.version.size, member.version.etag,
                                 member.sha256, member.version.content_type)
    if captions:
        raise ValueError("Caption receipt refers to a nonmember")
    return rows


def _selected_rows(rows, sample):
    if sample is None:
        return rows
    if (re.fullmatch("[A-Za-z0-9_./-]{1,1024}", sample) is None or sample not in rows or not rows[sample][1]):
        raise ValueError("The selected captioned sample must be a single approved manifest member")
    return {sample: rows[sample]}


def _read_expected_rows(records, expected):
    seen = {}
    for record in records:
        if set(record) != set(_SCHEMA):
            raise ValueError("Projected index field set differs from the expected schema")
        row = tuple(record[name] for name in _SCHEMA)
        if row[0] in seen or expected.get(row[0]) != row:
            raise ValueError("Index differs from the verified FILE report")
        seen[row[0]] = row
    if seen != expected:
        raise ValueError("Index does not cover exactly the verified corpus")
    return seen


def create_index(client, table, expected):
    _qualified(table)
    fields = ", ".join(f"{name} {kind}" for name, kind in _SCHEMA.items())
    arguments = ", ".join(f"CAST(? AS {kind})" for kind in _SCHEMA.values())
    _sql(client, f"CREATE TABLE {table} ({fields})")
    for row in expected.values():
        _sql(client, f"INSERT INTO {table} VALUES ({arguments})", row)
    _read_expected_rows(_sql(client, f"SELECT * FROM {table}"), expected)
    return _sql(client, f"SHOW SNAPSHOTS FROM {table}")


def verify_snapshot(client, table, snapshot, expected):
    _qualified(table)
    _positive_token(snapshot)
    _read_expected_rows(_sql(client, f"SELECT * FROM {table} FOR VERSION AS OF {snapshot}"), expected)


def _check_published(factory, table, snapshot, dataset, version, expected, known_manifest=None):
    key = (*_qualified(dataset), int(_positive_token(version)))
    with factory() as client:
        manifest = get_materialized_dataset_manifest(client, *key)
    if (manifest.source_versions != (DatasetSourceVersion(table, "ICEBERG", snapshot),)
            or manifest.columns != tuple(_SCHEMA) or manifest.row_count != len(expected)):
        raise ValueError("Published Dataset changed its exact source or member count")
    if known_manifest is not None and manifest.manifest_sha256 != known_manifest:
        raise ValueError("Reopened Dataset manifest identity differs")
    request = DatasetRangeRequest(manifest, 0, manifest.row_count, tuple(_SCHEMA))
    seen = []
    for rank in range(2):
        part = request.partition(rank, 2)
        if part is None:
            continue
        with iter_dataset_range(factory, part) as stream:
            for start, stop, batch in stream:
                if start != len(seen) or stop - start != batch.num_rows:
                    raise ValueError("Dataset range replay contained a gap or overlap")
                if len(seen) + batch.num_rows > len(expected):
                    raise ValueError("Dataset returned more rows than its manifest")
                seen.extend(batch.to_pylist())
    _read_expected_rows(seen, expected)
    return {"dataset": dataset, "version": int(version), "source": table, "snapshot": snapshot,
            "manifest_sha256": manifest.manifest_sha256, "row_count": len(seen)}


def publish(factory, table, snapshot, dataset, version, expected, *, sample=None, timeout_seconds=180):
    key = (*_qualified(dataset), int(_positive_token(version)))
    if dataset == table:
        raise ValueError("Use distinct index and Dataset names")
    selected = _selected_rows(expected, sample)
    select = f"SELECT * FROM {table}"
    if sample is not None:
        select += f" WHERE sample_id = '{sample}'"
    with factory() as client:
        verify_snapshot(client, table, snapshot, expected)
        definition = {"source_snapshots": {table: snapshot}, "source_query": select,
                      "schema": _SCHEMA, "lineage": [table], "read_strategy": "MATERIALIZED",
                      "retention_until_epoch_ms": int(time.time_ns() // 1_000_000) + 86_400_000}
        literal = "'" + json.dumps(definition).replace("'", "''") + "'"
        _sql(client, f"CREATE TRAINING DATASET {dataset} VERSION {version} AS {literal}")
        _sql(client, f"ALTER TRAINING DATASET {dataset} PUBLISH VERSION {version}")
        deadline = time.monotonic() + timeout_seconds
        while True:
            status = get_dataset_version_status(client, *key)
            if status.state == "PUBLISHED":
                break
            if status.state not in ("DEFINED", "PUBLISHING") or time.monotonic() >= deadline:
                raise RuntimeError("Inspect this original Dataset version before retrying or using a different version")
            time.sleep(min(1, max(0, deadline - time.monotonic())))
    record = _check_published(factory, table, snapshot, dataset, version, selected)
    return record | {"selected_sample": sample}


def recover(factory, table, snapshot, dataset, version, expected, *, sample=None):
    """Read back an already committed original version whose local receipt was lost.

    Recovery never creates, republishes or resumes a still-running publication.
    The caller supplies the original index snapshot and selected corpus.
    """
    key = (*_qualified(dataset), int(_positive_token(version)))
    if table == dataset:
        raise ValueError("Use distinct index and Dataset names")
    selected = _selected_rows(expected, sample)
    with factory() as client:
        verify_snapshot(client, table, snapshot, expected)
        status = get_dataset_version_status(client, *key)
        if (status.state != "PUBLISHED" or status.read_strategy != "MATERIALIZED"
                or status.source_versions != (DatasetSourceVersion(table, "ICEBERG", snapshot),)
                or status.columns != tuple(_SCHEMA) or status.row_count != len(selected)
                or type(status.manifest_sha256) is not str
                or re.fullmatch("[0-9a-f]{64}", status.manifest_sha256) is None):
            raise ValueError("Recovery requires the exact already published original Dataset version")
    record = _check_published(factory, table, snapshot, dataset, version, selected, status.manifest_sha256)
    return record | {"selected_sample": sample}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("index", "publish", "recover", "replay"))
    parser.add_argument("--table", required=True)
    parser.add_argument("--stage", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--dataset")
    parser.add_argument("--version")
    parser.add_argument("--snapshot")
    parser.add_argument("--publication", type=Path)
    parser.add_argument("--captions", type=Path, help="Optional shared JSON map of exact sample IDs to captions")
    parser.add_argument("--sample", help="Publish or replay only this explicitly captioned sample")
    args = parser.parse_args()
    _qualified(args.table)
    expected = _rows(args.report, FileSpace("stages", *_qualified(args.stage)), args.prefix, args.captions)
    if args.operation == "index":
        if args.sample is not None:
            parser.error("index always writes the entire verified report")
        with _connect() as client:
            print(json.dumps(create_index(client, args.table, expected), default=str))
        return

    if not all((args.dataset, args.version, args.snapshot, args.publication)):
        parser.error("publish/recover/replay require --dataset, --version, --snapshot and --publication")
    _qualified(args.dataset)
    _positive_token(args.version)
    _positive_token(args.snapshot)
    selected = _selected_rows(expected, args.sample)
    if args.operation in ("publish", "recover"):
        if args.publication.exists() or args.publication.is_symlink():
            parser.error("publish/recover require a fresh private --publication path")
        action = publish if args.operation == "publish" else recover
        record = action(_connect, args.table, args.snapshot, args.dataset, args.version, expected, sample=args.sample)
        descriptor = os.open(args.publication, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            json.dump(record, output, sort_keys=True)
            output.flush()
            os.fsync(output.fileno())
    else:
        with args.publication.open("rb") as saved:
            record = json.loads(saved.read(4097))
        digest = record.get("manifest_sha256")
        if (type(digest) is not str or re.fullmatch("[0-9a-f]{64}", digest) is None
                or record.get("row_count") != len(selected) or record.get("selected_sample") != args.sample
                or (record.get("dataset"), record.get("version"), record.get("source"), record.get("snapshot"))
                != (args.dataset, int(args.version), args.table, args.snapshot)):
            raise ValueError("Saved publication does not match the exact requested replay")
        _check_published(_connect, args.table, args.snapshot, args.dataset, args.version, selected, digest)
    print(f"Verified {len(selected)} published descriptors against the exact Iceberg source")


if __name__ == "__main__":
    main()
