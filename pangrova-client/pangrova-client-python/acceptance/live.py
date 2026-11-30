"""Opt-in acceptance against an independently deployed same-source Pangrova cluster.

This module must be executed from an installed SDK wheel, not the source tree.
A missing live prerequisite is a failure, never a skipped successful test.
"""

import argparse
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
from time import monotonic, sleep
import re
import sys
from uuid import uuid4

from pangrova import Client
from pangrova.errors import RequestError
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, open_dataset_range, iter_dataset_range, get_snapshot_dataset_manifest, open_snapshot_dataset


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def identifier(value):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
        raise argparse.ArgumentTypeError("Use lowercase, unquoted test identifiers")
    return value


def connect():
    """Each range page independently obtains current credentials."""
    token = os.environ.get("PANGROVA_TOKEN")
    username = os.environ.get("PANGROVA_USERNAME")
    password = os.environ.get("PANGROVA_PASSWORD")
    if not ((token and not username and not password) or
            (not token and username and password)):
        raise ValueError("Configure exactly one authentication mechanism")
    return Client(
        os.environ["PANGROVA_URL"], token=token, username=username, password=password,
        ca_file=os.environ.get("PANGROVA_REST_CA"),
        flight_ca_file=os.environ.get("PANGROVA_FLIGHT_CA"),
        flight_certificate_file=os.environ.get("PANGROVA_FLIGHT_CERT"),
        flight_key_file=os.environ.get("PANGROVA_FLIGHT_KEY"),
        allow_insecure=os.environ.get("PANGROVA_ALLOW_INSECURE") == "1",
        timeout=30, query_timeout=float(os.environ.get("PANGROVA_QUERY_TIMEOUT", "180")),
    )


def read_rows(query):
    with query.batches() as stream:
        rows = [row for batch in stream for row in batch.to_pylist()]
        require(stream.terminal_status.state == "FINISHED", "No successful terminal status after EOF")
    require(query.wait("DRAINED").drained, "Query did not physically drain")
    return rows


def run_sql(client, statement, parameters=()):
    return read_rows(client.submit(statement, parameters))


def tuples(rows, columns):
    return [tuple(row[column] for column in columns) for row in rows]


def dataset_rows(manifest, columns):
    request = DatasetRangeRequest(manifest, 0, manifest.row_count, columns)
    with iter_dataset_range(connect, request) as stream:
        values = [row for _, _, batch in stream for row in batch.to_pylist()]
    require(len(values) == manifest.row_count, "Training stream row count differs from manifest")
    return tuples(values, columns)


def verify_deployment(path):
    evidence = json.loads(path.read_text(encoding="utf-8"))
    require(evidence.get("gitRevision") == os.environ["PANGROVA_ACCEPTANCE_REVISION"],
            "Deployment source revision differs from installed wheel checkout")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", evidence.get("imageDigest", "")) is not None,
            "Deployment image digest is required")
    require(evidence.get("coordinator") == os.environ["PANGROVA_URL"],
            "Deployment evidence does not describe configured Coordinator")
    workers = evidence.get("workers")
    require(isinstance(workers, list) and len(workers) >= 2,
            "At least two independent Worker processes are required")
    ids = {worker["id"] for worker in workers}
    endpoints = {worker["endpoint"] for worker in workers}
    require(len(ids) == len(workers) == len(endpoints) and all(ids) and all(endpoints),
            "Worker deployment evidence must have distinct IDs and endpoints")
    return ids


def version_state(client, name, version):
    _, body = client._request_json("GET", "/v1/training-datasets/" + name.replace(".", "/")
                                   + f"/versions/{version}")
    return body["state"]


def create_version(client, name, version, source, snapshot, source_query, retention, strategy="MATERIALIZED"):
    definition = {
        "source_snapshots": {source: snapshot}, "source_query": source_query,
        "read_strategy": strategy,
        "schema": {"id": "BIGINT", "label": "VARCHAR"},
        "lineage": [source], "retention_until_epoch_ms": retention,
    }
    literal = "'" + json.dumps(definition).replace("'", "''") + "'"
    run_sql(client, f"CREATE TRAINING DATASET {name} VERSION {version} AS {literal}")
    run_sql(client, f"ALTER TRAINING DATASET {name} PUBLISH VERSION {version}")
    # Publication is an asynchronous, durable job. DDL completion is not
    # manifest publication; observe the authoritative state with a deadline.
    deadline = monotonic() + client.query_timeout
    while True:
        state = version_state(client, name, version)
        if state == "PUBLISHED":
            break
        require(state in {"DEFINED", "PUBLISHING"}, "Publication ended without a published manifest")
        require(monotonic() < deadline, "Publication did not converge before deadline")
        sleep(min(0.2, max(0.0, deadline - monotonic())))
    run_sql(client, f"DESCRIBE TRAINING DATASET {name} VERSION {version}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True, type=identifier)
    parser.add_argument("--schema", required=True, type=identifier)
    parser.add_argument("--source-table", required=True, type=identifier)
    parser.add_argument("--snapshot-token", required=True)
    parser.add_argument("--cancel-query-file", required=True, type=Path,
                        help="Operator-provisioned bounded read-only query that remains active until cancellation")
    parser.add_argument("--retention-hours", type=int, default=24)
    parser.add_argument("--deployment-evidence", required=True, type=Path,
                        help="Same-revision deployment evidence (image digest and independent role endpoints)")
    args = parser.parse_args()
    workers = verify_deployment(args.deployment_evidence)
    require(1 <= args.retention_hours <= 168, "Retention must be 1–168 hours")
    require(bool(args.snapshot_token.strip()), "Pinned snapshot token is required")
    cancellation_sql = args.cancel_query_file.read_text(encoding="utf-8")
    require(bool(cancellation_sql.strip()), "Cancellation SQL is required")
    namespace = (args.catalog, args.schema)
    source = ".".join((*namespace, args.source_table))
    name = "sdk_acceptance_" + uuid4().hex
    fqn = ".".join((*namespace, name))
    retention = int(datetime.now(timezone.utc).timestamp() * 1000) + args.retention_hours * 3_600_000
    # Only these newly generated dataset versions may be retired. Never mutate
    # the operator-provisioned source or guess that cleanup releases pins.
    print("DATASET " + fqn, flush=True)
    with connect() as client:
        info = client.server_info()
        require(info["api_version"] >= 2 and info["server_name"] == "Pangrova",
                "Pangrova REST v2 unavailable")
        expected = {"label": "O'Reilly", "count_value": 42, "truth": True,
                    "null_value": None, "numeric_value": Decimal("12.34"),
                    "date_value": date(2026, 1, 2)}
        q = client.submit("SELECT CAST(? AS VARCHAR) AS label, CAST(? AS BIGINT) AS count_value, "
                          "CAST(? AS BOOLEAN) AS truth, CAST(? AS BIGINT) AS null_value, "
                          "CAST(? AS DECIMAL(8, 2)) AS numeric_value, CAST(? AS DATE) AS date_value",
                          list(expected.values()))
        resumed = client.resume_query(json.loads(json.dumps(q.receipt)))
        require(resumed.query_id == q.query_id, "Receipt restored a different query")
        require(read_rows(resumed) == [expected], "Typed SQL result mismatch")
        print("PASS authenticated typed SQL, receipt, Arrow EOF and drain", flush=True)

        require(args.catalog in client.list_catalogs(), "Source catalog absent")
        require(args.schema in client.list_schemas(args.catalog), "Source schema absent")
        require((namespace, args.source_table) in client.list_tables(namespace), "Source table absent")
        metadata = client.describe_table(namespace, args.source_table)
        require({"id", "label"} <= {row["column_name"] for row in metadata}, "Source columns absent")
        # Exact deterministic fixture documented in the acceptance guide.
        source_query = f"SELECT id, label FROM {source}"
        source_handle = client.submit(source_query)
        before = read_rows(source_handle)
        require(Counter(tuples(before, ("id", "label"))) ==
                Counter((index, f"label-{index}") for index in range(1, 10)),
                "Unexpected source fixture contents")
        attempts = source_handle.task_attempts()
        require(bool(attempts), "Source query has no task attempt telemetry")
        require({attempt["workerId"] for attempt in attempts} <= workers,
                "Source query reports an unqualified Worker identity")
        snapshots = run_sql(client, f"SHOW SNAPSHOTS FROM {source}")
        require(str(args.snapshot_token) in {str(row["snapshot_id"]) for row in snapshots},
                "Dataset source snapshot absent from real catalog")
        print("PASS authenticated catalog and actual source task attempts", flush=True)

        cancelling = client.submit(cancellation_sql)
        require(cancelling.cancel() == "CANCEL_ACCEPTED",
                "Cancellation query was not active; no cancellation qualification")
        drained = cancelling.wait("DRAINED")
        require(drained.state == "CANCELLED" and drained.drained,
                "Cancellation did not converge to physically drained CANCELLED")
        require(cancelling.cancel() == "ALREADY_TERMINAL", "Repeat cancel not terminal")
        print("PASS active cancellation, terminal state and physical drain", flush=True)

        create_version(client, fqn, 1, source, args.snapshot_token, source_query, retention)
        v1 = get_materialized_dataset_manifest(client, *namespace, name, 1)
        require(v1.columns == ("id", "label") and v1.row_count == 9, "Version 1 metadata mismatch")
        ordered = dataset_rows(v1, ("id", "label"))
        require(Counter(ordered) == Counter(tuples(before, ("id", "label"))), "Version 1 rows mismatch")
        projected = dataset_rows(v1, ("label",))
        require(projected == [(label,) for _, label in ordered], "Column projection changed row order")
        print("PASS published manifest and exact projected Flight range", flush=True)

        create_version(client, fqn, 2, source, args.snapshot_token, source_query + " WHERE id <= 4", retention)
        v2 = get_materialized_dataset_manifest(client, *namespace, name, 2)
        require(v2.row_count == 4 and v2.manifest_sha256 != v1.manifest_sha256,
                "Version 2 was not independently published")
        require(Counter(dataset_rows(v2, ("id", "label"))) ==
                Counter((index, f"label-{index}") for index in range(1, 5)), "Version 2 rows mismatch")
        require(get_materialized_dataset_manifest(client, *namespace, name, 1) == v1, "Version 1 identity changed")
        require(dataset_rows(v1, ("id", "label")) == ordered, "Version 1 read changed")
        print("PASS independently published immutable versions", flush=True)

        request = DatasetRangeRequest(v1, 0, v1.row_count, ("id",))
        # Interrupt an explicitly bounded prefix rather than depending on the
        # server's Arrow batch size; storage cursor belongs to the caller.
        prefix = DatasetRangeRequest(v1, 0, 3, ("id",))
        with iter_dataset_range(connect, prefix) as stream:
            first = []
            for _, position, batch in stream:
                first.extend(tuples(batch.to_pylist(), request.columns))
        saved = json.loads(json.dumps({"manifestSha256": v1.manifest_sha256, "next": position}))
        require(saved["manifestSha256"] == v1.manifest_sha256, "Cursor manifest changed")
        remainder = DatasetRangeRequest(v1, saved["next"], v1.row_count, request.columns)
        with iter_dataset_range(connect, remainder) as stream:
            remaining = [row for _, _, batch in stream for row in tuples(batch.to_pylist(), request.columns)]
        require(Counter(first + remaining) == Counter((index,) for index in range(1, 10)),
                "Ordinal resume lost or repeated rows")
        print("PASS exact range and caller-owned ordinal resume", flush=True)

        create_version(client, fqn, 3, source, args.snapshot_token, source_query, retention, strategy="SNAPSHOT")
        reference = get_snapshot_dataset_manifest(client, *namespace, name, 3)
        with open_snapshot_dataset(client, reference) as stream:
            direct = [row for batch in stream for row in batch.to_pylist()]
            require(stream.terminal_status.state == "FINISHED", "Snapshot SQL success absent")
        require(Counter(tuples(direct, ("id", "label"))) == Counter(ordered),
                "Logical snapshot did not return its exact retained source")
        run_sql(client, f"ALTER TRAINING DATASET {fqn} RETIRE VERSION 3")
        require(version_state(client, fqn, 3) in {"RETIRING", "RETIRED"},
                "Snapshot retirement did not close admission")
        try:
            with open_snapshot_dataset(client, reference):
                raise AssertionError("Retired snapshot still available for new reads")
        except RequestError as exc:
            require(exc.status in (404, 409, 410), "Unexpected retired snapshot response")
        print("PASS direct retained snapshot SQL stream and retired read denial", flush=True)

        for manifest in (v1, v2):
            version = manifest.version
            run_sql(client, f"ALTER TRAINING DATASET {fqn} RETIRE VERSION {version}")
            require(version_state(client, fqn, version) in {"RETIRING", "RETIRED"},
                    "Retirement did not close admission")
            request = DatasetRangeRequest(manifest, 0, 1, ("id",))
            try:
                with open_dataset_range(client, request):
                    raise AssertionError("Retired version still available for new reads")
            except RequestError as exc:
                require(exc.status in (404, 409, 410), "Unexpected retired read response")
        print("PASS version retirement denies new reads; physical GC is a separate gate", flush=True)
    print("LIVE P1 ACCEPTANCE PASSED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Server error messages, receipt and endpoint tickets may contain
        # sensitive deployment data. Output only the failure class and our
        # own assertion reason, never arbitrary exception contents.
        detail = str(error) if type(error) is AssertionError else type(error).__name__
        print("LIVE P1 ACCEPTANCE FAILED: " + detail, file=sys.stderr)
        raise SystemExit(1)
