"""Opt-in acceptance against an independently deployed same-source Pangrova cluster.

This module must be executed from an installed SDK wheel, not the source tree.
A missing live prerequisite is a failure, never a skipped successful test.
"""

import argparse
from collections import Counter
from dataclasses import dataclass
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
from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest, DatasetSourceVersion
from pangrova.dataset_client import get_materialized_dataset_manifest, open_dataset_range, iter_dataset_range, get_snapshot_dataset_manifest, open_snapshot_dataset, get_dataset_version_status


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def identifier(value):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
        raise argparse.ArgumentTypeError("Use lowercase, unquoted test identifiers")
    return value


def connect(**limits):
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
        **limits,
    )


def read_rows(query, max_rows=10_000):
    # This helper is only for bounded control-plane and nine-row fixture
    # results. The separate high-volume consumer never collects rows.
    with query:
        with query.batches() as stream:
            rows = []
            for batch in stream:
                require(len(rows) + batch.num_rows <= max_rows, "Small acceptance fixture exceeded row bound")
                rows.extend(batch.to_pylist())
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


@dataclass(frozen=True)
class DeploymentEvidence:
    image_digest: str
    worker_ids: frozenset[str]


def verify_deployment(path):
    evidence = json.loads(path.read_text(encoding="utf-8"))
    revision = os.environ["PANGROVA_ACCEPTANCE_REVISION"]
    require(re.fullmatch(r"[0-9a-f]{40}", revision) is not None and evidence.get("gitRevision") == revision,
            "Deployment source revision differs from installed wheel checkout")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", evidence.get("imageDigest", "")) is not None,
            "Deployment image digest is required")
    require(evidence.get("coordinator") == os.environ["PANGROVA_URL"],
            "Deployment evidence does not describe configured Coordinator")
    workers = evidence.get("workers")
    require(isinstance(workers, list) and 2 <= len(workers) <= 256
            and all(isinstance(worker, dict) and all(type(worker.get(field)) is str and worker[field].strip()
                                                    for field in ("id", "endpoint")) for worker in workers),
            "Two to 256 independently identified Worker processes are required")
    ids = {worker["id"] for worker in workers}
    endpoints = {worker["endpoint"] for worker in workers}
    require(len(ids) == len(workers) == len(endpoints) and all(ids) and all(endpoints),
            "Worker deployment evidence must have distinct IDs and endpoints")
    return DeploymentEvidence(evidence["imageDigest"], frozenset(ids))


def version_state(client, name, version):
    return get_dataset_version_status(client, *name.split("."), version).state


def require_lineage(status, source, snapshot):
    require(status.source_versions == (DatasetSourceVersion(source, "ICEBERG", snapshot),),
            "Dataset lineage differs from the exact enrolled Iceberg snapshot")


def verify_sql_session(client, namespace, table, expected_rows):
    """Use the real durable session authority and the normal Native SQL read path."""
    catalog, schema = namespace
    defaults = {"catalog": catalog, "schema": schema, "timezone": "UTC"}
    opened = client.open_sql_session(defaults, 3_600_000, idempotency_key=str(uuid4()))
    try:
        require(opened.revision == 0 and dict(opened.properties) == defaults,
                "SQL session open receipt differs from its exact defaults")
        mutation = client.submit("SET 'timezone' = 'Europe/Paris'", sql_session=opened.selection,
                                 idempotency_key=str(uuid4()))
        require(read_rows(mutation) == [{"session_id": opened.session_id, "revision": 1}],
                "Selected SET did not return its exact committed revision")
        receipt = client.get_sql_session_receipt(opened.session_id, mutation.query_id)
        require(receipt.revision == 1 and dict(receipt.properties) == defaults | {"timezone": "Europe/Paris"},
                "SQL session assignment receipt differs from the accepted SET")
        require(client.get_sql_session(opened.session_id) == receipt, "SQL session head differs from accepted revision")
        selected = client.submit(f"SELECT id, label FROM {table}", sql_session=receipt.selection,
                                 idempotency_key=str(uuid4()))
        require(Counter(tuples(read_rows(selected), ("id", "label"))) == Counter(expected_rows),
                "Selected session did not use the exact persisted catalog/schema defaults")
    except BaseException:
        try:
            client.close_sql_session(opened.session_id)
        except Exception:
            print("SQL session cleanup failed; inspect its private expiry", file=sys.stderr)
        raise
    client.close_sql_session(opened.session_id)
    require(client.get_sql_session_receipt(opened.session_id, mutation.query_id) == receipt,
            "Accepted SET receipt disappeared after logical session close")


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
    status = get_dataset_version_status(client, *name.split("."), version)
    require(status.state == "PUBLISHED" and status.read_strategy == strategy,
            "Dataset status differs from its accepted publication strategy")
    require_lineage(status, source, snapshot)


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
    workers = verify_deployment(args.deployment_evidence).worker_ids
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

        verify_sql_session(client, namespace, args.source_table, tuples(before, ("id", "label")))
        print("PASS durable SQL session assignment, selected Native data read and retained receipt", flush=True)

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
        checkpoint = DatasetRangeCheckpoint.begin(request)
        # Interrupt an explicitly bounded prefix rather than depending on the
        # server's Arrow batch size; storage cursor belongs to the caller.
        prefix = DatasetRangeRequest(v1, 0, 3, ("id",))
        first = []
        with iter_dataset_range(connect, prefix) as stream:
            for start, stop, batch in stream:
                first.extend(tuples(batch.to_pylist(), request.columns))
                checkpoint = checkpoint.advance(start, stop)
        require(checkpoint.next_position == prefix.stop, "Prefix checkpoint did not cover its exact range")
        saved = json.loads(json.dumps(checkpoint.to_dict()))
        checkpoint = DatasetRangeCheckpoint.from_dict(saved)
        remainder = checkpoint.remaining_request(request)
        require(remainder is not None and remainder.start == prefix.stop, "Restored checkpoint changed exact range")
        remaining = []
        with iter_dataset_range(connect, remainder) as stream:
            for start, stop, batch in stream:
                remaining.extend(tuples(batch.to_pylist(), request.columns))
                checkpoint = checkpoint.advance(start, stop)
        require(first + remaining == [(value,) for value, _ in ordered],
                "Ordinal resume lost, repeated or reordered rows")
        require(checkpoint.complete and checkpoint.remaining_request(request) is None,
                "Exhausted checkpoint attempted to plan another range")
        print("PASS exact range and caller-owned ordinal resume", flush=True)

        create_version(client, fqn, 3, source, args.snapshot_token, source_query, retention, strategy="SNAPSHOT")
        reference = get_snapshot_dataset_manifest(client, *namespace, name, 3)
        with open_snapshot_dataset(client, reference) as stream:
            direct = []
            for batch in stream:
                require(len(direct) + batch.num_rows <= len(ordered), "Snapshot fixture exceeded its exact row bound")
                direct.extend(batch.to_pylist())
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
