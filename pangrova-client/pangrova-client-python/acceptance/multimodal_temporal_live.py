"""Opt-in original industry-event SQL/Flight qualification using the independent temporal oracle."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re

from multimodal import connect, verify_deployment
from multimodal_temporal_oracle import _events, _read_json, align

_COLUMNS = ("sample_id", "episode_id", "group_id", "clock_domain", "calibration_version", "time_ns", "sequence")
_KEYS = _COLUMNS[1:5]
_RESULT = ("reference_id", "candidate_id", "delta_ns", "missing")
_MAX_ROWS = 10_000
_MAX_I64 = (1 << 63) - 1


def _name(table):
    if type(table) is not str or re.fullmatch(r"[a-z][a-z0-9_]{0,62}\.[a-z][a-z0-9_]{0,62}\.[a-z][a-z0-9_]{0,62}", table) is None:
        raise ValueError("Use exact isolated lowercase catalog.schema.table")
    return table


def _snapshot(value):
    if type(value) is not str or re.fullmatch("[1-9][0-9]{0,18}", value) is None or int(value) > _MAX_I64:
        raise ValueError("Use an actual positive signed-64-bit Iceberg snapshot")
    return value


def encode_events(reference, observations):
    """Dense reversible UTF-8 sorted ranks: no hashing, collision or changed tie ordering."""
    left, right = _events(reference), _events(observations)
    if not left or not right:
        raise ValueError("The deployed case needs nonempty reference and observation source tables")
    dictionaries = {}
    for column in _COLUMNS[:5]:
        values = sorted({getattr(row, column) for row in (*left, *right)}, key=lambda value: value.encode("utf-8"))
        dictionaries[column] = {value: index for index, value in enumerate(values, 1)}

    def encode(rows):
        return sorted(tuple(dictionaries[column][getattr(row, column)] for column in _COLUMNS[:5])
                      + (row.time_ns, row.sequence) for row in rows)
    # Bind the original source values and exact per-table encoded rows, not only dictionary sizes.
    ref, obs = encode(left), encode(right)
    payload = json.dumps({"dictionaries": dictionaries, "reference": ref, "observations": obs},
                         ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("ascii")
    return ref, obs, dictionaries["sample_id"], hashlib.sha256(payload).hexdigest()


def _selected_temporal_workers(profile):
    """Count only accepted successful physical attempts that produced TemporalMatch rows."""
    keys = ("stageId", "partitionId", "planEpoch", "attemptId", "taskId")

    def identity(item):
        if (type(item) is not dict or any(type(item.get(key)) is not int or item[key] < 0 for key in keys[:-1])
                or type(item.get("taskId")) is not str or not item["taskId"]):
            raise RuntimeError("Missing exact temporal attempt identity")
        return tuple(item[key] for key in keys)

    graph = profile.get("executionGraph")
    if type(graph) is not dict or type(graph.get("selectedAttempts")) is not list:
        raise RuntimeError("Actual selected temporal attempt evidence unavailable")
    selected = {identity(attempt) for attempt in graph["selectedAttempts"]}
    if not selected:
        raise RuntimeError("Actual selected temporal attempt evidence unavailable")
    active = set()
    for attempt in profile["attempts"]:
        if (identity(attempt) not in selected or attempt.get("reportState") != "FINISHED"
                or type(attempt.get("operators")) is not list):
            continue
        if any(type(operator) is dict and operator.get("operatorType") == "TemporalMatch"
               and type(operator.get("outputRows")) is int and operator["outputRows"] > 0
               for operator in attempt["operators"]):
            active.add(attempt["workerId"])
    return active


def _read(client, sql, limit, *, workers=None, require_temporal_workers=False):
    rows = []
    with client.submit(sql) as query:
        with query.batches() as stream:
            for batch in stream:
                if len(rows) + batch.num_rows > limit:
                    raise ValueError("Temporal query exceeded the independently frozen result bound")
                rows.extend(batch.to_pylist())
            if stream.terminal_status is None or stream.terminal_status.state != "FINISHED":
                raise RuntimeError("Actual SQL/Flight query lacked terminal success")
        if not query.wait("DRAINED").drained:
            raise RuntimeError("Actual SQL/Flight query did not physically drain")
        used = set()
        if workers is not None:
            profile = query.profile()
            if (profile.get("queryId") != query.query_id or profile.get("success") is not True
                    or profile.get("telemetryAvailable") is not True
                    or not isinstance(profile.get("attempts"), list) or not profile["attempts"]):
                raise RuntimeError("Actual temporal Worker evidence unavailable")
            used = {attempt["workerId"] for attempt in profile["attempts"]}
            if not used or not used <= workers:
                raise RuntimeError("Temporal result used an unqualified Worker")
            if require_temporal_workers:
                used = _selected_temporal_workers(profile)
                if len(used) < 2:
                    raise RuntimeError("Two selected TemporalMatch Workers required for this halo query")
        elif require_temporal_workers:
            raise ValueError("Qualified Workers are required for cross-Worker halo evidence")
        return query.query_id, rows, sorted(used)


def prepare_tables(client, reference_table, observation_table, ref, obs):
    names = tuple(map(_name, (reference_table, observation_table)))
    if names[0] == names[1]:
        raise ValueError("Reference and observation need distinct isolated tables")
    fields = ", ".join(f"{name} BIGINT" for name in _COLUMNS)
    snapshots = []
    for table, rows in zip(names, (ref, obs)):
        client.execute_update(f"CREATE TABLE {table} ({fields})")
        for start in range(0, len(rows), 32):
            batch = rows[start:start+32]
            values = "(" + ",".join("CAST(? AS BIGINT)" for _ in _COLUMNS) + ")"
            sql = f"INSERT INTO {table} VALUES " + ",".join(values for _ in batch)
            client.execute_update(sql, [value for row in batch for value in row])
        _, observed, _ = _read(client, f"SHOW SNAPSHOTS FROM {table}", _MAX_ROWS + 1)
        if not observed:
            raise ValueError("Missing committed Iceberg snapshots")
        snapshots.append([_snapshot(str(row["snapshot_id"])) for row in observed])
    return snapshots


def _assert_roster(rows, expected):
    seen = []
    for row in rows:
        if set(row) != set(_COLUMNS) or any(type(row[column]) is not int for column in _COLUMNS):
            raise ValueError("Frozen temporal source changed its exact BIGINT projection")
        seen.append(tuple(row[column] for column in _COLUMNS))
    if sorted(seen) != expected:
        raise ValueError("Iceberg source snapshot differs from its independent original input")


def _match_sql(left, right, tolerance, mode, bucket_ns):
    if type(tolerance) is not int or not 0 <= tolerance <= _MAX_I64 or mode not in ("past", "nearest"):
        raise ValueError("Expected exact nonnegative signed-int64 tolerance and mode")
    conditions = " AND ".join(f"r.{key}=o.{key}" for key in _KEYS)
    sql = ("SELECT r.sample_id AS reference_id, o.sample_id AS candidate_id, "
           "o.time_ns-r.time_ns AS delta_ns, o.sample_id IS NULL AS missing"
           f" FROM ({left}) r LEFT ASOF JOIN ({right}) o"
           " MATCH_CONDITION (r.time_ns >= o.time_ns) ON " + conditions
           + f" TOLERANCE_NS {tolerance} TIE_BREAK BY (o.sequence,o.sample_id)")
    if mode == "nearest":
        sql += " MODE NEAREST"
    sql += " RESOURCE_BUDGET (100000,100663296)"
    if bucket_ns is not None:
        if type(bucket_ns) is not int or not max(2, tolerance + 1) <= bucket_ns <= _MAX_I64 // 2:
            raise ValueError("The original V2 bucket must be at least two ns, greater than tolerance, and within half BIGINT")
        sql += f" TIME_BUCKET_NS {bucket_ns}"
    return sql


def verify_live(factory, reference_table, observation_table, reference_snapshot, observation_snapshot,
                reference, observations, tolerance, workers, *, expected_mapping_sha256, bucket_ns=None, require_cross_worker_halo=False):
    if require_cross_worker_halo and (bucket_ns is None or len(workers) < 2):
        raise ValueError("Cross-Worker halo qualification needs a bucket and at least two qualified Workers")
    ref, obs, ranks, digest = encode_events(reference, observations)
    if (type(expected_mapping_sha256) is not str
            or re.fullmatch("[0-9a-f]{64}", expected_mapping_sha256) is None or digest != expected_mapping_sha256):
        raise ValueError("The original retained source-mapping identity differs from preparation")
    names = tuple(map(_name, (reference_table, observation_table)))
    if names[0] == names[1]:
        raise ValueError("Reference and observation need distinct isolated tables")
    sources = tuple(f"SELECT {', '.join(_COLUMNS)} FROM {table} FOR VERSION AS OF {_snapshot(snapshot)}"
                    for table, snapshot in zip(names, (reference_snapshot, observation_snapshot)))
    # Validate all original inputs before ASOF submission.
    variants = [("past", None), ("nearest", None)]
    if bucket_ns is not None:
        variants += [("past", bucket_ns), ("nearest", bucket_ns)]
    sqls = [_match_sql(*sources, tolerance, mode, bucket) for mode, bucket in variants]
    reversed_ids = {value: name for name, value in ranks.items()}
    with factory() as client:
        for source, expected in zip(sources, (ref, obs)):
            _, rows, _ = _read(client, source, len(expected), workers=workers)
            _assert_roster(rows, expected)
    evidence = []
    for (mode, bucket), sql in zip(variants, sqls):
        with factory() as client:
            if require_cross_worker_halo and bucket is not None:
                query_id, rows, used = _read(client, sql, len(ref), workers=workers, require_temporal_workers=True)
            else:
                query_id, rows, used = _read(client, sql, len(ref), workers=workers)
        decoded = []
        for row in rows:
            if (set(row) != set(_RESULT) or type(row["reference_id"]) is not int
                    or row["reference_id"] not in reversed_ids
                    or type(row["missing"]) is not bool
                    or row["candidate_id"] is not None and (type(row["candidate_id"]) is not int
                                                            or row["candidate_id"] not in reversed_ids)
                    or row["delta_ns"] is not None and type(row["delta_ns"]) is not int):
                raise ValueError("Malformed actual temporal Flight result")
            decoded.append({"reference_id": reversed_ids[row["reference_id"]],
                            "candidate_id": reversed_ids.get(row["candidate_id"]),
                            "delta_ns": row["delta_ns"], "missing": row["missing"]})
        decoded.sort(key=lambda row: row["reference_id"].encode("utf-8"))
        if decoded != align(reference, observations, tolerance, mode=mode):
            raise ValueError("Actual ASOF Flight result differs from the independent original oracle")
        proof = {"mode": mode, "bucket_ns": bucket, "query_id": query_id, "workers_observed": used,
                 "rows": len(decoded)}
        if require_cross_worker_halo and bucket is not None:
            proof["worker_evidence"] = "selected-finished-temporal-match-output-v1"
        evidence.append(proof)
    return {"qualification": "live-bounded-original-temporal-oracle-v1", "source_mapping_sha256": digest,
            "reference_rows": len(ref), "observation_rows": len(obs), "reference_table": names[0],
            "observation_table": names[1], "reference_snapshot": reference_snapshot,
            "observation_snapshot": observation_snapshot, "tolerance_ns": tolerance, "queries": evidence}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("prepare", "verify"))
    for name in ("reference", "observations", "deployment-evidence"):
        parser.add_argument("--" + name, required=True, type=Path)
    for name in ("reference-table", "observation-table"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--expected-mapping-sha256")
    parser.add_argument("--reference-snapshot")
    parser.add_argument("--observation-snapshot")
    parser.add_argument("--tolerance-ns", type=int)
    parser.add_argument("--bucket-ns", type=int)
    parser.add_argument("--require-cross-worker-halo", action="store_true",
                        help="Require two selected, finished TemporalMatch Workers with positive output per bucket query")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    reference, observations = _read_json(args.reference), _read_json(args.observations)
    ids, deployment = verify_deployment(args.deployment_evidence)
    if args.operation == "prepare":
        ref, obs, _, digest = encode_events(reference, observations)
        with connect() as client:
            snapshots = prepare_tables(client, args.reference_table, args.observation_table, ref, obs)
        print(json.dumps({"source_mapping_sha256": digest, "reference_snapshots": snapshots[0],
                          "observation_snapshots": snapshots[1]}, sort_keys=True))
        return
    if (args.reference_snapshot is None or args.observation_snapshot is None or args.tolerance_ns is None
            or args.expected_mapping_sha256 is None or args.report is None
            or args.report.exists() or args.report.is_symlink()):
        parser.error("verify requires both committed snapshots, prepare mapping digest, tolerance and a new private report")
    evidence = verify_live(connect, args.reference_table, args.observation_table, args.reference_snapshot,
                           args.observation_snapshot, reference, observations, args.tolerance_ns, ids,
                           expected_mapping_sha256=args.expected_mapping_sha256, bucket_ns=args.bucket_ns,
                           require_cross_worker_halo=args.require_cross_worker_halo)
    evidence.update(git_revision=deployment["gitRevision"], image_digest=deployment["imageDigest"])
    descriptor = os.open(args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(evidence, output, sort_keys=True)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    print("Verified original temporal case; see the private exact query evidence report")


if __name__ == "__main__":
    main()
