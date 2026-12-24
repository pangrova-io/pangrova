"""Contract-only regression for actual temporal SDK query qualification."""
from contextlib import contextmanager
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch, Mock

_acceptance = Path(__file__).resolve().parents[1] / "acceptance"
sys.path.insert(0, str(_acceptance))
try:
    import multimodal_temporal_live as live
    from multimodal_temporal_oracle import align
finally:
    sys.path.remove(str(_acceptance))


def event(name, time, *, episode="e", group="g", clock="utc", calibration="v1", sequence=0):
    return {"sample_id": name, "episode_id": episode, "group_id": group, "clock_domain": clock,
            "calibration_version": calibration, "time_ns": time, "sequence": sequence}


class TemporalLiveCaseTest(TestCase):
    reference = [event("r", 100), event("missing", 1, episode="a")]
    observations = [event("a", 95), event("b", 95), event("future", 104), event("wrong-clock", 100, clock="raw"),
                    event("wrong-calibration", 100, calibration="v2"), event("wrong-group", 100, group="x")]
    names = ("lake.media.reference", "lake.media.observations")
    snapshots = ("42", "43")
    workers = {"w1", "w2"}

    def test_reversible_dense_ordered_mapping_is_stable_and_has_no_group_or_tie_collision(self):
        ref, obs, ranks, digest = live.encode_events(self.reference, self.observations)
        self.assertEqual(ranks["a"] + 1, ranks["b"])
        self.assertEqual(len(ranks), len(set(ranks.values())))
        self.assertEqual(live.encode_events(self.reference[::-1], self.observations[::-1]), (ref, obs, ranks, digest))
        changed = self.observations[:-1] + [self.observations[-1] | {"clock_domain": "custom"}]
        self.assertNotEqual(live.encode_events(self.reference, changed)[3], digest)
        # Numeric mapping does not merge nonidentical group, clock or calibration.
        self.assertEqual(len({tuple(row[1:5]) for row in obs}), 4)

    def fixture(self, *, bad_roster=False, bad_match=False):
        ref, obs, ranks, _ = live.encode_events(self.reference, self.observations)
        queries = []
        sessions = []
        @contextmanager
        def factory():
            client = object()
            sessions.append(client)
            yield client
        def read(client, sql, limit, *, workers=None):
            self.assertEqual(workers, self.workers)
            queries.append(sql)
            if "LEFT ASOF JOIN" not in sql:
                rows = obs if "observations" in sql else ref
                wire = [dict(zip(live._COLUMNS, row)) for row in rows]
                if bad_roster:
                    wire.pop()
                return "source", wire, ["w1"]
            mode = "nearest" if "MODE NEAREST" in sql else "past"
            answer = align(self.reference, self.observations, 5, mode=mode)
            rows = [{**row, "reference_id": ranks[row["reference_id"]],
                     "candidate_id": ranks.get(row["candidate_id"])} for row in answer]
            if bad_match:
                rows[-1]["candidate_id"] = ranks["wrong-clock"]
            return "query-" + str(len(queries)), list(reversed(rows)), ["w1", "w2"]
        return factory, read, queries, sessions

    def test_exact_snapshot_sql_compares_past_nearest_and_time_bucket_without_order_assumption(self):
        factory, read, queries, sessions = self.fixture()
        with patch.object(live, "_read", side_effect=read):
            result = live.verify_live(factory, *self.names, *self.snapshots, self.reference, self.observations,
                                      5, self.workers, expected_mapping_sha256=live.encode_events(self.reference, self.observations)[3],
                                      bucket_ns=10)
        self.assertEqual([(q["mode"],q["bucket_ns"]) for q in result["queries"]],
                         [("past",None),("nearest",None),("past",10),("nearest",10)])
        self.assertEqual(len(sessions), 5)
        self.assertEqual(len(queries), 6)
        for sql in queries[2:]:
            self.assertIn("FOR VERSION AS OF 42", sql)
            self.assertIn("FOR VERSION AS OF 43", sql)
            self.assertIn(" AND r.clock_domain=o.clock_domain AND r.calibration_version=o.calibration_version", sql)
            self.assertIn("TIE_BREAK BY (o.sequence,o.sample_id)", sql)
            self.assertIn("RESOURCE_BUDGET (100000,100663296)", sql)
        self.assertEqual(sum(" TIME_BUCKET_NS 10" in sql for sql in queries), 2)

    def test_bad_original_roster_or_temporal_rows_fail_and_invalid_bucket_submits_nothing(self):
        for bad_roster, bad_match in ((True, False), (False, True)):
            factory, read, queries, _ = self.fixture(bad_roster=bad_roster, bad_match=bad_match)
            with patch.object(live, "_read", side_effect=read):
                with self.assertRaises(ValueError):
                    live.verify_live(factory, *self.names, *self.snapshots, self.reference, self.observations,
                                     5, self.workers, expected_mapping_sha256=live.encode_events(self.reference, self.observations)[3])
            if bad_roster:
                self.assertTrue(all("LEFT ASOF JOIN" not in sql for sql in queries))
        factory, read, queries, _ = self.fixture()
        with patch.object(live, "_read", side_effect=read):
            for value in (0, 5, (1 << 63)-1):
                with self.assertRaises(ValueError):
                    live.verify_live(factory, *self.names, *self.snapshots, self.reference, self.observations,
                                     5, self.workers, expected_mapping_sha256=live.encode_events(self.reference, self.observations)[3],
                                     bucket_ns=value)
        with patch.object(live, "_read", side_effect=read):
            with self.assertRaisesRegex(ValueError, "source-mapping identity"):
                live.verify_live(factory, *self.names, *self.snapshots, self.reference, self.observations,
                                 5, self.workers, expected_mapping_sha256="0"*64)
        self.assertEqual(queries, [])

    def test_preparation_uses_bound_numeric_rows_and_no_unverified_replacement(self):
        ref, obs, _, _ = live.encode_events(self.reference, self.observations)
        client = Mock()
        with patch.object(live, "_read", side_effect=[("a", [{"snapshot_id": 42}], []),
                                                      ("b", [{"snapshot_id": 43}], [])]):
            self.assertEqual(live.prepare_tables(client, *self.names, ref, obs), [["42"], ["43"]])
        calls = client.execute_update.call_args_list
        self.assertEqual(len(calls), 4)
        self.assertIn("CREATE TABLE lake.media.reference", calls[0].args[0])
        self.assertNotIn("OR REPLACE", calls[0].args[0])
        self.assertIn("CAST(? AS BIGINT)", calls[1].args[0])
        self.assertEqual(calls[1].args[1], [value for row in ref for value in row])

    def test_actual_read_requires_eof_success_drained_and_qualified_worker(self):
        class Stream(list):
            terminal_status = SimpleNamespace(state="FINISHED")

        for limit, state, drained, worker in ((0,"FINISHED",True,"w1"), (1,"FAILED",True,"w1"),
                                              (1,"FINISHED",False,"w1"), (1,"FINISHED",True,"unknown"),
                                              (1,"FINISHED",True,"w1")):
            batch = SimpleNamespace(num_rows=1, to_pylist=lambda: [{"x": 1}])
            stream = Stream([batch])
            stream.terminal_status = SimpleNamespace(state=state)

            @contextmanager
            def batches():
                yield stream

            query = SimpleNamespace(query_id="q", batches=batches,
                                    wait=lambda _: SimpleNamespace(drained=drained),
                                    profile=lambda: {"queryId": "q", "success": True, "telemetryAvailable": True,
                                                     "attempts": [{"workerId": worker}]})

            @contextmanager
            def submit(_):
                yield query

            client = SimpleNamespace(submit=submit)
            if limit and state == "FINISHED" and drained and worker == "w1":
                self.assertEqual(live._read(client, "SELECT 1", limit, workers=self.workers), ("q",[{"x":1}],["w1"]))
            else:
                with self.assertRaises((ValueError, RuntimeError)):
                    live._read(client, "SELECT 1", limit, workers=self.workers)

    def test_strict_cross_worker_halo_uses_only_selected_finished_temporal_output_attempts(self):
        def attempt(worker, partition, *, state="FINISHED", operator="TemporalMatch", output=1, retry=0):
            return {"stageId": 1, "partitionId": partition, "planEpoch": 2, "attemptId": retry,
                    "taskId": f"task-{partition}-{retry}", "workerId": worker, "reportState": state,
                    "operators": [{"operatorType": operator, "outputRows": output}]}

        def selected(task):
            return {key: task[key] for key in ("stageId", "partitionId", "planEpoch", "attemptId", "taskId")}

        first, second = attempt("w1", 1), attempt("w2", 2)
        base = {"attempts": [first, second], "executionGraph": {"selectedAttempts": [selected(first), selected(second)]}}
        self.assertEqual(live._selected_temporal_workers(base), {"w1", "w2"})
        lost = attempt("w2", 2, retry=1)
        for other, selection in (
                (attempt("w2", 2, operator="TableScan"), selected(second)),
                (attempt("w2", 2, output=0), selected(second)),
                (attempt("w2", 2, state="CANCELLED"), selected(second)),
                (lost, selected(second)),
                (attempt("w1", 2), selected(second))):
            with self.subTest(other=other, selection=selection):
                self.assertEqual(live._selected_temporal_workers(
                    {"attempts": [first, other], "executionGraph": {"selectedAttempts": [selected(first), selection]}}),
                    {"w1"})
        with self.assertRaises(RuntimeError):
            live._selected_temporal_workers({"attempts": [first, second]})

    def test_strict_halo_checks_each_bucket_variant_and_never_uses_baseline_or_source_worker_union(self):
        calls = []
        factory, base, queries, _ = self.fixture()

        def read(client, sql, limit, *, workers=None, require_temporal_workers=False):
            calls.append(require_temporal_workers)
            query, rows, used = base(client, sql, limit, workers=workers)
            if require_temporal_workers and "MODE NEAREST" in sql:
                raise RuntimeError("Two selected TemporalMatch Workers required")
            return query, rows, used

        digest = live.encode_events(self.reference, self.observations)[3]
        args = (factory, *self.names, *self.snapshots, self.reference, self.observations, 5, self.workers)
        with patch.object(live, "_read", side_effect=read):
            with self.assertRaisesRegex(RuntimeError, "Two selected TemporalMatch"):
                live.verify_live(*args, expected_mapping_sha256=digest, bucket_ns=10,
                                 require_cross_worker_halo=True)
        self.assertEqual(calls, [False, False, False, False, True, True])
        queries.clear()
        with patch.object(live, "_read", side_effect=read):
            with self.assertRaisesRegex(ValueError, "bucket"):
                live.verify_live(*args, expected_mapping_sha256=digest, require_cross_worker_halo=True)
        self.assertEqual(queries, [])

    def test_strict_read_checks_actual_profile_and_returns_only_qualified_temporal_workers(self):
        import pyarrow as pa

        class Stream(list):
            terminal_status = SimpleNamespace(state="FINISHED")

        batch = pa.record_batch([pa.array([7], type=pa.int64())], names=["x"])
        attempts = [
            {"workerId": worker, "stageId": 2, "partitionId": position,
             "taskId": f"task-{position}", "planEpoch": 1, "attemptId": 0, "reportState": "FINISHED",
             "operators": [{"operatorType": operator, "outputRows": 1}]}
            for position, (worker, operator) in enumerate((("w1", "TemporalMatch"), ("w2", "TemporalMatch"),
                                                           ("w3", "TableScan")))
        ]
        keys = ("stageId", "partitionId", "planEpoch", "attemptId", "taskId")
        profile = {"queryId": "q", "success": True, "telemetryAvailable": True, "attempts": attempts,
                   "executionGraph": {"selectedAttempts": [{key: task[key] for key in keys} for task in attempts]}}

        @contextmanager
        def batches():
            yield Stream([batch])

        query = SimpleNamespace(query_id="q", batches=batches, wait=lambda _: SimpleNamespace(drained=True),
                                profile=lambda: profile)

        @contextmanager
        def submit(_):
            yield query

        client = SimpleNamespace(submit=submit)
        self.assertEqual(live._read(client, "SELECT 1", 1, workers={"w1", "w2", "w3"},
                                    require_temporal_workers=True), ("q", [{"x": 7}], ["w1", "w2"]))
        # A selected scan on a separate Worker cannot establish a two-Worker temporal join.
        attempts[1]["operators"][0]["operatorType"] = "TableScan"
        with self.assertRaisesRegex(RuntimeError, "Two selected TemporalMatch"):
            live._read(client, "SELECT 1", 1, workers={"w1", "w2", "w3"}, require_temporal_workers=True)

    def test_strict_halo_over_real_tls_rest_and_arrow_flight_with_fixture_profile(self):
        import pyarrow as pa
        from pangrova import Client
        from test_client import CoordinatorFixture, coordinator
        from test_flight import result_server, streaming_status
        from urllib.parse import urlsplit

        root = Path(__file__).resolve().parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        ref, obs, ranks, digest = live.encode_events(self.reference, self.observations)
        queries = []
        source_schema = pa.schema([(column, pa.int64()) for column in live._COLUMNS])
        result_schema = pa.schema([("reference_id", pa.int64()), ("candidate_id", pa.int64()),
                                   ("delta_ns", pa.int64()), ("missing", pa.bool_())])

        for only_one_temporal in (False, True):
            with self.subTest(only_one_temporal=only_one_temporal), result_server(
                    (cert.read_bytes(), key.read_bytes())) as server:
                queries.clear()
                fixture = CoordinatorFixture()
                profiles = {}

                def responder(method, path, body):
                    path = urlsplit(path).path
                    if path == "/v1/query/submit":
                        sql = body["query"]
                        queries.append(sql)
                        fixture.query_id = f"temporal-fixture-{len(queries)}"
                        server.eof.clear()
                        join = "LEFT ASOF JOIN" in sql
                        if join:
                            mode = "nearest" if "MODE NEAREST" in sql else "past"
                            answer = align(self.reference, self.observations, 5, mode=mode)
                            rows = [{**item, "reference_id": ranks[item["reference_id"]],
                                     "candidate_id": ranks.get(item["candidate_id"])} for item in answer]
                            schema = result_schema
                        else:
                            rows = [dict(zip(live._COLUMNS, item)) for item in (
                                obs if "observations" in sql else ref)]
                            schema = source_schema
                        server.schema = schema
                        server.batches = pa.Table.from_pylist(rows, schema=schema).to_batches(max_chunksize=1)
                        attempts = [
                            {"stageId": 1, "partitionId": position, "planEpoch": 2, "attemptId": 0,
                             "taskId": f"{fixture.query_id}-partition-{position}", "workerId": worker,
                             "reportState": "FINISHED", "operators": [{"operatorType": operator, "outputRows": 1}]}
                            for position, (worker, operator) in enumerate((
                                ("w1", "TemporalMatch" if join else "TableScan"),
                                ("w2", "TableScan" if only_one_temporal or not join else "TemporalMatch")))]
                        fields = ("stageId", "partitionId", "planEpoch", "attemptId", "taskId")
                        profiles[fixture.query_id] = {
                            "queryId": fixture.query_id, "success": True, "telemetryAvailable": True,
                            "attempts": attempts, "executionGraph": {
                                "selectedAttempts": [{field: task[field] for field in fields} for task in attempts]}}
                        return 200, fixture.receipt(body)
                    if path.endswith("/state"):
                        status = streaming_status(fixture, server)
                        status["result_endpoint"].update(host="localhost", protocol="grpc+tls")
                        return 200, status
                    if path.endswith("/json"):
                        if not server.eof.is_set():
                            raise AssertionError("Profile must follow original physical Flight EOF")
                        return 200, profiles[fixture.query_id]
                    if path == "/v1/server/info":
                        return 200, {"api_version": 2, "min_api_version": 2}
                    raise AssertionError((method, path))
                fixture.override = responder

                with coordinator(fixture, (str(cert), str(key))) as url:
                    def factory():
                        return Client(url, ca_file=str(cert), flight_ca_file=str(cert), query_timeout=5.0)

                    args = (factory, *self.names, *self.snapshots, self.reference, self.observations, 5, self.workers)
                    if only_one_temporal:
                        with self.assertRaisesRegex(RuntimeError, "Two selected TemporalMatch"):
                            live.verify_live(*args, expected_mapping_sha256=digest, bucket_ns=10,
                                             require_cross_worker_halo=True)
                        self.assertEqual(len(queries), 5)
                    else:
                        result = live.verify_live(*args, expected_mapping_sha256=digest, bucket_ns=10,
                                                  require_cross_worker_halo=True)
                        self.assertEqual(len(queries), 6)
                        self.assertEqual([entry.get("worker_evidence") for entry in result["queries"]],
                                         [None, None, "selected-finished-temporal-match-output-v1",
                                          "selected-finished-temporal-match-output-v1"])
                    self.assertEqual(len(server.tickets), len(queries))
