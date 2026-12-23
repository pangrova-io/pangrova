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
