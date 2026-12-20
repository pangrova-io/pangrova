"""Retained history must preserve the enrolled publication and the exact application checkpoint."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from io import BytesIO
import unittest

from pangrova.dataset_history import (
    enroll_retained_history, export_history_stage_arrow_ipc, next_history_stage, pin_realtime_head,
    merge_retained_history_base, HistoryBaseMerge, retained_history_progress,
    retained_history_source, retained_history_range, materialize_history_range_arrow_ipc,
)
from pangrova.dataset import DatasetReadError
from pangrova.dataset_physical import PhysicalDatasetCheckpoint
from pangrova.errors import ProtocolError
from pangrova.models import QueryStatus


class HistoryTest(unittest.TestCase):
    def setUp(self):
        self.requests = []
        self.start = PhysicalDatasetCheckpoint("a" * 64, "b" * 64)
        self.completed = replace(self.start, exhausted=True)
        self.read_id = "c8bfa991-b25f-47cc-8c76-28a18ece9ff1"
        self.source = {"stream": "stream", "catalog": "lake", "schema": "db", "table": "source",
                       "baseSnapshotId": 2, "originalCommitExecutionId": "cdc-run"}
        until = datetime.now(timezone.utc) + timedelta(minutes=10)
        self.publication = {"catalog": "lake", "schema": "db", "name": "training", "version": 1,
                            "columns": ["event_id"], "manifestSha256": "c" * 64, "outputSchemaSha256": "d" * 64,
                            "retentionUntilEpochMs": int(until.timestamp() * 1000)}
        self.endpoint = {"host": "localhost", "port": 9876, "protocol": "grpc+tls", "ticket": "stage"}
        self.read = {"readId": self.read_id, "manifestSha256": "c" * 64, "resultEndpoint": self.endpoint,
                     "admissionDeadlineEpochMs": self.publication["retentionUntilEpochMs"] - 1000}
        self.progress = {"baseVersion": 2, "shardScopeSha256": "1" * 64, "shardVersion": 5,
                         "writerEpoch": 4, "indexedSstables": 3, "physicalCohortSha256": "2" * 64}
        self.admission = {"read": self.read, "checkpointToken": self.start.to_token(), "indexProgress": self.progress}
        self.successor = {"manifestSha256": "c" * 64, "planSha256": "a" * 64,
                          "complete": True, "checkpointToken": None}
        self.query_timeout = 30
        self.fail_close = False
        self.terminal_endpoint = self.endpoint

    def _request_json(self, method, path, **options):
        self.requests.append((method, path, options.get("body")))
        if method == "GET":
            self.assertEqual(path, "/v1/training-datasets/retained-history/sources/stream")
            return 200, self.source
        if method == "DELETE":
            self.assertEqual(path, "/v1/training-datasets/reads/" + self.read_id)
            self.assertEqual(options["accepted"], (204,))
            if self.fail_close:
                raise OSError("cleanup rejected")
            return 204, {}
        self.assertEqual(method, "POST")
        self.assertTrue(path.startswith("/v1/training-datasets/lake/db/training/versions/1/retained-history"))
        if path.endswith("/head/stream"):
            return 200, {"source": self.source, "history": self.publication}
        return 200, {"open-stage": self.admission, "next-stage": self.successor,
                     "retained-history": self.publication}[path.rsplit("/", 1)[1]]

    def _history(self):
        source = retained_history_source(self, "stream")
        return enroll_retained_history(self, "lake", "db", "training", 1, source.original_commit_execution_id,
                                       {"source_snapshots": {"lake.db.source": str(source.base_snapshot_id)}})

    def test_progress_distinguishes_original_merged_and_new_batches(self):
        source = dict(self.source, stream="orders stream")
        batch = {"source": source, "committedRows": 10001, "committedStages": 2, "committedBytes": 65536,
                 "baseVersion": 2, "baseRowCount": 0, "mergedIntoVersion": None}

        def read(receipt):
            def request(method, path, **options):
                self.assertEqual(method, "GET")
                self.assertEqual(path, "/v1/training-datasets/retained-history/sources/orders%20stream/progress")
                self.assertEqual(options, {"timeout": 30})
                return 200, receipt

            self._request_json = request
            return retained_history_progress(self, "orders stream", timeout=30)

        original = read(batch)
        self.assertEqual(original.committed_rows, 10001)
        self.assertIsNone(original.merged_into_version)
        merged = dict(batch, baseVersion=3, committedRows=4, committedStages=1, baseRowCount=4, mergedIntoVersion=3)
        self.assertEqual(read(merged), replace(original, committed_rows=4, committed_stages=1, base_version=3,
                                               base_row_count=4, merged_into_version=3))
        next_batch = dict(batch, baseVersion=3, baseRowCount=4,
                          source=dict(source, baseSnapshotId=3, originalCommitExecutionId="new"))
        latest = read(next_batch)
        self.assertEqual(latest.source.original_commit_execution_id, "new")
        self.assertEqual(latest.source.base_snapshot_id, 3)
        self.assertIsNone(latest.merged_into_version)
        missing = batch.copy()
        del missing["mergedIntoVersion"]
        for invalid in (missing, dict(batch, extra=1), dict(batch, committedStages=False),
                        dict(batch, committedRows=1), dict(batch, committedStages=0),
                        dict(batch, committedBytes=0), dict(batch, committedBytes=2**63),
                        dict(batch, committedRows=2**63), dict(batch, baseRowCount=1),
                        dict(batch, source=dict(source, stream="other")), dict(merged, committedStages=2),
                        dict(merged, baseRowCount=3), dict(merged, mergedIntoVersion=None),
                        dict(merged, mergedIntoVersion=4), dict(merged, mergedIntoVersion=3.0),
                        dict(merged, source=next_batch["source"]), dict(next_batch, baseVersion=4),
                        dict(next_batch, baseRowCount=0), dict(next_batch, baseRowCount=2**63)):
            with self.subTest(invalid=invalid), self.assertRaises(ProtocolError):
                read(invalid)

    def test_merge_requires_exact_transition_and_never_replays(self):
        history = self._history()
        self.requests.clear()
        receipt = {"executionId": self.read_id, "baseVersion": 2, "publishedVersion": 3, "rows": 10_000}
        expected = ("POST", "/v1/training-datasets/lake/db/training/versions/1/retained-history/merge-base",
                    {"body": {"manifestSha256": history.manifest_sha256}, "timeout": 15})

        def post(method, path, **options):
            self.requests.append((method, path, options))
            if result is None:
                raise TimeoutError("response lost")
            return 200, result

        self._request_json = post
        result = receipt
        self.assertEqual(merge_retained_history_base(self, history, timeout=15),
                         HistoryBaseMerge(self.read_id, 2, 3, 10_000))
        self.assertEqual(self.requests, [expected])
        for result in (receipt | {"extra": False}, receipt | {"baseVersion": 1},
                       receipt | {"baseVersion": 3}, receipt | {"publishedVersion": 4}, receipt | {"executionId": "invalid"},
                       receipt | {"executionId": self.read_id.upper()}, receipt | {"rows": True},
                       receipt | {"rows": 0}, receipt | {"rows": 10_001}, receipt | {"rows": 1.0},
                       {key: value for key, value in receipt.items() if key != "rows"}, None):
            with self.subTest(result=result):
                self.requests.clear()
                with self.assertRaises(TimeoutError if result is None else ProtocolError):
                    merge_retained_history_base(self, history, timeout=15)
                self.assertEqual(self.requests, [expected])
        self.requests.clear()
        with self.assertRaises(DatasetReadError):
            merge_retained_history_base(self, replace(history, retention_until=datetime.now(timezone.utc)))
        self.assertFalse(self.requests)

    def test_merged_stage_and_original_stage_must_match_their_own_enrollments(self):
        original = self._history()
        self.source["baseSnapshotId"] = 3
        merged = self._history()
        self.assertEqual(self.requests[-1][2]["definition"]["source_snapshots"], {"lake.db.source": "3"})
        head = pin_realtime_head(self, "lake", "db", "training", 1, "stream", {})
        self.assertEqual(head.history, merged)
        self.assertEqual(head.history.base_snapshot_id, head.source.base_snapshot_id)
        self.assertNotEqual(merged, original)
        self.progress["baseVersion"] = 3
        candidate = export_history_stage_arrow_ipc(self, merged, BytesIO())
        self.assertEqual((candidate.row_count, candidate.index_progress.base_version), (1, 3))
        self.requests.clear()
        with self.assertRaises(ValueError):
            merge_retained_history_base(self, merged)
        self.assertFalse(self.requests)
        self.open_result = lambda *args: self.fail("wrong base reached Flight")
        for history, observed in ((original, 3), (merged, 2), (merged, 4), (original, 1)):
            self.progress["baseVersion"] = observed
            with self.assertRaises(ProtocolError):
                export_history_stage_arrow_ipc(self, history, BytesIO())
            self.assertEqual(self.requests[-1][0], "DELETE")

    def test_unknown_bases_and_noncanonical_source_tokens_fail_closed(self):
        for unknown in (1, 4, 3.0, True):
            self.source["baseSnapshotId"] = unknown
            with self.assertRaises(ProtocolError):
                retained_history_source(self, "stream")
        self.requests.clear()
        for invalid in ({}, {"orders": 2}, {"orders": "03"}, {"orders": "1"}, {"orders": "4"},
                        {"orders": "3", "other": "2"}):
            with self.assertRaises(ValueError):
                enroll_retained_history(self, "lake", "db", "training", 1, "cdc-run",
                                        {"source_snapshots": invalid})
        self.assertFalse(self.requests)

    def test_exact_source_and_version(self):
        self.assertEqual(self._history().columns, ("event_id",))
        self.assertEqual(self.requests[-1][2], {"originalCommitExecutionId": "cdc-run",
                                               "definition": {"source_snapshots": {"lake.db.source": "2"}}})
        for key, value in (("version", True), ("version", 2), ("catalog", "other"), ("columns", ["a", "a"]),
                           ("retentionUntilEpochMs", False), ("manifestSha256", "short")):
            with self.subTest(key=key):
                original = self.publication[key]
                self.publication[key] = value
                with self.assertRaises(ProtocolError):
                    self._history()
                self.publication[key] = original
        self.source["stream"] = "other"
        with self.assertRaises(ProtocolError):
            self._history()

    def test_head_only_uses_the_committed_stream_and_requested_version(self):
        args = (self, "lake", "db", "training", 1, "stream")
        projection = {"read_strategy": "SNAPSHOT"}
        head = pin_realtime_head(*args, projection)
        self.assertEqual(self.requests, [("POST", "/v1/training-datasets/lake/db/training/versions/1/"
                                         "retained-history/head/stream", {"definition": projection})])
        self.assertEqual(head.source.original_commit_execution_id, "cdc-run")
        self.assertEqual(head.history, self._history())
        with self.assertRaises(ValueError):
            pin_realtime_head(*args, {"source_snapshots": {"lake.db.source": "2"}})
        self.publication["version"] = 2
        with self.assertRaises(ProtocolError):
            pin_realtime_head(*args, projection)
        self.publication["version"] = 1
        self.source["stream"] = "other"
        with self.assertRaises(ProtocolError):
            pin_realtime_head(*args, projection)

    def _range(self):
        last = dict(self.source, originalCommitExecutionId="a-last")
        return {"batchCount": 2, "batches": [{"ordinal": 0, "source": self.source},
                                              {"ordinal": 1, "source": last}]}

    def test_range_rejects_missing_swapped_and_cross_table_receipts(self):
        response = self._range()
        self._request_json = lambda *args, **kwargs: (200, response)
        for invalid in ({"batchCount": 1}, {"batches": list(reversed(self._range()["batches"]))},
                        {"batches": self._range()["batches"][1:]}, {"batchCount": True}):
            response = dict(self._range(), **invalid)
            with self.assertRaises(ProtocolError):
                retained_history_range(self, "stream", last_execution_id="a-last")
        for key, changed in (("table", "other"), ("originalCommitExecutionId", "cdc-run"), ("stream", "other")):
            response = self._range()
            response["batches"][1]["source"][key] = changed
            with self.assertRaises(ProtocolError):
                retained_history_range(self, "stream", last_execution_id="a-last")
        response = self._range()
        with self.assertRaises(ProtocolError):
            retained_history_range(self, "stream", first_execution_id="other", last_execution_id="a-last")

    def test_materialization_uses_all_stages_in_commit_order_in_one_ipc_stream(self):
        import pyarrow as pa

        original = self._request_json
        starts = []
        enrolled = []
        second = replace(self.start, member_id="e" * 64)
        other_plan = replace(self.start, plan_sha256="f" * 64)
        options = {"changed": False, "cycle": False, "repeated": False}

        def exchange(method, path, **kwargs):
            body = kwargs.get("body")
            if path.endswith("/range"):
                self.assertEqual(body, {"firstExecutionId": "cdc-run", "lastExecutionId": "a-last"})
                return 200, self._range()
            version = 2 if "/versions/2/" in path else 1
            if path.endswith("/retained-history"):
                enrolled.append((version, body["originalCommitExecutionId"]))
                self.assertEqual(body["definition"]["source_snapshots"], {"lake.db.source": "2"})
                self.assertEqual(body["definition"]["lineage"], ["lake.db.source"])
                result = dict(self.publication, version=version)
                if version == 2:
                    if not options["repeated"]:
                        result["manifestSha256"] = "9" * 64
                    if options["changed"]:
                        result["outputSchemaSha256"] = "8" * 64
                return 200, result
            if path.endswith("/open-stage"):
                start = self.start if version == 1 else other_plan
                if body["checkpointToken"] is not None:
                    start = PhysicalDatasetCheckpoint.from_token(body["checkpointToken"])
                starts.append((version, start.member_id))
                return 200, {"read": dict(self.read, manifestSha256=body["manifestSha256"]),
                             "checkpointToken": start.to_token(), "indexProgress": self.progress}
            if path.endswith("/next-stage"):
                completed = PhysicalDatasetCheckpoint.from_token(body["checkpointToken"])
                following = None
                if version == 1:
                    if completed.member_id == self.start.member_id:
                        following = second.to_token()
                    elif options["cycle"]:
                        following = self.start.to_token()
                return 200, dict(self.successor, manifestSha256=body["manifestSha256"], complete=following is None,
                                 planSha256=completed.plan_sha256, checkpointToken=following)
            return original(method, path, **kwargs)

        self._request_json = exchange

        def read(endpoint, timeout):
            value = f"{starts[-1][0]}-{starts[-1][1][0]}"
            return pa.RecordBatchReader.from_batches(pa.schema([("event_id", pa.string())]),
                                                      [pa.record_batch([[value]], names=["event_id"])])

        self.open_result = read
        definition = {"read_strategy": "SNAPSHOT", "lineage": ["lake.db.source"]}

        def materialize(output):
            return materialize_history_range_arrow_ipc(self, "lake", "db", "training", 1, "stream",
                                                       definition, output, first_execution_id="cdc-run",
                                                       last_execution_id="a-last", timeout=30)

        output = BytesIO()
        result = materialize(output)
        self.assertFalse(output.closed)
        self.assertEqual(enrolled, [(1, "cdc-run"), (2, "a-last")])
        self.assertEqual(definition, {"read_strategy": "SNAPSHOT", "lineage": ["lake.db.source"]})
        self.assertEqual([(item.stage_count, item.row_count) for item in result], [(2, 2), (1, 1)])
        self.assertEqual(len([r for r in self.requests if r[0] == "DELETE"]), 3)
        self.assertEqual(pa.ipc.open_stream(output.getvalue()).read_all().to_pydict(),
                         {"event_id": ["1-b", "1-e", "2-b"]})

        class ShortWrites(BytesIO):
            def write(self, chunk):
                definition["lineage"][0] = "changed while writing"
                return super().write(chunk[:3])

        replay = ShortWrites()
        self.assertEqual(materialize(replay), result)
        self.assertEqual(replay.getvalue(), output.getvalue())
        definition["lineage"][0] = "lake.db.source"
        self.assertEqual(len([r for r in self.requests if r[0] == "DELETE"]), 6)

        class BlockedWrites(BytesIO):
            def write(self, chunk):
                return 0

        blocked = BlockedWrites()
        with self.assertRaises(BlockingIOError):
            materialize(blocked)
        self.assertFalse(blocked.closed)
        self.assertEqual(len([r for r in self.requests if r[0] == "DELETE"]), 7)
        self.assertEqual(len(starts), 7)
        options["repeated"] = True
        with self.assertRaisesRegex(ProtocolError, "same history publication"):
            materialize(BytesIO())
        self.assertEqual(len(starts), 9)
        options.update(repeated=False, changed=True)
        with self.assertRaises(DatasetReadError):
            materialize(BytesIO())
        options.update(changed=False, cycle=True)
        with self.assertRaisesRegex(ProtocolError, "repeated"):
            materialize(BytesIO())
        options.update(cycle=False)
        self.fail_close = True
        with self.assertRaisesRegex(OSError, "cleanup rejected"):
            materialize(BytesIO())

    def test_successor_is_a_whole_distinct_stage_in_the_same_plan(self):
        history = self._history()
        self.assertIsNone(next_history_stage(self, history, self.completed))
        self.assertEqual(self.requests[-1][2]["checkpointToken"], self.completed.to_token())
        other = replace(self.start, member_id="e" * 64)
        self.successor.update(complete=False, checkpointToken=other.to_token())
        self.assertEqual(next_history_stage(self, history, self.completed), other)
        for token in (None, self.start.to_token(), self.completed.to_token(), "invalid",
                      replace(other, confirmed_position=0).to_token(), replace(other, plan_sha256="f" * 64).to_token()):
            self.successor["checkpointToken"] = token
            with self.assertRaises(ProtocolError):
                next_history_stage(self, history, self.completed)
        self.successor.update(complete=1, checkpointToken=None)
        with self.assertRaises(ProtocolError):
            next_history_stage(self, history, self.completed)
        with self.assertRaises(ValueError):
            next_history_stage(self, history, self.start)

    def test_incomplete_or_malformed_progress_releases_the_read_before_flight(self):
        history = self._history()
        for key, value in [("baseVersion", 3), ("shardScopeSha256", "Z" * 64), ("shardVersion", 2**63),
                           ("writerEpoch", True), ("indexedSstables", 64), ("indexedSstables", 0),
                           ("physicalCohortSha256", "0" * 63), ("unexpected", 1)]:
            self.admission["indexProgress"] = {**self.progress, key: value}
            with self.assertRaises(ProtocolError):
                export_history_stage_arrow_ipc(self, history, BytesIO())
            self.assertEqual(self.requests[-1][0], "DELETE")
        del self.admission["indexProgress"]
        with self.assertRaises(ProtocolError):
            export_history_stage_arrow_ipc(self, history, BytesIO())
        self.assertEqual(self.requests[-1][0], "DELETE")

    def test_malformed_admission_closes_only_the_original_read(self):
        history = self._history()
        for changed in (replace(self.start, member_id="e" * 64), self.completed,
                        replace(self.start, confirmed_position=0)):
            self.admission["checkpointToken"] = changed.to_token()
            with self.assertRaises(ProtocolError):
                export_history_stage_arrow_ipc(self, history, BytesIO(), start=self.start)
            self.assertEqual(self.requests[-1][0], "DELETE")
        self.fail_close = True
        with self.assertRaises(ProtocolError) as raised:
            export_history_stage_arrow_ipc(self, history, BytesIO())
        self.assertIsInstance(raised.exception.__cause__, OSError)
        self.read["readId"] = "../another-read"
        with self.assertRaises(ProtocolError):
            export_history_stage_arrow_ipc(self, history, BytesIO())
        self.assertEqual(self.requests[-1][0], "POST")

    def _resume_dataset_query(self, read_id, wire):
        self.assertEqual(read_id, self.read_id)
        self.assertEqual(wire, self.endpoint)
        return self

    def _wait_deadline(self, target, deadline):
        self.assertEqual(target, "TERMINAL")
        return QueryStatus.from_wire({"query_id": self.read_id, "state": "FINISHED", "version": 3,
                                      "result_disposition": "STREAM", "drained": True,
                                      "result_endpoint": self.terminal_endpoint})

    @property
    def query_id(self):
        return self.read_id

    def open_result(self, endpoint, timeout):
        import pyarrow as pa
        return pa.RecordBatchReader.from_batches(pa.schema([("event_id", pa.string())]),
                                                  [pa.record_batch([["first"]], names=["event_id"])])

    def test_candidate_requires_matching_terminal_and_accepted_close(self):
        history = self._history()
        output = BytesIO()
        candidate = export_history_stage_arrow_ipc(self, history, output)
        self.assertEqual(candidate.checkpoint, self.completed)
        self.assertEqual(candidate.row_count, 1)
        self.assertEqual(candidate.index_progress.indexed_sstables, 3)
        self.assertEqual(candidate.index_progress.shard_version, 5)
        self.assertEqual(candidate.index_progress.writer_epoch, 4)
        self.assertIsNone(self.requests[-2][2]["checkpointToken"])
        self.assertEqual(self.requests[-1][0], "DELETE")
        self.terminal_endpoint = dict(self.endpoint, ticket="changed")
        with self.assertRaises(ProtocolError):
            export_history_stage_arrow_ipc(self, history, BytesIO(), start=self.start)
        self.assertEqual(self.requests[-1][0], "DELETE")
        self.terminal_endpoint = self.endpoint
        self.fail_close = True
        with self.assertRaisesRegex(OSError, "cleanup rejected"):
            export_history_stage_arrow_ipc(self, history, BytesIO(), start=self.start)
