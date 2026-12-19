"""Retained history must preserve the enrolled publication and the exact application checkpoint."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from io import BytesIO
import unittest

from pangrova.dataset_history import (
    enroll_retained_history, export_history_stage_arrow_ipc, next_history_stage, pin_realtime_head,
    retained_history_source,
)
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
        self.admission = {"read": self.read, "checkpointToken": self.start.to_token()}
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
