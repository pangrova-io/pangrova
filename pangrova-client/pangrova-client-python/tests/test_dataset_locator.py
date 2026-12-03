"""Actual Arrow Flight transport + production terminal-confirming reader; endpoint authority is a fixture."""

from threading import Thread
from time import monotonic
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from qualification.dataset_locator import LocatorCheckpoint, POSITION, verify_locator_page
from pangrova._flight import FlightBatchStream
from pangrova.client import QueryBatchStream
from pangrova.dataset import DatasetReadError
from pangrova.errors import QueryError
from pangrova.models import QueryStatus, ResultEndpoint

SCHEMA = pa.schema([pa.field("body", pa.string(), nullable=False)])
WIRE = pa.schema([pa.field(POSITION, pa.int64(), nullable=False), *SCHEMA])
INITIAL = LocatorCheckpoint("a" * 64, "b" * 64)


class _Flight(flight.FlightServerBase):
    def __init__(self, batches, schema):
        super().__init__(location="grpc://127.0.0.1:0")
        self.batches = batches
        self.schema = schema

    def do_get(self, context, ticket):
        if ticket.ticket != b"admitted":
            raise ValueError("unexpected read ticket")
        return flight.RecordBatchStream(pa.Table.from_batches(self.batches, schema=self.schema))


class _Query:
    query_id = "fixture-exact-read"

    def __init__(self, state):
        self.state = state

    def _wait_deadline(self, condition, deadline):
        if condition != "TERMINAL":
            raise AssertionError("no early completion")
        return QueryStatus(self.query_id, self.state, "ROWS")


def _batch(positions):
    return pa.record_batch([pa.array(positions, type=pa.int64()),
                            pa.array([f"row-{p}" for p in positions])], schema=WIRE)


class LocatorPageTest(unittest.TestCase):
    def _read(self, batches, checkpoint=INITIAL, rows=3, size=4096, terminal="FINISHED", wire=WIRE):
        server = _Flight(batches, wire)
        thread = Thread(target=server.serve, daemon=True)
        thread.start()
        try:
            endpoint = ResultEndpoint("127.0.0.1", server.port, "admitted", "grpc")
            raw = FlightBatchStream(endpoint, timeout=5, allow_insecure=True, root_certificates=None,
                                    certificate_chain=None, private_key=None, on_close=lambda _: None)
            query = QueryBatchStream(_Query(terminal), raw, monotonic() + 5, None)
            return verify_locator_page(query, checkpoint, SCHEMA, rows, size)
        finally:
            server.shutdown()
            thread.join(5)

    def test_sparse_locator_pages_are_independent_of_transport_batches_and_do_not_ack(self):
        first = self._read([_batch([2]), _batch([5, 9])])
        second = self._read([_batch([2, 5]), _batch([9])])
        self.assertEqual(first.candidate, second.candidate)
        self.assertEqual(first.candidate.confirmed_position, 9)
        self.assertFalse(first.exhausted)
        self.assertEqual(INITIAL.confirmed_position, -1)
        self.assertEqual([v for b in first.batches for v in b.column(0).to_pylist()],
                         ["row-2", "row-5", "row-9"])
        self.assertEqual(first.batches[0].schema, SCHEMA)
        last = self._read([_batch([12])], first.candidate)
        self.assertTrue(last.exhausted)
        self.assertTrue(last.candidate.exhausted)
        self.assertEqual(last.candidate.confirmed_position, 12)
        restored = LocatorCheckpoint.from_token(last.candidate.to_token())
        self.assertEqual(restored, last.candidate)
        with self.assertRaisesRegex(DatasetReadError, "member is exhausted"):
            self._read([], restored)
        empty = self._read([], first.candidate)
        self.assertTrue(empty.exhausted)
        self.assertEqual(empty.candidate.confirmed_position, first.candidate.confirmed_position)
        self.assertTrue(LocatorCheckpoint.from_token(empty.candidate.to_token()).exhausted)

    def test_rejects_late_reorder_duplicate_over_budget_or_failed_terminal_before_ack(self):
        for batches in ([_batch([5]), _batch([3])], [_batch([3]), _batch([3])], [_batch([None])]):
            with self.assertRaisesRegex(DatasetReadError, "strictly advancing"):
                self._read(batches)
        with self.assertRaisesRegex(DatasetReadError, "bounded"):
            self._read([_batch([1, 2, 3, 4])])
        with self.assertRaisesRegex(DatasetReadError, "bounded"):
            self._read([_batch([1, 2])], size=1)
        with self.assertRaises(QueryError):
            self._read([_batch([1, 2])], terminal="FAILED")
        self.assertEqual(INITIAL.confirmed_position, -1)

    def test_rejects_unqualified_arrow_schema_and_replayed_checkpoint_boundary(self):
        wrong = pa.schema([pa.field(POSITION, pa.string(), nullable=False), *SCHEMA])
        wrong_batch = pa.record_batch([pa.array(["5"]), pa.array(["body"])], schema=wrong)
        with self.assertRaisesRegex(DatasetReadError, "admitted schema"):
            self._read([wrong_batch], wire=wrong)
        checkpoint = LocatorCheckpoint("a" * 64, "b" * 64, 7)
        with self.assertRaisesRegex(DatasetReadError, "strictly advancing"):
            self._read([_batch([7, 9])], checkpoint)
        self.assertEqual(checkpoint.confirmed_position, 7)



if __name__ == "__main__":
    unittest.main()
