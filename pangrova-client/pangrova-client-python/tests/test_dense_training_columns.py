"""Bounded application-side numeric views, including Native Flight VECTOR metadata."""

from pathlib import Path
import sys
from threading import Thread
import unittest

import numpy as np
import pyarrow as pa
import pyarrow.flight as flight

from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, open_dataset_record_batch_reader
from test_dataset_client import FixtureFlight, FixtureRest

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from arrow_numeric import dense_column
finally:
    sys.path.remove(str(EXAMPLES))


def vector_batch(values, width=b"2", extension=b"pangrova.vector"):
    field = pa.field("embedding", values.type, metadata={
        b"ARROW:extension:name": extension, b"ARROW:extension:metadata": width})
    return pa.record_batch([values], schema=pa.schema([field]))


class DenseTrainingColumnsTest(unittest.TestCase):
    def test_sliced_parent_and_child_select_only_their_coordinates(self):
        child = pa.array([99., -1., -2., 1., 2., 3., 4., 9., 10.], type=pa.float32()).slice(1)
        for parent in (pa.FixedSizeListArray.from_arrays(child, 2),
                       pa.ListArray.from_arrays(pa.array([0, 2, 4, 6, 8], type=pa.int32()), child)):
            view = dense_column(vector_batch(parent.slice(1, 2)), "embedding")
            self.assertEqual(view.dtype, np.float32)
            np.testing.assert_array_equal(view, [[1., 2.], [3., 4.]])
            self.assertFalse(view.flags.writeable)
            self.assertTrue(np.shares_memory(view, child.to_numpy()))
            self.assertEqual(dense_column(vector_batch(parent.slice(1, 0)), "embedding").shape, (0, 2))
        batch = pa.record_batch({"id": pa.array([2**60 + 1], pa.int64()), "weight": [1.0000000000000002]})
        self.assertEqual(int(dense_column(batch, "id")[0]), 2**60 + 1)
        self.assertEqual(dense_column(batch, "weight")[0], 1.0000000000000002)

    def test_do_not_infer_or_pad_ragged_null_or_malformed_vectors(self):
        good = pa.array([[1., 2.]], type=pa.list_(pa.float64()))
        for batch in (pa.record_batch({"embedding": good}), vector_batch(good, width=b"0"),
                      vector_batch(good, width=b"65536"), vector_batch(good, extension=b"other"),
                      vector_batch(pa.array([[1.], [2., 3., 4.]])), vector_batch(pa.array([[1, 2]])),
                      vector_batch(pa.array([None, [1., 2.]])), vector_batch(pa.array([[1., None]])),
                      vector_batch(pa.array([[1., 2.]], type=pa.list_(pa.float64(), 2)), width=b"3")):
            with self.subTest(schema=batch.schema), self.assertRaises(ValueError):
                dense_column(batch, "embedding")

    def read_projection(self, consume):
        certdir = (Path(__file__).resolve().parents[3]
                   / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = certdir / "localhost-cert.pem", certdir / "localhost-key.pem"

        class VectorFlight(FixtureFlight):
            def do_get(self, context, ticket):
                prefix, first, last = ticket.ticket.decode().split(":")
                if prefix != "fixture-range-ticket":
                    raise ValueError("Unexpected range ticket")
                batch = vector_batch(pa.array([[i, i + .25] for i in range(int(first), int(last))],
                                              type=pa.list_(pa.float64())))
                return flight.RecordBatchStream(pa.Table.from_batches([batch]))

        server = VectorFlight(tls=(cert.read_bytes(), key.read_bytes()))
        thread = Thread(target=server.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        rest = FixtureRest(server, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        rest.manifest.update(columns=["embedding"], splitRowCounts={"all": 4})
        rest.segments = [(0, 2, 48 << 20), (2, 4, 48 << 20)]
        with rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        req = DatasetRangeRequest(manifest, 0, 4, ("embedding",))
        with open_dataset_record_batch_reader(rest.client, req) as reader:
            for batch in reader:
                consume(dense_column(batch, "embedding"))
        self.assertEqual(rest.range_observations, [("fixture-read-1", "FINISHED"), ("fixture-read-2", "FINISHED")])
        self.assertEqual(rest.events[-1], ("DELETE", "/v1/training-datasets/reads/fixture-read-2"))

    def test_vector_page_supply_through_real_flight(self):
        seen = []
        self.read_projection(seen.append)
        self.assertEqual([view.shape for view in seen], [(2, 2), (2, 2)])
        np.testing.assert_array_equal(seen[0], [[0., .25], [1., 1.25]])
        np.testing.assert_array_equal(seen[1], [[2., 2.25], [3., 3.25]])
