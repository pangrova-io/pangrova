"""Preserve nested training sample boundaries through the public TLS Flight client."""

from pathlib import Path
from threading import Thread
import unittest

import pyarrow as pa
import pyarrow.flight as flight

from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, open_dataset_record_batch_reader
from test_dataset_client import FixtureFlight, FixtureRest


class NestedTrainingProjectionTest(unittest.TestCase):
    def test_two_authenticated_ranges_preserve_nested_values_validity_and_order(self):
        root = Path(__file__).resolve().parents[3]
        tls = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        detection_type = pa.struct([pa.field("time_ns", pa.int64(), nullable=False),
                                    pa.field("confidence", pa.float64(), nullable=True)])
        payload_type = pa.list_(pa.field("item", detection_type, nullable=True))
        expected = [None, [], [None, {"time_ns": 2**60 + 3, "confidence": None}],
                    [{"time_ns": 2**60 + 5, "confidence": 0.0}]]
        schema = pa.schema([pa.field("detections", payload_type, nullable=True)])
        expected_array = pa.array(expected, type=payload_type)

        class NestedSampleFlight(FixtureFlight):
            def do_get(self, context, ticket):
                prefix, start, stop = ticket.ticket.decode().split(":")
                if prefix != "fixture-range-ticket":
                    raise ValueError("Unexpected range ticket")
                values = expected[int(start):int(stop)]
                batch = pa.record_batch([pa.array(values, type=payload_type)], schema=schema)
                return flight.RecordBatchStream(pa.Table.from_batches([batch]))

        server = NestedSampleFlight(tls=(cert.read_bytes(), key.read_bytes()))
        thread = Thread(target=server.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        rest = FixtureRest(server, tls=(str(cert), str(key)))
        self.addCleanup(rest.close)
        rest.manifest.update(columns=["detections"], splitRowCounts={"all": 4})
        rest.segments = [(0, 2, 48 << 20), (2, 4, 48 << 20)]
        with rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        req = DatasetRangeRequest(manifest, 0, 4, ("detections",))
        with open_dataset_record_batch_reader(rest.client, req) as reader:
            batches = list(reader)
        observed = pa.Table.from_batches(batches).column("detections").combine_chunks()
        self.assertTrue(observed.equals(expected_array))
        self.assertEqual(observed.offsets.to_pylist(), [0, 0, 0, 2, 3])
        self.assertEqual(observed.is_valid().to_pylist(), [False, True, True, True])
        self.assertEqual(observed.values.is_valid().to_pylist(), [False, True, True])
        self.assertEqual(observed.type, payload_type)
        self.assertEqual(rest.range_observations, [("fixture-read-1", "FINISHED"), ("fixture-read-2", "FINISHED")])
