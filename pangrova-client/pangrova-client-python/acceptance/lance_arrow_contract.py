"""Opt-in external Lance 15 consumer of the installed Pangrova Arrow SDK.

Uses a local TLS REST/Flight protocol fixture; not deployed Pangrova acceptance.
Requires the official pylance 15.0.0 in the caller's isolated environment.
"""
from pathlib import Path
import hashlib
import resource
import sys
import tempfile
from threading import Thread
import unittest

import lance
import pyarrow as pa
import pyarrow.flight as flight

TESTS = Path(__file__).resolve().parents[1] / "tests"
sys.path.insert(0, str(TESTS))

from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, open_dataset_record_batch_reader
from test_dataset_client import FixtureFlight, FixtureRest

ROW_COUNT = 8193
FRAME_BYTES = 16384
BATCH_ROWS = 64
SCHEMA = pa.schema([
    pa.field("id", pa.int64(), nullable=False),
    pa.field("episode", pa.int64(), nullable=False),
    pa.field("camera", pa.binary(), nullable=False, metadata={b"layout": b"128x128 uint8"}),
    pa.field("caption", pa.string()),
    pa.field("position", pa.list_(pa.float32(), 3),
             metadata={b"unit": b"m"}),
], metadata={b"dataset": b"embodied-frame-fixture"})


def camera(row):
    # Deterministic synthetic pixels; no corpus download or image decoding.
    return hashlib.shake_128(row.to_bytes(8, "little")).digest(FRAME_BYTES)


def make_batch(ids, schema=SCHEMA):
    return pa.record_batch([pa.array(ids, pa.int64()),
                            pa.array([i // 257 for i in ids], pa.int64()),
                            pa.array([camera(i) for i in ids], pa.binary()),
                            pa.array([None if i % 7 == 0 else f"frame {i}" for i in ids], pa.string()),
                            pa.array([[float(i % 37), 0.5, -0.25] for i in ids],
                                     type=schema.field("position").type)], schema=schema)


class FrameFlight(FixtureFlight):
    def __init__(self, tls):
        super().__init__(tls)
        self.output_schema = SCHEMA
        self.payload = 0
        self.max_batch = 0

    def do_get(self, context, ticket):
        self.calls += 1
        prefix, start, stop = ticket.ticket.decode().split(":")
        if prefix != "fixture-range-ticket":
            raise ValueError("unexpected fixture ticket")

        def batches():
            for pos in range(int(start), int(stop), BATCH_ROWS):
                batch = make_batch(range(pos, min(pos + BATCH_ROWS, int(stop))), self.output_schema)
                self.payload += batch.nbytes
                self.max_batch = max(self.max_batch, batch.nbytes)
                yield batch

        return flight.GeneratorStream(self.output_schema, batches())


class ExternalLanceContract(unittest.TestCase):
    def setUp(self):
        tls = (Path(__file__).resolve().parents[3]
               / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        self.flight = FrameFlight((cert.read_bytes(), key.read_bytes()))
        thread = Thread(target=self.flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight, tls=(str(cert), str(key)))
        self.addCleanup(self.rest.close)
        self.rest.manifest.update(columns=SCHEMA.names, splitRowCounts={"all": ROW_COUNT}, sourceVersions=[
            {"sourceId": "lake.raw.camera", "format": "LANCE", "snapshot": "6"},
            {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
            {"sourceId": "lake.raw.labels", "format": "ICEBERG", "snapshot": "10"},
        ])
        # One admitted page per physical fixture segment, preserving SDK bounds.
        self.rest.segments = [(i, min(i + 2048, ROW_COUNT), 48 << 20)
                              for i in range(0, ROW_COUNT, 2048)]
        with self.connect() as client:
            self.manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)

    def connect(self):
        return self.rest.client("fixture-lance-consumer")

    def test_streamed_camera_frames_reopen_by_version_and_project(self):
        request = DatasetRangeRequest(self.manifest, 0, ROW_COUNT, tuple(SCHEMA.names))
        pool = pa.default_memory_pool()
        with tempfile.TemporaryDirectory(prefix="pangrova-external-lance-") as stage:
            # Application-owned draft only. Publish only after complete stream
            # and verification, not on the arrival of a first Arrow batch.
            path = str(Path(stage) / "frames.lance")
            with open_dataset_record_batch_reader(self.connect, request, timeout=90) as reader:
                self.assertTrue(reader.schema.equals(SCHEMA, check_metadata=True))
                written = lance.write_dataset(reader, path, mode="create", max_rows_per_file=1024,
                                              max_rows_per_group=128)
            pinned = lance.dataset(path, version=written.version)
            self.assertEqual((pinned.version, pinned.count_rows()), (1, ROW_COUNT))
            self.assertTrue(pinned.schema.equals(SCHEMA, check_metadata=True))
            fragments = len(pinned.get_fragments())
            self.assertGreater(fragments, 1)
            position = 0
            for batch in pinned.scanner(columns=["id", "caption", "position"], batch_size=128,
                                        scan_in_order=True, batch_readahead=1,
                                        fragment_readahead=1, strict_batch_size=True).to_batches():
                self.assertLessEqual(batch.num_rows, 128)
                self.assertEqual(batch.schema.names, ["id", "caption", "position"])
                for item in batch.to_pylist():
                    self.assertEqual(item, {"id": position,
                                            "caption": None if position % 7 == 0 else f"frame {position}",
                                            "position": [float(position % 37), 0.5, -0.25]})
                    position += 1
            self.assertEqual(position, ROW_COUNT)
            # Independently reopened ranged random access across fragment edges.
            picks = [ROW_COUNT - 1, 0, 1024, 2047, 2048]
            selected = pinned.take(picks, columns=["id", "camera"])
            self.assertEqual(selected.column("id").to_pylist(), picks)
            self.assertEqual(selected.column("camera").to_pylist(), [camera(i) for i in picks])
            appended = lance.write_dataset(make_batch([ROW_COUNT]), path, mode="append")
            self.assertEqual((appended.version, appended.count_rows()), (2, ROW_COUNT + 1))
            self.assertEqual(lance.dataset(path, version=1).count_rows(), ROW_COUNT)
            disk_bytes = sum(p.stat().st_size for p in Path(stage).rglob("*") if p.is_file())
            pages = len(self.rest.segments)
            self.assertEqual(self.flight.calls, pages)
            self.assertEqual(self.rest.range_observations, [(f"fixture-read-{i}", "FINISHED")
                                                            for i in range(1, pages + 1)])
            self.assertGreaterEqual(self.flight.payload, ROW_COUNT * FRAME_BYTES)
            self.assertLess(self.flight.max_batch, 2 << 20)
            self.assertEqual(self.rest.events[-1], ("DELETE", f"/v1/training-datasets/reads/fixture-read-{pages}"))
            self.assertTrue(all(token == "Bearer fixture-lance-consumer" for _, token in self.rest.authorizations))
            peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            if sys.platform.startswith("linux"):
                peak_rss *= 1024
            print(f"Lance external frames: rows={ROW_COUNT}, input Arrow bytes={self.flight.payload}, "
                  f"largest incoming batch={self.flight.max_batch}, Arrow pool peak={pool.max_memory()}, "
                  f"combined loopback process peak RSS bytes={peak_rss}, "
                  f"local encoded bytes={disk_bytes}, fragments={fragments}, retained v1/current v2.")

    def test_official_lance_fixed_list_schema_normalization_is_not_exact_interchange(self):
        expected = SCHEMA.set(SCHEMA.get_field_index("position"),
                              pa.field("position", pa.list_(pa.field("axis", pa.float32(), nullable=False), 3),
                                       metadata={b"unit": b"m"}))
        self.flight.output_schema = expected
        request = DatasetRangeRequest(self.manifest, 0, 3, tuple(expected.names))
        with tempfile.TemporaryDirectory(prefix="pangrova-external-lance-") as stage:
            with open_dataset_record_batch_reader(self.connect, request) as reader:
                self.assertTrue(expected.equals(reader.schema, check_metadata=True))
                result = lance.write_dataset(reader, str(Path(stage) / "not-exact.lance"), mode="create")
            # Official Lance 15 normalizes this child name and constraint;
            # the transport itself supplied the exact original Arrow schema.
            actual = result.schema.field("position").type.value_field
            self.assertEqual((actual.name, actual.nullable), ("item", True))
            self.assertFalse(expected.equals(result.schema, check_metadata=True))
            self.assertEqual(result.to_table(columns=["position"]).column(0).to_pylist(),
                             [[float(i), 0.5, -0.25] for i in range(3)])
            # A strict application must not publish this as lossless output.
            print("Lance fixed-list child name/nullability normalization detected; exact Arrow interchange required.")

    def test_terminal_failure_abandons_private_external_output(self):
        request = DatasetRangeRequest(self.manifest, 2047, 2050, tuple(SCHEMA.names))
        self.rest.range_states[:] = ["FINISHED", "FAILED"]
        handed_off = []
        with tempfile.TemporaryDirectory(prefix="pangrova-external-lance-") as stage:
            with self.assertRaisesRegex(OSError, "fixture-read-2 ended FAILED"):
                with open_dataset_record_batch_reader(self.connect, request, timeout=15) as reader:
                    draft = lance.write_dataset(reader, str(Path(stage) / "private.lance"), mode="create",
                                                max_rows_per_group=1, max_rows_per_file=1)
                handed_off.append(draft.version)
        self.assertEqual(handed_off, [])
        self.assertEqual(self.rest.range_observations, [("fixture-read-1", "FINISHED"), ("fixture-read-2", "FAILED")])
        self.assertEqual(self.flight.calls, 2)


if __name__ == "__main__":
    if lance.__version__ != "15.0.0":
        raise SystemExit("Expected official pylance==15.0.0 for this qualification")
    print("External pylance:", lance.__version__, "PyArrow:", pa.__version__, flush=True)
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(ExternalLanceContract)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful() or result.skipped or result.testsRun != 3:
        raise SystemExit("External Lance Arrow contract failed or skipped")
