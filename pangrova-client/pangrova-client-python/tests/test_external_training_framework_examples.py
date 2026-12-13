"""Required real CPU application framework integration through ordinary TLS Arrow supply.

The base SDK stays dependency-free. The permanent SDK contract job installs the
explicit CPU application runtimes; absent dependencies fail this required suite.
"""

from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from unittest.mock import patch
import gc
import json
import os
import subprocess
import sys
import unittest

from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest
from test_dataset_client import FixtureFlight, FixtureRest


EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"


class ExternalTrainingFrameworkExamplesTest(unittest.TestCase):
    def setUp(self):
        tls = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        cert, key = tls / "localhost-cert.pem", tls / "localhost-key.pem"
        self.flight = FixtureFlight((cert.read_bytes(), key.read_bytes()))
        self.flight.rows = [(1 << 53) + 1 + offset for offset in range(7)]
        thread = Thread(target=self.flight.serve)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight, tls=(str(cert), str(key)))
        self.addCleanup(self.rest.close)
        self.rest.manifest.update(columns=["id"], splitRowCounts={"all": 7},
                                  sourceVersions=[
                                      {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
                                      {"sourceId": "media.raw.frames", "format": "LANCE", "snapshot": "7"},
                                  ])
        self.rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20)]
        with self.rest.client("framework-token") as client:
            self.manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        sys.path.insert(0, str(EXAMPLES))
        self.addCleanup(sys.path.remove, str(EXAMPLES))

    def exact_reads_closed(self):
        opened = self.rest.opened
        closed = sum(1 for event in self.rest.events if event[0] == "DELETE"
                     and event[1].startswith("/v1/training-datasets/reads/"))
        self.assertEqual(closed, opened)
        self.assertGreater(opened, 0)

    def test_ray_read_task_ranges_preserve_global_positions_and_replay(self):
        from ray_dataset import ORDINAL, _blocks, _partitions

        request = DatasetRangeRequest(self.manifest, 1, 7, ("id",))
        parts = _partitions(request, 2)
        self.assertEqual([(p.start, p.stop) for p in parts], [(1, 4), (4, 7)])
        self.assertEqual(len(_partitions(request, 20)), 6)
        for part in (*reversed(parts), parts[0]):
            rows = []
            for block in _blocks(lambda: self.rest.client("framework-token"), part, 15, 1024):
                self.assertEqual(block.column_names, ["id", ORDINAL])
                rows.extend(zip(block["id"].to_pylist(), block[ORDINAL].to_pylist()))
            self.assertEqual(rows, [(self.flight.rows[i], i) for i in range(part.start, part.stop)])
        self.exact_reads_closed()

    def test_ray_blocks_enforce_task_and_buffer_limits_before_returning_rows(self):
        from ray_dataset import _blocks, _partitions, datasource

        request = DatasetRangeRequest(self.manifest, 0, 7, ("id",))
        for count in (0, -1, 4097, True):
            with self.assertRaises(ValueError):
                _partitions(request, count)
        for option in ({"timeout": float("nan")}, {"max_block_bytes": 0}):
            with self.assertRaises(ValueError):
                datasource(self.rest.client, request, **option)
        with self.assertRaisesRegex(ValueError, "byte budget"):
            next(_blocks(lambda: self.rest.client("framework-token"), request, 15, 8))
        self.exact_reads_closed()

    def test_jax_consumes_standard_arrow_reader_without_int64_conversion_loss(self):
        import jax
        import numpy as np
        from jax_arrow import numeric_dataset_batches

        previous = jax.config.x64_enabled
        jax.config.update("jax_enable_x64", True)
        try:
            request = DatasetRangeRequest(self.manifest, 0, 7, ("id",))
            observed = []
            with numeric_dataset_batches(lambda: self.rest.client("framework-token"), request, ("id",),
                                         timeout=30, device=jax.devices("cpu")[0]) as batches:
                for (values,) in batches:
                    self.assertEqual(values.dtype, np.dtype("int64"))
                    observed.extend(np.asarray(values).tolist())
            self.assertEqual(observed, self.flight.rows)
            self.exact_reads_closed()
        finally:
            jax.config.update("jax_enable_x64", previous)

    def test_spawned_pytorch_worker_finishes_and_rank_exits_with_confirmed_rows(self):
        from pangrova.dataset import DatasetRangeCheckpoint

        cert, _ = self.rest.tls
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("PANGROVA_") and key not in {"RANK", "WORLD_SIZE", "LOCAL_RANK"}}
        env.update(PANGROVA_URL=f"https://localhost:{self.rest.http.server_port}",
                   PANGROVA_REST_CA=cert, PANGROVA_FLIGHT_CA=cert, PANGROVA_TOKEN="framework-token")
        with TemporaryDirectory() as folder:
            subprocess.run([sys.executable, str(EXAMPLES / "pytorch_arrow.py"),
                            "--dataset", "lake.training.samples", "--version", "7", "--column", "id",
                            "--workers", "1", "--checkpoint-dir", folder],
                           env=env, check=True, timeout=60)
            state = json.loads((Path(folder) / "rank-0.json").read_text())
            cursor = DatasetRangeCheckpoint.from_dict(state["cursors"][0])
            self.assertEqual(cursor.next_position, len(self.flight.rows))
            self.assertTrue(cursor.complete)
            self.exact_reads_closed()

    def test_pytorch_dataloader_resumes_the_application_checkpoint_after_early_close(self):
        import torch
        from torch.utils.data import DataLoader
        import pytorch_arrow

        with TemporaryDirectory() as directory, patch.dict(os.environ, {"RANK": "0", "WORLD_SIZE": "1"}), patch.object(
                pytorch_arrow, "_connect", side_effect=lambda *_: self.rest.client("framework-token")):
            factory = lambda resume: pytorch_arrow.DatasetOrdinalBatches(
                self.manifest, [(0, 7)], ("id",), checkpoint_dir=directory, resume=resume)
            dataset = factory(False)
            iterator = iter(DataLoader(dataset, num_workers=0, batch_size=None))
            slot, start, stop, values = next(iterator)
            self.assertEqual(values.dtype, torch.int64)
            observed = values.tolist()
            dataset.progress.consumed(slot, start, stop)
            # The external application stops; the generator owns its normal
            # Flight close. Only the explicitly consumed interval is persisted.
            del iterator
            gc.collect()
            self.exact_reads_closed()

            resumed = factory(True)
            for slot, start, stop, values in DataLoader(resumed, num_workers=0, batch_size=None):
                self.assertEqual(values.dtype, torch.int64)
                observed.extend(values.tolist())
                resumed.progress.consumed(slot, start, stop)
            self.assertEqual(observed, self.flight.rows)
            self.assertIsNone(resumed.progress.cursors[0].remaining_request())
            self.exact_reads_closed()


if __name__ == "__main__":
    unittest.main()
