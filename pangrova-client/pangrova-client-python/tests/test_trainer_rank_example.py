"""Rank-owned application cursor coverage over real PyArrow Flight loopback."""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from threading import Thread

from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range
from test_dataset_client import FixtureFlight, FixtureRest

EXAMPLES = Path(__file__).resolve().parents[3] / "examples" / "python"
sys.path.insert(0, str(EXAMPLES))
from trainer_rank import RankCursors, RankLayout


class TrainerRankExampleTest(unittest.TestCase):
    def setUp(self):
        self.flight = FixtureFlight()
        serving = Thread(target=self.flight.serve)
        serving.start()
        self.addCleanup(serving.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight)
        self.addCleanup(self.rest.close)
        self.flight.rows = list(range(16))
        self.rest.manifest["splitRowCounts"] = {"all": 16}
        self.rest.segments = [(0, 16, 1024)]
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        self.requests = tuple(DatasetRangeRequest(manifest, i, i + 4, ("id",)) for i in (0, 4, 8, 12))
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)

    def test_rank_then_loader_assignment(self):
        for world in (1, 2, 4):
            for count in (1, 2, 3):
                slots = [RankLayout.for_inputs(world * count, {"RANK": str(rank), "WORLD_SIZE": str(world)})
                         .global_slot(worker, count) for rank in range(world) for worker in range(count)]
                self.assertEqual(list(range(world * count)), slots)

    def test_only_consumed_arrow_batches_survive_rank_restart(self):
        consumed = []
        for rank in range(2):
            layout = RankLayout(rank, 2, 2)
            cursors = RankCursors(layout, self.requests, self.folder.name)
            # A worker can fetch both batches; only one interval reached the application.
            for slot, checkpoint in enumerate(cursors.cursors):
                with iter_dataset_range(self.rest.client, checkpoint.remaining_request()) as pages:
                    start, stop, batch = next(pages)
                    values = batch.column("id").to_pylist()
                    next(pages)
                    consumed.extend(values)
                    cursors.consumed(slot, start, stop)
            restored = RankCursors(layout, self.requests, self.folder.name, resume=True)
            for slot, checkpoint in enumerate(restored.cursors):
                with iter_dataset_range(self.rest.client, checkpoint.remaining_request()) as pages:
                    for start, stop, batch in pages:
                        consumed.extend(batch.column("id").to_pylist())
                        restored.consumed(slot, start, stop)
            done = RankCursors(layout, self.requests, self.folder.name, resume=True)
            self.assertTrue(all(cursor.remaining_request() is None for cursor in done.cursors))
        self.assertEqual(list(range(16)), sorted(consumed))
        self.assertEqual(8, self.flight.calls)

    def test_restart_requires_existing_exact_topology(self):
        layout = RankLayout(0, 2, 2)
        with self.assertRaises(FileNotFoundError):
            RankCursors(layout, self.requests, self.folder.name, resume=True)
        RankCursors(layout, self.requests, self.folder.name)
        with self.assertRaises(FileExistsError):
            RankCursors(layout, self.requests, self.folder.name)
        for changed, requests in [(RankLayout(0, 1, 4), self.requests), (layout, self.requests[::-1])]:
            with self.assertRaises(ValueError):
                RankCursors(changed, requests, self.folder.name, resume=True)

    @unittest.skipUnless(find_spec("torch") is not None, "requires optional external PyTorch")
    def test_torchrun_two_ranks_consume_once_and_completed_restart_opens_no_flight(self):
        folder = Path(self.folder.name)
        ranges = folder / "ranges.json"
        ranges.write_text(json.dumps([[req.start, req.stop] for req in self.requests]), encoding="utf-8")
        cmd = [sys.executable, "-m", "torch.distributed.run", "--standalone", "--nproc-per-node=2",
               str(EXAMPLES / "pytorch_arrow.py"), "--dataset", "lake.training.samples", "--version", "7",
               "--column", "id", "--workers", "2", "--ranges", str(ranges), "--checkpoint-dir", str(folder)]
        env = dict(os.environ, PANGROVA_URL=f"http://127.0.0.1:{self.rest.http.server_port}",
                   PANGROVA_ALLOW_INSECURE="1")
        for flags in ([], ["--resume"]):
            result = subprocess.run(cmd + flags, env=env, timeout=180, capture_output=True, text=True)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(4, self.flight.calls)
            for rank in range(2):
                state = RankCursors(RankLayout(rank, 2, 2), self.requests, folder, resume=True)
                self.assertTrue(all(c.complete for c in state.cursors))
