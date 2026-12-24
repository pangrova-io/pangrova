"""Explicit external PyTorch rank/restart qualification against real loopback Flight.

Run through acceptance/run.sh --torch-rank-contract; its isolated wheel environment
must install the explicitly approved exact PyTorch version. No fallback or skips.
"""
import os
from pathlib import Path
import subprocess
import sys
import unittest

import torch

TESTS = Path(__file__).resolve().parents[1] / "tests"
sys.path.insert(0, str(TESTS))
from test_trainer_rank_example import (EXAMPLES, RankAssignment, RankCursors, RankLayout,
                                       TrainerRankExampleTest, TrainerRankFixture)


class TrainerTorchRankContract(TrainerRankFixture):
    def test_torchrun_two_ranks_consume_once_and_completed_restart_opens_no_flight(self):
        folder = Path(self.folder.name)
        cmd = [sys.executable, "-m", "torch.distributed.run", "--standalone", "--nproc-per-node=2",
               str(EXAMPLES / "pytorch_arrow.py"), "--dataset", "lake.training.samples", "--version", "7",
               "--column", "id", "--workers", "2", "--checkpoint-dir", str(folder)]
        # The local fixture must not use any real deployment credentials or
        # inherited client configuration. Load the installed SDK in each worker.
        env = {key: value for key, value in os.environ.items()
               if not key.startswith("PANGROVA_") and key != "PYTHONPATH"}
        env.update(PANGROVA_URL=f"http://127.0.0.1:{self.rest.http.server_port}",
                   PANGROVA_TOKEN="fixture-rank-client", PANGROVA_ALLOW_INSECURE="1",
                   PYTHONNOUSERSITE="1")
        for flags in ([], ["--resume"]):
            result = subprocess.run(cmd + flags, env=env, timeout=180, capture_output=True, text=True)
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(4, self.flight.calls)
            opened = sorted((event[2]["start"], event[2]["stop"]) for event in self.rest.events
                            if event[:2] == ("POST", "/v1/training-datasets/open-range"))
            self.assertEqual([(req.start, req.stop) for req in self.requests], opened)
            for rank in range(2):
                layout = RankLayout(rank, 2, 2)
                assigned = RankAssignment.whole_version(layout, self.requests[0].manifest, ("id",))
                state = RankCursors(layout, assigned, folder, resume=True)
                self.assertTrue(all(c.complete for c in state.cursors))


if __name__ == "__main__":
    print("External PyTorch version:", torch.__version__, flush=True)
    suite = unittest.TestSuite((
        unittest.defaultTestLoader.loadTestsFromTestCase(TrainerRankExampleTest),
        unittest.defaultTestLoader.loadTestsFromTestCase(TrainerTorchRankContract),
    ))
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful() or result.skipped or result.testsRun != 13:
        raise SystemExit("External PyTorch rank contract failed or skipped")
