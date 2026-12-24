"""Rank-owned application cursor coverage over real PyArrow Flight loopback."""
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from threading import Thread

from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest, DatasetReadError
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range
from test_dataset_client import FixtureFlight, FixtureRest

EXAMPLES = Path(__file__).resolve().parents[3] / "examples" / "python"
sys.path.insert(0, str(EXAMPLES))
from trainer_rank import RankAssignment, RankCursors, RankLayout


class TrainerRankFixture(unittest.TestCase):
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



class TrainerRankExampleTest(TrainerRankFixture):
    def test_immutable_input_shards_resume_after_the_prior_topology_has_stopped(self):
        request = DatasetRangeRequest(self.requests[0].manifest, 1, 16, ("id",))
        saved, rows = {}, []
        owners = {}

        def run(world_size, workers, first_wave):
            for rank in range(world_size):
                layout = RankLayout(rank, world_size, workers)
                for slot in range(workers):
                    for shard_id, shard in layout.input_shards(request, 5, worker_id=slot, worker_count=workers):
                        if first_wave:
                            owners[shard_id] = (rank, slot)
                        cursor = (DatasetRangeCheckpoint.from_dict(saved[shard_id]) if shard_id in saved
                                  else DatasetRangeCheckpoint.begin(shard))
                        rest = cursor.remaining_request(shard)
                        if rest is None:
                            continue
                        with iter_dataset_range(self.rest.client, rest) as batches:
                            for start, stop, batch in batches:
                                # Local process test sink; production uses a durable fenced transaction.
                                rows.extend(batch.column("id").to_pylist())
                                cursor = cursor.advance(start, stop)
                                saved[shard_id] = cursor.to_dict()
                                if first_wave and shard_id % 2:
                                    break

        run(2, 1, True)
        self.assertEqual(set(saved), set(range(5)))
        self.assertEqual([DatasetRangeCheckpoint.from_dict(saved[i]).complete for i in range(5)],
                         [True, False, True, False, True])
        before = self.flight.calls
        run(1, 3, False)
        self.assertEqual(self.flight.calls, before + 2)
        self.assertEqual(sorted(rows), list(range(1, 16)))
        self.assertEqual(owners[3], (1, 0))
        self.assertIn(3, [i for i, _ in RankLayout(0, 1, 3).input_shards(request, 5, worker_count=3)])
        run(3, 2, False)
        self.assertEqual(self.flight.calls, before + 2)
        # Shards in excess of the row count do not materialize empty tasks.
        self.assertEqual(list(RankLayout(900000, 1000000, 1).input_shards(request, 10**12)), [])
        self.assertEqual(len(list(RankLayout(0, 1, 1).input_shards(request, 10**12))), 15)
        for shard_count, worker_id, worker_count in ((0, 0, 1), (True, 0, 1), (5, False, 1), (5, 0, 1.0)):
            with self.assertRaises(ValueError):
                list(RankLayout(0, 1, 1).input_shards(request, shard_count,
                                                      worker_id=worker_id, worker_count=worker_count))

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

    def test_whole_version_rank_local_partitions_resume_after_partial_flight_consumption(self):
        manifest = self.requests[0].manifest
        consumed = []
        for rank in range(3):
            layout = RankLayout.for_slots(2, {"RANK": str(rank), "WORLD_SIZE": "3"})
            assignment = RankAssignment.whole_version(layout, manifest, ("id",))
            progress = RankCursors(layout, assignment, self.folder.name)
            # Confirm only the first batch for one local slot. The other slot may
            # not even have opened a Flight. Resume checks both independently.
            with iter_dataset_range(self.rest.client, progress.cursors[0].remaining_request()) as stream:
                start, stop, batch = next(stream)
                consumed.extend(batch.column(0).to_pylist())
                progress.consumed(0, start, stop)
            resumed = RankCursors(layout, assignment, self.folder.name, resume=True)
            for slot, cursor in enumerate(resumed.cursors):
                remaining = cursor.remaining_request()
                if remaining is None:
                    continue
                with iter_dataset_range(self.rest.client, remaining) as stream:
                    for start, stop, batch in stream:
                        consumed.extend(batch.column(0).to_pylist())
                        resumed.consumed(slot, start, stop)
            self.assertTrue(all(c.complete for c in RankCursors(layout, assignment, self.folder.name,
                                                               resume=True).cursors))
        self.assertEqual(list(range(16)), sorted(consumed))

    def test_idle_ranks_have_no_reads_but_retain_exact_manifest_and_topology(self):
        manifest = self.requests[0].manifest
        layout = RankLayout(999_999, 1_000_000, 2)
        for rows in (16, 0):
            with self.subTest(rows=rows), tempfile.TemporaryDirectory() as folder:
                source = replace(manifest, row_count=rows)
                assignment = RankAssignment.whole_version(layout, source, ("id",))
                self.assertEqual((None, None), assignment.local)
                RankCursors(layout, assignment, folder)
                saved = RankCursors(layout, assignment, folder, resume=True)
                self.assertEqual([None, None], saved.cursors)
                with self.assertRaisesRegex(ValueError, "Idle slots"):
                    saved.consumed(0, 0, 1)
                for altered in (RankAssignment.whole_version(layout, source, ("label",)),
                                RankAssignment.whole_version(layout, replace(source, version=8), ("id",))):
                    with self.assertRaisesRegex(ValueError, "Checkpoint layout"):
                        RankCursors(layout, altered, folder, resume=True)
        self.assertEqual(0, self.flight.calls)

    def test_fresh_rank_processes_resume_only_unconfirmed_rows_after_prefetch(self):
        def launch(phase):
            def run(rank):
                result = subprocess.run([sys.executable, str(Path(__file__).resolve()), "--consume-rank", phase,
                                         str(self.rest.http.server_port), str(rank), self.folder.name],
                                        timeout=45, capture_output=True, text=True)
                self.assertEqual(0, result.returncode, result.stderr)
                return json.loads(result.stdout)
            with ThreadPoolExecutor(max_workers=2) as pool:
                return list(pool.map(run, range(2)))

        first = launch("stop-after-batch")
        self.assertEqual([[0, 1, 4, 5], [8, 9, 12, 13]], first)
        self.assertEqual(4, self.flight.calls)
        resumed = launch("resume")
        self.assertEqual([[2, 3, 6, 7], [10, 11, 14, 15]], resumed)
        self.assertEqual(8, self.flight.calls)
        self.assertEqual([[], []], launch("resume"))
        self.assertEqual(8, self.flight.calls)

    def test_actual_replacement_fences_original_rank_and_has_one_sqlite_owner(self):
        layout = RankLayout(0, 2, 2)
        old = RankCursors(layout, self.requests, self.folder.name)
        replacement = RankCursors(layout, self.requests, self.folder.name, resume=True)
        self.assertEqual(old.cursors, replacement.cursors)
        self.assertTrue(all(after.generation == before.generation + 1
                            for before, after in zip(old.checkpoints, replacement.checkpoints, strict=True)))
        with self.assertRaisesRegex(DatasetReadError, "fenced"):
            old.consumed(0, 0, 2)
        replacement.consumed(0, 0, 2)
        reopened = RankCursors(layout, self.requests, self.folder.name, resume=True)
        self.assertEqual(reopened.cursors[0].next_position, 2)
        self.assertEqual(reopened.cursors[1].next_position, 4)
        self.assertEqual([item.name for item in Path(self.folder.name).iterdir()], ["rank-0.sqlite3"])
        with sqlite3.connect(reopened.path) as con:
            self.assertEqual(con.execute("SELECT COUNT(*) FROM application_rank_assignment").fetchone(), (1,))
            self.assertEqual(con.execute("SELECT COUNT(*) FROM pangrova_application_checkpoint").fetchone(), (2,))

    def test_obsolete_json_and_incomplete_sqlite_are_never_adopted(self):
        layout = RankLayout(0, 2, 2)
        folder = Path(self.folder.name)
        obsolete = folder / "rank-0.json"
        obsolete.write_bytes(b'{"cursors":"obsolete"}')
        for resume in (False, True):
            with self.assertRaisesRegex(ValueError, "Obsolete rank JSON"):
                RankCursors(layout, self.requests, folder, resume=resume)
        self.assertEqual(obsolete.read_bytes(), b'{"cursors":"obsolete"}')
        self.assertFalse((folder / "rank-0.sqlite3").exists())
        # A partial initialization is not a valid published assignment.
        with tempfile.TemporaryDirectory() as partial:
            from pangrova.integrations import LocalCheckpointStore
            incomplete = Path(partial) / "rank-0.sqlite3"
            LocalCheckpointStore(incomplete)
            with self.assertRaisesRegex(ValueError, "Checkpoint layout"):
                RankCursors(layout, self.requests, partial, resume=True)
        with tempfile.TemporaryDirectory() as altered:
            owner = RankCursors(layout, self.requests, altered)
            with sqlite3.connect(owner.path) as con:
                con.execute("ALTER TABLE application_rank_assignment ADD COLUMN extra TEXT")
            with self.assertRaisesRegex(ValueError, "Checkpoint layout"):
                RankCursors(layout, self.requests, altered, resume=True)

    def test_explicit_nonlocal_range_change_cannot_resume_unchanged_local_slots(self):
        layout = RankLayout(0, 2, 2)
        RankCursors(layout, self.requests, self.folder.name)
        changed = self.requests[:2] + (replace(self.requests[2], stop=11), self.requests[3])
        with self.assertRaisesRegex(ValueError, "Checkpoint layout"):
            RankCursors(layout, changed, self.folder.name, resume=True)

    def test_actual_explicit_example_ranges_use_original_standard_reader_and_exact_bigint_values(self):
        from unittest.mock import patch
        import torch
        from pytorch_arrow import DatasetOrdinalBatches

        env = {"PANGROVA_URL": f"http://127.0.0.1:{self.rest.http.server_port}",
               "PANGROVA_TOKEN": "fixture-rank-client", "PANGROVA_ALLOW_INSECURE": "1", "WORLD_SIZE": "2"}
        ranges = ((0, 3), (10, 16))
        for rank in range(2):
            with patch.dict(os.environ, {**env, "RANK": str(rank)}):
                dataset = DatasetOrdinalBatches(self.requests[0].manifest, ranges, ("id",), max_batch_rows=2)
                values = []
                for start, stop, ids in torch.utils.data.DataLoader(dataset, num_workers=0, batch_size=None):
                    self.assertEqual(ids.dtype, torch.int64)
                    self.assertEqual(ids.numel(), stop - start)
                    self.assertLessEqual(ids.numel(), 2)
                    values.extend(ids.tolist())
                self.assertEqual(values, list(range(*ranges[rank])))
        self.assertEqual(self.flight.calls, 2)

    def test_actual_example_two_rank_processes_use_standard_reader_and_restart_without_flight(self):
        import pickle
        from unittest.mock import patch
        from pytorch_arrow import DatasetOrdinalBatches

        # A spawned dataset payload contains immutable read drafts, not the
        # rank's durable owner or a live client. This is inspectable locally
        # even when the host cannot qualify multiprocessing or Gloo.
        with patch.dict(os.environ, {"RANK": "0", "WORLD_SIZE": "2"}):
            with tempfile.TemporaryDirectory() as folder:
                data = DatasetOrdinalBatches(self.requests[0].manifest, None, ("id",),
                                              checkpoint_dir=folder, slots=1)
                serialized = pickle.loads(pickle.dumps(data))
                self.assertIsNone(serialized.progress)
                self.assertEqual(serialized.read_checkpoints, tuple(data.progress.checkpoints))

        env = {key: value for key, value in os.environ.items() if not key.startswith("PANGROVA_")}
        env.update(PANGROVA_URL=f"http://127.0.0.1:{self.rest.http.server_port}",
                   PANGROVA_TOKEN="fixture-rank-client", PANGROVA_ALLOW_INSECURE="1")
        for resume in (False, True):
            for rank in range(2):
                process_env = {**env, "RANK": str(rank), "WORLD_SIZE": "2"}
                cmd = [sys.executable, str(EXAMPLES / "pytorch_arrow.py"), "--dataset", "lake.training.samples",
                       "--version", "7", "--column", "id", "--workers", "0", "--checkpoint-dir", self.folder.name]
                result = subprocess.run(cmd + (["--resume"] if resume else []), env=process_env,
                                        capture_output=True, text=True, timeout=60)
                self.assertEqual(result.returncode, 0, result.stderr)
                if resume:
                    self.assertEqual(result.stdout, "")
            self.assertEqual(self.flight.calls, 2)
        self.assertEqual(sorted((event[2]["start"], event[2]["stop"]) for event in self.rest.events
                                if event[:2] == ("POST", "/v1/training-datasets/open-range")),
                         [(0, 8), (8, 16)])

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

def _consume_rank(phase, port, rank, folder):
    """A real new process with only server address, topology and durable rank state."""
    from pangrova import Client

    def connect():
        return Client("http://127.0.0.1:" + port, allow_insecure=True)

    layout = RankLayout.for_slots(2, {"RANK": rank, "WORLD_SIZE": "2"})
    with connect() as client:
        manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
    assigned = RankAssignment.whole_version(layout, manifest, ("id",))
    progress = RankCursors(layout, assigned, folder, resume=phase == "resume")
    confirmed = []
    for slot, cursor in enumerate(progress.cursors):
        request = cursor.remaining_request()
        if request is not None:
            with iter_dataset_range(connect, request) as pages:
                for start, stop, batch in pages:
                    confirmed.extend(batch.column(0).to_pylist())
                    progress.consumed(slot, start, stop)
                    if phase == "stop-after-batch":
                        next(pages)  # fetched but deliberately not consumed or checkpointed
                        break
    print(json.dumps(confirmed))


if __name__ == "__main__":
    if len(sys.argv) == 6 and sys.argv[1] == "--consume-rank":
        _consume_rank(*sys.argv[2:])
    else:
        unittest.main()
