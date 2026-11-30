"""Client training-contract tests; use real Arrow and PyTorch, not a running server."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import os
import tempfile
import unittest

import pyarrow as pa

from pangrova.training import (
    TrainingBatch, TrainingCheckpoint, TrainingManifest, TrainingRangeExpired,
    TrainingRangeSession, TrainingReadError, TrainingSpec, iter_training_shard,
)


def manifest(rows=11):
    return TrainingManifest("lake", "training", "samples", 7, "b" * 64, "c" * 64,
                            "published-ordinal-v1", ("id", "label"), (("train", rows), ("validation", 0)),
                            4_102_444_800_000)


def make_batch(start, stop, columns):
    values = {"id": list(range(start, stop)), "label": [f"row-{x}" for x in range(start, stop)]}
    return pa.record_batch({name: values[name] for name in columns})


class MemoryRangeReader:
    """Small deterministic adapter fixture: no network, not a server E2E claim."""

    def __init__(self, events=None, pid_directory=None, batch_rows=2, page_stops=()):
        self.events = events
        self.pid_directory = pid_directory
        self.batch_rows = batch_rows
        self.page_stops = tuple(page_stops)

    @contextmanager
    def __call__(self, request):
        # Simulated manifest-derived page boundaries (the actual Coordinator
        # planner is separately tested); no transport retry or row filtering.
        following = next((stop for stop in self.page_stops if stop > request.start), request.stop)
        page = replace(request, stop=min(request.stop, following))
        request = page
        if self.events is not None:
            self.events.append(("open", request))
        if self.pid_directory is not None:
            # Separate files avoid inter-process synchronization and prove actual
            # distinct DataLoader worker processes opened exact disjoint ranges.
            Path(self.pid_directory, f"{request.start}-{request.stop}-{os.getpid()}").touch()
        expires = datetime.now(timezone.utc) + timedelta(minutes=10)

        def batches():
            for start in range(request.start, request.stop, self.batch_rows):
                stop = min(request.stop, start + self.batch_rows)
                if self.events is not None:
                    self.events.append(("fetch", start, stop))
                yield make_batch(start, stop, request.columns)
        try:
            yield TrainingRangeSession(request, expires, batches())
        finally:
            if self.events is not None:
                self.events.append(("close", request))


class TrainingContractTest(unittest.TestCase):
    def test_fixed_partitions_cover_uneven_and_empty_splits_without_overlap(self):
        for count in range(16):
            for ranks in range(1, 5):
                for workers in range(1, 5):
                    spec = TrainingSpec(manifest(count), "train", ("id",), ranks, workers)
                    ranges = [spec.bounds(spec.shard(rank, worker)) for rank in range(ranks)
                              for worker in range(workers)]
                    self.assertEqual(list(range(count)), [x for start, stop in ranges for x in range(start, stop)])
                    self.assertLessEqual(max(b-a for a,b in ranges) - min(b-a for a,b in ranges), 1)
                    self.assertEqual(tuple(a for a, _ in ranges), TrainingCheckpoint.initial(spec).positions)

    def test_acknowledged_consumer_cursor_resumes_after_interrupted_prefetch(self):
        spec = TrainingSpec(manifest(13), "train", ("label", "id"))
        initial = TrainingCheckpoint.initial(spec)
        events = []
        stream = iter_training_shard(spec, initial, 0, 0, MemoryRangeReader(events), prefetch_batches=2)
        first = next(stream)
        self.assertEqual(first.payload.schema.names, ["label", "id"])
        self.assertEqual(first.payload.column("id").to_pylist(), [0, 1])
        self.assertEqual([("fetch", 0, 2), ("fetch", 2, 4), ("fetch", 4, 6)],
                         [event for event in events if event[0] == "fetch"])
        self.assertEqual(initial.positions, (0,))  # delivery and prefetch never acknowledge
        acknowledged = initial.acknowledge(first.cursor)
        stream.close()
        self.assertEqual(events[-1][0], "close")
        saved = TrainingCheckpoint.from_dict(json.loads(json.dumps(acknowledged.to_dict())))
        self.assertEqual(saved, acknowledged)
        events.clear()
        resumed = list(iter_training_shard(spec, saved, 0, 0, MemoryRangeReader(events)))
        self.assertEqual((events[0][1].start, events[0][1].stop), (2, 13))
        self.assertEqual([x for batch in resumed for x in batch.payload.column("id").to_pylist()], list(range(2, 13)))
        for batch in resumed:
            saved = saved.acknowledge(batch.cursor)
        self.assertEqual(saved.positions, (13,))
        # No ticket/transport read is opened for a completed (or empty) shard.
        events.clear()
        self.assertEqual(list(iter_training_shard(spec, saved, 0, 0, MemoryRangeReader(events))), [])
        self.assertEqual(events, [])

    def test_expiry_discards_prefetch_and_never_implicitly_reopens(self):
        spec = TrainingSpec(manifest(), "train", ("id",))
        checkpoint = TrainingCheckpoint.initial(spec)
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        expiry = now + timedelta(seconds=2)
        time = [now]
        events = []

        @contextmanager
        def reader(request):
            events.append("open")
            def batches():
                yield make_batch(0, 2, request.columns)
                time[0] = expiry
                yield make_batch(2, 4, request.columns)
            try:
                yield TrainingRangeSession(request, expiry, batches())
            finally:
                events.append("close")

        with self.assertRaises(TrainingRangeExpired):
            next(iter_training_shard(spec, checkpoint, 0, 0, reader, prefetch_batches=1,
                                     _clock=lambda: time[0]))
        self.assertEqual(events, ["open", "close"])
        self.assertEqual(checkpoint.positions, (0,))
        # Worker-produced payload can wait in DataLoader IPC; its accessor also
        # rejects an already expired read, independent of worker-side checks.
        batch = next(iter_training_shard(spec, checkpoint, 0, 0, MemoryRangeReader(), prefetch_batches=0))
        expired = replace(batch, expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
        with self.assertRaises(TrainingRangeExpired):
            _ = expired.payload

    def test_multiple_pages_validate_eof_and_close_before_advancing_delivery(self):
        spec = TrainingSpec(manifest(11), "train", ("id",))
        checkpoint = TrainingCheckpoint.initial(spec)
        events = []
        reader = MemoryRangeReader(events, page_stops=(3, 4, 8, 11))
        batches = list(iter_training_shard(spec, checkpoint, 0, 0, reader, prefetch_batches=2))
        self.assertEqual([row for batch in batches for row in batch.payload.column("id").to_pylist()],
                         list(range(11)))
        lifecycle = [(kind, page.start, page.stop) for kind, page in
                     (event for event in events if event[0] in ("open", "close"))]
        self.assertEqual(lifecycle, [(kind, start, stop)
                                    for start, stop in ((0, 3), (3, 4), (4, 8), (8, 11))
                                    for kind in ("open", "close")])
        self.assertEqual(checkpoint.positions, (0,))
        for batch in batches:
            checkpoint = checkpoint.acknowledge(batch.cursor)
        self.assertEqual(checkpoint.positions, (11,))

    def test_expired_second_page_does_not_reopen_or_skip_unacknowledged_rows(self):
        spec = TrainingSpec(manifest(8), "train", ("id",))
        checkpoint = TrainingCheckpoint.initial(spec)
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        events = []
        @contextmanager
        def reader(request):
            page = replace(request, stop=min(request.stop, 3)) if request.start < 3 else request
            events.append(("open", page.start, page.stop))
            expiry = now + timedelta(seconds=1) if page.start == 0 else now
            try:
                yield TrainingRangeSession(page, expiry, iter([make_batch(page.start, page.stop, page.columns)]))
            finally:
                events.append(("close", page.start, page.stop))
        stream = iter_training_shard(spec, checkpoint, 0, 0, reader, prefetch_batches=0, _clock=lambda: now)
        delivered = next(stream)
        checkpoint = checkpoint.acknowledge(delivered.cursor)
        with self.assertRaises(TrainingRangeExpired):
            next(stream)
        self.assertEqual(events, [("open", 0, 3), ("close", 0, 3),
                                  ("open", 3, 8), ("close", 3, 8)])
        self.assertEqual(checkpoint.positions, (3,))
        resumed = list(iter_training_shard(spec, checkpoint, 0, 0,
                       MemoryRangeReader(page_stops=(3, 5, 8))))
        self.assertEqual([row for batch in resumed for row in batch.payload.column("id").to_pylist()],
                         list(range(3, 8)))

    def test_wrong_identity_projection_overflow_and_truncation_fail_closed(self):
        spec = TrainingSpec(manifest(3), "train", ("id",))
        checkpoint = TrainingCheckpoint.initial(spec)
        cases = [
            (lambda req: replace(req, start=1), [make_batch(0, 3, ("id",))], "receipt differs"),
            (lambda req: req, [make_batch(0, 3, ("label",))], "projection order"),
            (lambda req: req, [make_batch(0, 4, ("id",))], "exceeds the exact"),
            (lambda req: req, [make_batch(0, 3, ("id",)), make_batch(3, 4, ("id",))], "extra rows"),
            (lambda req: req, [], "ended before"),
            (lambda req: req, [make_batch(0, 0, ("id",))], "row count"),
        ]
        for echoed, batches, message in cases:
            with self.subTest(message=message):
                events = []
                @contextmanager
                def reader(request):
                    try:
                        yield TrainingRangeSession(echoed(request), datetime.now(timezone.utc) + timedelta(minutes=1),
                                                   iter(batches))
                    finally:
                        events.append("close")
                with self.assertRaisesRegex(TrainingReadError, message):
                    list(iter_training_shard(spec, checkpoint, 0, 0, reader, prefetch_batches=0))
                self.assertEqual(events, ["close"])
                self.assertEqual(checkpoint.positions, (0,))
        with self.assertRaisesRegex(TrainingReadError, "byte bound"):
            next(iter_training_shard(spec, checkpoint, 0, 0, MemoryRangeReader(), max_batch_bytes=1))
        with self.assertRaisesRegex(TrainingReadError, "row count"):
            next(iter_training_shard(spec, checkpoint, 0, 0, MemoryRangeReader(), max_batch_rows=1))

        # A small logical slice can still retain a much larger Arrow buffer.
        sliced = make_batch(0, 1000, ("id",)).slice(0, 3)
        self.assertLess(sliced.nbytes, sliced.get_total_buffer_size())
        @contextmanager
        def sliced_reader(request):
            yield TrainingRangeSession(request, datetime.now(timezone.utc) + timedelta(minutes=1), iter([sliced]))
        with self.assertRaisesRegex(TrainingReadError, "byte bound"):
            next(iter_training_shard(spec, checkpoint, 0, 0, sliced_reader, max_batch_bytes=sliced.nbytes))

    def test_rejects_changed_topology_manifest_projection_and_noncontiguous_ack(self):
        spec = TrainingSpec(manifest(), "train", ("id",), world_size=2, worker_count=2)
        checkpoint = TrainingCheckpoint.initial(spec)
        batch = next(iter_training_shard(spec, checkpoint, 0, 0, MemoryRangeReader(), prefetch_batches=0))
        for modified in (replace(spec, world_size=1), replace(spec, worker_count=1),
                         replace(spec, columns=("label",)), replace(spec, manifest=replace(spec.manifest, version=8))):
            with self.assertRaisesRegex(ValueError, "identity"):
                list(iter_training_shard(modified, checkpoint, 0, 0, MemoryRangeReader()))
        with self.assertRaisesRegex(ValueError, "epoch 0"):
            replace(spec, epoch=1)
        with self.assertRaisesRegex(ValueError, "next contiguous"):
            checkpoint.acknowledge(replace(batch.cursor, start=1))
        advanced = checkpoint.acknowledge(batch.cursor)
        with self.assertRaisesRegex(ValueError, "next contiguous"):
            advanced.acknowledge(batch.cursor)
        invalid = checkpoint.to_dict(); invalid["ticket"] = "not persisted"
        with self.assertRaisesRegex(ValueError, "invalid checkpoint fields"):
            TrainingCheckpoint.from_dict(invalid)


class PyTorchDataLoaderTest(unittest.TestCase):
    def test_two_ranks_two_spawned_workers_with_uneven_shards_and_resume(self):
        # Torch and Arrow are actually loaded in worker processes. Rank contexts
        # are exercised in sequence on one host, not a distributed DDP cluster.
        from torch.utils.data import DataLoader
        from pangrova.pytorch import TrainingIterableDataset

        spec = TrainingSpec(manifest(11), "train", ("label", "id"), world_size=2, worker_count=2)
        initial = TrainingCheckpoint.initial(spec)
        checkpoint = initial
        first_pass = []
        with tempfile.TemporaryDirectory() as directory:
            for rank in range(2):
                dataset = TrainingIterableDataset(spec, initial,
                                                  MemoryRangeReader(pid_directory=directory,
                                                                    page_stops=(2, 5, 7, 10)), rank=rank)
                loader = DataLoader(dataset, batch_size=None, num_workers=2, prefetch_factor=1,
                                    multiprocessing_context="spawn")
                seen = []
                for batch in loader:
                    self.assertIsInstance(batch, TrainingBatch)
                    self.assertEqual(batch.payload.schema.names, ["label", "id"])
                    self.assertEqual(batch.cursor.shard // spec.worker_count, rank)
                    seen.extend(batch.payload.column("id").to_pylist())
                    # Model state acknowledged only first batch of each shard.
                    if checkpoint.positions[batch.cursor.shard] == spec.bounds(batch.cursor.shard)[0]:
                        checkpoint = checkpoint.acknowledge(batch.cursor)
                        first_pass.extend(batch.payload.column("id").to_pylist())
                expected = [x for worker in range(2) for x in range(*spec.bounds(spec.shard(rank, worker)))]
                self.assertEqual(sorted(seen), expected)
            opened = [path.name.split("-") for path in Path(directory).iterdir()]
            self.assertEqual({(int(a), int(b)) for a,b,_ in opened}, {(0,2),(2,3),(3,5),(5,6),(6,7),(7,9),(9,10),(10,11)})
            self.assertEqual(len({pid for _,_,pid in opened}), 4)
            saved = TrainingCheckpoint.from_dict(checkpoint.to_dict())
            resumed = []
            for rank in range(2):
                dataset = TrainingIterableDataset(spec, saved,
                                                  MemoryRangeReader(page_stops=(2, 5, 7, 10)), rank=rank)
                for batch in DataLoader(dataset, batch_size=None, num_workers=2, prefetch_factor=1,
                                        multiprocessing_context="spawn"):
                    resumed.extend(batch.payload.column("id").to_pylist())
                    checkpoint = checkpoint.acknowledge(batch.cursor)
            self.assertEqual(sorted(first_pass + resumed), list(range(11)))
            self.assertEqual(sorted(set(first_pass) & set(resumed)), [])
            self.assertEqual(checkpoint.positions, tuple(spec.bounds(shard)[1] for shard in range(4)))

        dataset = TrainingIterableDataset(spec, initial, MemoryRangeReader())
        with self.assertRaisesRegex(ValueError, "worker count"):
            next(iter(dataset))


if __name__ == "__main__":
    unittest.main()
