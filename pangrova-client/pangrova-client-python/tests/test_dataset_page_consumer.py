"""Framework-neutral partition planning and paged consumption with real Flight."""
import json
from contextlib import contextmanager
from dataclasses import replace
from threading import Thread
import unittest

from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest
from pangrova.dataset_client import (
    get_materialized_dataset_manifest,
    iter_dataset_pages,
    open_dataset_range,
)
from test_dataset_client import FixtureFlight, FixtureRest


class DatasetPageConsumerTest(unittest.TestCase):
    def setUp(self):
        self.flight = FixtureFlight()
        serving = Thread(target=self.flight.serve)
        serving.start()
        self.addCleanup(serving.join)
        self.addCleanup(self.flight.shutdown)
        self.rest = FixtureRest(self.flight)
        self.addCleanup(self.rest.close)
        self.flight.rows = list(range(12))
        self.rest.manifest["splitRowCounts"] = {"all": 12}
        self.rest.segments = [(0, 3, 32 * 1024 * 1024 + 1),
                              (3, 6, 32 * 1024 * 1024 + 1),
                              (6, 12, 32 * 1024 * 1024 + 1)]
        with self.rest.client() as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        self.original = DatasetRangeRequest(manifest, 1, 11, ("id",))

    def test_logical_partitions_are_disjoint_complete_and_stable(self):
        request = self.original
        for count in (1, 2, 3, 4, 5, 10, 11, 100):
            partitions = [request.partition(index, count) for index in range(count)]
            nonempty = [part for part in partitions if part is not None]
            rows = [i for part in nonempty for i in range(part.start, part.stop)]
            self.assertEqual(list(range(1, 11)), rows)
            for part in nonempty:
                self.assertEqual(request.manifest, part.manifest)
                self.assertEqual(request.columns, part.columns)
            widths = [p.stop - p.start if p is not None else 0 for p in partitions]
            self.assertLessEqual(max(widths) - min(widths), 1)
        # No enumeration of other partitions is necessary at large cardinality.
        huge = replace(request, manifest=replace(request.manifest, row_count=10**15), stop=10**15)
        tail = huge.partition(10**12 - 1, 10**12)
        self.assertEqual(huge.stop, tail.stop)
        self.assertEqual(tail, huge.partition(10**12 - 1, 10**12))

    def test_partition_argument_errors(self):
        for index, count in ((-1, 1), (1, 1), (0, 0), (False, 1), (0, 1.5)):
            with self.subTest(index=index, count=count):
                with self.assertRaises(ValueError):
                    self.original.partition(index, count)

    def test_lazy_planning_does_not_acknowledge_unconsumed_page(self):
        active_clients = 0
        created_clients = 0

        @contextmanager
        def connect():
            nonlocal active_clients, created_clients
            active_clients += 1
            created_clients += 1
            try:
                with self.rest.client() as client:
                    yield client
            finally:
                active_clients -= 1

        def observe(page, checkpoint):
            nonlocal observed
            with connect() as client, open_dataset_range(client, page.request) as session:
                position = page.request.start
                for batch in session.batches:
                    observed.extend(batch.column("id").to_pylist())
                    checkpoint = checkpoint.advance(position, position + batch.num_rows)
                    position = checkpoint.next_position
                self.assertEqual(page.request.stop, position)
            return checkpoint

        observed = []
        checkpoint = DatasetRangeCheckpoint.begin(self.original)
        plan = iter_dataset_pages(connect, self.original)
        self.assertEqual(0, created_clients)
        first = next(plan)
        self.assertEqual((1, 3), (first.request.start, first.request.stop))
        self.assertEqual(1, first.object_count)
        self.assertEqual(0, active_clients)
        self.assertEqual(0, self.flight.calls)
        planned_but_unused = next(plan)
        self.assertEqual((3, 6), (planned_but_unused.request.start, planned_but_unused.request.stop))
        self.assertEqual(2, created_clients)
        self.assertEqual(0, active_clients)
        self.assertEqual(0, self.flight.calls)
        plan.close()

        checkpoint = observe(first, checkpoint)
        checkpoint = DatasetRangeCheckpoint.from_dict(json.loads(json.dumps(checkpoint.to_dict())))
        remaining = checkpoint.remaining_request(self.original)
        for page in iter_dataset_pages(connect, remaining):
            checkpoint = observe(page, checkpoint)

        self.assertEqual(list(range(1, 11)), observed)
        self.assertEqual(3, self.flight.calls)
        self.assertEqual(0, active_clients)
        self.assertTrue(checkpoint.complete)
        self.assertIsNone(checkpoint.remaining_request(self.original))
