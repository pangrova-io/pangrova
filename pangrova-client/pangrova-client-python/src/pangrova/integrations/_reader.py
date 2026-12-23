"""Bounded original REST/Flight adapter composition; no additional transport."""
from __future__ import annotations

from contextlib import closing, contextmanager

from ._input import InputSelection, InputShard, PhysicalInputShard, WorkerClientFactory
from ..dataset import DatasetRangeCheckpoint, DatasetReadError
from ..dataset_client import _dataset_deadline, _remaining_timeout, get_dataset_manifest, iter_dataset_batches
from .._dataset_locator import MAX_PAGE_BYTES
from ..dataset_physical import (PhysicalDatasetCheckpoint, consume_physical_dataset_member,
                                iter_physical_dataset_members)


class _ConsumptionBudget:
    def __init__(self, budget):
        self.rows = budget.max_rows
        self.bytes = budget.max_bytes

    def observe(self, batch):
        rows = batch.num_rows
        size = batch.get_total_buffer_size()
        if rows > self.rows or size > self.bytes:
            raise DatasetReadError("Dataset task row or Arrow byte budget exhausted")
        self.rows -= rows
        self.bytes -= size


def _require_factory(factory):
    if not isinstance(factory, WorkerClientFactory):
        raise ValueError("Use an explicit worker-local factory; do not serialize a client or credentials")


def _verify_publication(factory, selection, deadline):
    manifest = selection.manifest
    with factory() as client:
        published = get_dataset_manifest(client, manifest.catalog, manifest.schema, manifest.name,
                                         manifest.version, timeout=_remaining_timeout(deadline))
    if published != manifest:
        raise DatasetReadError("Task manifest differs from the exact original publication")
    _remaining_timeout(deadline)


@contextmanager
def open_shard_batches(factory: WorkerClientFactory, shard: InputShard, *, checkpoint: DatasetRangeCheckpoint | None = None):
    """Yield original verified batches; neither arrival nor EOF confirms application work.

    Each task opens one stream at a time; external framework owns inter-task
    concurrency. Byte accounting conservatively sums Arrow backing-buffer sizes,
    not merely encoded source bytes or row estimates. This bounds delivery,
    not the memory already owned by the underlying admitted Flight message.
    """
    _require_factory(factory)
    if not isinstance(shard, InputShard):
        raise ValueError("An exact logical shard is required")
    budget = shard.selection.budget
    original = shard.original
    if checkpoint is not None:
        if shard.request is None or not isinstance(checkpoint, DatasetRangeCheckpoint):
            raise ValueError("Only an original ordered shard can resume an ordinal checkpoint")
        original = checkpoint.remaining_request(shard.request)
        if original is None:
            yield iter(())
            return
    if shard.request is not None and original.stop - original.start > budget.max_rows:
        raise DatasetReadError("Dataset shard exceeds task row budget")
    remaining = _ConsumptionBudget(budget)
    deadline = _dataset_deadline(budget.timeout_seconds)
    _verify_publication(factory, shard.selection, deadline)
    with iter_dataset_batches(factory, original, timeout=_remaining_timeout(deadline),
                              max_pages=budget.max_pages) as source:
        def bounded():
            for start, stop, batch in source:
                try:
                    remaining.observe(batch)
                    yield start, stop, batch
                finally:
                    del batch
        with closing(bounded()) as batches:
            yield batches


def discover_physical_shards(factory: WorkerClientFactory, selection: InputSelection, after=None, *, limit=256):
    """Lazily yield original immutable member page and its stable task identities.

    The external dispatcher persists original metadata cursor separately from
    consumed row state. This method never scans the inventory on every worker.
    """
    _require_factory(factory)
    if selection.mode != "PHYSICAL":
        raise ValueError("Qualified physical mode is required")
    deadline = _dataset_deadline(selection.budget.timeout_seconds)
    _verify_publication(factory, selection, deadline)
    with closing(iter_physical_dataset_members(factory, selection.manifest, after, limit=limit,
                                               timeout=_remaining_timeout(deadline))) as pages:
        for index, page in enumerate(pages, 1):
            yield page.next, tuple(PhysicalInputShard(selection, checkpoint) for checkpoint in page.starts)
            if page.next is None or index == selection.budget.max_pages:
                return


def consume_physical_shard(factory: WorkerClientFactory, shard: PhysicalInputShard,
                           checkpoint: PhysicalDatasetCheckpoint, schema, commit):
    """Delegate exact original verified page commits, with a cumulative caller budget.

    Only the application-owned commit callback may atomically publish output and
    checkpoint. A budget rejection leaves the caller's durable checkpoint intact.
    """
    _require_factory(factory)
    if (not isinstance(shard, PhysicalInputShard) or not isinstance(checkpoint, PhysicalDatasetCheckpoint)
            or checkpoint.plan_sha256 != shard.start.plan_sha256 or checkpoint.member_id != shard.start.member_id):
        raise ValueError("Checkpoint differs from the exact physical shard")
    budget = shard.selection.budget
    remaining = _ConsumptionBudget(budget)

    def guarded_commit(previous, batches, candidate):
        for batch in batches:
            remaining.observe(batch)
        commit(previous, batches, candidate)

    # Each admitted page is bounded by the remaining budget; never overfetch a
    # known exhausted budget. The next task resumes the caller's committed cursor.
    deadline = _dataset_deadline(budget.timeout_seconds)
    if checkpoint.exhausted:
        return checkpoint
    _verify_publication(factory, shard.selection, deadline)
    for _ in range(budget.max_pages):
        if checkpoint.exhausted or not remaining.rows or not remaining.bytes:
            break
        checkpoint = consume_physical_dataset_member(
            factory, shard.selection.manifest, checkpoint, schema,
            max_rows=min(remaining.rows, shard.selection.manifest.physical_read.max_page_rows),
            max_bytes=min(remaining.bytes, MAX_PAGE_BYTES), max_pages=1, commit=guarded_commit,
            timeout=_remaining_timeout(deadline))
    return checkpoint


@contextmanager
def open_physical_shard_pages(factory: WorkerClientFactory, shard: PhysicalInputShard,
                              checkpoint: PhysicalDatasetCheckpoint, schema):
    """Yield one fully verified original page, as an uncommitted read-only draft.

    Each yield is (previous, batches, candidate). The candidate is not an
    application acknowledgment. Discard drafts on failure and restore only
    the application's durable cursor. This keeps the original page bound.
    """
    from ..dataset_physical import read_physical_dataset_page
    _require_factory(factory)
    if (not isinstance(shard, PhysicalInputShard) or not isinstance(checkpoint, PhysicalDatasetCheckpoint)
            or checkpoint.plan_sha256 != shard.start.plan_sha256 or checkpoint.member_id != shard.start.member_id):
        raise ValueError("Checkpoint differs from the exact physical shard")
    budget = shard.selection.budget
    remaining = _ConsumptionBudget(budget)
    deadline = _dataset_deadline(budget.timeout_seconds)

    class Draft:
        def __init__(self):
            self.batches = []

        def schema(self, actual):
            if not actual.equals(schema, check_metadata=True):
                raise DatasetReadError("Original physical page schema changed")

        def append(self, batch):
            self.batches.append(batch)

    def pages():
        previous = checkpoint
        if previous.exhausted:
            return
        _verify_publication(factory, shard.selection, deadline)
        for _ in range(budget.max_pages):
            if previous.exhausted or not remaining.rows or not remaining.bytes:
                return
            draft = Draft()
            with factory() as client:
                result = read_physical_dataset_page(
                    client, shard.selection.manifest, previous, schema, draft,
                    max_rows=min(remaining.rows, shard.selection.manifest.physical_read.max_page_rows),
                    max_bytes=min(remaining.bytes, MAX_PAGE_BYTES), timeout=_remaining_timeout(deadline))
            for batch in draft.batches:
                remaining.observe(batch)
            candidate = result.checkpoint
            try:
                yield previous, tuple(draft.batches), candidate
            finally:
                draft.batches.clear()
            previous = candidate

    with closing(pages()) as stream:
        yield stream

@contextmanager
def open_complete_physical_shard_batches(factory: WorkerClientFactory, shard: PhysicalInputShard, schema):
    """Read a complete qualified member as a replayable framework task.

    This is deliberately not an application acknowledgment. Each attempt
    starts at the original member checkpoint. Closing early releases the
    read; consuming to EOF requires exact exhausted original continuation.
    """
    with open_physical_shard_pages(factory, shard, shard.start, schema) as pages:
        def batches():
            previous = shard.start
            for start, page, candidate in pages:
                if (start != previous or candidate.plan_sha256 != start.plan_sha256
                        or candidate.member_id != start.member_id or start.exhausted
                        or candidate.confirmed_position < start.confirmed_position
                        or (not candidate.exhausted and candidate.confirmed_position == start.confirmed_position)):
                    raise DatasetReadError("Physical page differs from exact member continuation")
                for batch in page:
                    yield None, None, batch
                previous = candidate
            if not previous.exhausted:
                raise DatasetReadError("Physical member did not exhaust within its read budget")
        with closing(batches()) as stream:
            yield stream
