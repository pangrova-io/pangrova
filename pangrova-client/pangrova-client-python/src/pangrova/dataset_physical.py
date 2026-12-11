"""Public bounded stable physical Dataset supply after explicit server qualification.

No training scheduler or model-specific sampling is introduced. Applications own member assignment,
their Arrow payload transaction, and checkpoint persistence; every page is separately admitted.
"""
from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING

from .dataset import SnapshotDatasetManifest
from ._dataset_locator import (
    LocatorCheckpoint as PhysicalDatasetCheckpoint,
    LocatorMetadataCursor as PhysicalDatasetMetadataCursor,
    LocatorMemberPage as PhysicalDatasetMemberPage,
    _public_path,
    iter_physical_member_pages,
    consume_physical_member,
)

if TYPE_CHECKING:
    from pyarrow import RecordBatch, Schema
    from .client import Client


def iter_physical_dataset_members(
    client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
    after: PhysicalDatasetMetadataCursor | None = None, *, limit: int = 256,
) -> Iterator[PhysicalDatasetMemberPage]:
    """Discover independent immutable member assignments, one bounded metadata page at a time."""
    if after is not None and not isinstance(after, PhysicalDatasetMetadataCursor):
        raise ValueError("Expected a physical Dataset metadata cursor")
    _public_path(manifest, None if after is None else after.plan_sha256)
    return iter_physical_member_pages(client_factory, manifest, after, limit=limit, public=True)


def consume_physical_dataset_member(
    client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
    start: PhysicalDatasetCheckpoint, schema: Schema, *, max_rows: int, max_bytes: int, max_pages: int,
    commit: Callable[[PhysicalDatasetCheckpoint, tuple[RecordBatch, ...], PhysicalDatasetCheckpoint], None],
) -> PhysicalDatasetCheckpoint:
    """Commit only whole verified Flight pages and the application's own durable checkpoint."""
    if not isinstance(start, PhysicalDatasetCheckpoint):
        raise ValueError("Expected an application-confirmed physical Dataset checkpoint")
    _public_path(manifest, start.plan_sha256)
    if type(max_rows) is not int or not 0 < max_rows <= manifest.physical_read.max_page_rows:
        raise ValueError("Physical Dataset page exceeds its qualified budget")
    return consume_physical_member(client_factory, manifest, start, schema, max_rows=max_rows,
                                   max_bytes=max_bytes, max_pages=max_pages, commit=commit, public=True)
