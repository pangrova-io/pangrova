"""Public bounded stable physical Dataset supply after explicit server qualification.

No training scheduler or model-specific sampling is introduced. Applications own member assignment,
their Arrow payload transaction, and checkpoint persistence; every page is separately admitted.
"""
from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Protocol

from .dataset import SnapshotDatasetManifest
from ._dataset_locator import (
    LocatorCheckpoint as PhysicalDatasetCheckpoint,
    LocatorMetadataCursor as PhysicalDatasetMetadataCursor,
    LocatorMemberPage as PhysicalDatasetMemberPage,
    LocatorPageCandidate as PhysicalDatasetPageCandidate,
    _public_path,
    iter_physical_member_pages,
    consume_physical_member,
    read_physical_page_to_draft,
)

if TYPE_CHECKING:
    from pyarrow import RecordBatch, Schema
    from .client import Client


class PhysicalDatasetPageDraft(Protocol):
    """Application-owned, uncommitted draft with synchronous bounded batch writes."""

    def schema(self, schema: Schema) -> None:
        ...

    def append(self, batch: RecordBatch) -> None:
        ...


def read_physical_dataset_page(
    client: Client, manifest: SnapshotDatasetManifest, start: PhysicalDatasetCheckpoint,
    schema: Schema, draft: PhysicalDatasetPageDraft, *, max_rows: int, max_bytes: int,
    timeout: float | None = None,
) -> PhysicalDatasetPageCandidate:
    """Stream one admitted physical page into a caller-owned draft, retaining no page-sized tuple.

    The draft may write Arrow IPC or any application-owned transaction. It is not published or
    closed by this function. A successful return proves exact Flight EOF, FINISHED and accepted
    read-close intent; atomically publish the draft and candidate checkpoint yourself. If any
    stage fails, discard the draft and resume from your previously committed checkpoint.
    The draft must synchronously consume each batch or own any additional buffering.
    """
    if not isinstance(start, PhysicalDatasetCheckpoint):
        raise ValueError("Expected an application-confirmed physical Dataset checkpoint")
    if not callable(getattr(draft, "schema", None)) or not callable(getattr(draft, "append", None)):
        raise ValueError("A caller-owned physical Dataset page draft is required")
    _public_path(manifest, start.plan_sha256)
    return read_physical_page_to_draft(
        client, manifest, start, schema, max_rows, max_bytes,
        declare_schema=draft.schema, append=draft.append, timeout=timeout)


def iter_physical_dataset_members(
    client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
    after: PhysicalDatasetMetadataCursor | None = None, *, limit: int = 256,
    timeout: float | None = None,
) -> Iterator[PhysicalDatasetMemberPage]:
    """Discover immutable member assignments under one optional elapsed-time budget."""
    if after is not None and not isinstance(after, PhysicalDatasetMetadataCursor):
        raise ValueError("Expected a physical Dataset metadata cursor")
    _public_path(manifest, None if after is None else after.plan_sha256)
    return iter_physical_member_pages(client_factory, manifest, after, limit=limit, public=True, timeout=timeout)


def consume_physical_dataset_member(
    client_factory: Callable[[], Client], manifest: SnapshotDatasetManifest,
    start: PhysicalDatasetCheckpoint, schema: Schema, *, max_rows: int, max_bytes: int, max_pages: int,
    commit: Callable[[PhysicalDatasetCheckpoint, tuple[RecordBatch, ...], PhysicalDatasetCheckpoint], None],
    timeout: float | None = None,
) -> PhysicalDatasetCheckpoint:
    """Commit whole verified pages under one optional elapsed-time read budget.

    A timeout blocks further reads, never undoes an application commit already
    acknowledged by the caller. Resume from the application's durable checkpoint.
    """
    if not isinstance(start, PhysicalDatasetCheckpoint):
        raise ValueError("Expected an application-confirmed physical Dataset checkpoint")
    _public_path(manifest, start.plan_sha256)
    if type(max_rows) is not int or not 0 < max_rows <= manifest.physical_read.max_page_rows:
        raise ValueError("Physical Dataset page exceeds its qualified budget")
    return consume_physical_member(client_factory, manifest, start, schema, max_rows=max_rows,
                                   max_bytes=max_bytes, max_pages=max_pages, commit=commit, public=True, timeout=timeout)
