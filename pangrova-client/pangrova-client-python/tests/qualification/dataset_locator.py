"""Test-only ordered-physical-page qualification; not a public Dataset SDK capability."""

from __future__ import annotations

from dataclasses import dataclass
from re import fullmatch
from typing import TYPE_CHECKING

from pangrova.dataset import DatasetReadError

if TYPE_CHECKING:
    from pyarrow import RecordBatch, Schema
    from pangrova.client import QueryBatchStream

POSITION = "$pangrova$row_position"
MAX_PAGE_ROWS = 4096
MAX_PAGE_BYTES = 64 * 1024 * 1024
_MAX_I64 = (1 << 63) - 1
_CHECKPOINT_PREFIX = "physical-locator-checkpoint-v1:"
_CHECKPOINT_TOKEN = _CHECKPOINT_PREFIX + r"([0-9a-f]{64}):([0-9a-f]{64}):(-1|0|[1-9][0-9]{0,18}):([01])"


@dataclass(frozen=True, slots=True)
class LocatorCheckpoint:
    """Application-confirmed progress for one exact plan member; not an authorization or read ticket."""

    plan_sha256: str
    member_id: str
    confirmed_position: int = -1
    exhausted: bool = False

    def __post_init__(self) -> None:
        if any(type(value) is not str or fullmatch(r"[0-9a-f]{64}", value) is None
               for value in (self.plan_sha256, self.member_id)):
            raise ValueError("Locator checkpoint must bind exact plan and member digests")
        if type(self.confirmed_position) is not int or not -1 <= self.confirmed_position <= _MAX_I64:
            raise ValueError("Invalid exclusive physical locator")
        if type(self.exhausted) is not bool:
            raise ValueError("Invalid physical member exhaustion marker")

    def to_token(self) -> str:
        """Canonical opaque token shared with the Coordinator; no credential or query receipt."""
        return (f"{_CHECKPOINT_PREFIX}{self.plan_sha256}:{self.member_id}:"
                f"{self.confirmed_position}:{int(self.exhausted)}")

    @classmethod
    def from_token(cls, token: str) -> LocatorCheckpoint:
        match = fullmatch(_CHECKPOINT_TOKEN, token) if type(token) is str else None
        if match is None:
            raise ValueError("Invalid physical Dataset checkpoint token")
        plan, member, position, exhausted = match.groups()
        return cls(plan, member, int(position), exhausted == "1")


@dataclass(frozen=True, slots=True)
class VerifiedLocatorPage:
    """The application must commit its work before persisting the returned candidate checkpoint."""

    batches: tuple[RecordBatch, ...]
    candidate: LocatorCheckpoint

    @property
    def exhausted(self) -> bool:
        return self.candidate.exhausted


def verify_locator_page(
    stream: QueryBatchStream, checkpoint: LocatorCheckpoint,
    expected_schema: Schema, max_rows: int, max_bytes: int,
) -> VerifiedLocatorPage:
    """Verify and retain only one bounded page; reject partial, failed and reordered results.

    This requires the server-authored Fetch(Sort(locator ASC)) plan, one exact admitted member, and
    a QueryBatchStream whose endpoint is already bound to that execution's exact source revision.
    It must never be applied to arbitrary SQL or inferred from an unnamed dense row offset.
    """
    # The caller should not open an already exhausted member. Every validation
    # failure nevertheless closes a stream already handed to this owned reader.
    with stream:
        if checkpoint.exhausted:
            raise DatasetReadError("Physical Dataset checkpoint member is exhausted")
        if type(max_rows) is not int or not 0 < max_rows <= MAX_PAGE_ROWS:
            raise ValueError("Locator page row bound exceeds the qualified maximum")
        if type(max_bytes) is not int or not 0 < max_bytes <= MAX_PAGE_BYTES:
            raise ValueError("Locator page byte bound exceeds the qualified maximum")

        import pyarrow as pa

        if POSITION in expected_schema.names or not expected_schema.names:
            raise ValueError("Locator is internal and cannot be part of the application projection")
        wire_schema = pa.schema([pa.field(POSITION, pa.int64(), nullable=False), *expected_schema],
                                metadata=expected_schema.metadata)
        rows = 0
        bytes_seen = 0
        previous = checkpoint.confirmed_position
        batches: list[RecordBatch] = []
        # QueryBatchStream already bounds each Flight message and confirms successful terminal EOF.
        if stream.schema is None or not stream.schema.equals(wire_schema, check_metadata=True):
            raise DatasetReadError("Locator stream differs from its admitted schema")
        for batch in stream:
            if not batch.schema.equals(wire_schema, check_metadata=True) or batch.num_rows <= 0:
                raise DatasetReadError("Locator batch does not match its exact nonempty schema")
            rows += batch.num_rows
            bytes_seen += batch.get_total_buffer_size()
            if rows > max_rows or bytes_seen > max_bytes:
                raise DatasetReadError("Locator page exceeds its bounded row or byte budget")
            for position in batch.column(0).to_pylist():
                if type(position) is not int or position < 0 or position <= previous:
                    raise DatasetReadError("Locator sequence is null, duplicated or not strictly advancing")
                previous = position
            # Strip locator before external application processing. No row is delivered before whole-page validation.
            batches.append(batch.select(range(1, batch.num_columns)))
        terminal = stream.terminal_status
        if terminal is None or terminal.state != "FINISHED":
            raise DatasetReadError("Locator page lacks confirmed successful terminal EOF")
    # A full page may still have a successor. Only a short (possibly empty) successful page proves exhaustion.
    candidate = LocatorCheckpoint(checkpoint.plan_sha256, checkpoint.member_id, previous, rows < max_rows)
    return VerifiedLocatorPage(tuple(batches), candidate)
