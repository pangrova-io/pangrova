"""Framework-neutral composition of the existing published Dataset contracts.

No transport, read grant, physical storage credentials or new wire protocol.
This module is shared by external adapters; identities are not authorizations.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256
import json
import math
from typing import Literal

from ..dataset import DatasetRangeRequest, MaterializedDatasetManifest, SnapshotDatasetManifest

ReadMode = Literal["SNAPSHOT", "MATERIALIZED", "PHYSICAL"]
_MAX_SHARDS = 4096


def _bounded_int(value: int, label: str, upper: int = (1 << 63) - 1) -> None:
    if type(value) is not int or not 1 <= value <= upper:
        raise ValueError(f"{label} must be a positive bounded integer")


def _identity(domain: str, *parts) -> str:
    payload = json.dumps([domain, *parts], ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return sha256(payload.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class ReadBudget:
    """Per-task hard caller budgets; not a replacement for original server admission."""
    max_rows: int
    max_bytes: int
    max_pages: int
    max_concurrency: int
    timeout_seconds: float

    def __post_init__(self):
        for name in ("max_rows", "max_bytes", "max_pages"):
            _bounded_int(getattr(self, name), name)
        _bounded_int(self.max_concurrency, "max_concurrency", _MAX_SHARDS)
        if (type(self.timeout_seconds) not in (int, float)
                or not math.isfinite(self.timeout_seconds) or self.timeout_seconds <= 0):
            raise ValueError("timeout_seconds must be finite and positive")


@dataclass(frozen=True, slots=True)
class InputSelection:
    """Exact original manifest, an explicit mode, and a caller-owned logical range.

    SNAPSHOT cannot manufacture ordinals. PHYSICAL requires the server's published
    plan digest; its member locators are discovered through the existing public
    physical-member API, never derived from object paths.
    """
    manifest: SnapshotDatasetManifest | MaterializedDatasetManifest
    mode: ReadMode
    projection: tuple[str, ...]
    budget: ReadBudget
    start: int | None = None
    stop: int | None = None
    selection_digest: str = field(init=False)

    def __post_init__(self):
        m = self.manifest
        if not isinstance(self.budget, ReadBudget):
            raise ValueError("An explicit read budget is required")
        if (type(self.projection) is not tuple or not self.projection
                or any(type(column) is not str for column in self.projection)
                or len(set(self.projection)) != len(self.projection)):
            raise ValueError("Projection must be a unique, nonempty tuple")
        if not isinstance(m, (SnapshotDatasetManifest, MaterializedDatasetManifest)):
            raise ValueError("Published Dataset manifest required")
        if not set(self.projection).issubset(m.columns):
            raise ValueError("Projection differs from the immutable manifest")
        if self.mode == "MATERIALIZED":
            if not isinstance(m, MaterializedDatasetManifest):
                raise ValueError("Materialized mode requires the original ordered manifest")
            if (type(self.start) is not int or type(self.stop) is not int
                    or not 0 <= self.start <= self.stop <= m.row_count < (1 << 63)):
                raise ValueError("Invalid materialized ordinal interval")
            if self.start == self.stop and m.row_count != 0:
                raise ValueError("An explicit materialized selection cannot be empty")
        elif self.mode in ("SNAPSHOT", "PHYSICAL"):
            if not isinstance(m, SnapshotDatasetManifest) or self.start is not None or self.stop is not None:
                raise ValueError("Snapshot or physical mode cannot carry materialized ordinals")
            if self.projection != m.columns:
                # Original snapshot/read locator contract exposes the full declared projection.
                raise ValueError("Only the original snapshot projection is supported")
            if self.mode == "PHYSICAL" and (m.physical_read is None or m.physical_read.plan_sha256 is None):
                raise ValueError("Physical mode requires the published qualified plan")
        else:
            raise ValueError("Unsupported Dataset read mode")
        plan = m.physical_read.plan_sha256 if self.mode == "PHYSICAL" else None
        order = m.order_version if self.mode == "MATERIALIZED" else None
        sources = [(s.source_id, s.format, s.snapshot) for s in m.source_versions]
        object.__setattr__(self, "selection_digest", _identity(
            "pangrova.input-selection.v1", m.catalog, m.schema, m.name, m.version,
            m.manifest_sha256, m.schema_sha256, sources, self.mode, self.projection,
            order, plan, self.start, self.stop))

    def shard(self, index: int, count: int) -> InputShard | None:
        """Fixed logical partition count independent of executor/rank identities."""
        _bounded_int(count, "shard count", _MAX_SHARDS)
        if type(index) is not int or not 0 <= index < count:
            raise ValueError("Invalid shard index")
        if self.mode == "PHYSICAL":
            raise ValueError("Physical shards must come from the original locator discovery")
        if self.mode == "SNAPSHOT":
            if count != 1:
                raise ValueError("Snapshot mode has no published independent ordinal partitions")
            return InputShard(self, index, count, None)
        if self.start == self.stop:
            return None
        request = DatasetRangeRequest(self.manifest, self.start, self.stop, self.projection)
        part = request.partition(index, count)
        return InputShard(self, index, count, part) if part is not None else None


@dataclass(frozen=True, slots=True)
class InputShard:
    """A deterministic derived assignment; does not carry a read ticket or client."""
    selection: InputSelection
    index: int
    count: int
    request: DatasetRangeRequest | None
    shard_id: str = field(init=False)

    def __post_init__(self):
        s = self.selection
        _bounded_int(self.count, "shard count", _MAX_SHARDS)
        if type(self.index) is not int or not 0 <= self.index < self.count:
            raise ValueError("Invalid shard index")
        if s.mode == "MATERIALIZED":
            if s.start == s.stop:
                raise ValueError("Empty ranges have no read tasks")
            expected = DatasetRangeRequest(s.manifest, s.start, s.stop, s.projection).partition(self.index, self.count)
            if expected is None or self.request != expected:
                raise ValueError("Shard differs from the exact original selection")
        elif s.mode != "SNAPSHOT" or self.index != 0 or self.count != 1 or self.request is not None:
            raise ValueError("Invalid nonordinal shard")
        object.__setattr__(self, "shard_id", _identity("pangrova.input-shard.v1", s.selection_digest,
                                                      self.index, self.count))

    @property
    def original(self):
        return self.request if self.request is not None else self.selection.manifest


@dataclass(frozen=True, slots=True)
class WorkerClientFactory:
    """Serializable name of a worker-local, no-argument Client constructor.

    No callable closure, password, token, live stream or session is carried in
    the task. The application installs this trusted factory on every worker;
    it obtains credentials locally at each call. Not a remotely supplied name.
    """
    module: str
    function: str

    def __post_init__(self):
        if (type(self.module) is not str or type(self.function) is not str
                or not all(part.isidentifier() for part in self.module.split("."))
                or not self.function.isidentifier() or self.module == "__main__"):
            raise ValueError("An importable named worker-local client factory is required")

    def __call__(self):
        from importlib import import_module
        from ..client import Client
        constructor = getattr(import_module(self.module), self.function)
        client = constructor()
        if not isinstance(client, Client):
            raise TypeError("Worker factory must return a Pangrova Client")
        return client


@dataclass(frozen=True, slots=True)
class PhysicalInputShard:
    """One original qualified locator member, never mapped to a row interval."""
    selection: InputSelection
    start: object
    shard_id: str = field(init=False)

    def __post_init__(self):
        from ..dataset_physical import PhysicalDatasetCheckpoint
        if (self.selection.mode != "PHYSICAL" or not isinstance(self.start, PhysicalDatasetCheckpoint)
                or self.start.plan_sha256 != self.selection.manifest.physical_read.plan_sha256
                or self.start.confirmed_position != -1 or self.start.exhausted):
            raise ValueError("Expected an original unconsumed qualified member")
        object.__setattr__(self, "shard_id", _identity("pangrova.physical-input-shard.v1",
                                                      self.selection.selection_digest, self.start.member_id))
