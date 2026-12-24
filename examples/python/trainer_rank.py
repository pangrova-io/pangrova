"""Application-owned rank layout and restart state for the PyTorch example."""

import hashlib
import json
import os
import sqlite3
from contextlib import closing
from uuid import uuid4
from dataclasses import asdict, dataclass
from pathlib import Path

from pangrova.dataset import DatasetRangeRequest, MaterializedDatasetManifest
from pangrova.integrations import ApplicationCheckpoint, InputSelection, LocalCheckpointStore, ReadBudget


@dataclass(frozen=True)
class RankLayout:
    rank: int
    world_size: int
    slots: int  # process-local input iterators; num_workers=0 uses one

    def __post_init__(self):
        if (type(self.rank) is not int or type(self.world_size) is not int or type(self.slots) is not int
                or not 0 <= self.rank < self.world_size or self.slots < 1):
            raise ValueError("Invalid global rank, world size or number of local loader slots")

    @classmethod
    def for_inputs(cls, count, env=None):
        env = os.environ if env is None else env
        layout = cls.for_slots(1, env)
        if count <= 0 or count % layout.world_size:
            raise ValueError("One explicit global input per rank/loader slot is required")
        return cls(layout.rank, layout.world_size, count // layout.world_size)

    @classmethod
    def for_slots(cls, slots, env=None):
        env = os.environ if env is None else env
        if ("RANK" in env) != ("WORLD_SIZE" in env):
            raise ValueError("Supply both torchrun RANK and WORLD_SIZE, or neither")
        return cls(int(env.get("RANK", 0)), int(env.get("WORLD_SIZE", 1)), slots)

    def global_slot(self, worker_id, worker_count):
        if (type(worker_id) is not int or type(worker_count) is not int
                or worker_count != self.slots or not 0 <= worker_id < self.slots):
            raise ValueError("Actual DataLoader workers differ from the fixed input assignment")
        return self.rank * self.slots + worker_id

    def input_shards(self, request, shard_count, *, worker_id=0, worker_count=1):
        """Assign immutable input shards to this worker without a global assignment list.

        Keep request + shard_count fixed across restarts, not the worker topology.
        The external application fences old workers before reassigning inputs and
        commits each shard's normal DatasetRangeCheckpoint alongside its own output.
        This is not the fixed-rank application checkpoint mode of the PyTorch CLI.
        """
        if not isinstance(request, DatasetRangeRequest) or type(shard_count) is not int or shard_count <= 0:
            raise ValueError("Choose an ordered range and a positive input shard count")
        slot = self.global_slot(worker_id, worker_count)
        active = min(shard_count, request.stop - request.start)
        for shard_id in range(slot, active, self.world_size * self.slots):
            yield shard_id, request.partition(shard_id, shard_count)


@dataclass(frozen=True)
class RankAssignment:
    """Only local inputs plus a reproducible identity; no per-cluster range table."""
    layout: RankLayout
    mode: str
    digest: str
    local: tuple

    @classmethod
    def whole_version(cls, layout, manifest, columns):
        columns = tuple(columns)
        if (not isinstance(manifest, MaterializedDatasetManifest) or not columns
                or any(c not in manifest.columns for c in columns) or len(set(columns)) != len(columns)):
            raise ValueError("An ordered materialized Dataset and its exact projection are required")
        # Include the original manifest and projection even on a rank with zero rows.
        identity = json.dumps([asdict(manifest), columns], sort_keys=True, separators=(",", ":")).encode()
        whole = DatasetRangeRequest(manifest, 0, manifest.row_count, columns) if manifest.row_count else None
        first = layout.global_slot(0, layout.slots)
        total = layout.world_size * layout.slots
        return cls(layout, "whole-ordinal-v1", hashlib.sha256(identity).hexdigest(), tuple(
            whole.partition(first + slot, total) if whole is not None else None for slot in range(layout.slots)))

    @classmethod
    def explicit(cls, layout, requests):
        if len(requests) != layout.world_size * layout.slots:
            raise ValueError("Wrong number of global Dataset inputs")
        if any(not isinstance(req, DatasetRangeRequest) for req in requests):
            raise ValueError("Explicit assignment requires original ordered Dataset ranges")
        if any(req.manifest != requests[0].manifest or req.columns != requests[0].columns for req in requests):
            raise ValueError("Explicit assignment requires one exact Dataset manifest and projection")
        ordered = sorted(requests, key=lambda req: req.start)
        if any(left.stop > right.start for left, right in zip(ordered, ordered[1:])):
            raise ValueError("Global Dataset ranges must be disjoint")
        bounds = json.dumps([asdict(requests[0].manifest), requests[0].columns,
                             [(req.start, req.stop) for req in requests]], sort_keys=True,
                            separators=(",", ":")).encode()
        offset = layout.global_slot(0, layout.slots)
        return cls(layout, "explicit-v1", hashlib.sha256(bounds).hexdigest(), tuple(requests[offset:offset + layout.slots]))


class RankCursors:
    """Fixed rank assignment with the SDK's one original application CAS.

    The immutable assignment marker contains no cursor or output state; the
    original LocalCheckpointStore owns all consumed progress and fencing.
    Resume requires the old consumer to stop or drain, and fences each local
    original shard before another consumer can acknowledge it. This example
    confirms delivery, not an optimizer or collective model update.
    """

    def __init__(self, layout, requests, checkpoint_dir=None, *, resume=False,
                 max_batch_bytes=16 * 1024 * 1024, timeout_seconds=180):
        assigned = requests if isinstance(requests, RankAssignment) else RankAssignment.explicit(layout, requests)
        if assigned.layout != layout or len(assigned.local) != layout.slots:
            raise ValueError("Wrong rank assignment")
        if type(max_batch_bytes) is not int or not 0 < max_batch_bytes <= 1 << 30:
            raise ValueError("A positive bounded batch byte limit is required")
        self.layout = layout
        self.identity = {"format": 3, "rank": layout.rank, "world_size": layout.world_size,
                         "slots": layout.slots, "assignment_mode": assigned.mode, "assignment_sha256": assigned.digest}
        self.shards = tuple(self._shard(req, max_batch_bytes, timeout_seconds) if req is not None else None
                            for req in assigned.local)
        owner = f"rank-{layout.rank}-{uuid4().hex}"
        self.checkpoints = [ApplicationCheckpoint.begin(shard, owner) if shard is not None else None
                            for shard in self.shards]
        self.path = None if checkpoint_dir is None else Path(checkpoint_dir).absolute() / f"rank-{layout.rank}.sqlite3"
        self.store = None
        if resume and self.path is None:
            raise ValueError("Cannot resume without an application checkpoint directory")
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Reject obsolete JSON progress instead of silently importing or
        # accidentally beginning another run beside an old checkpoint.
        obsolete = self.path.with_suffix(".json")
        if obsolete.exists() or obsolete.is_symlink():
            raise ValueError("Obsolete rank JSON checkpoint is not supported; reconcile it independently")
        if resume:
            if not self.path.is_file():
                raise FileNotFoundError(self.path)
            self._require_assignment()
            self.store = LocalCheckpointStore(self.path)
            prior = []
            for expected, shard in zip(self.checkpoints, self.shards, strict=True):
                current = self.store.read(expected) if expected is not None else None
                if current is not None:
                    current.require_shard(shard)
                prior.append(current)
            # No partially initialized rank was accepted by _require_assignment.
            # Every advancement remains a single original per-shard CAS.
            self.checkpoints = [self.store.handoff(value, owner) if value is not None else None
                                for value in prior]
        else:
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
            self.store = LocalCheckpointStore(self.path)
            for checkpoint in self.checkpoints:
                if checkpoint is not None:
                    self.store.enroll(checkpoint)
            # Publish readiness only after every original shard is enrolled.
            # An interrupted initialization has no valid marker and cannot
            # resume or silently create unknown progress.
            with closing(sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True)) as con, con:
                con.execute("BEGIN IMMEDIATE")
                con.execute("""CREATE TABLE application_rank_assignment (
                            only_row INTEGER PRIMARY KEY CHECK(only_row=1), identity TEXT NOT NULL)""")
                con.execute("INSERT INTO application_rank_assignment VALUES (1, ?)", (self._identity_wire(),))
            self._require_assignment()

    @staticmethod
    def _shard(request, max_batch_bytes, timeout):
        # Each application-assigned nonempty range is one canonical logical
        # selection. This preserves arbitrary explicit ranges and the pure
        # whole-version assignment even when ranks greatly exceed row count.
        rows = request.stop - request.start
        # Worst-case one legal batch/page per row; never remove the original
        # SDK's separately enforced per-message row/byte limits.
        budget = ReadBudget(rows, min((1 << 63) - 1, rows * max_batch_bytes), rows, 1, timeout)
        return InputSelection(request.manifest, "MATERIALIZED", request.columns, budget,
                              request.start, request.stop).shard(0, 1)

    def _identity_wire(self):
        return json.dumps(self.identity, sort_keys=True, separators=(",", ":"))

    def _require_assignment(self):
        expected_keys = {(value.selection_digest, value.shard_id, value.epoch) for value in self.checkpoints
                         if value is not None}
        try:
            with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)) as con:
                con.execute("BEGIN")
                owner = con.execute("""SELECT type FROM main.sqlite_schema
                                    WHERE name='application_rank_assignment'""").fetchone()
                columns = tuple((row[1], row[2].upper(), row[3], row[4], row[5])
                                for row in con.execute("PRAGMA main.table_info(application_rank_assignment)"))
                if owner != ("table",) or columns != (("only_row", "INTEGER", 0, None, 1),
                                                       ("identity", "TEXT", 1, None, 0)):
                    raise ValueError("Checkpoint layout requires its one immutable assignment table")
                marker = con.execute("SELECT only_row, identity FROM main.application_rank_assignment").fetchall()
                rows = con.execute("""SELECT selection, shard, epoch, pending_stage_output
                                   FROM pangrova_application_checkpoint""").fetchall()
        except sqlite3.DatabaseError as error:
            raise ValueError("Checkpoint layout is incomplete or differs from the exact rank assignment") from error
        if (marker != [(1, self._identity_wire())]
                or len(rows) != len(expected_keys)
                or {(row[0], row[1], row[2]) for row in rows} != expected_keys
                or any(row[3] is not None for row in rows)):
            raise ValueError("Checkpoint layout differs from the rank's fixed assignment")

    @property
    def cursors(self):
        # Expose original checkpoint cursors to the reader; no duplicated
        # mutable progress or persistence is maintained.
        return [value.cursor if value is not None else None for value in self.checkpoints]

    def consumed(self, local_slot, start, stop):
        if type(local_slot) is not int or not 0 <= local_slot < self.layout.slots:
            raise ValueError("Unknown consumer slot for this rank")
        current = self.checkpoints[local_slot]
        if current is None:
            raise ValueError("Idle slots do not consume data")
        candidate = current.next(current.cursor.advance(start, stop))
        if self.store is not None:
            candidate = self.store.acknowledge(current, candidate, lambda con, key: None)
        self.checkpoints[local_slot] = candidate
