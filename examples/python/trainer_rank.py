"""Application-owned rank layout and restart state for the PyTorch example."""

import hashlib
import json
import os
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path

from pangrova.dataset import DatasetRangeCheckpoint, DatasetRangeRequest, MaterializedDatasetManifest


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
        This is not the fixed-rank checkpoint file mode of the PyTorch CLI.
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
        ordered = sorted(requests, key=lambda req: req.start)
        if any(left.stop > right.start for left, right in zip(ordered, ordered[1:])):
            raise ValueError("Global Dataset ranges must be disjoint")
        bounds = json.dumps([(req.start, req.stop) for req in requests], separators=(",", ":")).encode()
        offset = layout.global_slot(0, layout.slots)
        return cls(layout, "explicit-v1", hashlib.sha256(bounds).hexdigest(), tuple(requests[offset:offset + layout.slots]))


class RankCursors:
    """Only the rank's consumer advances these, never DataLoader prefetch."""

    def __init__(self, layout, requests, checkpoint_dir=None, *, resume=False):
        assigned = requests if isinstance(requests, RankAssignment) else RankAssignment.explicit(layout, requests)
        if assigned.layout != layout or len(assigned.local) != layout.slots:
            raise ValueError("Wrong rank assignment")
        self.layout = layout
        self.identity = {"format": 2, "rank": layout.rank, "world_size": layout.world_size,
                         "slots": layout.slots, "assignment_mode": assigned.mode, "assignment_sha256": assigned.digest}
        local = assigned.local
        self.cursors = [DatasetRangeCheckpoint.begin(req) if req is not None else None for req in local]
        self.path = None if checkpoint_dir is None else Path(checkpoint_dir) / f"rank-{layout.rank}.json"
        if resume and self.path is None:
            raise ValueError("Cannot resume without an application checkpoint directory")
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if not resume:
                self._persist(self.cursors, initial=True)
                return
            payload = json.loads(self.path.read_text(encoding="utf-8"))
            if (not isinstance(payload, dict) or payload.get("identity") != self.identity
                    or not isinstance(payload.get("cursors"), list) or len(payload["cursors"]) != layout.slots):
                raise ValueError("Checkpoint layout differs from the rank's fixed assignment")
            restored = [DatasetRangeCheckpoint.from_dict(raw) if raw is not None else None for raw in payload["cursors"]]
            for checkpoint, request in zip(restored, local):
                if (checkpoint is None) != (request is None):
                    raise ValueError("Checkpoint differs from the current active/idle slot assignment")
                if checkpoint is not None:
                    checkpoint.remaining_request(request)  # validates exact manifest, columns and logical bounds
            self.cursors = restored

    def _persist(self, cursors, *, initial=False):
        payload = {"identity": self.identity, "cursors": [cursor.to_dict() if cursor is not None else None for cursor in cursors]}
        # One active writer per rank on a POSIX filesystem. Publish only a complete file.
        fd, filename = tempfile.mkstemp(dir=self.path.parent, prefix=f".{self.path.name}.")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as out:
                json.dump(payload, out, separators=(",", ":"))
                out.flush()
                os.fsync(out.fileno())
            if initial:
                os.link(filename, self.path)  # a fresh start must not overwrite a previous run
            else:
                os.replace(filename, self.path)
            directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            Path(filename).unlink(missing_ok=True)

    def consumed(self, local_slot, start, stop):
        if type(local_slot) is not int or not 0 <= local_slot < self.layout.slots:
            raise ValueError("Unknown consumer slot for this rank")
        if self.cursors[local_slot] is None:
            raise ValueError("Idle slots do not consume data")
        updated = self.cursors.copy()
        updated[local_slot] = updated[local_slot].advance(start, stop)
        if self.path is not None:
            self._persist(updated)
        self.cursors = updated
