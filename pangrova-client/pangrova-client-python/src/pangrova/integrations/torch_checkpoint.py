"""Application-owned bounded CPU PyTorch checkpoint artifacts.

This adapter does not commit a training cursor. It constructs exact immutable
payloads and uses the existing application CAS contract in a local reference.
Distributed training must publish all model/optimizer/rank RNG artifacts and
all applicable logical shard positions in one application-owned authority.
Never treat one rank's checkpoint as a global DDP commit.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
import os
import sqlite3
from contextlib import closing

import torch

from ._checkpoint import ApplicationCheckpoint, LocalCheckpointStore
from ..dataset import DatasetReadError

_STATE_TABLE = "application_torch_cpu_state"


def _require_state_schema(con):
    """Own one exact main table; never adopt a shadowed view, trigger or old schema."""
    columns = tuple((row[1], row[2].upper(), row[3], row[4], row[5])
                    for row in con.execute(f"PRAGMA main.table_info({_STATE_TABLE})"))
    current = (("output_key", "TEXT", 1, None, 1), ("state", "BLOB", 1, None, 0),
               ("rng", "BLOB", 1, None, 0))
    if columns != current:
        raise DatasetReadError("Unexpected application Torch state table schema")
    owner = con.execute("""SELECT type FROM main.sqlite_schema
                         WHERE name=? COLLATE NOCASE""", (_STATE_TABLE,)).fetchone()
    if owner != ("table",):
        raise DatasetReadError("Original application Torch state must be its authoritative table")
    if con.execute("""SELECT 1 FROM main.sqlite_schema WHERE type='trigger'
                    AND tbl_name=? COLLATE NOCASE LIMIT 1""", (_STATE_TABLE,)).fetchone():
        raise DatasetReadError("Application Torch state-table triggers are not supported")


def _ensure_state_table(con):
    existing = con.execute("""SELECT type FROM main.sqlite_schema
                            WHERE name=? COLLATE NOCASE""", (_STATE_TABLE,)).fetchone()
    if existing is None:
        con.execute(f"""CREATE TABLE main.{_STATE_TABLE} (
                    output_key TEXT PRIMARY KEY NOT NULL, state BLOB NOT NULL, rng BLOB NOT NULL)""")
    _require_state_schema(con)


def _snapshot_model(model):
    return {name: value.detach().clone() if isinstance(value, torch.Tensor) else copy.deepcopy(value)
            for name, value in model.state_dict().items()}


def _validate_model_target(model, candidate):
    current = model.state_dict()
    if not isinstance(candidate, dict) or set(candidate) != set(current):
        raise DatasetReadError("Training-state model differs from the target model")
    for name, value in current.items():
        proposed = candidate[name]
        if isinstance(value, torch.Tensor):
            if (not isinstance(proposed, torch.Tensor) or proposed.device.type != "cpu"
                    or proposed.shape != value.shape or proposed.dtype != value.dtype):
                raise DatasetReadError("Training-state model tensor differs from the target model")


class _BoundedBuffer(BytesIO):
    def __init__(self, maximum):
        super().__init__()
        self.maximum = maximum

    def write(self, data):
        if self.tell() + len(data) > self.maximum:
            raise ValueError("Serialized training-state byte budget exhausted")
        return super().write(data)


@dataclass(frozen=True, slots=True)
class TorchCPUState:
    """Trusted application payload; CPU RNG only, not CUDA or other RNGs."""
    model_optimizer: bytes
    torch_rng: bytes

    @classmethod
    def capture(cls, model, optimizer, *, max_bytes):
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("A positive checkpoint byte budget is required")
        if any(p.device.type != "cpu" for p in model.parameters()) or any(
                b.device.type != "cpu" for b in model.buffers()):
            raise ValueError("CPU reference cannot claim CUDA checkpoint coverage")
        rng = bytes(torch.get_rng_state().tolist())
        if len(rng) >= max_bytes:
            raise ValueError("Serialized training-state byte budget exhausted")
        with _BoundedBuffer(max_bytes - len(rng)) as output:
            torch.save({"model": model.state_dict(), "optimizer": optimizer.state_dict()}, output)
            return cls(output.getvalue(), rng)

    def candidate(self, previous, cursor):
        return previous.next(cursor, model_state_sha256=sha256(self.model_optimizer).hexdigest(),
                             random_state_sha256=sha256(self.torch_rng).hexdigest())

    def _verify_artifacts(self, model_sha256, rng_sha256, *, max_bytes, sizes=None):
        if (type(max_bytes) is not int or max_bytes <= 0 or
                type(self.model_optimizer) is not bytes or type(self.torch_rng) is not bytes or
                len(self.model_optimizer) + len(self.torch_rng) > max_bytes or
                sha256(self.model_optimizer).hexdigest() != model_sha256 or
                sha256(self.torch_rng).hexdigest() != rng_sha256 or
                (sizes is not None and sizes != (len(self.model_optimizer), len(self.torch_rng)))):
            raise DatasetReadError("Training state does not match the confirmed application receipt")

    def verify(self, checkpoint, *, max_bytes):
        self._verify_artifacts(checkpoint.model_state_sha256, checkpoint.random_state_sha256, max_bytes=max_bytes)

    def verify_rank(self, confirmed_step, rank, *, max_bytes):
        """Verify that this CPU payload matches the original rank receipt.

        The calling application must independently establish the exact committed
        collective step with its original durable authority. This method
        validates bytes only; a valid proposal is not a commit. Empty/idle
        input ranks still have exact training-state artifacts.
        """
        from .torch_collective import TorchCollectiveStep
        if (not isinstance(confirmed_step, TorchCollectiveStep) or type(rank) is not int
                or not 0 <= rank < len(confirmed_step.receipts)):
            raise ValueError("Original confirmed collective step and rank are required")
        receipt = confirmed_step.receipts[rank]
        self._verify_artifacts(receipt.model_optimizer_sha256, receipt.rng_sha256, max_bytes=max_bytes,
                               sizes=(receipt.model_optimizer_bytes, receipt.rng_bytes))

    def restore(self, checkpoint, model, optimizer, *, max_bytes):
        """Restore trusted local payloads into freshly constructed CPU objects.

        Digests verify exact application bytes, not trust of an external sender.
        Restricted weights-only loading avoids unrestricted Python pickle.
        """
        self.verify(checkpoint, max_bytes=max_bytes)
        self._restore_verified(model, optimizer)

    def restore_rank(self, confirmed_step, rank, model, optimizer, *, max_bytes):
        """Restore trusted CPU model/optimizer/RNG from the exact committed rank.

        The application, not this method, establishes collective commit,
        membership and distributed optimizer synchronization. No CUDA state
        or global synchronization is inferred. No source cursor is advanced.
        """
        if any(p.device.type != "cpu" for p in model.parameters()) or any(
                b.device.type != "cpu" for b in model.buffers()):
            raise ValueError("CPU reference cannot claim CUDA checkpoint coverage")
        self.verify_rank(confirmed_step, rank, max_bytes=max_bytes)
        self._restore_verified(model, optimizer)

    def _restore_verified(self, model, optimizer):
        try:
            value = torch.load(BytesIO(self.model_optimizer), weights_only=True, map_location="cpu")
        except Exception as exc:
            raise DatasetReadError("Invalid training-state payload") from exc
        if type(value) is not dict or set(value) != {"model", "optimizer"}:
            raise DatasetReadError("Invalid training-state payload")
        # Refuse obvious model incompatibility before any live tensor is changed;
        # remaining load-hook/optimizer failures roll the whole set back below.
        _validate_model_target(model, value["model"])
        model_backup = _snapshot_model(model)
        optimizer_backup = copy.deepcopy(optimizer.state_dict())
        rng_backup = torch.get_rng_state().clone()
        try:
            model.load_state_dict(value["model"], strict=True)
            optimizer.load_state_dict(value["optimizer"])
            torch.set_rng_state(torch.tensor(list(self.torch_rng), dtype=torch.uint8))
        except Exception as exc:
            try:
                model.load_state_dict(model_backup, strict=True)
                optimizer.load_state_dict(optimizer_backup)
                torch.set_rng_state(rng_backup)
            except Exception as rollback_exc:
                raise DatasetReadError("Training-state restore could not be rolled back") from rollback_exc
            if isinstance(exc, DatasetReadError):
                raise
            raise DatasetReadError(
                "Verified training-state payload is incompatible with the target model or optimizer") from exc


def _require_local_training():
    if ((torch.distributed.is_initialized() and torch.distributed.get_world_size() > 1)
            or int(os.environ.get("WORLD_SIZE", "1")) > 1):
        raise ValueError("Local reference cannot commit a distributed training step")


class LocalTorchCheckpoint:
    """Single-process reference: same SQLite transaction as the B1 cursor CAS.

    Not a distributed coordinator; use an application transaction covering every
    rank/model/optimizer/shard for distributed training. Handoff fences stale
    local writers via the original application generation, not a new ledger.
    """
    def __init__(self, store: LocalCheckpointStore, *, max_bytes):
        if not isinstance(store, LocalCheckpointStore) or type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("A local application store and positive state budget are required")
        self.store, self.max_bytes = store, max_bytes
        _require_local_training()
        with closing(sqlite3.connect(store.database)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            _ensure_state_table(con)

    def acknowledge(self, previous: ApplicationCheckpoint, cursor, payload: TorchCPUState):
        _require_local_training()
        candidate = payload.candidate(previous, cursor)
        payload.verify(candidate, max_bytes=self.max_bytes)

        def write(con, key):
            # A process may have joined a group after constructing this
            # adapter, or while waiting for the original transaction.
            _require_local_training()
            _require_state_schema(con)
            changed = con.execute(
                f"INSERT INTO main.{_STATE_TABLE} (output_key, state, rng) VALUES (?, ?, ?)",
                (key, payload.model_optimizer, payload.torch_rng))
            stored = con.execute(
                f"SELECT state, rng FROM main.{_STATE_TABLE} WHERE output_key=?", (key,)).fetchone()
            if changed.rowcount != 1 or stored != (payload.model_optimizer, payload.torch_rng):
                raise DatasetReadError("Application Torch state did not persist its exact original payload")
            _require_local_training()

        return self.store.acknowledge(previous, candidate, write)

    def read(self, key: ApplicationCheckpoint):
        _require_local_training()
        checkpoint = self.store.read(key)
        if checkpoint.output_key is None:
            raise DatasetReadError("No application-confirmed training state")
        with closing(sqlite3.connect(self.store.database)) as con, con:
            con.execute("BEGIN")
            _require_state_schema(con)
            row = con.execute(
                f"SELECT state, rng FROM main.{_STATE_TABLE} WHERE output_key=?",
                (checkpoint.output_key,)).fetchone()
        if row is None:
            raise DatasetReadError("Confirmed training state is absent")
        payload = TorchCPUState(*row)
        payload.verify(checkpoint, max_bytes=self.max_bytes)
        _require_local_training()
        return checkpoint, payload
