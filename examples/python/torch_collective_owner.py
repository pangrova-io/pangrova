"""Bounded local external application's collective checkpoint owner.

This is an application example, not a Pangrova service or distributed SQLite.
Only a trusted application owner accesses its private database; ranks return
artifacts and receipts, never receive the database or SQL access. A production
multi-host application substitutes its own authenticated durable transaction
owner behind the existing collective protocol.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import replace
from hashlib import sha256
import os
from pathlib import Path
import sqlite3
import stat

from pangrova.dataset import DatasetReadError
from pangrova.integrations.torch_collective import TorchCollectivePlan, TorchCollectiveStep


def _digest(data):
    return sha256(data).hexdigest()


def _key(checkpoint):
    return checkpoint.selection_digest, checkpoint.shard_id, checkpoint.epoch


def _roster(ranks):
    return {_key(cp): cp for rank in ranks for cp in rank}


def _require_transition(prior, candidate, *, fence, step):
    if (candidate.run_sha256 != prior.run_sha256 or candidate.epoch != prior.epoch
            or candidate.step != step or candidate.generation != prior.generation + int(fence)):
        raise DatasetReadError("Application run, sequence or generation differs")
    before, after = _roster(prior.ranks), _roster(candidate.ranks)
    if before.keys() != after.keys():
        raise DatasetReadError("Application logical shard roster differs")
    if not fence:
        if candidate.ranks != prior.ranks:
            raise DatasetReadError("Changing rank or shard membership requires an application fence")
    else:
        for key, old in before.items():
            new = after[key]
            if new.owner == old.owner or new != replace(old, owner=new.owner, generation=old.generation + 1):
                raise DatasetReadError("Replacement must fence every original shard without changing progress")


class LocalCollectiveOwner:
    """One exact, bounded application owner on a private local SQLite file.

    The caller supplies trusted artifact bytes for a proposal via a fresh owner
    instance; enrollment does not publish progress. Only compare_and_swap()
    stores all immutable artifacts, the complete receipt and the root together.
    Unknown outcomes require independent lookup/recovery, never auto-submit.
    """

    def __init__(self, database, artifacts=None):
        self.database = Path(database).absolute()
        self._artifacts = dict(artifacts or {})
        self._require_private_file()

    @classmethod
    def create(cls, database, initial_plan, *, max_artifact_bytes, max_total_bytes,
               max_history_bytes=32 * 1024 * 1024):
        if not isinstance(initial_plan, TorchCollectivePlan):
            raise TypeError("An original authorized collective plan is required")
        if (type(max_artifact_bytes) is not int or type(max_total_bytes) is not int
                or not 0 < max_artifact_bytes <= max_total_bytes <= 1 << 30
                or type(max_history_bytes) is not int or not 0 < max_history_bytes <= 1 << 30):
            raise ValueError("Positive bounded local application artifact budgets required")
        path = Path(database).absolute()
        cls._require_private_parent(path)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)
        instance = cls(path)
        with instance._transaction(write=True) as con:
            con.execute("""CREATE TABLE training_root (
                only_row INTEGER PRIMARY KEY CHECK (only_row = 1), current TEXT NOT NULL,
                pending TEXT, artifact_limit INTEGER NOT NULL, total_limit INTEGER NOT NULL,
                history_limit INTEGER NOT NULL)""")
            con.execute("CREATE TABLE training_commit (digest TEXT PRIMARY KEY, wire TEXT NOT NULL)")
            con.execute("CREATE TABLE training_artifact (digest TEXT PRIMARY KEY, payload BLOB NOT NULL)")
            con.execute("INSERT INTO training_root VALUES (1, ?, ?, ?, ?, ?)",
                        (initial_plan.previous_commit_sha256, initial_plan.wire(),
                         max_artifact_bytes, max_total_bytes, max_history_bytes))
        return instance

    @staticmethod
    def _require_private_parent(path):
        parent = path.parent
        info = parent.lstat()
        if (parent.resolve() != parent or not stat.S_ISDIR(info.st_mode)
                or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700):
            raise ValueError("Private application-owned local directory required")

    def _require_private_file(self):
        self._require_private_parent(self.database)
        info = self.database.lstat()
        if (self.database.resolve() != self.database or not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600):
            raise ValueError("Private application-owned local database required")

    @contextmanager
    def _transaction(self, *, write=False):
        self._require_private_file()
        with closing(sqlite3.connect(self.database.as_uri() + "?mode=rw", uri=True, timeout=10)) as con, con:
            con.execute("PRAGMA synchronous=FULL")
            con.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield con

    @staticmethod
    def _root(con):
        row = con.execute("SELECT current,pending,artifact_limit,total_limit,history_limit FROM training_root WHERE only_row=1"
                          ).fetchone()
        if row is None:
            raise DatasetReadError("Application checkpoint root does not exist")
        return row

    @staticmethod
    def _required(proposal, limit):
        required = {}
        for receipt in proposal.receipts:
            for digest, size in ((receipt.model_optimizer_sha256, receipt.model_optimizer_bytes),
                                 (receipt.rng_sha256, receipt.rng_bytes)):
                if size > limit or (digest in required and required[digest] != size):
                    raise DatasetReadError("Application artifact size or identity differs")
                required[digest] = size
        return required

    @staticmethod
    def _read_artifact(con, digest, size):
        result = con.execute("SELECT payload FROM training_artifact WHERE digest=? AND length(payload)=?",
                             (digest, size)).fetchone()
        if result is None or type(result[0]) is not bytes or _digest(result[0]) != digest:
            raise DatasetReadError("Application artifact is not durably verified")
        return result[0]

    def _committed(self, con, current, limit):
        result = con.execute("SELECT wire FROM training_commit WHERE digest=?", (current,)).fetchone()
        if result is None:
            raise DatasetReadError("No exact committed application receipt")
        proposal = TorchCollectiveStep.from_wire(result[0])
        if proposal.commit_sha256 != current:
            raise DatasetReadError("Original durable application receipt differs")
        for digest, size in self._required(proposal, limit).items():
            self._read_artifact(con, digest, size)
        return proposal

    def require_pending(self, plan):
        """Read the original pending plan and artifact limits, never reserve or advance it."""
        if not isinstance(plan, TorchCollectivePlan):
            raise TypeError("Original authorized collective plan required")
        with self._transaction() as con:
            current, pending, limit, total, _ = self._root(con)
            if current != plan.previous_commit_sha256 or pending != plan.wire():
                raise DatasetReadError("Original durable application owner fenced")
            return limit, total

    def compare_and_swap(self, proposal):
        if not isinstance(proposal, TorchCollectiveStep):
            raise TypeError("Exact original proposal required")
        with self._transaction(write=True) as con:
            current, pending, limit, total, history = self._root(con)
            if current != proposal.plan.previous_commit_sha256 or pending != proposal.plan.wire():
                raise DatasetReadError("Original durable application owner fenced")
            required = self._required(proposal, limit)
            wire = proposal.wire()
            history_used = con.execute(
                "SELECT COALESCE(SUM(length(CAST(wire AS BLOB))),0) FROM training_commit").fetchone()[0]
            if history_used + len(wire.encode("utf-8")) > history:
                raise DatasetReadError("Application receipt history capacity exhausted")
            if set(self._artifacts) != set(required):
                raise DatasetReadError("Complete exact current rank artifacts required")
            if sum(required.values()) > total:
                raise DatasetReadError("Application artifact capacity exhausted")
            stored = con.execute("SELECT COALESCE(SUM(length(payload)),0) FROM training_artifact").fetchone()[0]
            for digest, size in required.items():
                payload = self._artifacts[digest]
                if type(payload) is not bytes or len(payload) != size or _digest(payload) != digest:
                    raise DatasetReadError("Reported rank artifacts do not match exact proposal")
                if con.execute("SELECT 1 FROM training_artifact WHERE digest=?", (digest,)).fetchone():
                    if self._read_artifact(con, digest, size) != payload:
                        raise DatasetReadError("Original immutable application artifact differs")
                else:
                    stored += size
                    if stored > total:
                        raise DatasetReadError("Application artifact capacity exhausted")
                    con.execute("INSERT INTO training_artifact VALUES (?,?)", (digest, payload))
            con.execute("INSERT INTO training_commit VALUES (?,?)", (proposal.commit_sha256, wire))
            changed = con.execute("UPDATE training_root SET current=?,pending=NULL WHERE only_row=1 "
                                  "AND current=? AND pending=?",
                                  (proposal.commit_sha256, current, pending)).rowcount
            if changed != 1 or self._root(con)[:2] != (proposal.commit_sha256, None):
                raise DatasetReadError("Application exact root CAS did not advance once")
        return proposal.commit_sha256

    @staticmethod
    def _require_network_plan(proposal, pending, expected):
        if expected is None:
            return
        if not isinstance(expected, TorchCollectivePlan) or proposal.plan != expected:
            raise DatasetReadError("Committed receipt is outside the authenticated network plan")
        if pending is not None:
            next_plan = TorchCollectivePlan.from_wire(pending)
            if (next_plan.run_sha256, next_plan.epoch, next_plan.generation) != (
                    expected.run_sha256, expected.epoch, expected.generation):
                raise DatasetReadError("Original network generation is fenced")

    def lookup(self, expected_commit_sha256, *, network_plan=None):
        with self._transaction() as con:
            current, pending, limit, _, _ = self._root(con)
            if current != expected_commit_sha256:
                raise DatasetReadError("No exact current committed application receipt")
            proposal = self._committed(con, current, limit)
            self._require_network_plan(proposal, pending, network_plan)
            return proposal

    def authorize_next(self, previous, candidate):
        """Trusted application authorizes the one next exact rank plan."""
        if not isinstance(previous, TorchCollectiveStep) or not isinstance(candidate, TorchCollectivePlan):
            raise TypeError("Original committed step and next plan required")
        with self._transaction(write=True) as con:
            current, pending, limit, _, _ = self._root(con)
            if pending is not None or current != previous.commit_sha256 or self._committed(
                    con, current, limit) != previous or candidate.previous_commit_sha256 != current:
                raise DatasetReadError("Original application next-plan owner fenced")
            # Use the actual confirmed rank checkpoints, not the plan's earlier cursors.
            confirmed = replace(previous.plan, ranks=tuple(r.checkpoints for r in previous.receipts))
            _require_transition(confirmed, candidate,
                                fence=candidate.generation != confirmed.generation, step=confirmed.step + 1)
            if con.execute("UPDATE training_root SET pending=? WHERE only_row=1 AND current=? AND pending IS NULL",
                           (candidate.wire(), current)).rowcount != 1 or self._root(con)[:2] != (
                    current, candidate.wire()):
                raise DatasetReadError("Application next-plan CAS did not advance exactly once")

    def fence_pending(self, previous, replacement):
        """Fence an uncommitted plan; never re-submit an unknown commit."""
        if not isinstance(previous, TorchCollectivePlan) or not isinstance(replacement, TorchCollectivePlan):
            raise TypeError("Original pending and replacement plan required")
        with self._transaction(write=True) as con:
            current, pending, _, _, _ = self._root(con)
            if (pending != previous.wire() or current != previous.previous_commit_sha256
                    or replacement.previous_commit_sha256 != current):
                raise DatasetReadError("Original application pending owner fenced or already committed")
            _require_transition(previous, replacement, fence=True, step=previous.step)
            if con.execute("UPDATE training_root SET pending=? WHERE only_row=1 AND current=? AND pending=?",
                           (replacement.wire(), current, pending)).rowcount != 1 or self._root(con)[:2] != (
                    current, replacement.wire()):
                raise DatasetReadError("Application generation fence did not advance exactly once")

    def rank_state(self, expected_commit_sha256, rank, *, network_plan=None):
        """Read current durable state and exact cursor(s), without advancement."""
        from pangrova.integrations.torch_checkpoint import TorchCPUState

        with self._transaction() as con:
            current, pending, limit, _, _ = self._root(con)
            if current != expected_commit_sha256:
                raise DatasetReadError("No exact current committed application receipt")
            proposal = self._committed(con, current, limit)
            self._require_network_plan(proposal, pending, network_plan)
            if type(rank) is not int or not 0 <= rank < len(proposal.receipts):
                raise ValueError("Original committed rank required")
            receipt = proposal.receipts[rank]
            state = TorchCPUState(
                self._read_artifact(con, receipt.model_optimizer_sha256, receipt.model_optimizer_bytes),
                self._read_artifact(con, receipt.rng_sha256, receipt.rng_bytes))
            state.verify_rank(proposal, rank, max_bytes=2 * limit)
            return proposal, state
