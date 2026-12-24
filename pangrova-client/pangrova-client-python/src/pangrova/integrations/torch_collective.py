"""Exact application-owned training checkpoint roster; no distributed store.

The application owns the authenticated rank assignment, durable artifacts and
atomic compare-and-swap of the complete training step. This contract validates
a bounded candidate before that single commit. It does not run a collective,
coordinate ranks, infer an unknown outcome or persist server-side state.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol
import json

from ._checkpoint import ApplicationCheckpoint, _sha
from ._input import _identity
from ..dataset import DatasetReadError

_MAX_RANKS = 1024
_MAX_SHARDS = 4096
_MAX_COUNTER = (1 << 63) - 1
_DEFAULT_WIRE_BYTES = 32 * 1024 * 1024


def _counter(value, *, positive=False):
    return type(value) is int and int(positive) <= value <= _MAX_COUNTER


def _bound_wire(wire, max_bytes):
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("A positive collective receipt byte budget is required")
    if type(wire) is not str or len(wire.encode("utf-8")) > max_bytes:
        raise ValueError("Collective receipt byte budget exhausted")
    return wire


def _canonical(payload, max_bytes):
    return _bound_wire(json.dumps(payload, ensure_ascii=False, sort_keys=True,
                                  separators=(",", ":"), allow_nan=False), max_bytes)


def _parse(wire, fields, max_bytes):
    payload = json.loads(_bound_wire(wire, max_bytes))
    if (type(payload) is not dict or set(payload) != fields
            or type(payload["version"]) is not int or payload["version"] != 1):
        raise ValueError("Unknown collective receipt format")
    return payload


def _shard_key(checkpoint):
    return checkpoint.selection_digest, checkpoint.shard_id, checkpoint.epoch


@dataclass(frozen=True, slots=True)
class TorchCollectivePlan:
    """One step of externally fenced, immutable rank/shard assignment.

    The application's authoritative roster, not rank reports, must construct
    this plan from the exact previous checkpoints. Empty ranks are explicit.
    Membership changes require the application to fence the previous generation
    before creating a new plan. The previous commit is the application's global
    receipt, not a duplicate Pangrova checkpoint table.
    """
    run_sha256: str
    previous_commit_sha256: str
    epoch: int
    generation: int
    step: int
    ranks: tuple[tuple[ApplicationCheckpoint, ...], ...]
    plan_sha256: str = field(init=False)

    def __post_init__(self):
        if (not _sha(self.run_sha256) or not _sha(self.previous_commit_sha256)
                or not _counter(self.epoch) or not _counter(self.generation)
                or not _counter(self.step, positive=True) or type(self.ranks) is not tuple
                or not 1 <= len(self.ranks) <= _MAX_RANKS
                or any(type(values) is not tuple for values in self.ranks)):
            raise ValueError("Invalid exact collective membership or previous application receipt")
        if not 1 <= sum(map(len, self.ranks)) <= _MAX_SHARDS:
            raise ValueError("Collective shard roster must be nonempty and bounded")
        keys = set()
        for rank in self.ranks:
            if any(not isinstance(cp, ApplicationCheckpoint) or cp.epoch != self.epoch for cp in rank):
                raise ValueError("Collective plans require the original application checkpoint epoch")
            rank_keys = tuple(map(_shard_key, rank))
            if (rank_keys != tuple(sorted(rank_keys)) or keys.intersection(rank_keys)
                    or len(set(rank_keys)) != len(rank_keys)):
                raise ValueError("Collective plans require unique canonical logical shard ownership")
            keys.update(rank_keys)
        object.__setattr__(self, "plan_sha256", _identity(
            "pangrova.torch.collective-plan.v1", self.run_sha256, self.previous_commit_sha256,
            self.epoch, self.generation, self.step, [[cp.wire() for cp in rank] for rank in self.ranks]))


    def wire(self, *, max_bytes=_DEFAULT_WIRE_BYTES) -> str:
        """Serialize the original plan for application-owned durable storage."""
        return _canonical({"version": 1, "run": self.run_sha256, "previous": self.previous_commit_sha256,
                           "epoch": self.epoch, "generation": self.generation, "step": self.step,
                           "ranks": [[cp.wire() for cp in rank] for rank in self.ranks],
                           "plan_sha256": self.plan_sha256}, max_bytes)

    @classmethod
    def from_wire(cls, wire: str, *, max_bytes=_DEFAULT_WIRE_BYTES):
        payload = _parse(wire, {"version", "run", "previous", "epoch", "generation", "step", "ranks",
                                "plan_sha256"}, max_bytes)
        ranks = payload["ranks"]
        if (type(ranks) is not list or not 1 <= len(ranks) <= _MAX_RANKS
                or any(type(rank) is not list for rank in ranks)
                or not 1 <= sum(map(len, ranks)) <= _MAX_SHARDS):
            raise ValueError("Collective shard roster must be nonempty and bounded")
        value = cls(payload["run"], payload["previous"], payload["epoch"], payload["generation"],
                    payload["step"], tuple(tuple(ApplicationCheckpoint.from_wire(cp) for cp in rank)
                                           for rank in ranks))
        if value.wire(max_bytes=max_bytes) != wire:
            raise ValueError("Collective plan must be canonical and match its digest")
        return value


@dataclass(frozen=True, slots=True)
class TorchRankReceipt:
    """Reported content-addressed training artifacts and exact rank candidates.

    Digests and sizes are claims until the external application verifies its
    durable artifact store. Each rank reports both model/optimizer and RNG, even
    when the rank has no input progress. No GPU or global synchronization is
    inferred by this data contract.
    """
    plan_sha256: str
    rank: int
    model_optimizer_sha256: str
    model_optimizer_bytes: int
    rng_sha256: str
    rng_bytes: int
    checkpoints: tuple[ApplicationCheckpoint, ...]

    def __post_init__(self):
        if (not _sha(self.plan_sha256) or not _counter(self.rank)
                or not _sha(self.model_optimizer_sha256) or not _sha(self.rng_sha256)
                or not _counter(self.model_optimizer_bytes, positive=True)
                or not _counter(self.rng_bytes, positive=True)
                or type(self.checkpoints) is not tuple or len(self.checkpoints) > _MAX_SHARDS
                or any(not isinstance(cp, ApplicationCheckpoint) for cp in self.checkpoints)):
            raise ValueError("Invalid collective rank artifact or checkpoint receipt")

    def _wire(self):
        return [self.plan_sha256, self.rank, self.model_optimizer_sha256, self.model_optimizer_bytes,
                self.rng_sha256, self.rng_bytes, [cp.wire() for cp in self.checkpoints]]


    def wire(self, *, max_bytes=_DEFAULT_WIRE_BYTES) -> str:
        """Serialize the rank's exact reported artifacts and logical progress."""
        return _canonical({"version": 1, "receipt": self._wire()}, max_bytes)

    @classmethod
    def from_wire(cls, wire: str, plan: TorchCollectivePlan, *, max_bytes=_DEFAULT_WIRE_BYTES):
        """Validate a worker's report against the driver's original rank plan."""
        if not isinstance(plan, TorchCollectivePlan):
            raise TypeError("Original collective plan required")
        payload = _parse(wire, {"version", "receipt"}, max_bytes)
        receipt = payload["receipt"]
        if (type(receipt) is not list or len(receipt) != 7 or not _counter(receipt[1])
                or receipt[1] >= len(plan.ranks) or type(receipt[6]) is not list
                or len(receipt[6]) != len(plan.ranks[receipt[1]])):
            raise DatasetReadError("Collective rank receipt must cover every original logical shard")
        value = cls(*receipt[:6], tuple(ApplicationCheckpoint.from_wire(cp) for cp in receipt[6]))
        _validate_rank_receipt(plan, value.rank, value)
        if value.wire(max_bytes=max_bytes) != wire:
            raise ValueError("Collective rank receipt must be canonical")
        return value


def _validate_rank_receipt(plan, rank, receipt):
    if (not isinstance(receipt, TorchRankReceipt) or receipt.rank != rank
            or receipt.plan_sha256 != plan.plan_sha256):
        raise DatasetReadError("Collective receipt rank or exact plan differs")
    previous = plan.ranks[rank]
    if len(receipt.checkpoints) != len(previous):
        raise DatasetReadError("Collective receipt must cover every original logical shard")
    advanced = False
    for prior, candidate in zip(previous, receipt.checkpoints, strict=True):
        # A joined/idle rank still reports its training artifacts but
        # must not manufacture source progress or reset a source owner.
        if candidate == prior:
            continue
        exact = prior.next(candidate.cursor, model_state_sha256=receipt.model_optimizer_sha256,
                           random_state_sha256=receipt.rng_sha256)
        if candidate != exact:
            raise DatasetReadError("Collective rank changes original owner, output or exact source progress")
        advanced = True
    return advanced


@dataclass(frozen=True, slots=True)
class TorchCollectiveStep:
    """Complete one-attempt proposal passed to the application's sole CAS."""
    plan: TorchCollectivePlan
    receipts: tuple[TorchRankReceipt, ...]
    commit_sha256: str = field(init=False)

    def __post_init__(self):
        if (not isinstance(self.plan, TorchCollectivePlan) or type(self.receipts) is not tuple
                or len(self.receipts) != len(self.plan.ranks)):
            raise DatasetReadError("Collective receipt must cover every expected rank")
        # Evaluate every rank even after progress is found.
        advanced = False
        for rank, receipt in enumerate(self.receipts):
            advanced = _validate_rank_receipt(self.plan, rank, receipt) or advanced
        if not advanced:
            raise DatasetReadError("Collective input step has no confirmed logical shard progress")
        object.__setattr__(self, "commit_sha256", _identity(
            "pangrova.torch.collective-step.v1", self.plan.plan_sha256,
            [receipt._wire() for receipt in self.receipts]))


    def wire(self, *, max_bytes=_DEFAULT_WIRE_BYTES) -> str:
        """Persist an exact proposal/receipt; serialization does not confirm CAS."""
        return _canonical({"version": 1, "plan": self.plan.wire(max_bytes=max_bytes),
                           "receipts": [receipt._wire() for receipt in self.receipts],
                           "commit_sha256": self.commit_sha256}, max_bytes)

    @classmethod
    def from_wire(cls, wire: str, *, max_bytes=_DEFAULT_WIRE_BYTES):
        """Reconstruct the original digest and verify all rank/shard contracts.

        Only the original application's durable lookup can establish whether
        these bytes actually committed; parsing never authorizes resubmission.
        """
        payload = _parse(wire, {"version", "plan", "receipts", "commit_sha256"}, max_bytes)
        plan = TorchCollectivePlan.from_wire(payload["plan"], max_bytes=max_bytes)
        receipts = payload["receipts"]
        if type(receipts) is not list or len(receipts) != len(plan.ranks):
            raise DatasetReadError("Collective receipt must cover every expected rank")
        values = []
        for rank, receipt in enumerate(receipts):
            if (type(receipt) is not list or len(receipt) != 7
                    or type(receipt[6]) is not list or len(receipt[6]) != len(plan.ranks[rank])):
                raise DatasetReadError("Collective receipt must cover every original logical shard")
            values.append(TorchRankReceipt(*receipt[:6],
                                           tuple(ApplicationCheckpoint.from_wire(cp) for cp in receipt[6])))
        value = cls(plan, tuple(values))
        if value.wire(max_bytes=max_bytes) != wire:
            raise ValueError("Collective step must be canonical and match its digest")
        return value


class TorchApplicationCheckpointAuthority(Protocol):
    """Application-provided durable owner, NOT implemented by the SDK.

    Verify every immutable artifact and all currently authorized ranks, compare
    the exact previous global receipt, generation and shard owners, then record
    the entire proposal in one transaction. Return the exact committed digest
    only after durable success. Unknown outcomes require the application's
    independent original receipt lookup; no resubmission is implied.
    """

    def compare_and_swap(self, proposal: TorchCollectiveStep) -> str: ...


def commit_collective_step(proposal: TorchCollectiveStep, authority: TorchApplicationCheckpointAuthority) -> str:
    """Call the application's CAS exactly once; never retry an unknown result."""
    if not isinstance(proposal, TorchCollectiveStep):
        raise TypeError("A complete original collective proposal is required")
    observed = authority.compare_and_swap(proposal)
    if not _sha(observed) or observed != proposal.commit_sha256:
        raise DatasetReadError("Application did not confirm the exact collective step receipt")
    return observed



class TorchApplicationCheckpointLookup(Protocol):
    """The same application's independently durable receipt reader.

    Verify current authorization, the original committed global receipt and
    its retained artifacts. Return the complete exact committed step only
    from the original authoritative store; a proposed record is not enough.
    An absent or inaccessible receipt must not be treated as permission to
    submit again.
    """

    def lookup(self, expected_commit_sha256: str) -> TorchCollectiveStep: ...


def recover_collective_step(proposal: TorchCollectiveStep,
                            authority: TorchApplicationCheckpointLookup) -> TorchCollectiveStep:
    """Confirm an unknown acknowledgement with one original read-only lookup.

    Use the caller's independently retained complete original proposal, not
    evidence reconstructed from a returned digest. Exact canonical equality
    binds the original owner, epoch, generation, rank roster and progress.
    The application supplies actual commit/authorization/artifact proof.
    This helper never commits, retries or decides the latest training step.
    """
    if not isinstance(proposal, TorchCollectiveStep):
        raise TypeError("A complete original collective proposal is required")
    expected = proposal.wire()
    observed = authority.lookup(proposal.commit_sha256)
    if not isinstance(observed, TorchCollectiveStep) or observed.wire() != expected:
        raise DatasetReadError("Application did not recover the exact committed collective step")
    return observed
