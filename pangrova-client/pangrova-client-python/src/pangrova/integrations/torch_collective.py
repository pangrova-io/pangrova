"""Exact application-owned training checkpoint roster; no distributed store.

The application owns the authenticated rank assignment, durable artifacts and
atomic compare-and-swap of the complete training step. This contract validates
a bounded candidate before that single commit. It does not run a collective,
coordinate ranks, infer an unknown outcome or persist server-side state.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

from ._checkpoint import ApplicationCheckpoint, _sha
from ._input import _identity
from ..dataset import DatasetReadError

_MAX_RANKS = 1024
_MAX_SHARDS = 4096
_MAX_COUNTER = (1 << 63) - 1


def _counter(value, *, positive=False):
    return type(value) is int and int(positive) <= value <= _MAX_COUNTER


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
        advanced = False
        for rank, receipt in enumerate(self.receipts):
            if (not isinstance(receipt, TorchRankReceipt) or receipt.rank != rank
                    or receipt.plan_sha256 != self.plan.plan_sha256):
                raise DatasetReadError("Collective receipt rank or exact plan differs")
            previous = self.plan.ranks[rank]
            if len(receipt.checkpoints) != len(previous):
                raise DatasetReadError("Collective receipt must cover every original logical shard")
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
        if not advanced:
            raise DatasetReadError("Collective input step has no confirmed logical shard progress")
        object.__setattr__(self, "commit_sha256", _identity(
            "pangrova.torch.collective-step.v1", self.plan.plan_sha256,
            [receipt._wire() for receipt in self.receipts]))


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
