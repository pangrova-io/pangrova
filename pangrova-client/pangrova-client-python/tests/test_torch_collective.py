"""CPU rank artifacts and application-owned collective contract, not DDP deployment."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Lock
import unittest

from pangrova.dataset import DatasetReadError
from pangrova.integrations import ApplicationCheckpoint
from pangrova.integrations.torch_collective import (
    TorchCollectivePlan, TorchCollectiveStep, TorchRankReceipt, commit_collective_step,
)


class _ApplicationFixture:
    """In-memory test CAS; production chooses its own durable external owner."""
    def __init__(self, plan, artifacts):
        self.plan = plan
        self.current = plan.previous_commit_sha256
        self.artifacts = artifacts
        self.committed = None
        self.calls = 0
        self.lock = Lock()

    def compare_and_swap(self, proposal):
        with self.lock:
            self.calls += 1
            if proposal.plan != self.plan or self.current != self.plan.previous_commit_sha256:
                raise DatasetReadError("Original application collective owner fenced")
            for receipt in proposal.receipts:
                for digest, size in ((receipt.model_optimizer_sha256, receipt.model_optimizer_bytes),
                                     (receipt.rng_sha256, receipt.rng_bytes)):
                    data = self.artifacts.get(digest)
                    if data is None or len(data) != size or sha256(data).hexdigest() != digest:
                        raise DatasetReadError("Original application artifact not verified")
            self.committed = proposal
            self.current = proposal.commit_sha256
            return self.current


def _rank_receipt(plan, rank, model, rng, *, advance=True):
    model_digest, rng_digest = sha256(model).hexdigest(), sha256(rng).hexdigest()
    candidates = []
    for previous in plan.ranks[rank]:
        cursor = previous.cursor
        candidates.append(previous.next(cursor.advance(cursor.next_position, cursor.next_position + 1),
                                        model_state_sha256=model_digest, random_state_sha256=rng_digest)
                          if advance else previous)
    return TorchRankReceipt(plan.plan_sha256, rank, model_digest, len(model), rng_digest,
                           len(rng), tuple(candidates))


def _produce_rank_artifacts(directory, rank):
    # Two actual independent CPU processes produce their own model/optimizer
    # and CPU RNG states. This fixture makes no distributed optimizer claim.
    import torch
    from pangrova.integrations.torch_checkpoint import TorchCPUState

    torch.manual_seed(710 + rank)
    model = torch.nn.Linear(2, 1)
    optimizer = torch.optim.SGD(model.parameters(), lr=0.2, momentum=0.9)
    model(torch.full((2, 2), float(rank + 1))).square().mean().backward()
    optimizer.step()
    payload = TorchCPUState.capture(model, optimizer, max_bytes=65536)
    (directory / f"{rank}-model.bin").write_bytes(payload.model_optimizer)
    (directory / f"{rank}-rng.bin").write_bytes(payload.torch_rng)


class TorchCollectiveContractTest(unittest.TestCase):
    def setUp(self):
        from test_integration_contract import IntegrationContractTest

        fixture = IntegrationContractTest()
        fixture.setUp()
        selection = fixture.select()
        checkpoints = tuple(ApplicationCheckpoint.begin(selection.shard(i, 3), f"owner-{i % 2}", epoch=7)
                            for i in range(3))
        self.plan = TorchCollectivePlan(
            "c" * 64, "d" * 64, 7, 2, 11,
            (tuple(sorted((checkpoints[0], checkpoints[2]), key=lambda value: value.shard_id)),
             (checkpoints[1],)))
        self.states = ((b"rank0-model", b"rank0-rng"), (b"rank1-model", b"rank1-rng"))
        self.receipts = tuple(_rank_receipt(self.plan, rank, *state) for rank, state in enumerate(self.states))

    def test_actual_independent_cpu_rank_artifacts_exact_single_application_commit(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            processes = [subprocess.Popen([sys.executable, "-B", __file__, "--rank-artifacts", directory, str(rank)],
                                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                         for rank in range(2)]
            try:
                for process in processes:
                    out, err = process.communicate(timeout=45)
                    self.assertEqual(process.returncode, 0, (out + err).decode())
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
            states = tuple(((root / f"{rank}-model.bin").read_bytes(), (root / f"{rank}-rng.bin").read_bytes())
                           for rank in range(2))
            self.assertNotEqual(states[0][1], states[1][1])
            receipts = tuple(_rank_receipt(self.plan, rank, *state) for rank, state in enumerate(states))
            proposal = TorchCollectiveStep(self.plan, receipts)
            verified = {sha256(data).hexdigest(): data for state in states for data in state}
            authority = _ApplicationFixture(self.plan, verified)
            self.assertEqual(commit_collective_step(proposal, authority), proposal.commit_sha256)
            self.assertEqual(authority.committed.receipts, receipts)
            for rank, receipt in enumerate(receipts):
                for previous, candidate in zip(self.plan.ranks[rank], receipt.checkpoints, strict=True):
                    self.assertEqual(candidate.cursor.next_position, previous.cursor.next_position + 1)
                    self.assertEqual(candidate.model_state_sha256, sha256(states[rank][0]).hexdigest())
                    self.assertEqual(candidate.random_state_sha256, sha256(states[rank][1]).hexdigest())
            with self.assertRaisesRegex(DatasetReadError, "fenced"):
                commit_collective_step(proposal, authority)
            self.assertEqual(authority.current, proposal.commit_sha256)

    def test_missing_duplicate_foreign_or_changed_rank_and_shard_fail_closed(self):
        r0, r1 = self.receipts
        for receipts in ((r0,), (r0, r0), (r1, r0), (r0, replace(r1, plan_sha256="e" * 64)),
                         (replace(r0, checkpoints=r0.checkpoints[:-1]), r1),
                         (replace(r0, checkpoints=tuple(reversed(r0.checkpoints))), r1),
                         (r0, replace(r1, checkpoints=(replace(r1.checkpoints[0], owner="former-owner"),))),
                         (r0, replace(r1, checkpoints=(replace(r1.checkpoints[0], generation=1),))),
                         (r0, replace(r1, checkpoints=(replace(r1.checkpoints[0], output_key="e" * 64),))),
                         (r0, replace(r1, model_optimizer_sha256="e" * 64))):
            with self.subTest(receipts=receipts), self.assertRaises(DatasetReadError):
                TorchCollectiveStep(self.plan, receipts)
        with self.assertRaisesRegex(ValueError, "unique canonical"):
            replace(self.plan, ranks=(self.plan.ranks[0], self.plan.ranks[0] + self.plan.ranks[1]))
        with self.assertRaisesRegex(ValueError, "epoch"):
            replace(self.plan, epoch=self.plan.epoch + 1)

    def test_idle_rank_and_unchanged_shard_are_explicit_not_new_progress(self):
        plan = replace(self.plan, ranks=(*self.plan.ranks, ()))
        before = self.plan.ranks[1]
        receipts = (_rank_receipt(plan, 0, *self.states[0]),
                    _rank_receipt(plan, 1, *self.states[1], advance=False),
                    _rank_receipt(plan, 2, b"idle-model", b"idle-rng", advance=False))
        proposal = TorchCollectiveStep(plan, receipts)
        self.assertEqual(proposal.receipts[1].checkpoints, before)
        self.assertEqual(proposal.receipts[2].checkpoints, ())
        with self.assertRaisesRegex(DatasetReadError, "no confirmed"):
            TorchCollectiveStep(plan, (replace(receipts[0], checkpoints=plan.ranks[0]), *receipts[1:]))
        with self.assertRaisesRegex(DatasetReadError, "every expected rank"):
            TorchCollectiveStep(plan, receipts[:-1])

    def test_external_artifact_missing_or_tampered_blocks_and_cas_unknown_not_retried(self):
        proposal = TorchCollectiveStep(self.plan, self.receipts)
        artifacts = {sha256(data).hexdigest(): data for state in self.states for data in state}
        original = self.receipts[1].rng_sha256
        for bad in ({key: value for key, value in artifacts.items() if key != original},
                    artifacts | {original: b"x" * len(self.states[1][1])}):
            owner = _ApplicationFixture(self.plan, bad)
            with self.assertRaisesRegex(DatasetReadError, "artifact not verified"):
                commit_collective_step(proposal, owner)
            self.assertEqual(owner.current, self.plan.previous_commit_sha256)
            self.assertIsNone(owner.committed)
        owner = _ApplicationFixture(self.plan, artifacts)

        class ForeignReceipt:
            calls = 0

            def compare_and_swap(self, candidate):
                self.calls += 1
                return "e" * 64

        foreign = ForeignReceipt()
        with self.assertRaisesRegex(DatasetReadError, "exact collective step receipt"):
            commit_collective_step(proposal, foreign)
        self.assertEqual(foreign.calls, 1)

        class UnknownAfterCommit:
            def compare_and_swap(self, candidate):
                owner.compare_and_swap(candidate)
                raise TimeoutError("Application acknowledgment unavailable")

        with self.assertRaises(TimeoutError):
            commit_collective_step(proposal, UnknownAfterCommit())
        self.assertEqual(owner.calls, 1)
        # Only the original application's own fixture lookup establishes this
        # known state; SDK does not infer success or repeat the operation.
        self.assertEqual(owner.current, proposal.commit_sha256)

    def test_competing_exact_same_step_only_application_owner_wins(self):
        artifacts = {sha256(data).hexdigest(): data for state in self.states for data in state}
        alternate_state = (b"alternative-model", b"alternative-rng")
        artifacts.update({sha256(data).hexdigest(): data for data in alternate_state})
        first = TorchCollectiveStep(self.plan, self.receipts)
        second = TorchCollectiveStep(self.plan, (self.receipts[0], _rank_receipt(self.plan, 1, *alternate_state)))
        self.assertNotEqual(first.commit_sha256, second.commit_sha256)
        owner = _ApplicationFixture(self.plan, artifacts)

        def commit(proposal):
            try:
                return commit_collective_step(proposal, owner)
            except DatasetReadError:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = tuple(pool.map(commit, (first, second)))
        self.assertEqual(results.count(None), 1)
        self.assertEqual(next(value for value in results if value is not None), owner.current)
        self.assertEqual(owner.calls, 2)


if __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] == "--rank-artifacts":
    _produce_rank_artifacts(Path(sys.argv[2]), int(sys.argv[3]))
