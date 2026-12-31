"""Actual local external application transaction and independent CPU process recovery."""
from dataclasses import replace
from hashlib import sha256
import os
from pathlib import Path
import subprocess
import sys
from contextlib import contextmanager
from tempfile import TemporaryDirectory as _TemporaryDirectory
import unittest

@contextmanager
def TemporaryDirectory():
    with _TemporaryDirectory() as directory:
        yield str(Path(directory).resolve())


from pangrova.dataset import DatasetReadError
from pangrova.integrations import ApplicationCheckpoint
from pangrova.integrations.torch_collective import (
    TorchCollectivePlan, TorchCollectiveStep, commit_collective_step, recover_collective_step,
)
from test_torch_collective import _rank_receipt, _produce_rank_artifacts


_examples = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(_examples))
try:
    from torch_collective_owner import LocalCollectiveOwner
finally:
    sys.path.remove(str(_examples))


def _artifacts(states):
    return {sha256(data).hexdigest(): data for pair in states for data in pair}


def _proposal(plan, states):
    return TorchCollectiveStep(plan, tuple(_rank_receipt(plan, rank, *state)
                                          for rank, state in enumerate(states)))


def _commit_in_process(root, lose_ack):
    plan = TorchCollectivePlan.from_wire((root / "plan.json").read_text())
    states = tuple(((root / f"{rank}-model.bin").read_bytes(), (root / f"{rank}-rng.bin").read_bytes())
                   for rank in range(len(plan.ranks)))
    proposal = _proposal(plan, states)
    (root / "proposal.json").write_text(proposal.wire())
    try:
        committed = commit_collective_step(proposal, LocalCollectiveOwner(root / "application.sqlite",
                                                                         _artifacts(states)))
    except DatasetReadError:
        sys.exit(4)
    if lose_ack:
        os._exit(75)
    print(committed)


def _compete_in_process(database, root):
    proposal = TorchCollectiveStep.from_wire((root / "proposal.json").read_text())
    states = tuple(((root / f"{rank}-model.bin").read_bytes(), (root / f"{rank}-rng.bin").read_bytes())
                   for rank in range(len(proposal.receipts)))
    try:
        print(commit_collective_step(proposal, LocalCollectiveOwner(database, _artifacts(states))))
    except DatasetReadError:
        sys.exit(4)


def _recover_in_process(root):
    import torch
    proposal = TorchCollectiveStep.from_wire((root / "proposal.json").read_text())
    owner = LocalCollectiveOwner(root / "application.sqlite")
    recovered = recover_collective_step(proposal, owner)
    for rank in range(len(recovered.receipts)):
        exact, state = owner.rank_state(recovered.commit_sha256, rank)
        assert exact == recovered
        # Independent expected CPU model/optimizer/RNG from the original rank process.
        torch.manual_seed(710 + rank)
        expected = torch.nn.Linear(2, 1)
        expected_opt = torch.optim.SGD(expected.parameters(), lr=0.2, momentum=0.9)
        expected(torch.full((2, 2), float(rank + 1))).square().mean().backward()
        expected_opt.step()
        rng = torch.get_rng_state().clone()
        fresh = torch.nn.Linear(2, 1)
        fresh_opt = torch.optim.SGD(fresh.parameters(), lr=0.9, momentum=0.9)
        state.restore_rank(recovered, rank, fresh, fresh_opt, max_bytes=65536)
        assert torch.equal(torch.get_rng_state(), rng)
        assert all(torch.equal(expected.state_dict()[name], fresh.state_dict()[name])
                   for name in expected.state_dict())
        assert fresh_opt.param_groups[0]["lr"] == expected_opt.param_groups[0]["lr"]
        for exp_param, actual_param in zip(expected.parameters(), fresh.parameters(), strict=True):
            assert torch.equal(expected_opt.state[exp_param]["momentum_buffer"],
                               fresh_opt.state[actual_param]["momentum_buffer"])
    print(recovered.wire())


class LocalCollectiveOwnerTest(unittest.TestCase):
    def setUp(self):
        from test_integration_contract import IntegrationContractTest
        fixture = IntegrationContractTest()
        fixture.setUp()
        selection = fixture.select()
        cp = tuple(ApplicationCheckpoint.begin(selection.shard(rank, 2), f"owner-{rank}", epoch=7)
                   for rank in range(2))
        self.plan = TorchCollectivePlan("c" * 64, "d" * 64, 7, 2, 1, tuple((item,) for item in cp))
        self.states = ((b"rank0-model", b"rank0-rng"), (b"rank1-model", b"rank1-rng"))

    def create(self, root, *, limit=65536, total=262144):
        return LocalCollectiveOwner.create(root / "application.sqlite", self.plan,
                                           max_artifact_bytes=limit, max_total_bytes=total)

    def test_complete_rank_artifacts_commit_once_and_next_confirmed_step(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            owner = self.create(root)
            proposal = _proposal(self.plan, self.states)
            with self.assertRaises(DatasetReadError):
                owner.lookup(proposal.commit_sha256)
            with self.assertRaises(DatasetReadError):
                commit_collective_step(proposal, owner)
            writer = LocalCollectiveOwner(owner.database, _artifacts(self.states))
            self.assertEqual(commit_collective_step(proposal, writer), proposal.commit_sha256)
            self.assertEqual(recover_collective_step(proposal, owner), proposal)
            with self.assertRaises(DatasetReadError):
                commit_collective_step(proposal, writer)
            confirmed = tuple(receipt.checkpoints for receipt in proposal.receipts)
            next_plan = TorchCollectivePlan(self.plan.run_sha256, proposal.commit_sha256, self.plan.epoch,
                                            self.plan.generation, self.plan.step + 1, confirmed)
            owner.authorize_next(proposal, next_plan)
            following = _proposal(next_plan, self.states)
            # Verified immutable artifacts already exist; no root duplication.
            self.assertEqual(commit_collective_step(following, writer), following.commit_sha256)
            with self.assertRaises(DatasetReadError):
                owner.lookup(proposal.commit_sha256)
            self.assertEqual(owner.lookup(following.commit_sha256), following)

    def test_reused_artifacts_cannot_grow_receipt_history_beyond_explicit_capacity(self):
        import sqlite3
        with TemporaryDirectory() as directory:
            root = Path(directory)
            first = _proposal(self.plan, self.states)
            confirmed = tuple(receipt.checkpoints for receipt in first.receipts)
            next_plan = TorchCollectivePlan(self.plan.run_sha256, first.commit_sha256, self.plan.epoch,
                                            self.plan.generation, self.plan.step + 1, confirmed)
            second = _proposal(next_plan, self.states)
            history = len(first.wire().encode("utf-8")) + len(second.wire().encode("utf-8")) - 1
            owner = LocalCollectiveOwner.create(root / "application.sqlite", self.plan,
                                                max_artifact_bytes=64, max_total_bytes=64,
                                                max_history_bytes=history)
            writer = LocalCollectiveOwner(owner.database, _artifacts(self.states))
            self.assertEqual(commit_collective_step(first, writer), first.commit_sha256)
            owner.authorize_next(first, next_plan)
            with self.assertRaisesRegex(DatasetReadError, "receipt history capacity"):
                commit_collective_step(second, writer)
            self.assertEqual(owner.lookup(first.commit_sha256), first)
            with sqlite3.connect(owner.database) as con:
                self.assertEqual(con.execute("SELECT COUNT(*) FROM training_commit").fetchone(), (1,))
                self.assertEqual(con.execute("SELECT COUNT(*) FROM training_artifact").fetchone(), (4,))

    def test_generation_fence_preserves_cursor_rejects_old_owner_and_changed_roster(self):
        with TemporaryDirectory() as directory:
            owner = self.create(Path(directory))
            stale = _proposal(self.plan, self.states)
            old = tuple(rank[0] for rank in self.plan.ranks)
            fenced = tuple(replace(cp, owner=f"replacement-{i}", generation=cp.generation + 1)
                           for i, cp in enumerate(old))
            good = replace(self.plan, generation=self.plan.generation + 1,
                           ranks=((fenced[1],), (fenced[0],)))
            with self.assertRaises(DatasetReadError):
                owner.fence_pending(self.plan, replace(good, ranks=((old[1],), (fenced[0],))))
            owner.fence_pending(self.plan, good)
            writer = LocalCollectiveOwner(owner.database, _artifacts(self.states))
            with self.assertRaises(DatasetReadError):
                commit_collective_step(stale, writer)
            current = _proposal(good, self.states)
            self.assertEqual(commit_collective_step(current, writer), current.commit_sha256)
            with self.assertRaises(DatasetReadError):
                owner.fence_pending(self.plan, good)
            self.assertEqual(recover_collective_step(current, owner), current)

    def test_failed_partial_artifact_transaction_leaves_no_receipt_or_partial_state(self):
        import sqlite3
        with TemporaryDirectory() as directory:
            owner = self.create(Path(directory), limit=64, total=64)
            proposal = _proposal(self.plan, self.states)
            corrupt = _artifacts(self.states)
            corrupt[proposal.receipts[1].rng_sha256] = b"bad"
            with self.assertRaises(DatasetReadError):
                commit_collective_step(proposal, LocalCollectiveOwner(owner.database, corrupt))
            with sqlite3.connect(owner.database) as con:
                self.assertEqual(con.execute("SELECT COUNT(*) FROM training_artifact").fetchone(), (0,))
                self.assertEqual(con.execute("SELECT COUNT(*) FROM training_commit").fetchone(), (0,))
            with self.assertRaises(DatasetReadError):
                owner.lookup(proposal.commit_sha256)
            self.assertEqual(commit_collective_step(proposal,
                    LocalCollectiveOwner(owner.database, _artifacts(self.states))), proposal.commit_sha256)

    def test_competing_application_processes_only_one_complete_receipt_wins(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            owner = self.create(root)
            alternate = (b"other-model", b"other-rng")
            states = (self.states, (self.states[0], alternate))
            proposals = tuple(_proposal(self.plan, pair) for pair in states)
            processes = []
            try:
                for index, pair in enumerate(states):
                    candidate = root / str(index)
                    candidate.mkdir()
                    (candidate / "proposal.json").write_text(proposals[index].wire())
                    for rank, (model, rng) in enumerate(pair):
                        (candidate / f"{rank}-model.bin").write_bytes(model)
                        (candidate / f"{rank}-rng.bin").write_bytes(rng)
                    processes.append(subprocess.Popen(
                        [sys.executable, "-B", __file__, "--compete", str(owner.database), str(candidate)],
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE))
                reports = [process.communicate(timeout=60) for process in processes]
                self.assertCountEqual([process.returncode for process in processes], [0, 4])
                winner = next(i for i, process in enumerate(processes) if process.returncode == 0)
                self.assertEqual(reports[winner][0].decode().strip(), proposals[winner].commit_sha256)
                self.assertEqual(owner.lookup(proposals[winner].commit_sha256), proposals[winner])
                with self.assertRaises(DatasetReadError):
                    owner.lookup(proposals[1-winner].commit_sha256)
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                        process.wait()

    def test_nonprivate_directory_refused_before_creating_database(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            ordinary = root / "ordinary"
            ordinary.mkdir(mode=0o755)
            ordinary.chmod(0o755)
            with self.assertRaisesRegex(ValueError, "private|Private"):
                self.create(ordinary)
            self.assertFalse((ordinary / "application.sqlite").exists())

    def test_independent_rank_processes_commit_lost_ack_and_restore_exact_cpu_artifacts(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            owner = self.create(root)
            (root / "plan.json").write_text(self.plan.wire())
            processes = [subprocess.Popen([sys.executable, "-B", __file__, "--rank", directory, str(rank)],
                                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                         for rank in range(2)]
            try:
                for process in processes:
                    out, err = process.communicate(timeout=60)
                    self.assertEqual(process.returncode, 0, (out + err).decode())
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
            lost = subprocess.run([sys.executable, "-B", __file__, "--commit", directory, "lost"],
                                  capture_output=True, timeout=60)
            self.assertEqual(lost.returncode, 75, lost.stderr.decode())
            self.assertEqual(lost.stdout, b"")
            resumed = subprocess.run([sys.executable, "-B", __file__, "--recover", directory],
                                     capture_output=True, timeout=60)
            self.assertEqual(resumed.returncode, 0, resumed.stderr.decode())
            exact = TorchCollectiveStep.from_wire(resumed.stdout.decode().rstrip("\n"))
            self.assertEqual(owner.lookup(exact.commit_sha256), exact)
            for rank, receipt in enumerate(exact.receipts):
                self.assertEqual(receipt.checkpoints[0].cursor.next_position,
                                 self.plan.ranks[rank][0].cursor.next_position + 1)


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--rank":
        _produce_rank_artifacts(Path(sys.argv[2]), int(sys.argv[3]))
    elif len(sys.argv) >= 3 and sys.argv[1] == "--commit":
        _commit_in_process(Path(sys.argv[2]), sys.argv[3] == "lost")
    elif len(sys.argv) >= 4 and sys.argv[1] == "--compete":
        _compete_in_process(Path(sys.argv[2]), Path(sys.argv[3]))
    elif len(sys.argv) >= 3 and sys.argv[1] == "--recover":
        _recover_in_process(Path(sys.argv[2]))
    else:
        unittest.main()
