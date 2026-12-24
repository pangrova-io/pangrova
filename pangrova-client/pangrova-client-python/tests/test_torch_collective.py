"""CPU rank artifacts and application-owned collective contract, not DDP deployment."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import json
import os
import sqlite3
from contextlib import closing
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Lock
import unittest

from pangrova.dataset import DatasetReadError
from pangrova.integrations import ApplicationCheckpoint
from pangrova.integrations.torch_collective import (
    TorchCollectivePlan, TorchCollectiveStep, TorchRankReceipt, commit_collective_step, recover_collective_step,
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


def _produce_rank_receipt(directory, rank, plan_file):
    # Independent application process consumes exactly the submitted plan,
    # creates real CPU artifacts, then transports the original rank receipt.
    plan = TorchCollectivePlan.from_wire(Path(plan_file).read_text(encoding="utf-8"))
    _produce_rank_artifacts(directory, rank)
    model = (directory / f"{rank}-model.bin").read_bytes()
    rng = (directory / f"{rank}-rng.bin").read_bytes()
    receipt = _rank_receipt(plan, rank, model, rng)
    (directory / f"{rank}-receipt.json").write_text(receipt.wire(), encoding="utf-8")


class _DurableApplicationFixture:
    """Test-only application owner, shared by separate local processes.

    SQLite here exercises the application's original single CAS and durable
    receipt lookup, not a new Pangrova metastore or distributed owner.
    """
    def __init__(self, database):
        self.database = database

    def enroll(self, plan, artifacts):
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("CREATE TABLE sole_owner (plan TEXT, current TEXT, receipt TEXT)")
            con.execute("CREATE TABLE immutable_artifact (digest TEXT PRIMARY KEY, data BLOB NOT NULL)")
            con.execute("INSERT INTO sole_owner VALUES (?, ?, NULL)", (plan.wire(), plan.previous_commit_sha256))
            con.executemany("INSERT INTO immutable_artifact VALUES (?, ?)", artifacts.items())

    @staticmethod
    def _verify_artifacts(con, proposal):
        for receipt in proposal.receipts:
            for digest, size in ((receipt.model_optimizer_sha256, receipt.model_optimizer_bytes),
                                 (receipt.rng_sha256, receipt.rng_bytes)):
                result = con.execute("SELECT data FROM immutable_artifact WHERE digest=?", (digest,)).fetchone()
                if result is None or len(result[0]) != size or sha256(result[0]).hexdigest() != digest:
                    raise DatasetReadError("Application artifact does not match the durable receipt")

    def compare_and_swap(self, proposal):
        with closing(sqlite3.connect(self.database)) as con, con:
            con.execute("BEGIN IMMEDIATE")
            plan, current, previous = con.execute("SELECT plan, current, receipt FROM sole_owner").fetchone()
            if (plan != proposal.plan.wire() or current != proposal.plan.previous_commit_sha256
                    or previous is not None):
                raise DatasetReadError("Original durable application collective owner fenced")
            self._verify_artifacts(con, proposal)
            changed = con.execute("UPDATE sole_owner SET current=?, receipt=? WHERE plan=? AND current=?",
                                  (proposal.commit_sha256, proposal.wire(), plan, current)).rowcount
            if changed != 1:
                raise DatasetReadError("Original durable application CAS did not advance once")
        return proposal.commit_sha256

    def lookup(self, expected):
        # The original authority, not the proposed wire, proves the commit.
        with closing(sqlite3.connect(self.database)) as con, con:
            current, wire = con.execute("SELECT current, receipt FROM sole_owner").fetchone()
            if current != expected or wire is None:
                raise DatasetReadError("No exact committed application receipt")
            proposal = TorchCollectiveStep.from_wire(wire)
            if proposal.commit_sha256 != current:
                raise DatasetReadError("Committed durable application receipt differs")
            self._verify_artifacts(con, proposal)
            return proposal


def _durable_commit(database, proposal_file, lose_ack):
    proposal = TorchCollectiveStep.from_wire(Path(proposal_file).read_text(encoding="utf-8"))
    try:
        receipt = commit_collective_step(proposal, _DurableApplicationFixture(database))
    except DatasetReadError:
        sys.exit(4)
    if lose_ack:
        # The original owner committed but this worker exits before returning
        # the receipt. The parent must look up the exact original owner only.
        os._exit(75)
    print(receipt)


def _durable_lookup(database, proposal_file):
    proposal = TorchCollectiveStep.from_wire(Path(proposal_file).read_text(encoding="utf-8"))
    print(recover_collective_step(proposal, _DurableApplicationFixture(database)).wire())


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


    def test_rank_transport_validates_exact_original_plan_and_report(self):
        for receipt in self.receipts:
            wire = receipt.wire()
            self.assertEqual(TorchRankReceipt.from_wire(wire, self.plan), receipt)
            with self.assertRaisesRegex(ValueError, "canonical"):
                TorchRankReceipt.from_wire(wire + " ", self.plan)
            with self.assertRaisesRegex(ValueError, "byte budget"):
                TorchRankReceipt.from_wire(wire, self.plan, max_bytes=1)
            with self.assertRaisesRegex(DatasetReadError, "exact plan"):
                TorchRankReceipt.from_wire(wire, replace(self.plan, generation=self.plan.generation + 1))
        receipt = self.receipts[1]
        for wrong in (replace(receipt, rank=len(self.plan.ranks)),
                      replace(receipt, checkpoints=()),
                      replace(receipt, checkpoints=(replace(receipt.checkpoints[0], owner="old-owner"),))):
            with self.assertRaises(DatasetReadError):
                TorchRankReceipt.from_wire(wrong.wire(), self.plan)

    def test_canonical_collective_wire_preserves_original_identity_and_rejects_mismatch(self):
        proposal = TorchCollectiveStep(self.plan, self.receipts)
        self.assertEqual(TorchCollectivePlan.from_wire(self.plan.wire()), self.plan)
        self.assertEqual(TorchCollectiveStep.from_wire(proposal.wire()), proposal)
        self.assertEqual(TorchCollectiveStep.from_wire(proposal.wire()).commit_sha256, proposal.commit_sha256)
        for value, parse in ((self.plan, TorchCollectivePlan.from_wire), (proposal, TorchCollectiveStep.from_wire)):
            wire = value.wire()
            self.assertEqual(parse(wire, max_bytes=len(wire.encode("utf-8"))), value)
            with self.assertRaisesRegex(ValueError, "byte budget"):
                parse(wire, max_bytes=len(wire.encode("utf-8")) - 1)
            with self.assertRaisesRegex(ValueError, "canonical"):
                parse(wire + " ")
            with self.assertRaisesRegex(ValueError, "byte budget"):
                value.wire(max_bytes=1)
        for key in ("plan_sha256", "generation"):
            data = json.loads(self.plan.wire())
            data[key] = "e" * 64 if key == "plan_sha256" else self.plan.generation + 1
            with self.assertRaisesRegex(ValueError, "digest"):
                TorchCollectivePlan.from_wire(json.dumps(data, sort_keys=True, separators=(",", ":")))
        data = json.loads(proposal.wire())
        data["commit_sha256"] = "e" * 64
        with self.assertRaisesRegex(ValueError, "digest"):
            TorchCollectiveStep.from_wire(json.dumps(data, sort_keys=True, separators=(",", ":")))
        data = json.loads(proposal.wire())
        data["receipts"].pop()
        with self.assertRaisesRegex(DatasetReadError, "every expected rank"):
            TorchCollectiveStep.from_wire(json.dumps(data, sort_keys=True, separators=(",", ":")))

    def test_actual_rank_processes_durable_cas_unknown_ack_reopen_exact_original_receipt(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            plan_file = root / "plan.json"
            plan_file.write_text(self.plan.wire(), encoding="utf-8")
            ranks = [subprocess.Popen([sys.executable, "-B", __file__, "--rank-receipt", directory, str(rank),
                                       str(plan_file)],
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                     for rank in range(2)]
            try:
                for process in ranks:
                    out, err = process.communicate(timeout=45)
                    self.assertEqual(process.returncode, 0, (out + err).decode())
            finally:
                for process in ranks:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
            states = tuple(((root / f"{rank}-model.bin").read_bytes(), (root / f"{rank}-rng.bin").read_bytes())
                           for rank in range(2))
            receipts = tuple(TorchRankReceipt.from_wire((root / f"{rank}-receipt.json").read_text(encoding="utf-8"),
                                                        self.plan) for rank in range(2))
            proposal = TorchCollectiveStep(self.plan, receipts)
            authority = _DurableApplicationFixture(root / "external-app.sqlite")
            authority.enroll(self.plan, {sha256(data).hexdigest(): data for state in states for data in state})
            candidate = root / "proposal.json"
            candidate.write_text(proposal.wire(), encoding="utf-8")
            process = subprocess.run([sys.executable, "-B", __file__, "--durable-commit", str(authority.database),
                                      str(candidate), "lost"], capture_output=True, timeout=45)
            self.assertEqual(process.returncode, 75, process.stderr.decode())
            self.assertEqual(process.stdout, b"")
            # Independent replacement reads original durable receipt, never
            # resubmits the unknown operation or guesses from candidate bytes.
            result = subprocess.run([sys.executable, "-B", __file__, "--durable-lookup",
                                     str(authority.database), str(candidate)],
                                    capture_output=True, timeout=45)
            self.assertEqual(result.returncode, 0, result.stderr.decode())
            recovered = TorchCollectiveStep.from_wire(result.stdout.decode().rstrip("\n"))
            self.assertEqual(recovered, proposal)
            self.assertEqual(recover_collective_step(proposal, authority), proposal)
            for rank, receipt in enumerate(recovered.receipts):
                for previous, current in zip(self.plan.ranks[rank], receipt.checkpoints, strict=True):
                    self.assertEqual(current.cursor.next_position, previous.cursor.next_position + 1)
                    self.assertEqual(current.model_state_sha256, sha256(states[rank][0]).hexdigest())
                    self.assertEqual(current.random_state_sha256, sha256(states[rank][1]).hexdigest())

    def test_competing_separate_processes_share_only_original_durable_cas(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            alt = (b"alternate-model", b"alternate-rng")
            proposals = (TorchCollectiveStep(self.plan, self.receipts),
                         TorchCollectiveStep(self.plan, (self.receipts[0], _rank_receipt(self.plan, 1, *alt))))
            authority = _DurableApplicationFixture(root / "external-app.sqlite")
            authority.enroll(self.plan, {sha256(data).hexdigest(): data for state in (*self.states, alt)
                                         for data in state})
            workers = []
            try:
                for rank, proposal in enumerate(proposals):
                    candidate = root / f"proposal-{rank}.json"
                    candidate.write_text(proposal.wire(), encoding="utf-8")
                    workers.append(subprocess.Popen([sys.executable, "-B", __file__, "--durable-commit",
                                                     str(authority.database), str(candidate), "known"],
                                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE))
                results = [worker.communicate(timeout=30) for worker in workers]
                self.assertCountEqual([worker.returncode for worker in workers], [0, 4])
                winner = next(i for i, worker in enumerate(workers) if worker.returncode == 0)
                self.assertEqual(results[winner][0].decode().strip(), proposals[winner].commit_sha256)
                self.assertEqual(authority.lookup(proposals[winner].commit_sha256), proposals[winner])
                with self.assertRaisesRegex(DatasetReadError, "No exact committed"):
                    authority.lookup(proposals[1 - winner].commit_sha256)
            finally:
                for worker in workers:
                    if worker.poll() is None:
                        worker.kill()
                        worker.wait()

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

    def test_read_only_recovery_requires_exact_original_committed_step(self):
        proposal = TorchCollectiveStep(self.plan, self.receipts)
        changed_plan = replace(self.plan, generation=self.plan.generation + 1)
        changed_owner = replace(self.plan.ranks[0][0], owner="different-owner")
        changed_rank_plan = replace(self.plan, ranks=((changed_owner, *self.plan.ranks[0][1:]),
                                                     self.plan.ranks[1]))
        variants = [
            TorchCollectiveStep(plan, tuple(_rank_receipt(plan, rank, *state)
                                           for rank, state in enumerate(self.states)))
            for plan in (changed_plan, changed_rank_plan)
        ]

        class Lookup:
            def __init__(self, result):
                self.result = result
                self.calls = []

            def lookup(self, key):
                self.calls.append(key)
                if isinstance(self.result, Exception):
                    raise self.result
                return self.result

            def compare_and_swap(self, candidate):
                raise AssertionError("Recovery must never repeat the original commit")

        owner = Lookup(TorchCollectiveStep.from_wire(proposal.wire()))
        self.assertEqual(recover_collective_step(proposal, owner), proposal)
        self.assertEqual(owner.calls, [proposal.commit_sha256])
        for result in (None, proposal.commit_sha256, *variants):
            owner = Lookup(result)
            with self.assertRaisesRegex(DatasetReadError, "exact committed collective step"):
                recover_collective_step(proposal, owner)
            self.assertEqual(owner.calls, [proposal.commit_sha256])
        for error in (DatasetReadError("Original receipt unavailable"), TimeoutError("Owner unavailable")):
            owner = Lookup(error)
            with self.assertRaises(type(error)) as raised:
                recover_collective_step(proposal, owner)
            self.assertIs(raised.exception, error)
            self.assertEqual(owner.calls, [proposal.commit_sha256])
        owner = Lookup(proposal)
        with self.assertRaises(TypeError):
            recover_collective_step(proposal.commit_sha256, owner)
        self.assertEqual(owner.calls, [])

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
elif __name__ == "__main__" and len(sys.argv) == 5 and sys.argv[1] == "--durable-commit":
    _durable_commit(sys.argv[2], sys.argv[3], sys.argv[4] == "lost")
elif __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] == "--durable-lookup":
    _durable_lookup(sys.argv[2], sys.argv[3])

if __name__ == "__main__" and len(sys.argv) == 5 and sys.argv[1] == "--rank-receipt":
    _produce_rank_receipt(Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4])
