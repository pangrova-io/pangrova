"""Actual independent mTLS application owner service/restart, not multi-host qualification."""
from dataclasses import replace
from hashlib import sha256
import os
from pathlib import Path
import select
import socket
import ssl
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from pangrova.dataset import DatasetReadError
from pangrova.integrations import ApplicationCheckpoint
from pangrova.integrations.torch_collective import (TorchCollectivePlan, commit_collective_step,
                                                     recover_collective_step)

_examples = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(_examples))
try:
    from torch_collective_owner import LocalCollectiveOwner
    from torch_collective_network import CollectiveNetworkOwner, CollectiveTLSServer, RemoteCollectiveOwner, _Handler
finally:
    sys.path.remove(str(_examples))

from test_torch_collective_owner import _proposal
from test_torch_collective import _rank_receipt


def _openssl(root, *args):
    subprocess.run(["openssl", *args], cwd=root, check=True, capture_output=True)


def _certificates(root):
    _openssl(root, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", "/CN=Test-application-CA", "-keyout", "ca.key", "-out", "ca.pem")
    for identity in ("server", "driver", "rank0", "rank1", "unlisted"):
        _openssl(root, "req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={identity}",
                 "-keyout", f"{identity}.key", "-out", f"{identity}.csr")
        ext = "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n" if identity == "server" else "extendedKeyUsage=clientAuth\n"
        (root / "ext.txt").write_text(ext)
        _openssl(root, "x509", "-req", "-in", f"{identity}.csr", "-CA", "ca.pem", "-CAkey",
                 "ca.key", "-CAcreateserial", "-days", "1", "-extfile", "ext.txt", "-out", f"{identity}.pem")


def _fingerprint(root, name):
    return sha256(ssl.PEM_cert_to_DER_cert((root / f"{name}.pem").read_text())).hexdigest()


def _context(root, *, name=None, server=False):
    if server:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.verify_mode = ssl.CERT_REQUIRED
        context.load_verify_locations(cafile=root / "ca.pem")
        name = "server"
    else:
        context = ssl.create_default_context(cafile=root / "ca.pem")
    if name is not None:
        context.load_cert_chain(root / f"{name}.pem", root / f"{name}.key")
    return context


def _serve(root, lose_ack, max_buffer_bytes):
    plan = TorchCollectivePlan.from_wire((root / "plan.json").read_text())
    owner = CollectiveNetworkOwner(LocalCollectiveOwner(root / "application.sqlite"), plan,
                                   _fingerprint(root, "driver"), tuple(_fingerprint(root, f"rank{i}")
                                                                        for i in range(2)), max_buffer_bytes=max_buffer_bytes)
    with CollectiveTLSServer(("127.0.0.1", 0), _context(root, server=True), owner) as server:
        if lose_ack:
            class DropCommittedReply(_Handler):
                def send_response(self, code, message=None):
                    if self.path == "/v1/commit" and code == 200:
                        self.connection.shutdown(socket.SHUT_RDWR)
                        raise ConnectionAbortedError("Fixture deliberately loses committed acknowledgement")
                    super().send_response(code, message)
            server.RequestHandlerClass = DropCommittedReply
        print(server.server_port, flush=True)
        server.serve_forever()


def _report(root, port, rank):
    plan = TorchCollectivePlan.from_wire((root / "plan.json").read_text())
    model = (root / f"{rank}-model.bin").read_bytes()
    rng = (root / f"{rank}-rng.bin").read_bytes()
    receipt = _rank_receipt(plan, rank, model, rng)
    RemoteCollectiveOwner("localhost", port, _context(root, name=f"rank{rank}")).submit_rank(receipt, model, rng)


class CollectiveNetworkTest(unittest.TestCase):
    def setUp(self):
        from test_integration_contract import IntegrationContractTest
        fixture = IntegrationContractTest()
        fixture.setUp()
        selection = fixture.select()
        cps = tuple(ApplicationCheckpoint.begin(selection.shard(rank, 2), f"rank-{rank}", epoch=7)
                    for rank in range(2))
        self.plan = TorchCollectivePlan("c" * 64, "d" * 64, 7, 2, 1, tuple((cp,) for cp in cps))
        self.states = ((b"rank0-model", b"rank0-rng"), (b"rank1-model", b"rank1-rng"))
        self.proposal = _proposal(self.plan, self.states)
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        _certificates(self.root)
        self.owner = LocalCollectiveOwner.create(self.root / "application.sqlite", self.plan,
                                                  max_artifact_bytes=65536, max_total_bytes=262144)
        (self.root / "plan.json").write_text(self.plan.wire())

    def start(self, *, lose_ack=False, max_buffer_bytes=64 * 1024 * 1024):
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join((str(_examples), str(Path(__file__).parent), env.get("PYTHONPATH", "")))
        process = subprocess.Popen([sys.executable, __file__, "--serve", str(self.root), str(int(lose_ack)),
                                    str(max_buffer_bytes)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
        self.addCleanup(self.stop, process)
        # This subprocess is an actual independent application owner. A
        # denied socket/environment is a test failure, not a silent skip.
        self.assertTrue(select.select([process.stdout], [], [], 20)[0], "Actual TLS service startup timed out")
        line = process.stdout.readline()
        self.assertTrue(line.strip().isdigit(), "Actual TLS service did not start")
        return process, int(line)

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.terminate()
        process.communicate(timeout=10)

    def client(self, port, name):
        return RemoteCollectiveOwner("localhost", port, _context(self.root, name=name))

    def submit(self, port, rank):
        self.client(port, f"rank{rank}").submit_rank(self.proposal.receipts[rank], *self.states[rank])

    def test_actual_tls_roles_exact_commit_unknown_reply_and_process_restart(self):
        import test_torch_collective
        import torch

        # Real separate CPU rank processes produce model, optimizer and RNG
        # state; the service receives each report using a distinct mTLS client.
        for rank in range(2):
            result = subprocess.run([sys.executable, "-B", test_torch_collective.__file__,
                                     "--rank-artifacts", str(self.root), str(rank)],
                                    capture_output=True, timeout=45)
            self.assertEqual(result.returncode, 0, result.stderr.decode())
        self.states = tuple(((self.root / f"{rank}-model.bin").read_bytes(),
                             (self.root / f"{rank}-rng.bin").read_bytes()) for rank in range(2))
        self.proposal = _proposal(self.plan, self.states)
        process, port = self.start(lose_ack=True)
        driver = self.client(port, "driver")
        with self.assertRaises(DatasetReadError):
            commit_collective_step(self.proposal, driver)
        # Unlisted but CA-signed, no certificate, and foreign rank are denied.
        for identity in ("unlisted", None, "rank1"):
            with self.assertRaises(DatasetReadError):
                self.client(port, identity).submit_rank(self.proposal.receipts[0], *self.states[0])
        with self.assertRaises(DatasetReadError):
            self.client(port, "rank0").submit_rank(self.proposal.receipts[0], b"x" * len(self.states[0][0]),
                                                    self.states[0][1])
        for rank in range(2):
            result = subprocess.run([sys.executable, "-B", __file__, "--report", str(self.root),
                                     str(port), str(rank)], capture_output=True, timeout=45)
            self.assertEqual(result.returncode, 0, result.stderr.decode())
        with self.assertRaises(DatasetReadError):
            self.submit(port, 0)
        with self.assertRaises(DatasetReadError):
            commit_collective_step(self.proposal, self.client(port, "rank0"))
        with self.assertRaises(DatasetReadError):
            commit_collective_step(self.proposal, driver)  # true committed ACK lost
        self.assertEqual(self.owner.lookup(self.proposal.commit_sha256), self.proposal)
        self.stop(process)
        _, fresh_port = self.start()
        fresh = self.client(fresh_port, "driver")
        self.assertEqual(recover_collective_step(self.proposal, fresh), self.proposal)
        for rank in range(2):
            client = self.client(fresh_port, f"rank{rank}")
            recovered = client.restore_rank(self.proposal, rank)
            self.assertEqual((recovered.model_optimizer, recovered.torch_rng), self.states[rank])
            torch.manual_seed(710 + rank)
            expected = torch.nn.Linear(2, 1)
            original_opt = torch.optim.SGD(expected.parameters(), lr=0.2, momentum=0.9)
            expected(torch.full((2, 2), float(rank + 1))).square().mean().backward()
            original_opt.step()
            expected_rng = torch.get_rng_state().clone()
            model = torch.nn.Linear(2, 1)
            optimizer = torch.optim.SGD(model.parameters(), lr=0.9, momentum=0.9)
            recovered.restore_rank(self.proposal, rank, model, optimizer, max_bytes=65536)
            self.assertTrue(torch.equal(torch.get_rng_state(), expected_rng))
            self.assertTrue(all(torch.equal(value, model.state_dict()[name])
                                for name, value in expected.state_dict().items()))
            self.assertEqual(optimizer.param_groups[0]["lr"], original_opt.param_groups[0]["lr"])
            for prior, restored in zip(expected.parameters(), model.parameters(), strict=True):
                self.assertTrue(torch.equal(original_opt.state[prior]["momentum_buffer"],
                                            optimizer.state[restored]["momentum_buffer"]))
            with self.assertRaises(DatasetReadError):
                client.restore_rank(self.proposal, 1 - rank)
        with self.assertRaises(DatasetReadError):
            commit_collective_step(self.proposal, fresh)
        with self.assertRaises(DatasetReadError):
            self.submit(fresh_port, 0)

        # The existing app authority, not a remote RPC, fences the next plan.
        next_plan = TorchCollectivePlan(self.plan.run_sha256, self.proposal.commit_sha256, self.plan.epoch,
                                        self.plan.generation, self.plan.step + 1,
                                        tuple(receipt.checkpoints for receipt in self.proposal.receipts))
        self.owner.authorize_next(self.proposal, next_plan)
        replacement = replace(next_plan, generation=next_plan.generation + 1,
                              ranks=tuple(tuple(replace(cp, owner=cp.owner + "-new",
                                                        generation=cp.generation + 1) for cp in rank)
                                          for rank in next_plan.ranks))
        self.owner.fence_pending(next_plan, replacement)
        with self.assertRaises(DatasetReadError):
            recover_collective_step(self.proposal, fresh)
        with self.assertRaises(DatasetReadError):
            self.client(fresh_port, "rank0").restore_rank(self.proposal, 0)

    def test_actual_transient_budget_rejects_before_durable_root_or_artifacts(self):
        import sqlite3

        _, port = self.start(max_buffer_bytes=1)
        with self.assertRaises(DatasetReadError):
            self.submit(port, 0)
        with self.assertRaises(DatasetReadError):
            self.submit(port, 1)
        with self.assertRaises(DatasetReadError):
            commit_collective_step(self.proposal, self.client(port, "driver"))
        self.assertEqual(self.owner.require_pending(self.plan), (65536, 262144))
        with sqlite3.connect(self.owner.database) as con:
            self.assertEqual(con.execute("SELECT COUNT(*) FROM training_commit").fetchone(), (0,))
            self.assertEqual(con.execute("SELECT COUNT(*) FROM training_artifact").fetchone(), (0,))

    def test_fenced_pending_plan_cannot_commit_even_with_full_transient_roster(self):
        _, port = self.start()
        self.submit(port, 0)
        self.submit(port, 1)
        replacement = replace(self.plan, generation=self.plan.generation + 1,
                              ranks=tuple(tuple(replace(cp, owner=cp.owner + "-new",
                                                        generation=cp.generation + 1) for cp in rank)
                                          for rank in self.plan.ranks))
        self.owner.fence_pending(self.plan, replacement)
        with self.assertRaises(DatasetReadError):
            commit_collective_step(self.proposal, self.client(port, "driver"))
        with self.assertRaises(DatasetReadError):
            self.owner.lookup(self.proposal.commit_sha256)
        self.assertEqual(self.owner.require_pending(replacement), (65536, 262144))


if __name__ == "__main__":
    if len(sys.argv) == 5 and sys.argv[1] == "--serve":
        _serve(Path(sys.argv[2]), sys.argv[3] == "1", int(sys.argv[4]))
    elif len(sys.argv) == 5 and sys.argv[1] == "--report":
        _report(Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
    else:
        unittest.main()
