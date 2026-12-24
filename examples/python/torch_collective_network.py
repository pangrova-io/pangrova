"""Optional application-owned mTLS transport for one enrolled collective step.

This is a small, single-owner reference deployment, not a Pangrova service,
distributed SQLite, DDP, or a training scheduler. The trusted application
configures a fixed exact plan and distinct certificate fingerprints. Only
that application can enroll or fence plans using its existing durable owner.
The network buffers rank reports in memory; only the existing SQLite step
CAS atomically persists all artifacts, receipt, root and cursors.
"""
from __future__ import annotations

import base64
from hashlib import sha256
from http.client import HTTPSConnection, HTTPException
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import ssl
from threading import Lock

from pangrova.dataset import DatasetReadError
from pangrova.integrations.torch_collective import (
    TorchCollectivePlan, TorchCollectiveStep, TorchRankReceipt,
)

from torch_collective_owner import LocalCollectiveOwner

_MAX_NETWORK_BYTES = 32 * 1024 * 1024


def _digest(value):
    return sha256(value).hexdigest()


def _is_digest(value):
    return (type(value) is str and len(value) == 64
            and all(char in "0123456789abcdef" for char in value))


def _encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def _decode(raw, fields):
    value = json.loads(raw)
    if type(value) is not dict or set(value) != set(fields) or _encode(value) != raw:
        raise ValueError("Noncanonical application network envelope")
    return value


def _binary(value, expected_size):
    if (type(value) is not str or len(value) != 4 * ((expected_size + 2) // 3)):
        raise ValueError("Rank artifact size differs from the authorized receipt")
    content = base64.b64decode(value, validate=True)
    if len(content) != expected_size or base64.b64encode(content).decode("ascii") != value:
        raise ValueError("Noncanonical exact rank artifact")
    return content


def _b64(value):
    return base64.b64encode(value).decode("ascii")


def _require_budget(value, maximum, name):
    if type(value) is not int or not 0 < value <= maximum:
        raise ValueError(f"Positive bounded {name} required")


class CollectiveNetworkOwner:
    """One enrolled plan, one application owner, no remotely mutable grants."""

    def __init__(self, owner: LocalCollectiveOwner, plan: TorchCollectivePlan,
                 driver_fingerprint: str, rank_fingerprints: tuple[str, ...],
                 *, max_request_bytes=16 * 1024 * 1024, max_buffer_bytes=64 * 1024 * 1024):
        if not isinstance(owner, LocalCollectiveOwner) or not isinstance(plan, TorchCollectivePlan):
            raise TypeError("Original application owner and enrolled plan required")
        fingerprints = (driver_fingerprint, *rank_fingerprints)
        if (type(rank_fingerprints) is not tuple or len(rank_fingerprints) != len(plan.ranks)
                or not all(map(_is_digest, fingerprints)) or len(set(fingerprints)) != len(fingerprints)):
            raise ValueError("Distinct explicit driver and rank certificates required")
        _require_budget(max_request_bytes, _MAX_NETWORK_BYTES, "network request/response budget")
        _require_budget(max_buffer_bytes, 1 << 30, "transient rank byte budget")
        self.owner, self.plan = owner, plan
        self.driver = driver_fingerprint
        self.ranks = {fingerprint: rank for rank, fingerprint in enumerate(rank_fingerprints)}
        self.max_request_bytes, self.max_buffer_bytes = max_request_bytes, max_buffer_bytes
        self._reports = {}
        self._buffer_bytes = 0
        self._lock = Lock()

    def role(self, peer, path):
        if path in ("/v1/commit", "/v1/lookup") and peer == self.driver:
            return None
        if path in ("/v1/report", "/v1/restore") and peer in self.ranks:
            return self.ranks[peer]
        raise PermissionError("Certificate is not enrolled for this operation")

    def execute(self, peer, path, raw):
        rank = self.role(peer, path)
        if len(raw) > self.max_request_bytes:
            raise ValueError("Network envelope exceeds configured budget")
        if path == "/v1/report":
            value = _decode(raw, ("receipt", "model", "rng"))
            receipt = TorchRankReceipt.from_wire(value["receipt"], self.plan)
            if receipt.rank != rank:
                raise PermissionError("Rank certificate does not own that receipt")
            with self._lock:
                limit, total = self.owner.require_pending(self.plan)
                size = receipt.model_optimizer_bytes + receipt.rng_bytes
                charge = size + len(value["receipt"].encode("utf-8"))
                if (max(receipt.model_optimizer_bytes, receipt.rng_bytes) > limit or size > total
                        or self._buffer_bytes + charge > self.max_buffer_bytes or rank in self._reports):
                    raise DatasetReadError("Rank already submitted or transient artifact budget exhausted")
                model = _binary(value["model"], receipt.model_optimizer_bytes)
                rng = _binary(value["rng"], receipt.rng_bytes)
                if _digest(model) != receipt.model_optimizer_sha256 or _digest(rng) != receipt.rng_sha256:
                    raise DatasetReadError("Rank bytes differ from exact receipt")
                self._reports[rank] = (receipt, model, rng)
                self._buffer_bytes += charge
            return _encode({"receipt": receipt.wire()})
        if path == "/v1/commit":
            value = _decode(raw, ("proposal",))
            proposal = TorchCollectiveStep.from_wire(value["proposal"])
            if proposal.plan != self.plan:
                raise DatasetReadError("Driver proposal differs from exact application plan")
            with self._lock:
                if (len(self._reports) != len(self.plan.ranks)
                        or any(self._reports[r][0] != receipt for r, receipt in enumerate(proposal.receipts))):
                    raise DatasetReadError("Complete independently authenticated rank roster required")
                artifacts = {}
                for receipt, model, rng in self._reports.values():
                    for digest, payload in ((receipt.model_optimizer_sha256, model), (receipt.rng_sha256, rng)):
                        if digest in artifacts and artifacts[digest] != payload:
                            raise DatasetReadError("Conflicting immutable rank bytes")
                        artifacts[digest] = payload
                # A single attempt only. An uncertain network/CAS outcome is
                # recovered by exact current lookup, never by replaying reports.
                self._reports.clear()
                self._buffer_bytes = 0
                committed = LocalCollectiveOwner(self.owner.database, artifacts).compare_and_swap(proposal)
            return _encode({"commit": committed})
        value = _decode(raw, ("commit",))
        if not _is_digest(value["commit"]):
            raise ValueError("Exact expected commit required")
        if path == "/v1/lookup":
            proposal = self.owner.lookup(value["commit"], network_plan=self.plan)
            if proposal.plan != self.plan:
                raise DatasetReadError("Receipt is outside the enrolled application plan")
            return _encode({"proposal": proposal.wire()})
        proposal, state = self.owner.rank_state(value["commit"], rank, network_plan=self.plan)
        if proposal.plan != self.plan:
            raise DatasetReadError("Receipt is outside the enrolled application plan")
        envelope = {"proposal": proposal.wire(), "rank": rank, "model": "", "rng": ""}
        encoded_bytes = len(_encode(envelope)) + 4 * (
            (len(state.model_optimizer) + 2) // 3 + (len(state.torch_rng) + 2) // 3)
        if encoded_bytes > self.max_request_bytes:
            raise DatasetReadError("Application response budget exhausted")
        envelope["model"], envelope["rng"] = _b64(state.model_optimizer), _b64(state.torch_rng)
        return _encode(envelope)


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *_):
        pass  # Never log proposals, authentication material or artifact bytes.

    def do_POST(self):
        authority = self.server.authority
        try:
            peer = _digest(self.connection.getpeercert(binary_form=True))
            authority.role(peer, self.path)  # authenticate before receiving data
            lengths = self.headers.get_all("Content-Length") or []
            if (len(lengths) != 1 or self.headers.get("Transfer-Encoding") is not None
                    or not lengths[0].isascii() or not lengths[0].isdigit() or len(lengths[0]) > 9
                    or not 0 < int(lengths[0]) <= authority.max_request_bytes):
                raise ValueError("Bounded fixed-length request required")
            raw = self.rfile.read(int(lengths[0]))
            if len(raw) != int(lengths[0]):
                raise ValueError("Incomplete fixed-length request")
            result = authority.execute(peer, self.path, raw)
            if len(result) > authority.max_request_bytes:
                raise DatasetReadError("Application response budget exhausted")
            code = 200
        except PermissionError:
            code, result = 403, b'{}'
        except (DatasetReadError, ValueError, TypeError, KeyError, OSError, RecursionError):
            # Never communicate whether a rejected foreign proposal exists.
            code, result = 409, b'{}'
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(result)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(result)


class CollectiveTLSServer(HTTPServer):
    """Serial bounded example server; deploy behind the application's controls."""

    def __init__(self, address, context, authority, *, timeout=10):
        if not isinstance(context, ssl.SSLContext) or context.verify_mode != ssl.CERT_REQUIRED:
            raise ValueError("Server must require TLS client certificates")
        if not isinstance(authority, CollectiveNetworkOwner) or not 0 < timeout <= 60:
            raise ValueError("Original bounded network authority required")
        self.context, self.authority, self.io_timeout = context, authority, timeout
        super().__init__(address, _Handler)

    def get_request(self):
        connection, address = super().get_request()
        try:
            connection.settimeout(self.io_timeout)
            return self.context.wrap_socket(connection, server_side=True), address
        except BaseException:
            connection.close()
            raise


class RemoteCollectiveOwner:
    """Fixed application HTTPS owner, with no redirects, retries or enrollment."""

    def __init__(self, host, port, context, *, max_bytes=16 * 1024 * 1024, timeout=10):
        if (not isinstance(context, ssl.SSLContext) or context.verify_mode != ssl.CERT_REQUIRED
                or not context.check_hostname or type(host) is not str or not host
                or any(char in host for char in "/?#@") or type(port) is not int or not 0 < port < 65536
                or not 0 < timeout <= 60):
            raise ValueError("Fixed HTTPS endpoint with hostname and certificate verification required")
        _require_budget(max_bytes, _MAX_NETWORK_BYTES, "network byte budget")
        self.host, self.port, self.context, self.max_bytes, self.timeout = host, port, context, max_bytes, timeout

    def _call(self, path, payload, fields):
        raw = _encode(payload)
        if len(raw) > self.max_bytes:
            raise ValueError("Application request exceeds configured budget")
        connection = HTTPSConnection(self.host, self.port, context=self.context, timeout=self.timeout)
        try:
            connection.request("POST", path, body=raw, headers={"Content-Type": "application/json",
                                                                "Connection": "close"})
            response = connection.getresponse()
            lengths = response.headers.get_all("Content-Length") or []
            if (response.status != 200 or len(lengths) != 1 or not lengths[0].isascii()
                    or not lengths[0].isdigit() or len(lengths[0]) > 9
                    or not 0 < int(lengths[0]) <= self.max_bytes
                    or response.getheader("Transfer-Encoding") is not None):
                raise DatasetReadError("Application network operation did not confirm the exact result")
            body = response.read(int(lengths[0]))
            if len(body) != int(lengths[0]):
                raise DatasetReadError("Incomplete application response")
            return _decode(body, fields)
        except (OSError, ValueError, HTTPException) as exc:
            raise DatasetReadError("Application network outcome unconfirmed; never automatically resubmit") from exc
        finally:
            connection.close()

    def submit_rank(self, receipt, model, rng):
        if not isinstance(receipt, TorchRankReceipt) or type(model) is not bytes or type(rng) is not bytes:
            raise TypeError("Exact rank receipt and immutable artifacts required")
        size = 4 * ((len(model) + 2) // 3 + (len(rng) + 2) // 3)
        if size + len(receipt.wire().encode("utf-8")) > self.max_bytes:
            raise ValueError("Rank artifact network budget exhausted")
        result = self._call("/v1/report", {"receipt": receipt.wire(), "model": _b64(model), "rng": _b64(rng)},
                            ("receipt",))
        if result["receipt"] != receipt.wire():
            raise DatasetReadError("Application did not confirm the exact rank report")
        # This acknowledgement is not a durable step confirmation.

    def compare_and_swap(self, proposal):
        if not isinstance(proposal, TorchCollectiveStep):
            raise TypeError("Exact original collective proposal required")
        committed = self._call("/v1/commit", {"proposal": proposal.wire()}, ("commit",))["commit"]
        if committed != proposal.commit_sha256:
            raise DatasetReadError("Application did not confirm the exact committed proposal")
        return committed

    def lookup(self, commit):
        if not _is_digest(commit):
            raise ValueError("Exact expected commit required")
        proposal = TorchCollectiveStep.from_wire(
            self._call("/v1/lookup", {"commit": commit}, ("proposal",))["proposal"])
        if proposal.commit_sha256 != commit:
            raise DatasetReadError("Application did not return the exact requested committed proposal")
        return proposal

    def restore_rank(self, proposal, rank):
        from pangrova.integrations.torch_checkpoint import TorchCPUState

        if not isinstance(proposal, TorchCollectiveStep) or type(rank) is not int or not 0 <= rank < len(proposal.receipts):
            raise ValueError("Exact original rank proposal required")
        value = self._call("/v1/restore", {"commit": proposal.commit_sha256}, ("proposal", "rank", "model", "rng"))
        if type(value["rank"]) is not int or value["rank"] != rank or TorchCollectiveStep.from_wire(value["proposal"]) != proposal:
            raise DatasetReadError("Restored application receipt differs")
        receipt = proposal.receipts[rank]
        state = TorchCPUState(_binary(value["model"], receipt.model_optimizer_bytes),
                              _binary(value["rng"], receipt.rng_bytes))
        state.verify_rank(proposal, rank, max_bytes=self.max_bytes)
        return state
