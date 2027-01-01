"""Named worker-local fault-injecting Client subclass for real SDK error paths.

The fixture only raises the same public errors the SDK already maps from a
real Coordinator/Worker refusal or transport loss. It never manufactures a
successful receipt, advances a checkpoint or retries a read. Configure it
through the environment on the worker/local process; a WorkerClientFactory
carries only this module and ``fault_client`` function name.
"""
from __future__ import annotations

import os

from pangrova import Client
from pangrova.errors import ConnectionError, RequestError

_MODES = frozenset({"revoke", "mid_flight", "truncated_batch", "lost_commit_ack"})


class _FaultFlightStream:
    """Borrowed Flight stream wrapper that injects one bounded transport fault."""

    def __init__(self, stream, mode):
        self._stream = stream
        self._mode = mode
        self._yielded = False
        self._truncated = False

    @property
    def schema(self):
        return self._stream.schema

    def __enter__(self):
        self._stream.__enter__()
        return self

    def __exit__(self, exc_type, exc, traceback):
        return self._stream.__exit__(exc_type, exc, traceback)

    def __iter__(self):
        return self

    def __next__(self):
        if self._mode == "mid_flight":
            if self._yielded:
                raise ConnectionError("Injected mid-Flight transport failure")
            batch = next(self._stream)
            self._yielded = True
            return batch
        if self._mode == "truncated_batch":
            batch = next(self._stream)
            if not self._truncated:
                self._truncated = True
                if batch.num_rows:
                    return batch.slice(0, batch.num_rows - 1)
            return batch
        return next(self._stream)

    def close(self):
        self._stream.close()


class FaultInjectingClient(Client):
    """Real loopback Client with one configured, deterministic fault boundary."""

    def __init__(self, *, endpoint, mode, token="fixture-token", ca_file=None, allow_insecure=False):
        if mode not in _MODES:
            raise ValueError(f"Unknown fault fixture mode: {mode}")
        super().__init__(endpoint, token=token, ca_file=ca_file, flight_ca_file=ca_file,
                         allow_insecure=allow_insecure)
        self.fault_mode = mode

    def _request_json_at(self, transport, method, path, **kwargs):
        if self.fault_mode == "revoke" and method == "GET" and path.startswith("/v1/query/"):
            raise RequestError(403, "PERMISSION_DENIED", "Injected authorization revocation")
        result = super()._request_json_at(transport, method, path, **kwargs)
        if (self.fault_mode == "lost_commit_ack" and method == "DELETE"
                and path.startswith("/v1/training-datasets/reads/")):
            # The original read-close acknowledgement is lost after the
            # server accepts the exact close intent; no caller-visible success.
            raise ConnectionError("Injected lost read-close/commit acknowledgement")
        return result

    def open_result(self, endpoint, *, timeout=None):
        stream = super().open_result(endpoint, timeout=timeout)
        if self.fault_mode in ("mid_flight", "truncated_batch"):
            return _FaultFlightStream(stream, self.fault_mode)
        return stream


def fault_client():
    """Named WorkerClientFactory entry point; configuration is worker-local."""
    mode = os.environ.get("PANGROVA_FAULT_MODE")
    if mode not in _MODES:
        raise RuntimeError("Set PANGROVA_FAULT_MODE to revoke, mid_flight, truncated_batch or lost_commit_ack")
    endpoint = os.environ.get("PANGROVA_FAULT_ENDPOINT")
    if not endpoint:
        raise RuntimeError("PANGROVA_FAULT_ENDPOINT must name the local authorized fixture origin")
    token = os.environ.get("PANGROVA_FAULT_TOKEN", "fixture-token")
    cert = os.environ.get("PANGROVA_FAULT_CERT")
    insecure = os.environ.get("PANGROVA_FAULT_INSECURE") == "1"
    return FaultInjectingClient(endpoint=endpoint, mode=mode, token=token,
                                ca_file=cert, allow_insecure=insecure)
