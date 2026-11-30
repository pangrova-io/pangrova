"""Explicit durable Stage import jobs; no background training or inference."""

from __future__ import annotations

from dataclasses import dataclass
from re import fullmatch
from time import monotonic, sleep
from uuid import UUID

from .client import Client, _positive
from .errors import ProtocolError
from .files import FileLocation
from .models import integer

_STATES = frozenset({"DISCOVERING", "PREPARING", "WRITING", "CANCEL_REQUESTED", "PUBLISHED", "ABORTED", "FAILED"})


def _uuid(value: str) -> str:
    if type(value) is not str or str(UUID(value)) != value:
        raise ValueError("A canonical UUID is required")
    return value


@dataclass(frozen=True, slots=True)
class StageImportRequest:
    import_id: str
    stage_id: str
    destination_table_id: str
    paths: tuple[str, ...]

    def __post_init__(self) -> None:
        for value in (self.import_id, self.stage_id, self.destination_table_id):
            _uuid(value)
        if isinstance(self.paths, (str, bytes)):
            raise ValueError("Stage paths must be an explicit sequence")
        paths = tuple(self.paths)
        if not 1 <= len(paths) <= 4096:
            raise ValueError("Stage paths must be nonempty and bounded to 4096 entries")
        for path in paths:
            FileLocation("stages", "catalog", "schema", "stage", path)
        if len(set(paths)) != len(paths):
            raise ValueError("Stage paths must be distinct")
        object.__setattr__(self, "paths", paths)

    def to_wire(self) -> dict:
        return {"importId": self.import_id, "stageId": self.stage_id,
                "destinationTableId": self.destination_table_id, "paths": list(self.paths)}


@dataclass(frozen=True, slots=True)
class StageImportStatus:
    import_id: str
    state: str
    requested_sources: int
    discovered_sources: int
    manifest_sha256: str | None
    failure_code: str | None = None

    @property
    def terminal(self) -> bool:
        return self.state in {"PUBLISHED", "ABORTED", "FAILED"}

    @classmethod
    def from_wire(cls, body: dict, import_id: str) -> StageImportStatus:
        if (body.get("importId") != import_id or type(body.get("state")) is not str
                or body["state"] not in _STATES):
            raise ProtocolError("Stage import status identity or state differs from the requested job")
        state = body["state"]
        requested = integer(body.get("requestedSources"), "Stage requested sources")
        discovered = integer(body.get("discoveredSources"), "Stage discovered sources")
        digest = body.get("manifestSha256")
        if not 1 <= requested <= 4096 or not 0 <= discovered <= requested:
            raise ProtocolError("Invalid Stage import source counts")
        if digest is not None and (not isinstance(digest, str) or fullmatch(r"[0-9a-f]{64}", digest) is None):
            raise ProtocolError("Invalid Stage import manifest digest")
        if state == "PUBLISHED" and (discovered != requested or digest is None):
            raise ProtocolError("Published Stage import lacks complete source evidence")
        failure = body.get("failureCode")
        if failure is not None and (type(failure) is not str or not failure.strip() or len(failure) > 128
                                    or not failure.isprintable()):
            raise ProtocolError("Invalid Stage import failure code")
        if state == "FAILED" and failure is None:
            raise ProtocolError("Failed Stage import requires its failure code")
        if state not in {"FAILED", "ABORTED"} and failure is not None:
            raise ProtocolError("Unexpected Stage import failure code")
        return cls(import_id, state, requested, discovered, digest, failure)


class StageClient:
    """Submit, observe, and cancel exact owner-authorized Stage imports."""

    def __init__(self, client: Client):
        self._client = client

    def submit_import(self, request: StageImportRequest) -> StageImportStatus:
        """No automatic replay. Caller owns its UUID and exact request."""
        _, response = self._client._request_json("POST", "/v1/stage-imports",
                                                 body=request.to_wire(), accepted=(202,))
        result = StageImportStatus.from_wire(response, request.import_id)
        if result.requested_sources != len(request.paths):
            raise ProtocolError("Stage import response source count differs from the exact request")
        return result

    def status(self, import_id: str, *, timeout: float | None = None) -> StageImportStatus:
        _, response = self._client._request_json("GET", "/v1/stage-imports/" + _uuid(import_id), timeout=timeout)
        return StageImportStatus.from_wire(response, import_id)

    def cancel(self, import_id: str) -> StageImportStatus:
        """Request cancellation intent only; do not infer physical drain."""
        _, response = self._client._request_json("DELETE", "/v1/stage-imports/" + _uuid(import_id), accepted=(202,))
        return StageImportStatus.from_wire(response, import_id)

    def wait(self, import_id: str, *, timeout: float | None = None) -> StageImportStatus:
        deadline = monotonic() + (self._client.query_timeout if timeout is None else _positive(timeout, "timeout"))
        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("Stage import did not converge before deadline")
            status = self.status(import_id, timeout=remaining)
            if monotonic() >= deadline:
                raise TimeoutError("Stage import did not converge before deadline")
            if status.terminal:
                return status
            sleep(min(0.5, max(0.0, deadline - monotonic())))
