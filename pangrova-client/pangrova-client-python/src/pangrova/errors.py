"""Errors that preserve the public service status and query identity."""

from __future__ import annotations


class PangrovaError(Exception):
    """Base client error."""


class ProtocolError(PangrovaError):
    """The peer returned an invalid or contradictory protocol response."""


class ConnectionError(PangrovaError):
    """The transport could not complete a request."""


class RequestError(PangrovaError):
    """An unsuccessful HTTP response from the Coordinator."""

    def __init__(self, status: int, code: str | None, message: str):
        super().__init__(f"HTTP {status}: {code or 'REQUEST_FAILED'}: {message}")
        self.status = status
        self.code = code


class QueryError(PangrovaError):
    """A query terminated unsuccessfully, possibly after partial output."""

    def __init__(self, query_id: str, state: str, error: dict | None):
        super().__init__(f"Query {query_id} ended {state}: {error or 'No error detail'}")
        self.query_id = query_id
        self.state = state
        self.error = error


def _close_preserving(close, primary: BaseException | None) -> None:
    """Run cleanup without replacing an already active exception.

    Python 3.10 has no BaseException.add_note. Preserve the original exception
    identity/type and expose a failed cleanup via its explicit cause. When no
    primary exception exists, propagate cleanup failure normally.
    """
    try:
        close()
    except BaseException as cleanup:
        if primary is None or cleanup is primary:
            raise
        raise primary from cleanup
