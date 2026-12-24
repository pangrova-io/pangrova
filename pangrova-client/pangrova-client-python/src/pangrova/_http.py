"""Single-origin REST transport for the Coordinator API."""

from __future__ import annotations

import base64
import json
import math
import random
import time
from http.client import HTTPException
import ssl
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPSHandler, HTTPRedirectHandler, Request, build_opener

from .errors import ConnectionError, ProtocolError, RequestError


def _backoff(attempt: int) -> float:
    base = min(0.5 * (2 ** attempt), 8.0)
    return base * (0.5 + random.random() * 0.5)


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        # A server-directed URL never receives the submitting principal's credentials.
        return None


def _unique_object(pairs: list[tuple[str, object]]) -> dict:
    result: dict = {}
    for key, value in pairs:
        if key in result:
            raise ProtocolError("Duplicate field in Coordinator JSON response")
        result[key] = value
    return result


def _invalid_constant(value: str) -> None:
    raise ProtocolError("Non-finite Coordinator JSON value")


def _finite_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ProtocolError("Non-finite Coordinator JSON value")
    return number


def _read_bounded(response, limit: int, label: str) -> bytes:
    """Reject oversized and truncated bounded HTTP JSON representations."""
    length = response.headers.get("Content-Length")
    expected = None
    if length is not None:
        try:
            expected = int(length)
        except ValueError as exc:
            raise ProtocolError(f"Invalid {label} response length") from exc
        if expected < 0 or expected > limit:
            raise ProtocolError(f"{label} JSON response exceeded configured byte limit")
    raw = response.read(limit + 1)
    if expected is not None and len(raw) != expected:
        raise ProtocolError(f"Truncated {label} response")
    if len(raw) > limit:
        raise ProtocolError(f"{label} JSON response exceeded configured byte limit")
    return raw


# Only stateless observations can be repeated without a higher-level receipt
# or owner-specific recovery decision. HTTP method alone is insufficient.
_RETRYABLE_OBSERVATIONS = frozenset({"/v1/health", "/v1/health/live", "/v1/server/info"})
_RETRYABLE_STATUS = frozenset({429, 503})


class RestTransport:
    def __init__(self, origin: str, token: str | None, username: str | None,
                 password: str | None, ca_file: str | None, allow_insecure: bool,
                 max_response_bytes: int, max_retries: int = 3):
        if type(origin) is not str or not origin or any(ord(c) < 32 or ord(c) == 127 for c in origin):
            raise ValueError("Coordinator URL must be a single HTTP(S) origin")
        if type(allow_insecure) is not bool:
            raise ValueError("allow_insecure must be boolean")
        parsed = urlsplit(origin)
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname
                or parsed.username is not None or parsed.password is not None
                or parsed.path not in {"", "/"} or parsed.query or parsed.fragment
                or any(c.isspace() for c in origin)):
            raise ValueError("Coordinator URL must be a single HTTP(S) origin")
        if parsed.port is not None and not 1 <= parsed.port <= 65535:
            raise ValueError("Invalid Coordinator port")
        if parsed.scheme == "http" and not allow_insecure:
            raise ValueError("Plain HTTP requires allow_insecure=True")
        if ca_file is not None and parsed.scheme != "https":
            raise ValueError("REST trust roots require HTTPS")
        if token is not None and (username is not None or password is not None):
            raise ValueError("Choose Bearer or Basic authentication, not both")
        if (username is None) != (password is None):
            raise ValueError("Basic authentication requires username and password")
        if token is not None and (type(token) is not str or not token or not token.isascii() or not token.isprintable() or any(c.isspace() for c in token)):
            raise ValueError("Invalid Bearer token")
        if username is not None and (type(username) is not str or type(password) is not str
                                     or not username or ":" in username):
            raise ValueError("Invalid Basic username")
        self.origin = origin.rstrip("/")
        self._max_bytes = max_response_bytes
        self._max_retries = max(0, max_retries)
        self._auth = None
        if token is not None:
            self._auth = "Bearer " + token
        elif username is not None:
            self._auth = "Basic " + base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
        context = ssl.create_default_context(cafile=ca_file)
        self._opener = build_opener(_NoRedirect(), HTTPSHandler(context=context))

    def request(self, method: str, path: str, body: dict | None, timeout: float,
                headers: dict[str, str] | None = None,
                accepted: tuple[int, ...] = (200,), *, response_limit: int | None = None) -> tuple[int, dict]:
        status, raw, _ = self._request(method, path, body, timeout, headers, accepted, "application/json",
                                       response_limit)
        if status == 204:
            if raw:
                raise ProtocolError("No-content response contains a body")
            return status, {}
        return status, self._decode(raw)

    def get_bytes(self, path: str, timeout: float, headers: dict[str, str] | None,
                  content_type: str) -> bytes:
        _, raw, actual = self._request("GET", path, None, timeout, headers, (200,), content_type)
        if actual != content_type:
            raise ProtocolError("Coordinator response content type differs from requested representation")
        return raw

    def post_bytes(self, path: str, body: dict, timeout: float,
                   content_type: str, response_limit: int) -> bytes:
        _, raw, actual = self._request("POST", path, body, timeout, None, (200,), content_type, response_limit)
        if actual != content_type:
            raise ProtocolError("Coordinator response content type differs from requested representation")
        return raw

    def _request(self, method: str, path: str, body: dict | None, timeout: float,
                 headers: dict[str, str] | None, accepted: tuple[int, ...],
                 accept: str, response_limit: int | None = None) -> tuple[int, bytes, str | None]:
        if response_limit is not None and (type(response_limit) is not int or response_limit <= 0):
            raise ValueError("REST response limit must be positive")
        request_headers = {"Accept": accept, "X-Pangrova-Api-Version": "2"}
        if self._auth is not None:
            request_headers["Authorization"] = self._auth
        if headers:
            request_headers.update(headers)
        data = None
        if body is not None:
            data = json.dumps(body, allow_nan=False, separators=(",", ":")).encode("utf-8")
        if body is not None or method == "POST":
            request_headers["Content-Type"] = "application/json"
        retryable = method == "GET" and path in _RETRYABLE_OBSERVATIONS
        deadline = time.monotonic() + timeout
        attempts = 1 + (self._max_retries if retryable else 0)
        last_error: Exception | None = None
        for attempt in range(attempts):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ConnectionError(f"Coordinator {method} request deadline exceeded") from last_error
            request = Request(self.origin + path, data=data, headers=request_headers, method=method)
            try:
                try:
                    with self._opener.open(request, timeout=remaining) as response:
                        status = response.status
                        if (status in accepted and request_headers.get("Prefer") == "respond-async"
                                and response.headers.get_all("Preference-Applied") != ["respond-async"]):
                            raise ProtocolError("Coordinator did not confirm asynchronous acceptance")
                        raw = self._read(response, response_limit)
                        actual = response.headers.get_content_type()
                except HTTPError as exc:
                    with exc:
                        status = exc.code
                        raw = self._read(exc, response_limit)
                        actual = exc.headers.get_content_type()
            except (URLError, OSError, TimeoutError, HTTPException) as exc:
                last_error = exc
                # urllib wraps TLS/connect timeouts in URLError; retain the
                # absolute caller budget even when no HTTP response was opened.
                if time.monotonic() >= deadline:
                    raise ConnectionError(f"Coordinator {method} request deadline exceeded") from exc
                if attempt + 1 < attempts:
                    delay = _backoff(attempt)
                    if delay < deadline - time.monotonic():
                        time.sleep(delay)
                        continue
                reason = exc.reason if isinstance(exc, URLError) else exc
                if isinstance(reason, TimeoutError):
                    raise ConnectionError(f"Coordinator {method} transport timed out before its request deadline") from exc
                raise ConnectionError(f"Coordinator {method} request could not complete") from exc
            # The socket timeout bounds each operation, not the whole exchange: a server
            # trickling bytes can still exceed the caller's budget, so enforce it here.
            if time.monotonic() > deadline:
                raise ConnectionError(f"Coordinator {method} response exceeded its request deadline")
            if retryable and status not in accepted and status in _RETRYABLE_STATUS and attempt + 1 < attempts:
                delay = _backoff(attempt)
                if delay < deadline - time.monotonic():
                    time.sleep(delay)
                    continue
            if status not in accepted:
                code = None
                message = "Coordinator rejected request"
                try:
                    payload = self._decode(raw)
                    error = payload.get("error")
                    if not isinstance(error, dict):
                        error = payload
                    if isinstance(error.get("type"), str):
                        code = error["type"]
                    elif isinstance(error.get("error_code"), str):
                        code = error["error_code"]
                    elif isinstance(error.get("code"), str):
                        code = error["code"]
                    if isinstance(error.get("message"), str):
                        message = error["message"]
                except ProtocolError:
                    pass
                raise RequestError(status, code, message)
            return status, raw, actual
        raise ConnectionError(f"Coordinator {method} request exhausted retries") from last_error

    def _read(self, response, response_limit: int | None = None) -> bytes:
        limit = self._max_bytes if response_limit is None else min(self._max_bytes, response_limit)
        return _read_bounded(response, limit, "Coordinator")

    @staticmethod
    def _decode(raw: bytes) -> dict:
        try:
            payload = json.loads(raw, object_pairs_hook=_unique_object, parse_constant=_invalid_constant, parse_float=_finite_float)
        except (UnicodeDecodeError, ValueError, RecursionError) as exc:
            raise ProtocolError("Coordinator returned invalid JSON") from exc
        if not isinstance(payload, dict):
            raise ProtocolError("Coordinator response must be a JSON object")
        return payload
