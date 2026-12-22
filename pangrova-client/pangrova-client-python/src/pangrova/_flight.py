"""Forward-only, caller-owned Arrow Flight batch streams."""

from __future__ import annotations

from typing import TYPE_CHECKING
from threading import Lock
from collections.abc import Callable

from .errors import PangrovaError, ProtocolError, _close_preserving
from .models import ResultEndpoint

if TYPE_CHECKING:
    from pyarrow import RecordBatch, Schema


# Native's canonical IPC ceiling plus a bounded FlightData envelope, aligned
# with the Java client's ResultFlightLimits. Conservative Python default
# remains 64 MiB payload plus framing; clients may tighten it.
MAXIMUM_FLIGHT_MESSAGE_BYTES = 256 * 1024 * 1024 + 64 * 1024
DEFAULT_FLIGHT_MESSAGE_BYTES = 64 * 1024 * 1024 + 64 * 1024


class FlightBatchStream:
    """A context-managed, single-consumer Flight reader with explicit cancellation.

    Closing may interrupt an active read from another thread. This is not
    support for concurrent next() calls, automatic materialization or retry.
    """

    def __init__(self, endpoint: ResultEndpoint, *, timeout: float,
                 allow_insecure: bool, root_certificates: bytes | None,
                 certificate_chain: bytes | None, private_key: bytes | None,
                 on_close: Callable[[FlightBatchStream], None],
                 max_message_bytes: int = DEFAULT_FLIGHT_MESSAGE_BYTES,
                 max_batch_bytes: int = 64 * 1024 * 1024, max_batch_rows: int = 65_536):
        if type(max_message_bytes) is not int or not 0 < max_message_bytes <= MAXIMUM_FLIGHT_MESSAGE_BYTES:
            raise ValueError("Flight message limit exceeds the canonical envelope")
        if endpoint.protocol == "grpc" and not allow_insecure:
            raise ValueError("Plain Flight transport requires allow_insecure=True")
        if endpoint.protocol == "grpc" and any(x is not None for x in (
                root_certificates, certificate_chain, private_key)):
            raise ValueError("Flight TLS material requires grpc+tls")
        # The base SDK can be installed without loading Arrow. A stream requires
        # the explicitly installed Flight-capable PyArrow distribution.
        try:
            import pyarrow.flight as flight
        except ImportError as exc:
            raise PangrovaError("Arrow streaming requires Flight-capable PyArrow") from exc
        self._on_close = on_close
        self._state_lock = Lock()
        self._closed = False
        self._eof = False
        self._reader = None
        self._max_batch_bytes = max_batch_bytes
        self._max_batch_rows = max_batch_rows
        self._client = flight.FlightClient(
            endpoint.uri, tls_root_certs=root_certificates,
            cert_chain=certificate_chain, private_key=private_key,
            generic_options=[("grpc.max_receive_message_length", max_message_bytes)])
        try:
            ticket = flight.Ticket(endpoint.ticket.encode("utf-8"))
            self._reader = self._client.do_get(ticket, flight.FlightCallOptions(timeout=timeout))
            self.schema: Schema = self._reader.schema
        except BaseException as primary:
            _close_preserving(self.close, primary)
            raise

    @property
    def eof(self) -> bool:
        with self._state_lock:
            return self._eof

    def __enter__(self) -> FlightBatchStream:
        with self._state_lock:
            if self._closed:
                raise PangrovaError("Flight reader is closed")
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        _close_preserving(self.close, exc)

    def __iter__(self) -> FlightBatchStream:
        return self

    def __next__(self) -> RecordBatch:
        with self._state_lock:
            if self._eof:
                raise StopIteration
            if self._closed:
                raise PangrovaError("Flight reader is closed")
            reader = self._reader
        try:
            while True:
                chunk = reader.read_chunk()
                batch = chunk.data
                if batch is not None and (
                        batch.num_rows > self._max_batch_rows
                        or batch.get_total_buffer_size() > self._max_batch_bytes):
                    raise ProtocolError("Flight batch exceeds configured row or retained-byte limit")
                # A successful transport read may race cancellation, or
                # contain only metadata. Do not publish another batch once
                # the owner has closed the reader.
                with self._state_lock:
                    if self._closed:
                        raise PangrovaError("Flight reader is closed")
                    if batch is not None:
                        return batch
        except StopIteration:
            with self._state_lock:
                # Cancellation can terminate the transport iterator. Only a
                # naturally exhausted, still-owned reader may establish EOF.
                if self._closed:
                    raise PangrovaError("Flight reader is closed") from None
                self._eof = True
            self.close()
            raise
        except BaseException as primary:
            _close_preserving(self.close, primary)
            raise

    def close(self) -> None:
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
            # A retained PyArrow reader can keep an exhausted RPC alive even
            # after FlightClient.close(). Transfer ownership to this call only.
            reader, client, eof = self._reader, self._client, self._eof
            on_close = self._on_close
            self._reader = self._client = self._on_close = None
        # Complete every cleanup step even when cancellation or connection
        # release itself fails; first failure remains the primary exception.
        primary = None
        try:
            if reader is not None and not eof:
                reader.cancel()
        except BaseException as exc:
            primary = exc
        try:
            _close_preserving(client.close, primary)
        except BaseException as exc:
            primary = exc
        _close_preserving(lambda: on_close(self), primary)
        if primary is not None:
            raise primary
