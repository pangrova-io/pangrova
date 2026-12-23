"""Own exact-origin Worker connections independently of Coordinator credentials."""

from collections.abc import Iterator
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPResponse, HTTPSConnection
from select import select
from socket import SHUT_RDWR, socket
from ssl import SSLContext, SSLSocket, SSLWantReadError
from threading import Condition, Lock, Thread
from time import monotonic
from urllib.parse import urlsplit

from .errors import PangrovaError

_IDLE_SECONDS = 2.0


def _idle_socket_ready_for_request(sock: socket) -> bool:
    if isinstance(sock, SSLSocket) and sock.pending():
        return False  # Unsolicited decrypted application data is never reusable.
    if not select((sock,), (), (), 0)[0]:
        return True
    if not isinstance(sock, SSLSocket):
        return False  # EOF or unsolicited plain HTTP bytes.
    # TLS can be readable for post-handshake control records (e.g. session tickets)
    # even without application bytes. Probe only before dispatch and only once.
    sock.setblocking(False)
    try:
        sock.recv(1)
    except SSLWantReadError:
        return True  # TLS consumed control data; no application data is available.
    return False  # EOF or application payload: discard rather than interpreting either.


class FileWorkerHttp:
    """Keep at most one idle socket, never retry a request, and discard uncertain responses."""

    def __init__(self, context: SSLContext, block_bytes: int):
        self._context = context
        self._block_bytes = block_bytes
        self._lock = Lock()
        self._idle: tuple[str, HTTPConnection, float] | None = None
        self._closed = False
        self._deadline_changed = Condition(self._lock)
        self._range_deadlines: dict[socket, float] = {}
        self._watchdog: Thread | None = None

    def _arm_range(self, sock: socket, deadline: float) -> None:
        with self._deadline_changed:
            if self._closed:
                raise PangrovaError("FILE Worker transport is closed")
            self._range_deadlines[sock] = deadline
            if self._watchdog is None:
                self._watchdog = Thread(target=self._watch_ranges, daemon=True, name="pangrova-file-deadlines")
                try:
                    self._watchdog.start()
                except RuntimeError:
                    self._watchdog = None
                    self._range_deadlines.pop(sock, None)
                    raise PangrovaError("Could not enforce the FILE range deadline") from None
            self._deadline_changed.notify()

    def _disarm_range(self, sock: socket) -> bool:
        with self._deadline_changed:
            deadline = self._range_deadlines.pop(sock, None)
            self._deadline_changed.notify()
            # A watchdog that already claimed this socket may still be shutting
            # it down. Never offer it for another request, even on full ACK.
            return deadline is not None and monotonic() < deadline

    def _watch_ranges(self) -> None:
        # One watcher per active transport, not one timer/thread per request.
        # The registry contains only sockets owned by currently admitted requests.
        while True:
            with self._deadline_changed:
                if not self._range_deadlines:
                    if self._closed or not self._deadline_changed.wait(_IDLE_SECONDS):
                        if not self._range_deadlines:
                            self._watchdog = None
                            return
                    continue
                now = monotonic()
                next_deadline = min(self._range_deadlines.values())
                if next_deadline > now:
                    self._deadline_changed.wait(next_deadline - now)
                    continue
                expired = [sock for sock, deadline in self._range_deadlines.items() if deadline <= now]
                for sock in expired:
                    del self._range_deadlines[sock]
            # shutdown interrupts an aggregate HTTP/TLS read even if each recv
            # was individually within its idle timeout. A claimed socket cannot return to the idle pool.
            for sock in expired:
                try:
                    sock.shutdown(SHUT_RDWR)
                except OSError:
                    pass  # Completion may have closed this exact socket already.

    def _borrow(self, origin: str, timeout: float, reuse_ack: bool) -> HTTPConnection:
        old = None
        with self._lock:
            if self._closed:
                raise PangrovaError("FILE Worker transport is closed")
            if reuse_ack and self._idle is not None:
                host, old, deadline = self._idle
                self._idle = None
                sock = old.sock
                if host == origin and monotonic() < deadline and sock is not None:
                    try:
                        if _idle_socket_ready_for_request(sock):
                            old.timeout = timeout
                            sock.settimeout(timeout)
                            return old
                    except (OSError, ValueError):
                        pass  # No request was sent, so a fresh connection remains safe.
            parsed = urlsplit(origin)
            if parsed.scheme == "https":
                connection = HTTPSConnection(parsed.hostname, parsed.port, timeout=timeout,
                                             context=self._context, blocksize=self._block_bytes)
            else:
                connection = HTTPConnection(parsed.hostname, parsed.port, timeout=timeout,
                                            blocksize=self._block_bytes)
        if old is not None:
            old.close()
        return connection

    def _release(self, origin: str, connection: HTTPConnection, reusable: bool) -> None:
        with self._lock:
            if reusable and not self._closed and self._idle is None and connection.sock is not None:
                self._idle = origin, connection, monotonic() + _IDLE_SECONDS
                return
        connection.close()

    @contextmanager
    def request(self, origin: str, path: str, method: str, headers: dict[str, str],
                data, timeout: float, *, reuse_ack: bool, range_deadline: float | None = None
                ) -> Iterator[HTTPResponse]:
        """Issue exactly one origin-form request; only exact read-to-end JSON ACKs can return a socket."""
        connection = self._borrow(origin, timeout, reuse_ack)
        reusable = False
        range_socket = None
        try:
            if not reuse_ack:
                headers = {**headers, "Connection": "close"}
            if range_deadline is not None:
                # Connect under the remaining socket timeout, then arm before
                # the first HTTP header/body byte is sent. A slow local source
                # may block its own read; it cannot keep the socket authorized.
                if connection.sock is None:
                    connection.connect()
                remaining = range_deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("FILE request deadline expired")
                range_socket = connection.sock
                if range_socket is None:
                    raise OSError("Cannot arm the exact FILE request socket")
                range_socket.settimeout(min(timeout, remaining))
                self._arm_range(range_socket, range_deadline)
            connection.request(method, path, body=data, headers=headers)
            with connection.getresponse() as response:
                lengths = response.headers.get_all("Content-Length", ())
                framed_ack = (reuse_ack and response.status == 200 and not response.will_close
                              and not response.headers.get_all("Transfer-Encoding")
                              and len(lengths) == 1 and response.length is not None and response.length > 0)
                yield response
                reusable = framed_ack and response.isclosed() and response.length == 0
                if reuse_ack and range_deadline is not None and monotonic() >= range_deadline:
                    reusable = False
                    raise TimeoutError("FILE request deadline expired")
        finally:
            if range_socket is not None:
                live = self._disarm_range(range_socket)
                reusable = reusable and live
            self._release(origin, connection, reusable)

    def close(self) -> None:
        """Seal new requests and close the idle socket; admitted requests retain their timeout."""
        with self._deadline_changed:
            self._closed = True
            self._deadline_changed.notify()
            idle = self._idle
            self._idle = None
        if idle is not None:
            idle[1].close()
