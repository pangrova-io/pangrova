"""Create ephemeral loopback trust; no insecure production switch or cloud requests."""

import contextlib
import http.server
import pathlib
import ssl
import subprocess
import sys
import tempfile
import threading


class TlsServer(http.server.ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        # A wrong-SAN check closes TLS without sending HTTP.
        if not isinstance(sys.exc_info()[1], (BrokenPipeError, ConnectionResetError)):
            super().handle_error(request, client_address)


@contextlib.contextmanager
def server(handler, configure=lambda _service: None):
    with tempfile.TemporaryDirectory() as tmp:
        cert, key = (pathlib.Path(tmp) / x for x in ("ca.pem", "key.pem"))
        subprocess.run(
            [
                "openssl",
                "req",
                "-new",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-x509",
                "-days",
                "1",
                "-subj",
                "/CN=oss-range-fixture",
                "-addext",
                "subjectAltName=IP:127.0.0.1,DNS:fixture-bucket.localhost",
                "-addext",
                "extendedKeyUsage=serverAuth",
                "-keyout",
                str(key),
                "-out",
                str(cert),
            ],
            check=True,
            capture_output=True,
        )
        with TlsServer(("127.0.0.1", 0), handler) as service:
            configure(service)
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.load_cert_chain(cert, key)
            service.socket = tls.wrap_socket(service.socket, server_side=True)
            thread = threading.Thread(target=service.serve_forever, daemon=True)
            thread.start()
            try:
                yield str(service.server_address[1]), str(cert)
            finally:
                service.shutdown()
                thread.join()
