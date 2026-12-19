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
        directory = pathlib.Path(tmp)
        ca, ca_key, cert, key, request, extensions = (
            directory / name for name in ("ca.pem", "ca-key.pem", "leaf.pem", "leaf-key.pem", "leaf.csr", "leaf.ext")
        )
        # The Worker trusts a CA, while rustls requires the server to present an end-entity leaf.
        extensions.write_text(
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n"
            "subjectAltName=IP:127.0.0.1,DNS:fixture-bucket.localhost\n",
            encoding="ascii",
        )
        for command in (
            [
                "openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-x509", "-days", "1",
                "-subj", "/CN=pangrova-loopback-fixture-ca",
                "-addext", "basicConstraints=critical,CA:TRUE,pathlen:0",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                "-keyout", str(ca_key), "-out", str(ca),
            ],
            [
                "openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                "-subj", "/CN=pangrova-loopback-fixture", "-keyout", str(key), "-out", str(request),
            ],
            [
                "openssl", "x509", "-req", "-in", str(request), "-CA", str(ca), "-CAkey", str(ca_key),
                "-CAcreateserial", "-days", "1", "-extfile", str(extensions), "-out", str(cert),
            ],
        ):
            subprocess.run(command, check=True, capture_output=True)
        with TlsServer(("127.0.0.1", 0), handler) as service:
            configure(service)
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.load_cert_chain(cert, key)
            service.socket = tls.wrap_socket(service.socket, server_side=True)
            thread = threading.Thread(target=service.serve_forever, daemon=True)
            thread.start()
            try:
                yield str(service.server_address[1]), str(ca)
            finally:
                service.shutdown()
                thread.join()
