"""Create ephemeral loopback trust; no insecure production switch or cloud requests."""

import contextlib
import http.server
import os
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


class S3TlsServer(TlsServer):
    handshakes = 0

    def get_request(self):
        # socketserver otherwise discards handshake errors before the HTTP fixture sees them.
        try:
            connection = super().get_request()
        except OSError as failure:
            reason = getattr(failure, "reason", None) or type(failure).__name__
            print(f"S3 loopback TLS handshake failed: {reason}", file=sys.stderr, flush=True)
            raise
        self.handshakes += 1
        return connection


def s3_environment(ca):
    # Keep any existing exclusions for other CTest fixtures. Both spellings are
    # needed because the SDK and archive can use different HTTP transports.
    excluded = ["127.0.0.1", "localhost"]
    for name in ("no_proxy", "NO_PROXY"):
        excluded.extend(item for item in os.environ.get(name, "").split(",") if item)
    bypass = ",".join(dict.fromkeys(excluded))
    return {"no_proxy": bypass, "NO_PROXY": bypass, "PANGROVA_NATIVE_S3_CA_BUNDLE": ca}


@contextlib.contextmanager
def server(handler, configure=lambda _service: None, *, s3=False):
    with tempfile.TemporaryDirectory() as tmp:
        directory = pathlib.Path(tmp)
        ca, ca_key, cert, key, request, extensions = (
            directory / name for name in ("ca.pem", "ca-key.pem", "leaf.pem", "leaf-key.pem", "leaf.csr", "certificates.cnf")
        )
        # The Worker trusts a CA, while rustls requires the server to present an end-entity leaf.
        dns = "localhost" if s3 else "fixture-bucket.localhost"
        # Never inherit the runner's default req/x509 extensions. The fixture owns
        # the full CA and server profiles; native trust and hostname checks stay on.
        extensions.write_text(
            "[req]\n"
            "distinguished_name=fixture_dn\n"
            "[fixture_dn]\n"
            "[fixture_ca]\n"
            "basicConstraints=critical,CA:TRUE,pathlen:0\n"
            "keyUsage=critical,keyCertSign,cRLSign\n"
            "subjectKeyIdentifier=hash\n"
            "[fixture_server]\n"
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n"
            "subjectKeyIdentifier=hash\n"
            "authorityKeyIdentifier=keyid:always\n"
            f"subjectAltName=IP:127.0.0.1,DNS:{dns}\n",
            encoding="ascii",
        )
        for command in (
            [
                "openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256", "-x509", "-days", "1",
                "-config", str(extensions), "-extensions", "fixture_ca",
                "-subj", "/CN=pangrova-loopback-fixture-ca",
                "-keyout", str(ca_key), "-out", str(ca),
            ],
            [
                "openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256",
                "-config", str(extensions), "-subj", "/CN=pangrova-loopback-fixture",
                "-keyout", str(key), "-out", str(request),
            ],
            [
                "openssl", "x509", "-req", "-sha256", "-in", str(request), "-CA", str(ca), "-CAkey", str(ca_key),
                "-CAcreateserial", "-days", "1", "-extfile", str(extensions), "-extensions", "fixture_server",
                "-out", str(cert),
            ],
        ):
            subprocess.run(command, check=True, capture_output=True)
        server_type = S3TlsServer if s3 else TlsServer
        with server_type(("127.0.0.1", 0), handler) as service:
            configure(service)
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            if s3:
                # Serve the full ephemeral chain. Only the separate Worker CA file
                # supplies trust, including when libcurl uses the macOS trust engine.
                cert.write_bytes(cert.read_bytes() + ca.read_bytes())
                tls.set_alpn_protocols(["http/1.1"])
            tls.load_cert_chain(cert, key)
            service.socket = tls.wrap_socket(service.socket, server_side=True)
            thread = threading.Thread(target=service.serve_forever, daemon=True)
            thread.start()
            try:
                yield str(service.server_address[1]), str(ca)
            finally:
                service.shutdown()
                thread.join()
