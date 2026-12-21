"""Observe scoped Apple trust for the original loopback fixture."""
import argparse
import http.server
import pathlib
import re
import subprocess

from loopback_tls import server


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(204)
        self.end_headers()


def check(label, args, expected):
    result = subprocess.run(args, capture_output=True, text=True, timeout=20, check=False)
    matched = (result.returncode == 0) == expected
    print(f"{label}: exit={result.returncode} expectation_matched={matched}")
    if result.stderr:
        print(result.stderr[:600])
    return matched


def report_profile(label, path):
    # The public extensions are enough to compare what the issuer actually emitted.
    result = subprocess.run(["openssl", "x509", "-in", str(path), "-noout", "-text"],
                            capture_output=True, text=True, timeout=20, check=True)
    _, _, info = result.stdout.partition("X509v3 extensions:")
    names = {
        "X509v3 Basic Constraints": "2.5.29.19",
        "X509v3 Key Usage": "2.5.29.15",
        "X509v3 Extended Key Usage": "2.5.29.37",
        "X509v3 Subject Key Identifier": "2.5.29.14",
        "X509v3 Authority Key Identifier": "2.5.29.35",
        "X509v3 Subject Alternative Name": "2.5.29.17",
    }
    flags = []
    for name, critical in re.findall(r"^ {12}(\S[^\n]*?):\s*(critical)?[ \t]*$",
                                     info.partition("Signature Algorithm:")[0], re.MULTILINE):
        flags.append(f"{names.get(name, 'other')}:{'critical' if critical else 'noncritical'}")
    print(f"{label} extension flags: {' '.join(flags)}", flush=True)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--observe", action="store_true",
                        help="Record trust verdicts as evidence rather than a qualification")
    observe = parser.parse_args().observe
    results = []
    with server(Handler, s3=True) as (port, ca), server(Handler, s3=True) as (_, wrong_ca):
        chain = pathlib.Path(ca).with_name("leaf.pem").read_bytes()
        leaf = pathlib.Path(ca).with_name("leaf-only.pem")
        end = b"-----END CERTIFICATE-----"
        leaf.write_bytes(chain.split(end, 1)[0] + end + b"\n")
        for label, anchor, host, expected in (
            ("security-ip", ca, "127.0.0.1", True),
            ("security-dns", ca, "localhost", True),
            ("security-wrong-host", ca, "wrong.invalid", False),
            ("security-wrong-ca", wrong_ca, "127.0.0.1", False),
        ):
            results.append(check(label, [
                "/usr/bin/security", "verify-cert", "-c", str(leaf), "-r", anchor,
                "-p", "ssl", "-n", host, "-N", "-L",
            ], expected))
        if not all(results):
            report_profile("root", ca)
            report_profile("leaf", leaf)
        for label, anchor, expected in (("curl-ca", ca, True), ("curl-wrong-ca", wrong_ca, False)):
            results.append(check(label, [
                "/usr/bin/curl", "-q", "--noproxy", "*", "--max-time", "10",
                "--fail", "--silent", "--show-error", "--output", "/dev/null",
                "--cacert", anchor, f"https://127.0.0.1:{port}/",
            ], expected))
    complete = all(results)
    print(f"fixture_trust_expectations_matched={complete}", flush=True)
    if observe and not complete:
        print("::warning::Apple trust or curl fixture did not match expectations. This does not change SDK qualification.")
    return 0 if observe or complete else 1


if __name__ == "__main__":
    raise SystemExit(main())
