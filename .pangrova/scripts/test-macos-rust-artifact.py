"""ARM experiment: exercise the production Rust filesystem ABI in isolation."""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import threading

ROOT = Path(__file__).resolve().parents[2] / "pangrova-worker-native"


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main(binary):
    tls = load("lance_tls", "test-tools/oss-range-qualification/loopback_tls.py")
    fixture = load("artifact_wire", "bin/native-artifact-s3-fixture.py")

    state = None

    class Observed(fixture.VersionedArtifactS3):
        def respond(self, status, body=b"", headers=()):
            with self.server.artifact_lock:
                self.server.responses.append((self.command, status))
            super().respond(status, body, headers)

    def configure(service):
        nonlocal state
        state = service
        service.artifact_lock = threading.Lock()
        service.artifact_keys = set()
        service.artifact_originals = {}
        service.responses = []

    with tls.server(Observed, configure, s3=True) as (port, ca):
        result = subprocess.run(
            [binary, f"https://127.0.0.1:{port}", "--artifact-only"],
            env=dict(os.environ, **tls.s3_environment(ca)),
            capture_output=True, text=True, timeout=45,
        )
        versions = [line.removeprefix("ARTIFACT_VERSION=") for line in result.stdout.splitlines()
                    if line.startswith("ARTIFACT_VERSION=")]
        with state.artifact_lock:
            observed = list(state.responses)
            retained = len(versions) == 1 and state.artifact_originals.get(("canary.bin", versions[0]))
        print(f"Rust artifact: exit={result.returncode} TLS handshakes={state.handshakes} HTTP={observed}")
        if result.returncode or observed != [("PUT", 200), ("PUT", 412)] or not retained or retained[0] != b"ABCD":
            raise RuntimeError("Production Rust artifact wire did not preserve the authoritative version or duplicate rejection")


if __name__ == "__main__":
    main(sys.argv[1])
