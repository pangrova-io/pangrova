#!/usr/bin/env python3
"""Use the original host fixture supervisor, with CTest in the sealed SDK.

The host still owns the real PostgreSQL broker and TLS provider fixture, readiness
and cleanup. Do not pass the Docker socket, provider keys, or the host environment.
"""
import os
import re
import signal
import subprocess
import sys
import uuid
from pathlib import Path


def main():
    workspace = Path(os.environ["GITHUB_WORKSPACE"]).resolve(strict=True)
    image = os.environ["PANGROVA_PORTABLE_SDK_IMAGE"]
    if not re.fullmatch(r"sha256:[a-f0-9]{64}", image):
        raise SystemExit("exact sealed image ID required")
    args = sys.argv[1:]
    if len(args) < 2 or args[0] != "--test-dir" or Path(args[1]).resolve() != workspace / "pangrova-velox/build":
        raise SystemExit("unexpected original CTest build directory")
    args[1] = "/workspace/pangrova-velox/build"
    endpoint = Path(os.environ["PANGROVA_LANCE_FIXTURE_SOCKET"])
    ca = Path(os.environ["PANGROVA_NATIVE_S3_CA_BUNDLE"])
    nonce = os.environ["PANGROVA_LANCE_FIXTURE_NONCE"]
    provider = os.environ["PANGROVA_NATIVE_TEST_ARTIFACT_S3"]
    if (not re.fullmatch(r"/tmp/pgf-[A-Za-z0-9_-]+/s", str(endpoint)) or not endpoint.is_socket()
            or endpoint.parent.is_symlink() or not re.fullmatch(r"[a-f0-9]{64}", nonce)):
        raise SystemExit("original selected broker socket/nonce required")
    if (not ca.is_file() or ca.is_symlink() or ca.parent.is_symlink() or ca.name != "ca.pem"
            or ca.parent.parent != Path("/tmp")
            or not re.fullmatch(r"https://127\.0\.0\.1:[1-9][0-9]{0,4}", provider)
            or int(provider.rsplit(":", 1)[1]) > 65535):
        raise SystemExit("original loopback TLS provider/CA required")
    name = "pangrova-sdk-ctest-" + uuid.uuid4().hex
    command = ["docker", "run", "--rm", "--name", name, "--network", "host", "--read-only",
               "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
               "--user", f"{os.getuid()}:{os.getgid()}", "--tmpfs", "/tmp:rw,exec,mode=1777",
               "--mount", f"type=bind,src={workspace},dst=/workspace",
               "--mount", f"type=bind,src={endpoint.parent},dst={endpoint.parent},readonly",
               "--mount", f"type=bind,src={ca},dst={ca},readonly",
               "--workdir", "/workspace/pangrova-velox"]
    for key in ("PANGROVA_LANCE_FIXTURE_SOCKET", "PANGROVA_LANCE_FIXTURE_NONCE",
                "PANGROVA_NATIVE_S3_CA_BUNDLE", "PANGROVA_NATIVE_TEST_ARTIFACT_S3", "no_proxy", "NO_PROXY"):
        command.extend(["--env", key])
    command.extend([image, "bash", "-euc", 'source "$PANGROVA_HOME/env.sh"; exec ctest "$@"', "ctest", *args])
    def interrupted(signum, _frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    try:
        return subprocess.call(command)
    finally:
        subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=25, check=False)


if __name__ == "__main__":
    sys.exit(main())
