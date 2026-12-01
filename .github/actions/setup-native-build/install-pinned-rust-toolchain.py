#!/usr/bin/env python3
"""Install and verify the repository-pinned Rust toolchain without broad retries."""

import os
from pathlib import Path
import re
import subprocess
import sys
import time
import tomllib


MAX_ATTEMPTS = 3
INSTALL_TIMEOUT = 15 * 60
VERIFY_TIMEOUT = 30
DOWNLOAD_ERROR = re.compile(r"^error: (?:could not|failed to) download file from ", re.IGNORECASE)
TRANSIENT = re.compile(
    r"dns error:|failed to lookup address information|temporary failure in name resolution|"
    r"could not resolve host|connection (?:refused|reset|closed)|network is unreachable|"
    r"(?:request|connection|connect|operation) timed out|connect timeout|"
    r"(?:status code|http status):?\s*(?:408|429|500|502|503|504)\b",
    re.IGNORECASE,
)
PERMANENT = re.compile(
    r"checksum|hash mismatch|signature|certificate|permission denied|no space left|"
    r"invalid (?:toolchain|channel)|unsupported|not installable|"
    r"(?:status code|http status):?\s*(?:401|403|404)\b",
    re.IGNORECASE,
)


def transient_download_failure(output):
    # Rustup exposes a generic nonzero exit code. Only its explicit download
    # diagnostic with a known transient cause is retryable. Unknown failures,
    # integrity checks, local storage errors and certificate errors fail closed.
    errors = [line.strip() for line in output.splitlines() if line.lstrip().startswith("error: ")]
    return bool(errors) and all(
        DOWNLOAD_ERROR.match(line) and TRANSIENT.search(line) and not PERMANENT.search(line)
        for line in errors
    )


def run_command(command, env, timeout):
    try:
        result = subprocess.run(
            command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, errors="replace", timeout=timeout, check=False,
        )
    except subprocess.TimeoutExpired as failure:
        output = failure.stdout or ""
        if isinstance(output, bytes):
            output = output.decode(errors="replace")
        if output:
            print(output, end="" if output.endswith("\n") else "\n", file=sys.stderr)
        print(f"ERROR: {command[0]} exceeded its {timeout}s deadline", file=sys.stderr)
        return 124, ""
    except OSError as failure:
        print(f"ERROR: could not execute {command[0]}: {failure}", file=sys.stderr)
        return 127, ""
    output = result.stdout
    if output:
        print(output, end="" if output.endswith("\n") else "\n",
              file=sys.stdout if result.returncode == 0 else sys.stderr)
    status = result.returncode if result.returncode >= 0 else 128 - result.returncode
    return status, output


def version_matches(output, tool, channel):
    versions = [line.split()[1] for line in output.splitlines()
                if line.startswith(f"{tool} ") and len(line.split()) >= 2]
    return versions == [channel]


def install_and_verify(manifest):
    toolchain = tomllib.loads(manifest.read_text())["toolchain"]
    channel = toolchain["channel"]
    targets = toolchain["targets"]
    if not isinstance(channel, str) or not re.fullmatch(r"\d+\.\d+\.\d+", channel):
        raise ValueError("Rust toolchain channel must be an exact pinned version")
    if not isinstance(targets, list) or not targets or any(
        not isinstance(target, str) or not target for target in targets
    ):
        raise ValueError("Rust toolchain must declare its existing target set")

    env = os.environ.copy()
    env["LC_ALL"] = "C"
    for attempt in range(1, MAX_ATTEMPTS + 1):
        print(f"Installing pinned Rust {channel} (attempt {attempt}/{MAX_ATTEMPTS})", flush=True)
        status, output = run_command(["cargo", "--version"], env, INSTALL_TIMEOUT)
        if status == 0:
            if not version_matches(output, "cargo", channel):
                raise ValueError("Cargo resolved a version different from rust-toolchain.toml")
            break
        if attempt == MAX_ATTEMPTS or not transient_download_failure(output):
            return status
        delay = 2 ** attempt
        print(f"WARN: transient Rustup download failure; retry in {delay}s", file=sys.stderr, flush=True)
        time.sleep(delay)

    # A cache hit or installation must already contain the entire declared
    # toolchain. Do not install, change targets, or accept partial cache here.
    verify_env = {**env, "RUSTUP_AUTO_INSTALL": "0"}
    for tool in ("cargo", "rustc"):
        status, output = run_command([tool, "--version"], verify_env, VERIFY_TIMEOUT)
        if status:
            return status
        if not version_matches(output, tool, channel):
            raise ValueError(f"{tool} differs from the pinned Rust toolchain")
    status, output = run_command(["rustup", "target", "list", "--installed"], verify_env, VERIFY_TIMEOUT)
    if status:
        return status
    missing = sorted(set(targets) - set(output.splitlines()))
    if missing:
        raise ValueError(f"Pinned Rust toolchain is missing declared targets: {', '.join(missing)}")
    return 0


def main():
    try:
        return install_and_verify(Path("rust-toolchain.toml"))
    except (OSError, ValueError, KeyError, TypeError) as failure:
        print(f"ERROR: {failure}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
