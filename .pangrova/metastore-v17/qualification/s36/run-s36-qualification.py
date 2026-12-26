#!/usr/bin/env python3
"""Real single-host S36 MetaServer bare-metal qualification at an exact worktree SHA.

Executes:
1. exact-SHA release packaging (deterministic, repeated) and detached Ed25519
   signature verification with an ephemeral operator key, including a real
   tampered-archive rejection;
2. fail-closed host layout staging through the production provisioning script
   with the extracted release binary at the canonical `/usr/local/bin/meta-server`
   path inside a temporary host root;
3. focused compiled `meta-server` OS-process tests (`bare_metal_process_qualification`
   and `remote_target_process_qualification`) pointed at that staged release
   artifact binary, recording timings, test counts and measured RSS/disk output.

The script writes only its temporary work directory and optional --evidence-out;
it never commits keys, secrets or machine-specific state.
"""
from __future__ import annotations

import argparse
from importlib import import_module
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "deploy/release"))
meta_release = import_module("meta_release")
sys.path.insert(0, str(ROOT / "deploy/bare-metal/pangrova-meta"))
meta_deployment = import_module("meta_deployment")

CARGO_WORKSPACE = ROOT / "pangrova-metastore/pangrova-metastore-server"
PROVENANCE_SCHEMA = CARGO_WORKSPACE / "config/operator-config.schema.json"
ROOT_EXAMPLE = PROVENANCE_SCHEMA.parent / "operator-config.example.json"


def command_record(name: str, command: list[str], *, cwd: Path | None = None,
                   env: dict[str, str] | None = None, timeout: int = 1800,
                   check: bool = True, log_path: Path | None = None,
                   echo: bool = False) -> dict:
    started = time.monotonic()
    result = subprocess.run(
        command, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout,
    )
    duration = round(time.monotonic() - started, 3)
    if log_path is not None:
        log_path.write_text(
            "$ " + " ".join(command) + "\n"
            + f"exit={result.returncode} duration_s={duration}\n"
            + "--- stdout ---\n" + result.stdout
            + "\n--- stderr ---\n" + result.stderr
        )
    if echo and result.stdout:
        sys.stderr.write(result.stdout)
    if check and result.returncode != 0:
        raise RuntimeError(
            f"{name} failed with exit {result.returncode}: "
            + (result.stderr or result.stdout)[-4000:]
        )
    return {
        "name": name,
        "command": command,
        "exit": result.returncode,
        "durationSeconds": duration,
        "stdout": result.stdout,
        "stderr": result.stderr,
    }


def generate_certificate(openssl: str, directory: Path, cn: str) -> tuple[Path, Path]:
    key = directory / f"{cn.replace(' ', '-')}.key"
    cert = directory / f"{cn.replace(' ', '-')}.pem"
    subprocess.run([openssl, "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(key)],
                   check=True, capture_output=True, text=True, timeout=60)
    os.chmod(key, 0o600)
    subprocess.run([openssl, "req", "-x509", "-new", "-key", str(key), "-sha256", "-days", "3650",
                    "-subj", f"/CN={cn}", "-out", str(cert)],
                   check=True, capture_output=True, text=True, timeout=60)
    return key, cert


def leaf_sha256(openssl: str, cert: Path) -> str:
    der = subprocess.run([openssl, "x509", "-in", str(cert), "-outform", "DER"],
                         check=True, capture_output=True, timeout=60).stdout
    return __import__("hashlib").sha256(der).hexdigest()


def prepare_host_bundle(work: Path, extracted: Path) -> tuple[Path, str]:
    bundle = work / "voter-bundle"
    bundle.mkdir(parents=True)
    openssl = shutil.which("openssl")
    if not openssl:
        raise RuntimeError("openssl is required to create layout validation fixture certificates")
    key, cert = generate_certificate(openssl, work, "meta-0.example.invalid")
    config = json.loads(ROOT_EXAMPLE.read_text())
    (bundle / "config.json").write_text(json.dumps(config, indent=2) + "\n")
    for path, private in meta_deployment.config_paths(config):
        name = Path(path).name
        if private:
            shutil.copyfile(key, bundle / name)
            os.chmod(bundle / name, 0o600)
        else:
            shutil.copyfile(cert, bundle / name)
            os.chmod(bundle / name, 0o644)
    shutil.copyfile(cert, bundle / "probe-cert.pem")
    shutil.copyfile(key, bundle / "probe-key.pem")
    os.chmod(bundle / "probe-key.pem", 0o600)
    return bundle, leaf_sha256(openssl, cert)


def extract_artifact(archive: Path, destination: Path) -> Path:
    destination.mkdir(parents=True)
    with tarfile.open(archive, mode="r:gz") as tar:
        try:
            tar.extractall(destination, filter="data")
        except TypeError:
            tar.extractall(destination)
    roots = [path for path in destination.iterdir() if path.is_dir()]
    if len(roots) != 1:
        raise RuntimeError("expected exactly one extracted artifact root")
    return roots[0]


def parse_measurements(text: str) -> list[str]:
    prefixes = (
        "BARE_METAL_PROVENANCE", "BARE_METAL_RELEASE_IDENTITY",
        "S1_SINGLE_VOTER_", "S1_THREE_VOTER_", "S1_FIVE_VOTER_",
        "REMOTE_TARGET_OS_QUALIFICATION", "test result:",
    )
    return [line.strip() for line in text.splitlines() if line.strip().startswith(prefixes)]


def cargo_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env.setdefault("RUST_BACKTRACE", "0")
    if extra:
        env.update(extra)
    return env


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, default=ROOT)
    parser.add_argument("--work-dir", type=Path, help="Retain evidence/work files in this directory")
    parser.add_argument("--evidence-out", type=Path, help="Write the JSON evidence summary here")
    parser.add_argument("--cargo", default=os.environ.get("CARGO", "cargo"))
    parser.add_argument("--skip-build", action="store_true", help="Use the existing release binary")
    parser.add_argument("--skip-remote", action="store_true", help="Skip remote target process qualification")
    parser.add_argument("--test-threads", type=int, default=1)
    args = parser.parse_args(argv)
    project = args.project.resolve()
    commit = subprocess.check_output(["git", "-C", str(project), "rev-parse", "HEAD"], text=True).strip()
    tree, epoch = meta_release.source_identity(project, commit)
    target = meta_release.host_target()
    temp = None
    if args.work_dir:
        work = args.work_dir.resolve()
        if work.exists() and any(work.iterdir()):
            raise RuntimeError(f"work directory must be empty: {work}")
        work.mkdir(parents=True, exist_ok=True)
    else:
        temp = tempfile.TemporaryDirectory(prefix="pangrova-s36-qualification-")
        work = Path(temp.name)
    evidence: dict = {
        "workPackage": "S36",
        "sourceCommit": commit,
        "sourceTree": tree,
        "sourceEpoch": epoch,
        "target": target,
        "commands": [],
        "negativeChecks": {},
    }
    try:
        release_binary = CARGO_WORKSPACE / "target/release/meta-server"
        if not args.skip_build:
            build = command_record(
                "cargo-build-release-meta-server",
                [args.cargo, "build", "--release", "--locked", "--manifest-path",
                 str(CARGO_WORKSPACE / "Cargo.toml"), "-p", "meta-server", "--bin", "meta-server"],
                cwd=project, env=cargo_env(), timeout=1800,
                log_path=work / "cargo-build-release.log",
            )
            evidence["commands"].append({k: build[k] for k in ("name", "command", "exit", "durationSeconds")})
        if not release_binary.is_file():
            raise RuntimeError(f"release binary missing: {release_binary}")
        binary_sha = meta_release.sha256(release_binary)
        evidence["releaseBinary"] = {"path": str(release_binary), "sha256": binary_sha}

        # Deterministic exact-SHA packaging, signature and verification.
        output_one = work / "release-one"
        output_two = work / "release-two"
        for output in (output_one, output_two):
            packed = command_record(
                "assemble-release-artifact",
                [sys.executable, str(project / "deploy/release/package-meta-release.py"), "assemble",
                 "--project", str(project), "--source", commit, "--output", str(output),
                 "--binary", str(release_binary), "--target", target],
                cwd=project, timeout=300, log_path=work / f"assemble-{output.name}.log",
            )
            evidence["commands"].append({
                "name": packed["name"], "command": packed["command"],
                "exit": packed["exit"], "durationSeconds": packed["durationSeconds"],
            })
        payload = json.loads(
            command_record(
                "assemble-release-artifact",
                [sys.executable, str(project / "deploy/release/package-meta-release.py"), "assemble",
                 "--project", str(project), "--source", commit, "--output", str(work / "release-three"),
                 "--binary", str(release_binary), "--target", target],
                cwd=project, timeout=300,
            )["stdout"]
        )
        archive = Path(payload["archive"])
        archive_sha = meta_release.sha256(archive)
        archive_two = output_two / archive.name
        archive_one = output_one / archive.name
        if not (meta_release.sha256(archive_one) == archive_sha == meta_release.sha256(archive_two)):
            raise RuntimeError("release packaging is not deterministic for identical inputs")
        evidence["artifact"] = {
            "root": payload["root"],
            "archive": str(archive),
            "sha256": archive_sha,
            "deterministicRepeatSha256": archive_sha,
            "provenance": payload["provenance"],
        }

        keys = work / "operator-key"
        keys.mkdir(mode=0o700)
        signing_key = keys / "release-signing-key"
        ssh_keygen = shutil.which("ssh-keygen")
        if not ssh_keygen:
            raise RuntimeError("ssh-keygen is required for real detached signature qualification")
        command_record(
            "generate-ephemeral-ed25519-signing-key",
            [ssh_keygen, "-q", "-t", "ed25519", "-N", "", "-C", "s36-qualification-ephemeral",
             "-f", str(signing_key)],
            timeout=60,
        )
        os.chmod(signing_key, 0o600)
        allowed = keys / "allowed_signers"
        allowed.write_text(
            "s36-qualification " + signing_key.with_suffix(".pub").read_text()
        )
        os.chmod(allowed, 0o600)
        signed = json.loads(
            command_record(
                "sign-release-archive",
                [sys.executable, str(project / "deploy/release/package-meta-release.py"), "sign",
                 "--archive", str(archive), "--key", str(signing_key)],
                timeout=120,
            )["stdout"]
        )
        signature = Path(signed["signature"])
        verified_command = [
            sys.executable, str(project / "deploy/release/verify-meta-release.py"), str(archive),
            "--source", commit, "--target", target, "--signature", str(signature),
            "--allowed-signers", str(allowed), "--signer-identity", "s36-qualification",
        ]
        verified = command_record("verify-release-signature", verified_command, timeout=120)
        evidence["signature"] = {
            "namespace": meta_release.SIGNATURE_NAMESPACE,
            "identity": "s36-qualification",
            "ephemeralKeyOnly": True,
            "verified": json.loads(verified["stdout"]),
        }
        tampered = work / "tampered.tar.gz"
        tampered.write_bytes(archive.read_bytes() + b"tamper")
        tampered_result = command_record(
            "verify-tampered-archive-rejected",
            [sys.executable, str(project / "deploy/release/verify-meta-release.py"), str(tampered),
             "--source", commit, "--target", target, "--signature", str(signature),
             "--allowed-signers", str(allowed), "--signer-identity", "s36-qualification"],
            timeout=120, check=False,
        )
        evidence["negativeChecks"]["tamperedArchiveRejected"] = tampered_result["exit"] != 0
        if tampered_result["exit"] == 0:
            raise RuntimeError("tampered release archive unexpectedly verified")

        # Host layout staging with the verified extracted release binary.
        extracted = extract_artifact(archive, work / "extracted")
        extracted_binary = extracted / "bin/meta-server"
        if meta_release.sha256(extracted_binary) != binary_sha:
            raise RuntimeError("extracted release binary SHA-256 differs from built release binary")
        bundle, probe_leaf = prepare_host_bundle(work, extracted)
        host_root = work / "host-root"
        host_root.mkdir()
        staged = json.loads(
            command_record(
                "stage-bare-metal-host-layout",
                [sys.executable, str(project / "deploy/bare-metal/pangrova-meta/provision.py"), "stage",
                 "--source-dir", str(bundle), "--instance", "root", "--mode", "serve",
                 "--group-hex", "726f6f74", "--process-hex", "726f6f742d70726f632d30",
                 "--host-root", str(host_root), "--release-binary", str(extracted_binary),
                 "--probe-tls-server-name", "meta-0.example.invalid",
                 "--probe-server-leaf-sha256-hex", probe_leaf,
                 "--probe-directory-revision", "1"],
                timeout=120,
            )["stdout"]
        )
        staged_binary = Path(staged["binary"])
        if meta_release.sha256(staged_binary) != binary_sha:
            raise RuntimeError("staged /usr/local/bin/meta-server differs from release artifact binary")
        for validation in (
            ["config", "--config", str(Path(staged["input_dir"]) / "config.json"),
             "--expect-authority", "root", "--check-files", "--host-root", str(host_root)],
            ["env", "--env", str(Path(staged["input_dir"]) / "meta-server.env"), "--expect-authority", "root"],
            ["unit", "--unit", str(host_root / "etc/systemd/system/pangrova-meta@.service")],
        ):
            command_record(
                "validate-staged-" + validation[0],
                [sys.executable, str(project / "deploy/bare-metal/pangrova-meta/validate-deployment.py"), *validation],
                timeout=120,
            )
        command_record("probe-ready-shell-syntax", ["sh", "-n", str(project / "deploy/bare-metal/pangrova-meta/probe-ready.sh")], timeout=30)
        evidence["hostLayout"] = {
            "hostRoot": str(host_root),
            "binaryPath": str(staged_binary),
            "binarySha256": meta_release.sha256(staged_binary),
            "canonicalBinary": meta_deployment.CANONICAL_BINARY,
            "inputDir": staged["input_dir"],
            "storageRoot": staged["storage_root"],
            "systemdUnit": staged["systemd_unit"],
            "fixtureCertificates": "ephemeral ECDSA PEM generated for layout validation only",
        }

        test_env = cargo_env({
            "PANGROVA_META_TEST_BINARY": str(staged_binary),
            "PANGROVA_META_RELEASE_BINARY_SHA256": binary_sha,
        })
        tests = [("bare-metal-release", "bare_metal_process_qualification")]
        if not args.skip_remote:
            tests.append(("remote-target-release", "remote_target_process_qualification"))
        evidence["tests"] = []
        for label, test_name in tests:
            result = command_record(
                f"cargo-test-release-{test_name}",
                [args.cargo, "test", "--release", "--locked", "--manifest-path",
                 str(CARGO_WORKSPACE / "Cargo.toml"), "-p", "meta-server", "--test", test_name,
                 "--", "--nocapture", "--test-threads", str(args.test_threads)],
                cwd=project, env=test_env, timeout=1800,
                log_path=work / f"cargo-test-{test_name}.log",
            )
            combined = result["stdout"] + "\n" + result["stderr"]
            evidence["commands"].append({
                "name": result["name"], "command": result["command"],
                "exit": result["exit"], "durationSeconds": result["durationSeconds"],
            })
            evidence["tests"].append({
                "label": label,
                "test": test_name,
                "exit": result["exit"],
                "durationSeconds": result["durationSeconds"],
                "measurements": parse_measurements(combined),
            })
        evidence["workspaceBytes"] = sum(
            path.stat().st_size for path in work.rglob("*") if path.is_file()
        )
        if args.evidence_out:
            args.evidence_out.write_text(json.dumps(evidence, sort_keys=True, indent=2) + "\n")
        print(json.dumps(evidence, sort_keys=True, indent=2))
        return 0
    finally:
        if temp is not None:
            temp.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
