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
   artifact binary, recording timings, test counts and measured RSS/disk output;
4. optional three- and five-voter runs with independent durations, real
   process restarts and per-replica reconciliation.

The script writes only its temporary work directory and optional --evidence-out;
it never commits keys, secrets or machine-specific state.
"""
from __future__ import annotations

import argparse
import contextlib
from importlib import import_module
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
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

WORKSPACE_PATH = Path("pangrova-metastore/pangrova-metastore-server")
SOAK_ENV = "PANGROVA_META_VOTER_SOAK_SECONDS"
SOAK_OVERHEAD_SECONDS = 1800
VOTER_SCHEMA = 2
VOTERS = {
    3: ("THREE", "gate_1_2_4_5_three_voter_os_processes_quorum_loss_rejoin_isolation_and_s1"),
    5: ("FIVE", "gate_e5_five_voter_two_failure_quorum_survival_loss_and_rejoin"),
}
BARE_TESTS = {
    "gate_1_2_3_single_voter_os_process_readiness_durability_restart_and_s1",
    "production_listener_mounts_every_meta_rpc_handler",
    *(test for _, test in VOTERS.values()),
}
REMOTE_TESTS = {"three_voter_remote_target_os_processes_fresh_activation_resume_and_restart"}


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


def prepare_host_bundle(work: Path, workspace: Path) -> tuple[Path, str]:
    bundle = work / "voter-bundle"
    bundle.mkdir(parents=True)
    openssl = shutil.which("openssl")
    if not openssl:
        raise RuntimeError("openssl is required to create layout validation fixture certificates")
    key, cert = generate_certificate(openssl, work, "meta-0.example.invalid")
    config = json.loads((workspace / "config/operator-config.example.json").read_text())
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
        "REMOTE_TARGET_OS_PROVENANCE", "REMOTE_TARGET_OS_RELEASE_IDENTITY",
        "REMOTE_TARGET_OS_QUALIFICATION", "test result:",
    )
    return [line.strip() for line in text.splitlines() if line.strip().startswith(prefixes)]


def cargo_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env.setdefault("RUST_BACKTRACE", "0")
    # Always run the original full suites once with their short defaults.
    # Explicit soaks run separately for each requested topology.
    env.pop(SOAK_ENV, None)
    if extra:
        env.update(extra)
    return env


def soak_plan(common: str | None, three: str | None, five: str | None,
              inherited: str | None) -> list[dict]:
    per_topology = three is not None or five is not None
    if sum((common is not None, inherited is not None, per_topology)) > 1:
        raise ValueError(f"choose --voter-soak-seconds, {SOAK_ENV}, or per-topology durations")
    shared = common if common is not None else inherited
    plan = []
    for voters, value in ((3, three), (5, five)):
        raw = shared if shared is not None else value
        if raw is not None and (not re.fullmatch(r"[0-9]{1,6}", raw) or not 1 <= int(raw) <= 604800):
            raise ValueError("voter soak seconds must be an integer in 1..604800")
        seconds = int(raw) if raw is not None else None
        plan.append({
            "voters": voters,
            "test": VOTERS[voters][1],
            "requestedSeconds": seconds,
            "timeoutSeconds": seconds + SOAK_OVERHEAD_SECONDS if seconds else None,
            "status": "NOT_RUN" if seconds else "NOT_REQUESTED",
        })
    return plan


def verify_tests(stdout: str, required: set[str], *, exact: bool = False) -> None:
    """Additional suite tests are fine. An exact soak must run only its named test."""
    passed = re.findall(r"^test (\S+) \.\.\. ok$", stdout, re.MULTILINE)
    results = [line for line in stdout.splitlines() if line.startswith("test result:")]
    summary = f"test result: ok. {len(passed)} passed; 0 failed; 0 ignored; 0 measured; "
    if (len(results) != 1 or not results[0].startswith(summary)
            or len(set(passed)) != len(passed) or not required.issubset(passed)
            or (exact and set(passed) != required)
            or (not exact and not results[0].startswith(summary + "0 filtered out;"))):
        raise ValueError(f"incomplete Rust test run, required {sorted(required)}")


def check_timing(record: dict[str, str], operations: int, *, pairs: bool = False) -> float:
    elapsed = float(record["total_s"])
    rate = float(record["pairs_per_s" if pairs else "ops_per_s"])
    prefix = "pair_" if pairs else ""
    p50, p95, p99 = (int(record[f"{prefix}p{n}_us"]) for n in (50, 95, 99))
    # Rust reports seconds to milliseconds and rate to tenths. The true
    # count must fit both rounding intervals.
    if (operations <= 0 or not math.isfinite(elapsed) or not math.isfinite(rate)
            or elapsed <= 0 or rate <= 0 or not 0 < p50 <= p95 <= p99 <= (elapsed + 0.0005) * 1e6
            or not (rate - 0.05) * (elapsed - 0.0005) <= operations <= (rate + 0.05) * (elapsed + 0.0005)):
        raise ValueError("inconsistent S1 timing, throughput or latency percentiles")
    return elapsed


def check_inventory(replicas: list[dict[str, str]], inventory: list[dict[str, str]]) -> None:
    """A business ACK must identify one Raft entry on every stopped voter."""
    by_node = {int(record["node"]): record for record in inventory}
    count = len(replicas)
    if set(by_node) != set(range(count)):
        raise ValueError("duplicate or missing local voter inventory")
    for key in ("membership_sha256", "genesis_sha256"):
        hashes = {record[key] for record in inventory}
        if len(hashes) != 1 or not re.fullmatch(r"[0-9a-f]{64}", inventory[0][key]):
            raise ValueError(f"voter {key} disagreement")
    if len({(int(r["ack_term"]), int(r["ack_node"])) for r in inventory}) != 1:
        raise ValueError("different acknowledged leadership IDs")
    for replica in replicas:
        record = by_node[int(replica["node"])]
        applied, tail = int(record["applied"]), int(record["tail"])
        if (int(record["members"]) != count or int(record["ack_term"]) <= 0
                or int(record["ack_node"]) not in range(count)
                or int(record["ack_index"]) != int(replica["last_ack"])
                or applied != int(replica["applied"]) or applied > tail):
            raise ValueError("voter inventory disagrees with durable acknowledgement")
        # Committed is an optional local Raft marker. Snapshot selection is
        # independent of whether this process replayed retained entries.
        for field, limit in (("committed", tail), ("snapshot", applied)):
            if record[field] != "none" and not 0 <= int(record[field]) <= limit:
                raise ValueError(f"invalid {field} boundary on voter {record['node']}")


def verify_campaign(row: dict) -> None:
    """Cross-check counts against the two initial writes and topology-specific S1 loops."""
    count = row["voters"]
    prefix = f"S1_{VOTERS[count][0]}_VOTER_"

    def records(tag: str, expected: int | None = None) -> list[dict[str, str]]:
        found = []
        for line in row["measurements"]:
            if line.startswith(prefix + tag + " "):
                fields = line.split()[1:]
                values = dict(field.split("=", 1) for field in fields)
                if len(values) != len(fields):
                    raise ValueError(f"duplicate {tag} measurement field")
                found.append(values)
        if expected is not None and len(found) != expected:
            raise ValueError(f"expected {expected} {prefix}{tag} measurements, got {len(found)}")
        return found

    identity, = records("RELEASE_IDENTITY", 1)
    if (identity.get("schema") != str(VOTER_SCHEMA)
            or identity.get("sha256") != row["binarySha256"]
            or identity.get("version") != row["binaryVersion"]):
        raise ValueError(f"inconsistent {prefix}release identity or evidence schema")
    reads, writes_before_restart = {3: (50, 10), 5: (25, 5)}[count]
    benchmark_s = 0.0
    for tag, expected in (("READINDEX", reads), ("COMMIT_WRITE", writes_before_restart)):
        benchmark, = records(tag, 1)
        if int(benchmark["ops"]) != expected:
            raise ValueError(f"incomplete {prefix}{tag} workload")
        benchmark_s += check_timing(benchmark, expected)
    resources, = records("RESOURCE", 1)
    if min(int(resources["leader_rss_kib"]), int(resources["total_disk_bytes"])) <= 0:
        raise ValueError("invalid pre-restart voter resources")

    explicit = row["requestedSeconds"] is not None
    seconds = row["requestedSeconds"] if explicit else 1
    phase, other = ("SOAK", "CONVERGENCE") if explicit else ("CONVERGENCE", "SOAK")
    records(other, 0)
    records(other + "_SAMPLE", 0)
    soak, = records(phase, 1)
    writes = int(soak["writes"])
    pairs = int(soak["route_status_pairs"])
    elapsed = check_timing(soak, pairs, pairs=True)
    # Samples::record retains the first pair and every stride-th pair.
    # Halve at the next observation after filling the 4096-entry buffer.
    stride = 1
    while pairs > 4095 * stride + 1:
        stride *= 2
    if (int(soak["requested_s"]) != seconds or elapsed < seconds or pairs < writes
            or writes != (min(seconds, 8) if explicit else 0)
            or int(soak["concurrent_status"]) != writes
            or int(soak["sample_n"]) != (pairs + stride - 1) // stride):
        raise ValueError("soak duration, committed writes or sample count differs from requested run")
    # A clock jump or suspended runner must not turn two endpoint readings
    # into hours of claimed traffic. Allow drift at one-minute sample edges.
    progress = records(phase + "_SAMPLE")
    previous = completed = committed = 0
    for sample in progress:
        at, done, accepted = (int(sample[field]) for field in ("elapsed_s", "pairs", "writes"))
        if (not previous < at <= elapsed or at - previous >= 120
                or not completed < done <= pairs or not committed <= accepted <= writes
                or min(int(sample["rss_kib"]), int(sample["disk_bytes"])) <= 0):
            raise ValueError("incomplete or inconsistent voter progress")
        previous, completed, committed = at, done, accepted
    if elapsed - previous >= 120:
        raise ValueError("missing voter progress before the end of the interval")
    for metric, unit in (("rss", "kib"), ("disk", "bytes")):
        values = [int(soak[f"{metric}_{edge}_{unit}"]) for edge in ("start", "end")]
        values.extend(int(sample[f"{metric}_{unit}"]) for sample in progress)
        if min(values) <= 0 or int(soak[f"{metric}_sample_peak_{unit}"]) != max(values):
            raise ValueError(f"inconsistent voter {metric} measurements")
    restart, = records("RESTART", 1)
    resolution, = records("RESOLUTION", 1)
    minority = records("MINORITY", count // 2)
    nodes = {int(r["node"]) for r in minority}
    missing, late = int(resolution["missing"]), int(resolution["late_commits"])
    unavailable = {"Unavailable", "NoQuorum", "Deadline"}
    if (len(nodes) != len(minority) or not nodes.issubset(range(count)) or min(missing, late) < 0
            or any(r["mutation"] not in unavailable or r["status"] not in unavailable for r in minority)
            or missing + late != len(minority) or int(restart["killed"]) != count):
        raise ValueError("incomplete minority resolution or voter restart")
    replicas = records("REPLICA", count)
    acknowledged = int(restart["verified_acks"])
    applied = int(restart["applied"])
    verified_ms = int(restart["verified_ms"])
    if (acknowledged != 2 + writes_before_restart or applied < acknowledged + late
            or int(restart["leader"]) not in range(count)
            or not 0 < int(restart["ready_ms"]) <= verified_ms
            or benchmark_s + verified_ms / 1000 + elapsed > row["durationSeconds"] + 0.002):
        raise ValueError("inconsistent restart evidence or timing")
    last_ack = int(replicas[0]["last_ack"])
    if ({int(r["node"]) for r in replicas} != set(range(count))
            or len({int(r["last_ack"]) for r in replicas}) != 1
            or last_ack < acknowledged + writes + late
            or (last_ack < applied + writes if writes else last_ack > applied)
            or any(int(r["generation"]) <= 0 or int(r["verified_acks"]) != acknowledged + writes
                   or int(r["verified_minority"]) != len(minority)
                   or int(r["applied"]) < last_ack for r in replicas)):
        raise ValueError("incomplete durable replica reconciliation")
    check_inventory(replicas, records("INVENTORY", count))
    for recovery in records("RECOVERY", 1 if explicit else 0):
        recovered_ms = int(recovery["verified_ms"])
        if (int(recovery["killed"]) != count or int(recovery["leader"]) not in range(count)
                or int(recovery["verified_acks"]) != acknowledged + writes
                or int(recovery["applied"]) < last_ack
                or not 0 < int(recovery["ready_ms"]) <= recovered_ms
                or benchmark_s + (verified_ms + recovered_ms) / 1000 + elapsed > row["durationSeconds"] + 0.002):
            raise ValueError("incomplete recovery of writes after voter soak")
    row.update(observedSeconds=elapsed, committedWrites=writes, routeStatusPairs=pairs, progressSamples=len(progress),
               concurrentStatusReads=writes, crashRestarts=2 if explicit else 1,
               verifiedReplicas=count, verifiedAcknowledgements=acknowledged + writes)


def verify_soak(row: dict, stdout: str) -> None:
    verify_tests(stdout, {row["test"]}, exact=True)
    verify_campaign(row)


def verify_suite(row: dict, stdout: str, digest: str) -> None:
    bare = row["test"] == "bare_metal_process_qualification"
    verify_tests(stdout, BARE_TESTS if bare else REMOTE_TESTS)
    prefix = "BARE_METAL" if bare else "REMOTE_TARGET_OS"
    identity = [line for line in row["measurements"] if line.startswith(prefix + "_RELEASE_IDENTITY ")]
    if identity != [f"{prefix}_RELEASE_IDENTITY verified=true sha256={digest}"]:
        raise ValueError(f"missing or inconsistent {prefix} release identity")
    if bare:
        for voters in VOTERS:
            verify_campaign({**row, "binarySha256": digest, "voters": voters, "requestedSeconds": None})


def run_process_test(row: dict, command: list[str], project: Path, env: dict[str, str], log: Path) -> None:
    """Keep the live stderr log, including failures before a final measurement."""
    row.update(command=command, status="FAILED")
    # A forced timeout skips Rust Drop. Keep any remaining fixture keys and
    # private node directories inside the same controlled work directory.
    private = log.with_suffix(".tmp")
    private.mkdir(mode=0o700)
    child_env = {**env, "TMPDIR": str(private)}
    if row.get("requestedSeconds") is None:
        child_env.pop(SOAK_ENV, None)
    else:
        child_env[SOAK_ENV] = str(row["requestedSeconds"])
    started = time.monotonic()
    with log.open("w") as output, subprocess.Popen(
        command, cwd=project, env=child_env,
        stdout=subprocess.PIPE, stderr=output, text=True, start_new_session=True,
    ) as process:
        finished = False
        try:
            stdout, _ = process.communicate(timeout=row["timeoutSeconds"])
            finished = True
        except subprocess.TimeoutExpired:
            row["status"] = "TIMED_OUT"
        finally:
            if not finished or process.returncode != 0:
                # A failed launcher can exit while a voter with its own stdout
                # still runs. Only this invocation owns the new session.
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
            if not finished:
                stdout, _ = process.communicate()
            row.update(exit=process.returncode, durationSeconds=round(time.monotonic() - started, 3))
    stderr = log.read_text()
    row["measurements"] = parse_measurements(stderr + "\n" + stdout)
    with log.open("a") as output:
        output.write("\n--- stdout ---\n" + stdout)
    if row["status"] == "TIMED_OUT" or row["exit"] != 0:
        row["error"] = (stderr or stdout)[-4000:] or row["status"]
        raise RuntimeError(f'{row["test"]} {row["status"]}, exit={row["exit"]}')
    try:
        if row.get("requestedSeconds") is None:
            verify_suite(row, stdout, row["binarySha256"])
        else:
            verify_soak(row, stdout)
        meta_release.source_identity(project, row["sourceCommit"])
        if meta_release.sha256(Path(env["PANGROVA_META_TEST_BINARY"])) != row["binarySha256"]:
            raise ValueError("staged binary changed during qualification")
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as exc:
        row["error"] = str(exc)
        raise RuntimeError(f'{row["test"]} incomplete evidence: {exc}') from exc
    row["status"] = "PASSED"


class SingleDuration(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        if getattr(namespace, self.dest) is not None:
            parser.error(f"duplicate duration option {option_string}")
        setattr(namespace, self.dest, values)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, default=ROOT)
    parser.add_argument("--work-dir", type=Path, help="Retain evidence/work files in this directory")
    parser.add_argument("--evidence-out", type=Path, help="Write the JSON evidence summary here")
    parser.add_argument("--cargo", default=os.environ.get("CARGO", "cargo"))
    parser.add_argument("--skip-build", action="store_true", help="Use the existing release binary")
    parser.add_argument("--skip-remote", action="store_true", help="Skip remote target process qualification")
    parser.add_argument("--test-threads", type=int, default=1)
    parser.add_argument("--voter-soak-seconds", action=SingleDuration,
                        help="Run both voter topologies for this many seconds each (1..604800)")
    parser.add_argument("--three-voter-soak-seconds", action=SingleDuration,
                        help="Additional three-voter run in seconds (1..604800)")
    parser.add_argument("--five-voter-soak-seconds", action=SingleDuration,
                        help="Additional five-voter run in seconds (1..604800)")
    args = parser.parse_args(argv)
    try:
        soaks = soak_plan(args.voter_soak_seconds, args.three_voter_soak_seconds,
                          args.five_voter_soak_seconds, os.environ.get(SOAK_ENV))
    except ValueError as exc:
        parser.error(str(exc))
    project = args.project.resolve()
    workspace = project / WORKSPACE_PATH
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
        "voterEvidenceSchema": VOTER_SCHEMA,
        "sourceCommit": commit,
        "sourceTree": tree,
        "sourceEpoch": epoch,
        "target": target,
        "commands": [],
        "negativeChecks": {},
        "voterSoaks": soaks,
        "runnerCompleted": False,
    }
    try:
        release_binary = workspace / "target/release/meta-server"
        if not args.skip_build:
            build = command_record(
                "cargo-build-release-meta-server",
                [args.cargo, "build", "--release", "--locked", "--manifest-path",
                 str(workspace / "Cargo.toml"), "-p", "meta-server", "--bin", "meta-server"],
                cwd=project, env=cargo_env(), timeout=1800,
                log_path=work / "cargo-build-release.log",
            )
            evidence["commands"].append({k: build[k] for k in ("name", "command", "exit", "durationSeconds")})
        if not release_binary.is_file():
            raise RuntimeError(f"release binary missing: {release_binary}")
        binary_sha = meta_release.sha256(release_binary)
        evidence["releaseBinary"] = {"path": str(release_binary), "sha256": binary_sha}

        # Deterministic exact-SHA packaging, signature and verification.
        outputs = [work / f"release-{label}" for label in ("one", "two", "three")]
        payload = None
        for output in outputs:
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
            payload = json.loads(packed["stdout"])
        archive = Path(payload["archive"])
        archive_sha = meta_release.sha256(archive)
        repeat_shas = [meta_release.sha256(output / archive.name) for output in outputs]
        if len(set(repeat_shas)) != 1 or repeat_shas[2] != archive_sha:
            raise RuntimeError("release packaging is not deterministic for identical inputs")
        evidence["artifact"] = {
            "root": payload["root"],
            "archive": str(archive),
            "sha256": archive_sha,
            "deterministicRepeatSha256": repeat_shas[0],
            "deterministicRepeats": repeat_shas,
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
            "--source", commit, "--source-tree", tree, "--target", target,
            "--signature", str(signature),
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
             "--source", commit, "--source-tree", tree, "--target", target,
             "--signature", str(signature),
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
        bundle, probe_leaf = prepare_host_bundle(work, workspace)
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
                 "--probe-directory-revision", "1",
                 "--probe-owner-epoch", "1", "--probe-authority-epoch", "1"],
                timeout=120,
            )["stdout"]
        )
        staged_binary = Path(staged["binary"])
        if meta_release.sha256(staged_binary) != binary_sha:
            raise RuntimeError("staged /usr/local/bin/meta-server differs from release artifact binary")
        version = command_record("staged-version", [str(staged_binary), "--version"], timeout=30)
        match = re.fullmatch(r"meta-server (\S+)", version["stdout"].strip())
        if not match:
            raise ValueError("unexpected staged release version")
        binary_version = match[1]
        evidence["releaseBinary"]["version"] = binary_version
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
        cargo_test = [args.cargo, "test", "--release", "--locked", "--manifest-path",
                      str(workspace / "Cargo.toml"), "-p", "meta-server", "--test"]
        for label, test_name in tests:
            row = dict(label=label, test=test_name, timeoutSeconds=1800,
                       sourceCommit=commit, binarySha256=binary_sha, binaryVersion=binary_version)
            evidence["tests"].append(row)
            command = [*cargo_test, test_name, "--", "--nocapture", "--test-threads", str(args.test_threads),
                       "--color", "never"]
            run_process_test(row, command, project, test_env, work / f"cargo-test-{test_name}.log")
            evidence["commands"].append({
                "name": f"cargo-test-release-{test_name}", "command": command,
                "exit": row["exit"], "durationSeconds": row["durationSeconds"],
            })
        for row in soaks:
            if row["status"] == "NOT_REQUESTED":
                continue
            row.update(sourceCommit=commit, binarySha256=binary_sha, binaryVersion=binary_version)
            command = [*cargo_test, "bare_metal_process_qualification", "--", "--exact", row["test"],
                       "--nocapture", "--test-threads", "1", "--color", "never"]
            run_process_test(row, command, project, test_env, work / f'voter-soak-{row["voters"]}.log')
        evidence["workspaceBytes"] = sum(
            path.stat().st_size for path in work.rglob("*") if path.is_file()
        )
        evidence["runnerCompleted"] = True
        return 0
    finally:
        try:
            report = json.dumps(evidence, sort_keys=True, indent=2)
            if args.evidence_out:
                args.evidence_out.write_text(report + "\n")
            print(report)
        finally:
            if temp is not None:
                temp.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
