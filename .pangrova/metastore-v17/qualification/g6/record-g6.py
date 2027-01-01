#!/usr/bin/env python3
"""S40: record exact current existing Native product evidence, never infer full G6.

Run inside the original fresh-target qualification job, before its binaries
are deleted. No external mutation, test substitution, or alternate workspace.
"""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
NATIVE = HERE.parent / "actual-store"
DESIGN = "2aefac4aa51aa1301a719cee5dbb971211892e39de1fa05f073004a797582828"
HEX = re.compile(r"[0-9a-f]{64}")

def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

def load_module(name, filename):
    spec = importlib.util.spec_from_file_location(name, filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def checked_text(path, maximum):
    if not path.is_file() or path.is_symlink() or path.stat().st_size > maximum:
        raise ValueError(f"missing or oversized exact evidence input {path.name}")
    return path.read_text(encoding="utf-8")

def one_result(log, name):
    pattern = re.compile(r"^test (?:[A-Za-z_][A-Za-z0-9_]*::)*" + re.escape(name) + r" \.\.\. (.+)$")
    return [m.group(1) for line in log.splitlines() if (m := pattern.fullmatch(line))]

def map_rows():
    contract = json.loads(checked_text(HERE / "acceptance-map.json", 256 * 1024))
    if contract["original_design_sha256"] != DESIGN:
        raise ValueError("original S40 design SHA differs")
    rows = contract["rows"]
    if [row["id"] for row in rows] != [f"A{i:02}" for i in range(1, 33)]:
        raise ValueError("original A01–A32 roster/order differs")
    for row in rows:
        if set(row) != {"id", "capability", "owner", "minimum_acceptance", "phase", "native_partial_tests"}:
            raise ValueError("acceptance row fields differ")
        if len(set(row["native_partial_tests"])) != len(row["native_partial_tests"]):
            raise ValueError("duplicate native evidence selector")
    return rows

def summarize(rows, log, provenance_verified):
    values = []
    for row in rows:
        tests = {name: one_result(log, name) for name in row["native_partial_tests"]}
        # This is only support evidence. Even an exact all-green Native
        # workspace cannot satisfy the original wider real deployment,
        # provider/SDK, multi-process, migration and data-plane requirements.
        observed = bool(tests) and provenance_verified and all(results == ["ok"] for results in tests.values())
        values.append({
            **row,
            "native_observations": tests,
            "native_support": "VERIFIED_PARTIAL" if observed else ("NOT_MAPPED" if not tests else "FAILED_OR_MISSING"),
            "g6": "MISSING_FULL_CHAIN_EVIDENCE",
        })
    return values

def record(repo, expected_sha, evidence, output, cargo_status):
    if not re.fullmatch(r"[0-9a-f]{40}", expected_sha):
        raise ValueError("exact commit is required")
    repo = repo.resolve(strict=True)
    def git(*args):
        return subprocess.check_output(["git", "-C", str(repo), *args], text=True).strip()
    if git("rev-parse", "HEAD") != expected_sha:
        raise ValueError("evidence capture does not match current checkout")
    # Do not admit locally edited tracked source; the original build verifier
    # independently binds exact product manifests/source paths and binary roster.
    if git("status", "--porcelain", "--untracked-files=no"):
        raise ValueError("tracked source changed during G6 evidence capture")
    toolchain = checked_text(evidence / "toolchain.txt", 1024 * 1024)
    if toolchain.splitlines().count(f"source.commit={expected_sha}") != 1:
        raise ValueError("native toolchain evidence source commit differs")
    rows = map_rows()
    verified = False
    gate = False
    errors = []
    log = ""
    binary_roster = []
    evidence_hashes = {"toolchain.txt": digest(evidence / "toolchain.txt")}
    try:
        build = checked_text(evidence / "current-build.jsonl", 64 * 1024 * 1024)
        log = checked_text(evidence / "actual-tests.log", 64 * 1024 * 1024)
        stored = json.loads(checked_text(evidence / "current-build-provenance.json", 1024 * 1024))
        verifier = load_module("original_native_provenance", NATIVE / "verify-build-provenance.py")
        target = Path(stored["target_root"]).resolve(strict=True)
        if Path(stored["source_root"]) != repo:
            raise ValueError("actual native source root differs")
        exact = verifier.verify_build(build, repo, target, verifier.CRATES)
        if exact != stored:
            raise ValueError("actual fresh executable roster changed")
        verifier.verify_run(log, exact)
        binary_roster = exact["executables"]
        if any(not HEX.fullmatch(item["sha256"]) for item in binary_roster):
            raise ValueError("actual native executable digest absent")
        verified = True
    except (ValueError, OSError, KeyError, json.JSONDecodeError) as exc:
        errors.append(f"native provenance: {exc}")
    if verified:
        try:
            mandatory = load_module("original_native_gate", NATIVE / "test_qualification_inputs.py")
            mandatory.verify_test_log(log)
            gate = cargo_status == 0
        except (ValueError, OSError) as exc:
            errors.append(f"original native gate: {exc}")
    if cargo_status != 0:
        errors.append(f"actual aggregate Cargo exit: {cargo_status}")
    for name in ("current-build.jsonl", "actual-tests.log", "current-build-provenance.json", "lock-sha256.txt", "selected-host-packages.json"):
        path = evidence / name
        if path.is_file() and not path.is_symlink():
            evidence_hashes[name] = digest(path)
    report = {
        "schema": "pangrova-v17-s40-g6-native-support-1",
        "source_commit": expected_sha,
        "source_tree": git("rev-parse", "HEAD^{tree}"),
        "original_design_sha256": DESIGN,
        "acceptance_map_sha256": digest(HERE / "acceptance-map.json"),
        "native_aggregate_exit": cargo_status,
        "native_executable_provenance_verified": verified,
        "native_original_gate_pass": gate,
        "native_executables": binary_roster,
        "artifact_sha256": evidence_hashes,
        "deployment_config_and_physical_node_roster": {
            "status": "MISSING_REAL_DEPLOYMENT_EVIDENCE",
            "reason": "Existing Native libtests are controlled fixtures, not a same-binary multi-process/real deployment acceptance run.",
        },
        "errors": errors,
        "capabilities": summarize(rows, log, verified),
        "g6": "NOT_QUALIFIED",
    }
    if output.exists():
        raise ValueError("evidence output already exists; no overwrite")
    output.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n")
    return report

def native_exit(report):
    if report["native_aggregate_exit"]:
        return report["native_aggregate_exit"]
    return 0 if (report["native_executable_provenance_verified"]
                 and report["native_original_gate_pass"] and not report["errors"]) else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--tested-sha", required=True)
    parser.add_argument("--native-evidence", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cargo-status", type=int, choices=range(256), required=True)
    parser.add_argument("--require-native", action="store_true", help="enforce the original Native checks")
    parser.add_argument("--require-g6", action="store_true", help="fail closed until the original full A01–32 evidence is actually implemented and observed")
    args = parser.parse_args()
    report = record(args.repo, args.tested_sha, args.native_evidence, args.output, args.cargo_status)
    print(f"S40 native support {sum(row['native_support']=='VERIFIED_PARTIAL' for row in report['capabilities'])}/32; original G6 NOT QUALIFIED")
    if args.require_g6:
        return 2
    if args.require_native:
        for error in report["errors"]:
            print(error, file=sys.stderr)
        return native_exit(report)
    return 0

if __name__ == "__main__":
    sys.exit(main())
