#!/usr/bin/env python3
"""Deduplicate optional SDK diagnostics, never the formal CI gate.

Record the actual checked-out merge input fingerprint before a producer starts.
Only an observed producer for the same PR, base and inputs suppresses a repeat.
"""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import zipfile

ROOT = ".pangrova/ci/linux-portable-sdk/"
WORKFLOWS = {"probe": ".github/workflows/linux-sdk-portability-probe.yml",
             "full": ".github/workflows/linux-full-sdk-qualification.yml"}
SCHEDULING = {ROOT + "qualification-scope.py", ROOT + "test_qualification_scope.py"}
JMH_ONLY = {".github/workflows/ci.yml", ".pangrova/scripts/tests/test_jmh_sharded.py",
            ".pangrova/scripts/tests/test_gate_policy.py",
            "pangrova-testing/pangrova-testing-benchmark/scripts/diagnose-jmh-aa.py",
            "pangrova-testing/pangrova-testing-benchmark/scripts/tests/test_jmh_aa_diagnostic.py"}
SHA = re.compile(r"[a-f0-9]{40}")


def workflow_inputs(text):
    # Keep environment and every real build step, excluding just the exact
    # scheduling prelude/guards. Do not ignore a changed image or command.
    prefix = text.split("\njobs:\n", 1)[0]
    start = text.index("\n  producer:\n")
    jobs = []
    for line in text[start:].splitlines():
        if line in ("    needs: qualification-scope", "    if: needs.qualification-scope.outputs.run == 'true'"):
            continue
        if line == "    if: ${{ !cancelled() && needs.producer.result != 'skipped' }}":
            line = "    if: ${{ !cancelled() }}"
        jobs.append(line)
    return prefix + "\njobs:\n" + "\n".join(jobs)


def include_path(kind, path):
    if path in SCHEDULING or path in WORKFLOWS.values():
        return False
    if kind == "probe":
        return path in {ROOT + name for name in ("Dockerfile", "run-probe.sh", "Probe.java", "probe.cpp", "probe.rs")} or path == "pangrova-lance/rust-toolchain.toml"
    # Includes SDK sources, Native/OSS, Java fixture and all dependencies;
    # treat any unclassified path as potentially relevant.
    return path not in JMH_ONLY and not path.startswith("docs/")


def fingerprint(kind, entries, workflow):
    h = hashlib.sha256(b"pangrova-optional-sdk-input-v1\0" + kind.encode() + b"\0")
    h.update(workflow_inputs(workflow).encode() + b"\0")
    for entry in entries.split(b"\0"):
        if entry and include_path(kind, os.fsdecode(entry.split(b"\t", 1)[1])):
            h.update(entry + b"\0")
    return h.hexdigest()


def git(*args):
    return subprocess.check_output(["git", *args], stderr=subprocess.DEVNULL, timeout=25)


def gh_raw(endpoint, *params):
    command = ["gh", "api", "--method", "GET", endpoint]
    for param in params:
        command.extend(("-f", param))
    return subprocess.check_output(command, stderr=subprocess.DEVNULL, timeout=25)


def gh(endpoint, *params):
    return json.loads(gh_raw(endpoint, *params))


def observed(kind, jobs):
    names = {"producer"} if kind == "full" else {"Seal test userspace (x86)", "Seal test userspace (arm)"}
    step = "Build and seal the actual original Release SDK" if kind == "full" else "Seal actual Noble userspace and exact JNI witness"
    active = {j["name"] for j in jobs if any(s.get("name") == step and (s.get("status") == "in_progress"
              or (s.get("status") == "completed" and s.get("conclusion") in ("success", "failure")))
              for s in j.get("steps", []))}
    return names <= active


def matching_receipt(prior, current, run_id, attempt):
    return (prior.get("schema") == 1 and prior.get("run") is True
            and prior.get("run_id") == run_id and prior.get("run_attempt") == attempt
            and run_id != current["run_id"]
            and all(prior.get(k) == current[k] for k in ("repository", "pr", "base", "fingerprint", "kind", "workflow"))
            and bool(SHA.fullmatch(prior.get("merge", ""))) and bool(SHA.fullmatch(prior.get("head", ""))))


def verify_historical_tree(prior):
    # Earlier PR merge commits may no longer be present in the current
    # checkout. Fetch only the exact public repository object if necessary;
    # if it cannot be authenticated from Git, do not suppress a diagnostic.
    merge = prior["merge"]
    if not SHA.fullmatch(merge):
        return False
    try:
        git("cat-file", "-e", merge + "^{commit}")
    except subprocess.SubprocessError:
        git("fetch", "--no-tags", "--depth=1", "origin", merge)
    raw = git("cat-file", "-p", merge)
    parents = [line[7:].decode("ascii") for line in raw.split(b"\n\n", 1)[0].splitlines() if line.startswith(b"parent ")]
    if parents != [prior["base"], prior["head"]]:
        return False
    computed = fingerprint(prior["kind"], git("ls-tree", "-r", "-z", merge),
                           git("show", f"{merge}:{prior['workflow']}").decode("utf-8"))
    return computed == prior["fingerprint"]


def artifact_receipt(repository, artifact):
    size, expected = artifact.get("size_in_bytes", 0), artifact.get("digest", "")
    if type(size) is not int or not 0 < size <= 65536 or not re.fullmatch(r"sha256:[a-f0-9]{64}", expected):
        raise ValueError("invalid receipt metadata")
    data = gh_raw(f"repos/{repository}/actions/artifacts/{int(artifact['id'])}/zip")
    if len(data) != size or hashlib.sha256(data).hexdigest() != expected[7:]:
        raise ValueError("receipt artifact digest mismatch")
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if archive.namelist() != ["receipt.json"] or archive.getinfo("receipt.json").file_size > 16384:
            raise ValueError("unexpected receipt members")
        return json.loads(archive.read("receipt.json"))


def decide(current, prefix):
    if os.environ.get("GITHUB_EVENT_NAME") != "pull_request" or not current["base"]:
        return True, "manual or unconfirmed merge provenance"
    repo = current["repository"]
    artifacts = []
    for page in (1, 2, 3):
        result = gh(f"repos/{repo}/actions/artifacts", "per_page=100", f"page={page}")
        batch = result.get("artifacts", [])
        artifacts.extend(batch)
        if len(batch) < 100:
            break
    for artifact in artifacts:
        if artifact.get("expired") or not re.fullmatch(re.escape(prefix) + r"-[1-9][0-9]*-[1-9][0-9]*", artifact.get("name", "")):
            continue
        try:
            run_id = int(artifact["workflow_run"]["id"])
            if run_id == current["run_id"]:
                continue
            run = gh(f"repos/{repo}/actions/runs/{run_id}")
            if (run.get("path") != current["workflow"] or run.get("event") != "pull_request"
                    or run.get("id") != run_id or run.get("conclusion") in ("cancelled", "skipped")):
                continue
            if artifact["name"] != f"{prefix}-{run_id}-{run['run_attempt']}":
                continue
            prior = artifact_receipt(repo, artifact)
            if not matching_receipt(prior, current, run_id, run.get("run_attempt")) or prior["head"] != run.get("head_sha"):
                continue
            if not verify_historical_tree(prior):
                continue
            jobs = gh(f"repos/{repo}/actions/runs/{run_id}/jobs", "per_page=100")
            if observed(current["kind"], jobs.get("jobs", [])):
                return False, f"same inputs/base already attempted by run {run_id} ({prior['merge']}, {run.get('conclusion') or run.get('status')}); this run does not qualify the SDK"
        except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError, zipfile.BadZipFile):
            continue
    return True, "no observed prior producer for exact inputs/base"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("kind", choices=tuple(WORKFLOWS))
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args()
    workflow = WORKFLOWS[args.kind]
    merge = git("rev-parse", "HEAD").decode().strip()
    digest = fingerprint(args.kind, git("ls-tree", "-r", "-z", "HEAD"), git("show", f"HEAD:{workflow}").decode())
    base, head = os.environ.get("SDK_EVENT_BASE", ""), os.environ.get("SDK_EVENT_HEAD", "")
    try:
        if not SHA.fullmatch(base) or not SHA.fullmatch(head) or git("rev-parse", "HEAD^1").decode().strip() != base or git("rev-parse", "HEAD^2").decode().strip() != head:
            base = ""
    except subprocess.SubprocessError:
        base = ""
    current = {"schema": 1, "kind": args.kind, "workflow": workflow, "fingerprint": digest,
               "merge": merge, "base": base, "head": head, "repository": os.environ["GITHUB_REPOSITORY"],
               "pr": int(os.environ.get("SDK_PR_NUMBER") or 0), "run_id": int(os.environ["GITHUB_RUN_ID"]),
               "run_attempt": int(os.environ["GITHUB_RUN_ATTEMPT"])}
    prefix = f"optional-sdk-input-{args.kind}-{current['pr']}-{digest}"
    try:
        run, reason = decide(current, prefix)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
        run, reason = True, "provenance unavailable; run conservatively"
    current.update(run=run, reason=reason)
    args.receipt.parent.mkdir(parents=True, exist_ok=True)
    args.receipt.write_text(json.dumps(current, sort_keys=True) + "\n")
    print(f"run={'true' if run else 'false'}")
    print(f"artifact={prefix}-{current['run_id']}-{current['run_attempt']}")
    print(reason, file=sys.stderr)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as stream:
            stream.write(f"## Optional SDK diagnostic selection\n\n{'Run original diagnostic' if run else 'Skipped duplicate; not independently qualified'}: {reason}\n")


if __name__ == "__main__":
    main()
