"""Plan exact incremental derivations from versioned source and recipe identities.

This external planner neither computes labels/features nor publishes a Dataset.
Only outputs verified separately and tied to the full previous transcript can
be reused.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from graphlib import CycleError, TopologicalSorter
import hashlib
import heapq
import json
from pathlib import Path
import re


_MAX_MANIFEST_BYTES = 4 * 1024 * 1024
_MAX_JOBS = 10_000
_MAX_DEPENDENCIES = 32


def _identity(value):
    return type(value) is str and re.fullmatch("[A-Za-z0-9_.:-]{1,160}", value) is not None


def _sha256(value):
    return type(value) is str and re.fullmatch("[0-9a-f]{64}", value) is not None


def _digest(value):
    payload = json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("ascii")).hexdigest()


def _parse_sources(sources):
    if type(sources) is not dict or len(sources) > _MAX_JOBS:
        raise ValueError("Expected a bounded map of exact source identities")
    for identifier, source in sources.items():
        if (not _identity(identifier) or type(source) is not dict
                or set(source) != {"snapshot", "calibration", "label", "grant_policy", "bytes_sha256"}
                or not all(_identity(source[field]) for field in ("snapshot", "calibration", "label", "grant_policy"))
                or not _sha256(source["bytes_sha256"])):
            raise ValueError("Source requires exact data, label, calibration and grant policy versions")
    return sources


def _parse_jobs(jobs, sources):
    if type(jobs) is not dict or not 1 <= len(jobs) <= _MAX_JOBS or set(jobs) & set(sources):
        raise ValueError("Expected a bounded number of derivations with distinct source/operation IDs")
    for identifier, job in jobs.items():
        if (not _identity(identifier) or type(job) is not dict
                or set(job) != {"producer_version", "recipe_sha256", "output_schema_sha256", "inputs"}
                or not _identity(job["producer_version"])
                or not all(_sha256(job[field]) for field in ("recipe_sha256", "output_schema_sha256"))
                or type(job["inputs"]) is not dict or not 1 <= len(job["inputs"]) <= _MAX_DEPENDENCIES
                or not all(_identity(role) and _identity(source) and (source in sources or source in jobs)
                           for role, source in job["inputs"].items())):
            raise ValueError("Derivation requires bounded, known input roles and the exact recipe/schema identity")
    return jobs


def _topology(jobs):
    upstreams = {name: {vertex for vertex in job["inputs"].values() if vertex in jobs}
                 for name, job in jobs.items()}
    try:
        TopologicalSorter(upstreams).prepare()
    except CycleError as cyclic:
        raise ValueError("Derivation manifest contains a dependency cycle") from cyclic
    dependents = defaultdict(list)
    for job, parents in upstreams.items():
        for parent in parents:
            dependents[parent].append(job)
    ready = [job for job, parents in upstreams.items() if not parents]
    heapq.heapify(ready)
    while ready:
        done = heapq.heappop(ready)
        yield done
        for dependent in dependents[done]:
            upstreams[dependent].remove(done)
            if not upstreams[dependent]:
                heapq.heappush(ready, dependent)


def _parse_prior(prior):
    if type(prior) is not dict or len(prior) > _MAX_JOBS:
        raise ValueError("Expected a bounded map of prior verified outputs")
    for name, item in prior.items():
        if (not _identity(name) or type(item) is not dict
                or set(item) != {"transcript_sha256", "output_sha256", "verified"}
                or not _sha256(item["transcript_sha256"]) or not _sha256(item["output_sha256"])
                or type(item["verified"]) is not bool):
            raise ValueError("Malformed previous derivation receipt")
    return prior


def plan(sources, jobs, previous):
    sources = _parse_sources(sources)
    jobs = _parse_jobs(jobs, sources)
    previous = _parse_prior(previous)
    source_roots = {name: _digest({"role": "source", "id": name, "source": source})
                    for name, source in sources.items()}
    established = {}
    plan_rows = []
    for name in _topology(jobs):
        job = jobs[name]
        unresolved = [child for child in job["inputs"].values() if child in jobs and child not in established]
        transcript = None
        if not unresolved:
            inputs = {role: source_roots[child] if child in sources else established[child]
                      for role, child in job["inputs"].items()}
            transcript = _digest({"job": name, "recipe": job, "exact_inputs": inputs})
        cached = previous.get(name)
        if (transcript is not None and cached is not None and cached["verified"]
                and transcript == cached["transcript_sha256"]):
            established[name] = _digest({"role": "derived", "job": name, "transcript": transcript,
                                         "bytes_sha256": cached["output_sha256"]})
            plan_rows.append({"id": name, "action": "REUSE", "transcript_sha256": transcript,
                              "output_sha256": cached["output_sha256"]})
        else:
            plan_rows.append({"id": name, "action": "RECOMPUTE", "transcript_sha256": transcript,
                              "wait_for": sorted(set(unresolved))})
    return {"plan_version": 1,
            "candidate_sha256": _digest({"sources": sources, "jobs": jobs}),
            "removed_outputs": sorted(set(previous) - set(jobs)),
            "derivations": plan_rows}


def _strict_pairs(pairs):
    output = {}
    for label, value in pairs:
        if label in output:
            raise ValueError("Ambiguous duplicate JSON declaration")
        output[label] = value
    return output


def _read(path):
    with path.open("rb") as stream:
        content = stream.read(_MAX_MANIFEST_BYTES + 1)
    if len(content) > _MAX_MANIFEST_BYTES:
        raise ValueError("Derivation manifest exceeds 4 MiB")
    return json.loads(content, object_pairs_hook=_strict_pairs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sources", required=True, type=Path)
    parser.add_argument("--jobs", required=True, type=Path)
    parser.add_argument("--verified-outputs", required=True, type=Path)
    args = parser.parse_args()
    result = plan(_read(args.sources), _read(args.jobs), _read(args.verified_outputs))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
