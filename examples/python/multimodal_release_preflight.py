"""Independently check a small frozen multimodal release before requesting publication.

This external preflight does not grant access, hold objects, or authorize server
publication. Its output binds the exact candidate and policy for operator review.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, asdict
import hashlib
import json
from pathlib import Path
import re


_MAX_INPUT_BYTES = 4 * 1024 * 1024
_MAX_ROWS = 10_000
_SPLITS = frozenset(("train", "validation", "test"))
_MAX_INT64 = (1 << 63) - 1


def _no_duplicate_keys(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("Duplicate field in release input")
        result[key] = value
    return result


def _load(path):
    with path.open("rb") as stream:
        raw = stream.read(_MAX_INPUT_BYTES + 1)
    if len(raw) > _MAX_INPUT_BYTES:
        raise ValueError("Release preflight input exceeds 4 MiB")
    return json.loads(raw, object_pairs_hook=_no_duplicate_keys)


def _canonical_sha256(value):
    payload = json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("ascii")).hexdigest()


def _identity(value):
    return type(value) is str and re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", value) is not None


@dataclass(frozen=True)
class ReleaseMember:
    sample_id: str
    group_id: str
    split: str
    source_id: str
    source_version: str
    source_clock: str
    start_ns: int
    stop_ns: int
    sha256: str
    calibration_version: str
    label_version: str
    media_verified: bool

    def __post_init__(self):
        if not all(_identity(item) for item in (self.sample_id, self.group_id, self.source_id,
                    self.source_version, self.source_clock, self.calibration_version, self.label_version)):
            raise ValueError("Release members require explicit bounded source, group and revision identities")
        if type(self.split) is not str or self.split not in _SPLITS:
            raise ValueError("Unknown dataset split")
        if (type(self.start_ns) is not int or type(self.stop_ns) is not int
                or not 0 <= self.start_ns < self.stop_ns <= _MAX_INT64):
            raise ValueError("Release members require a half-open signed 64-bit event interval")
        if type(self.sha256) is not str or re.fullmatch("[0-9a-f]{64}", self.sha256) is None:
            raise ValueError("Missing canonical source-content digest")
        if type(self.media_verified) is not bool:
            raise ValueError("External media verification must have a real Boolean result")


def check_release(members, policy_version, allowed_sources):
    if not _identity(policy_version):
        raise ValueError("A bounded release policy version is required")
    if (type(allowed_sources) is not list or not 1 <= len(allowed_sources) <= _MAX_ROWS
            or not all(_identity(source) for source in allowed_sources)
            or len(set(allowed_sources)) != len(allowed_sources)):
        raise ValueError("The policy requires a nonempty unique approved source list")
    if type(members) is not list or not 1 <= len(members) <= _MAX_ROWS:
        raise ValueError("Release preflight expects 1 to 10,000 frozen members")
    try:
        parsed = sorted((ReleaseMember(**member) for member in members), key=lambda member: member.sample_id)
    except TypeError as malformed:
        raise ValueError("Every candidate row must have exactly the release member fields") from malformed
    if len({member.sample_id for member in parsed}) != len(parsed):
        raise ValueError("Release member IDs must be unique")
    groups, digests, spans, version_clocks, issues = {}, {}, {}, {}, set()
    split_counts = dict.fromkeys(sorted(_SPLITS), 0)
    sources = set(allowed_sources)
    for member in parsed:
        split_counts[member.split] += 1
        if member.source_id not in sources:
            issues.add(("unapproved_source", member.sample_id))
        if not member.media_verified:
            issues.add(("media_unverified", member.sample_id))
        for table, value, reason in ((groups, member.group_id, "group_across_splits"),
                                     (digests, member.sha256, "duplicate_bytes_across_splits")):
            saved = table.setdefault(value, member.split)
            if saved != member.split:
                issues.add((reason, member.sample_id))
        version_key = (member.source_id, member.source_version)
        version_clocks.setdefault(version_key, []).append(member)
        spans.setdefault((*version_key, member.source_clock), []).append(member)

    for source_members in version_clocks.values():
        if (len({member.split for member in source_members}) > 1
                and len({member.source_clock for member in source_members}) > 1):
            # Without a common, declared aligned clock, disjoint windows cannot
            # be proven for two splits of the same immutable source.
            issues.update(("clock_mapping_missing_across_splits", member.sample_id) for member in source_members)

    for source_members in spans.values():
        previous_stop = dict.fromkeys(_SPLITS, -1)
        for member in sorted(source_members, key=lambda row: (row.start_ns, row.stop_ns, row.sample_id)):
            if any(stop > member.start_ns for split, stop in previous_stop.items() if split != member.split):
                issues.add(("time_overlap_across_splits", member.sample_id))
            previous_stop[member.split] = max(previous_stop[member.split], member.stop_ns)
    policy = {"version": policy_version, "allowed_sources": sorted(sources)}
    return {"report_version": 1, "candidate_sha256": _canonical_sha256([asdict(row) for row in parsed]),
            "policy_sha256": _canonical_sha256(policy), "decision": "BLOCK" if issues else "PASS",
            "split_counts": split_counts, "members": len(parsed),
            "issues": [{"code": reason, "sample_id": sample_id} for reason, sample_id in sorted(issues)]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--members", type=Path, required=True)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    policy = _load(args.policy)
    if type(policy) is not dict or set(policy) != {"version", "allowed_sources"}:
        raise ValueError("Invalid release policy fields")
    report = check_release(_load(args.members), policy["version"], policy["allowed_sources"])
    with args.report.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2, sort_keys=True)
        stream.write("\n")
    if report["decision"] != "PASS":
        raise SystemExit("The frozen candidate was blocked; see its private preflight report")


if __name__ == "__main__":
    main()
