"""Independent expected results for bounded, exact temporal alignment qualification.

Not an engine operator. Compare every candidate SQL/Native result to this
oracle with the same immutable version, projection, keys and clock mapping.
"""

from __future__ import annotations

import argparse
from bisect import bisect_left
from collections import defaultdict
from dataclasses import dataclass
import json
from pathlib import Path


_MAX_INPUT_BYTES = 4 * 1024 * 1024
_MAX_ROWS = 10_000
_MAX_NS = (1 << 63) - 1


@dataclass(frozen=True)
class Event:
    sample_id: str
    episode_id: str
    group_id: str
    clock_domain: str
    calibration_version: str
    time_ns: int
    sequence: int

    def __post_init__(self):
        for identity in (self.sample_id, self.episode_id, self.group_id,
                         self.clock_domain, self.calibration_version):
            if type(identity) is not str or not identity.strip() or len(identity.encode("utf-8")) > 128:
                raise ValueError("A precise bounded event identity is required")
        if any(type(value) is not int or not 0 <= value <= _MAX_NS for value in (self.time_ns, self.sequence)):
            raise ValueError("Event timestamps and sequence must be nonnegative signed 64-bit integers")

    @property
    def key(self):
        return self.episode_id, self.group_id, self.clock_domain, self.calibration_version


def _events(raw):
    if type(raw) is not list or len(raw) > _MAX_ROWS:
        raise ValueError("Temporal oracle expects bounded lists of at most 10,000 events")
    try:
        rows = [Event(**item) for item in raw]
    except TypeError as invalid:
        raise ValueError("An event must declare the exact oracle fields") from invalid
    if len({row.sample_id for row in rows}) != len(rows):
        raise ValueError("Temporal oracle input has duplicate event IDs")
    return rows


def align(reference, candidate, tolerance_ns, *, mode="past"):
    if type(tolerance_ns) is not int or not 0 <= tolerance_ns <= _MAX_NS or mode not in ("past", "nearest"):
        raise ValueError("Expected an inclusive nonnegative tolerance and past or nearest mode")
    reference = _events(reference)
    candidate = _events(candidate)
    groups = defaultdict(list)
    for row in candidate:
        groups[row.key].append(row)
    prepared = {}
    for key, rows in groups.items():
        buckets = {}
        for row in sorted(rows, key=lambda event: (event.time_ns, event.sequence, event.sample_id.encode("utf-8"))):
            buckets.setdefault(row.time_ns, row)
        prepared[key] = list(buckets), list(buckets.values())

    result = []
    for row in sorted(reference, key=lambda event: event.sample_id.encode("utf-8")):
        times, options = prepared.get(row.key, ((), ()))
        after = bisect_left(times, row.time_ns)
        candidates = []
        if after and row.time_ns - times[after - 1] <= tolerance_ns:
            candidates.append(options[after - 1])
        if after < len(times) and (mode == "nearest" or times[after] == row.time_ns):
            if times[after] - row.time_ns <= tolerance_ns:
                candidates.append(options[after])
        match = min(candidates, key=lambda candidate: (abs(candidate.time_ns - row.time_ns), candidate.time_ns),
                    default=None)
        result.append({"reference_id": row.sample_id, "candidate_id": None if match is None else match.sample_id,
                       "delta_ns": None if match is None else match.time_ns - row.time_ns,
                       "missing": match is None})
    return result


def _reject_duplicate_pairs(items):
    result = {}
    for name, value in items:
        if name in result:
            raise ValueError("Ambiguous duplicate JSON field")
        result[name] = value
    return result


def _read_json(path):
    with path.open("rb") as source:
        payload = source.read(_MAX_INPUT_BYTES + 1)
    if len(payload) > _MAX_INPUT_BYTES:
        raise ValueError("A bounded temporal qualification input is required")
    return json.loads(payload, object_pairs_hook=_reject_duplicate_pairs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--tolerance-ns", required=True, type=int)
    parser.add_argument("--mode", choices=("past", "nearest"), default="past")
    parser.add_argument("--observed", type=Path, help="Compare actual engine rows with the independent oracle")
    args = parser.parse_args()
    expected = align(_read_json(args.reference), _read_json(args.candidate), args.tolerance_ns, mode=args.mode)
    if args.observed is None:
        print(json.dumps(expected, sort_keys=True))
        return
    observed = _read_json(args.observed)
    if type(observed) is not list or any(type(row) is not dict or type(row.get("reference_id")) is not str
                                        for row in observed):
        raise ValueError("Malformed observed alignment rows")
    observed.sort(key=lambda row: row["reference_id"].encode("utf-8"))
    if json.dumps(expected, sort_keys=True) != json.dumps(observed, sort_keys=True):
        raise SystemExit("Observed alignment does not match the exact independent oracle")
    print(f"Verified {len(expected)} aligned reference rows")


if __name__ == "__main__":
    main()
