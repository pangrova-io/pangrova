"""Seal external validator observations for the original frozen Dataset quality policy.

The observations are producer-attested. This command does not decode media, run
a model, independently verify labels or source licenses, or authorize release.
The original Dataset owner still supplies the report under its own identity.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import struct

from multimodal_release_preflight import _load

_THRESHOLDS = (
    "minimumMemberRequiredPpm", "minimumRequiredPpm", "maximumMemberMissingSensorPpm",
    "maximumMissingSensorPpm", "maximumClockDeviationNanos", "minimumCategories",
    "minimumSources", "minimumRegions", "minimumScenes",
)
_FIELDS = (
    "memberId", "sliceSha256", "mediaValid", "sourceAllowed", "labelConsistent",
    "requiredFields", "presentFields", "expectedSensors", "missingSensors",
    "clockDeviationNanos", "category", "source", "region", "scene",
)


def _digest(value):
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _identifier(value):
    return (type(value) is str and bool(value.strip()) and len(value.encode("utf-8")) <= 128
            and not any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in value))


def _opaque_identifier(value):
    return type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value) is not None


def _integer(value, maximum):
    return type(value) is int and 0 <= value <= maximum


def _frame(digest, value):
    wire = ("true" if value else "false") if type(value) is bool else str(value)
    data = wire.encode("utf-8")
    digest.update(struct.pack(">i", len(data)))
    digest.update(data)


def producer_identity(tenant, principal):
    """Digest the deployment's exact authenticated owner identity without storing it in the report."""
    if type(tenant) is not str or not tenant.strip() or type(principal) is not str or not principal.strip():
        raise ValueError("Producer tenant and principal are required")
    digest = hashlib.sha256()
    for value in ("dataset-media-validator-producer-v1", tenant, principal):
        _frame(digest, value)
    return digest.hexdigest()


def build_report(spec):
    """Create the deterministic report digest; the server evaluates the policy."""
    if type(spec) is not dict or set(spec) != {
        "producerIdentitySha256", "validatorArtifactSha256", "thresholds", "members"
    }:
        raise ValueError("Expected exact producer, validator, thresholds and observations")
    producer, validator = spec["producerIdentitySha256"], spec["validatorArtifactSha256"]
    thresholds, members = spec["thresholds"], spec["members"]
    if (not _digest(producer) or not _digest(validator) or type(thresholds) is not dict
            or set(thresholds) != set(_THRESHOLDS) or type(members) is not list
            or not 1 <= len(members) <= 256):
        raise ValueError("Invalid bounded producer-attested media validation report")
    for key, maximum in zip(_THRESHOLDS, (1_000_000,) * 4 + (2**63-1,) + (256,) * 4):
        if not _integer(thresholds[key], maximum):
            raise ValueError("Invalid external validation threshold")
    for row in members:
        if (type(row) is not dict or set(row) != set(_FIELDS)
                or not _identifier(row["memberId"])
                or not all(_opaque_identifier(row[key]) for key in ("category", "source", "region", "scene"))
                or not _digest(row["sliceSha256"])
                or not all(type(row[key]) is bool for key in ("mediaValid", "sourceAllowed", "labelConsistent"))
                or not all(_integer(row[key], 1_000_000) for key in _FIELDS[5:9])
                or not 1 <= row["requiredFields"] or row["presentFields"] > row["requiredFields"]
                or row["missingSensors"] > row["expectedSensors"]
                or not _integer(row["clockDeviationNanos"], 2**63-1)):
            raise ValueError("Invalid bounded external media validation observation")
    ordered = sorted(members, key=lambda row: row["memberId"].encode("utf-8"))
    if len({row["memberId"] for row in ordered}) != len(ordered):
        raise ValueError("Duplicate original media observations")
    digest = hashlib.sha256()
    for value in ("dataset-media-validator-report-v1", producer, validator,
                  *(thresholds[key] for key in _THRESHOLDS), len(ordered)):
        _frame(digest, value)
    for row in ordered:
        for key in _FIELDS:
            _frame(digest, row[key])
    return {**spec, "members": ordered, "reportSha256": digest.hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--observations", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    report = build_report(_load(args.observations))
    with args.report.open("x", encoding="utf-8") as output:
        json.dump(report, output, sort_keys=True, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
