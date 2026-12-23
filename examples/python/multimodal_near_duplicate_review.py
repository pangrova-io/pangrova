"""Qualify a small image-fingerprint generation against independently reviewed pairs.

This external workflow never approves publication. Only explicit positive reviews
emit cohorts for the existing frozen Dataset quality policy. Pillow is optional
for Pangrova clients and is needed only to generate the image fingerprints.
"""

from __future__ import annotations

import argparse
from functools import lru_cache
import hashlib
import io
import json
from pathlib import Path
import re
import struct

from multimodal_release_preflight import _canonical_sha256, _identity, _load

MODEL = "pillow-luma-dhash-64-v1"
METRIC = "hamming-64"
MAX_MEMBERS = 256
MAX_COHORTS = 128
MAX_IMAGE_BYTES = 8 * 1024 * 1024
MAX_PIXELS = 16 * 1024 * 1024


def _fingerprint(path):
    from PIL import Image

    with path.open("rb") as stream:
        raw = stream.read(MAX_IMAGE_BYTES + 1)
    if len(raw) > MAX_IMAGE_BYTES:
        raise ValueError("Image exceeds the fingerprint input budget")
    with Image.open(io.BytesIO(raw), formats=["PNG", "JPEG"]) as image:
        if (image.width * image.height > MAX_PIXELS or getattr(image, "n_frames", 1) != 1
                or image.mode not in {"L", "RGB"}):
            raise ValueError("Expected a bounded single RGB or grayscale image")
        pixels = list(image.convert("L").resize((9, 8), Image.Resampling.BILINEAR).getdata())
    value = sum((pixels[y * 9 + x] > pixels[y * 9 + x + 1]) << (y * 8 + x)
                for y in range(8) for x in range(8))
    return hashlib.sha256(raw).hexdigest(), value


def _labeled_pairs(rows, members):
    if type(rows) is not list or not rows:
        raise ValueError("Provide independent positive and negative reviewed pairs")
    pairs = {}
    for row in rows:
        if type(row) is not dict or set(row) != {"members", "duplicate"} or type(row["duplicate"]) is not bool:
            raise ValueError("Invalid independent pair review")
        pair = row["members"]
        if (type(pair) is not list or len(pair) != 2 or not all(_identity(item) for item in pair)
                or pair[0] == pair[1] or not set(pair) <= members):
            raise ValueError("Review must name two distinct original members")
        key = tuple(sorted(pair))
        if key in pairs:
            raise ValueError("Duplicate independent review pair")
        pairs[key] = row["duplicate"]
    if set(pairs.values()) != {False, True}:
        raise ValueError("Qualify precision and recall using both independent label classes")
    if sum(pairs.values()) > MAX_COHORTS:
        raise ValueError("Reviewed positive pairs exceed the frozen policy cohort limit")
    return pairs


def _source_binding(evidence, content):
    """Match the Coordinator's UTF-8 length-framed selected-byte commitment."""
    def frame(value):
        raw = value.encode("utf-8")
        return struct.pack(">I", len(raw)) + raw

    digest = hashlib.sha256()
    fields = ("dataset-similarity-source-binding-v1", evidence["modelSha256"], evidence["reportSha256"],
              evidence["indexGeneration"], evidence["metric"], str(evidence["threshold"]),
              str(len(evidence["modalities"])), *evidence["modalities"], str(len(content)))
    for field in fields:
        digest.update(frame(field))
    for member, value in sorted(content.items(), key=lambda item: item[0].encode("utf-8")):
        digest.update(frame(member))
        digest.update(frame(value))
    return digest.hexdigest()


def review_images(spec, source_dir):
    """Build reproducible candidate metrics and reviewed cohorts bound to exact input bytes."""
    if type(spec) is not dict or set(spec) != {"generation", "threshold", "members", "reviews"}:
        raise ValueError("Expected generation, threshold, exact members and independent reviews")
    generation, threshold, members = spec["generation"], spec["threshold"], spec["members"]
    if (not _identity(generation) or type(threshold) is not int or not 0 <= threshold <= 64
            or type(members) is not list or not 2 <= len(members) <= MAX_MEMBERS):
        raise ValueError("Invalid fingerprint generation, threshold or roster size")
    paths = {}
    for member in members:
        if type(member) is not dict or set(member) != {"id", "name", "sha256"}:
            raise ValueError("Expected image member ID, local filename and frozen digest")
        key, filename, digest = member["id"], member["name"], member["sha256"]
        if (not _identity(key) or key in paths or not _identity(filename) or filename in {".", ".."}):
            raise ValueError("Image members need unique IDs and simple local filenames")
        if type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise ValueError("Each image needs its frozen SHA-256")
        paths[key] = filename, digest
    pairs = _labeled_pairs(spec["reviews"], set(paths))
    from PIL import __version__ as decoder_version

    read = lru_cache(maxsize=MAX_MEMBERS)(_fingerprint)
    root = source_dir.resolve(strict=True)
    evidence = {}
    for key, (filename, digest) in sorted(paths.items()):
        path = (root / filename).resolve(strict=True)
        if path.parent != root or not path.is_file():
            raise ValueError("Reviewed image must be a regular file within the source directory")
        fingerprint = read(path)
        if fingerprint[0] != digest:
            raise ValueError("Image bytes do not match the frozen roster")
        evidence[key] = fingerprint
    candidates = []
    counts = dict.fromkeys(("truePositive", "falsePositive", "falseNegative", "trueNegative"), 0)
    reviews, cohorts = [], []
    identity = {"model": MODEL, "decoderVersion": decoder_version, "metric": METRIC,
                "threshold": threshold, "generation": generation}
    ordered = list(evidence.items())
    for left_index, (left, (left_hash, left_bits)) in enumerate(ordered):
        for right, (right_hash, right_bits) in ordered[left_index + 1:]:
            pair = (left, right)
            distance = (left_bits ^ right_bits).bit_count()
            found = distance <= threshold
            if found:
                candidates.append({"members": list(pair), "distance": distance})
            if pair not in pairs:
                continue
            truth = pairs[pair]
            counts[{(True, True): "truePositive", (True, False): "falsePositive",
                    (False, True): "falseNegative", (False, False): "trueNegative"}[found, truth]] += 1
            receipt = {"members": list(pair), "contentSha256": [left_hash, right_hash],
                       "distance": distance, "candidate": found, "duplicate": truth}
            reviews.append(receipt)
            if truth:
                digest = _canonical_sha256({"contract": "reviewed-image-pair-v1", **identity, **receipt})
                cohorts.append({"id": "reviewed-image-" + digest, "kind": "REVIEWED_NEAR_DUPLICATE",
                                "evidenceSha256": digest, "members": list(pair)})
    tp, fp, fn = (counts[key] for key in ("truePositive", "falsePositive", "falseNegative"))
    report = {**identity, "contentSha256": {key: item[0] for key, item in evidence.items()},
              "candidates": candidates, "reviews": reviews, "cohorts": cohorts,
              "labeledNearDuplicateMetrics": {**counts, "precision": tp / (tp + fp) if tp + fp else None,
                                              "recall": tp / (tp + fn)}}
    # Identify the actual reference algorithm source and decoder version.
    # This is producer-attested artifact identity, not server model execution.
    model_identity = {"model": MODEL, "decoderVersion": decoder_version,
                      "algorithmSourceSha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    report["modelSha256"] = _canonical_sha256(model_identity)
    report_sha = _canonical_sha256(report)
    declared = {"modelSha256": report["modelSha256"], "reportSha256": report_sha,
                "indexGeneration": generation, "metric": "HAMMING_64", "threshold": threshold,
                "modalities": ["IMAGE"]}
    return {**report, "reportSha256": report_sha,
            "similarityEvidence": {**declared,
                "sourceBindingSha256": _source_binding(declared, report["contentSha256"])}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-dir", type=Path, required=True)
    parser.add_argument("--review", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    report = review_images(_load(args.review), args.source_dir)
    with args.report.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2, sort_keys=True)
        stream.write("\n")


if __name__ == "__main__":
    main()
