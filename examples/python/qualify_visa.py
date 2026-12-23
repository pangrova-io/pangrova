"""Qualify an admitted, original VisA sample locally; never download data.

A successful result checks source byte identity against an independently
obtained capture manifest, original publisher split membership and decoded
mask/image geometry. It is not an attestation of source acquisition or
production acceptance. Use the existing FILE corpus example for transport.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import shutil

from multimodal_scientific_imaging import defect_geometry

SOURCE = "https://amazon-visual-anomaly.s3.us-west-2.amazonaws.com/VisA_20220922.tar"
RELEASE = "VisA_20220922"
LICENSE = "https://creativecommons.org/licenses/by/4.0/"
SPLIT_REVISION = "2a692ab575001cbde74d402d897a7286086c6199"
SPLIT_BLOB = "b92269792db47fe3f7de6a67e29c7bb04acee0f2"
SPLIT_PATH = "split_csv/1cls.csv"
NORMAL = "candle/Data/Images/Normal/0836.JPG"
DEFECT = "candle/Data/Images/Anomaly/048.JPG"
MAX_OBJECT = 32 * 1024 * 1024
MAX_METADATA = 2 * 1024 * 1024
MAX_ROWS = 12_000
SHA256 = re.compile(r"[0-9a-f]{64}\Z")
ETAG = re.compile(r'"[0-9a-f]{32}(?:-[1-9][0-9]*)?"\Z')
ROW_FIELDS = {"object", "split", "label", "image", "mask"}


def digest(value):
    return hashlib.sha256(value).hexdigest()


def git_blob(value):
    # This is Git's source-addressing digest, not a security substitute for SHA256.
    return hashlib.sha1(b"blob " + str(len(value)).encode() + b"\0" + value,
                        usedforsecurity=False).hexdigest()


def relative(value):
    if not isinstance(value, str) or not value or "\\" in value:
        raise ValueError("Invalid corpus member path")
    path = PurePosixPath(value)
    if path.is_absolute() or any(x in {".", ".."} for x in path.parts) or str(path) != value:
        raise ValueError("Invalid corpus member path")
    return path


def from_root(root, value):
    root = root.resolve(strict=True)
    current = root
    for part in relative(value).parts:
        current /= part
        if current.is_symlink():
            raise ValueError("Symlink outside original object custody")
    if not current.is_file():
        raise ValueError("Required source member is absent")
    return current


def bounded_file(path, limit=MAX_OBJECT):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError("Absent or oversized source member")
    with path.open("rb") as stream:
        value = stream.read(limit + 1)
    if not value or len(value) > limit or len(value) != path.stat().st_size:
        raise ValueError("Source member changed or exceeded byte budget")
    return value


def exact_member(row):
    if not isinstance(row["object"], str) or not re.fullmatch(r"[a-z0-9_]+", row["object"]):
        raise ValueError("Invalid VisA object category")
    image = relative(row["image"])
    if row["split"] not in {"train", "test"} or row["label"] not in {"normal", "anomaly"}:
        raise ValueError("Invalid publisher split label")
    category = row["object"]
    label = "Normal" if row["label"] == "normal" else "Anomaly"
    if (image.parts[:-1] != (category, "Data", "Images", label)
            or image.suffix.lower() not in {".jpg", ".jpeg", ".png"}):
        raise ValueError("Image path conflicts with publisher category/label")
    if row["label"] == "normal":
        if row["mask"]:
            raise ValueError("Normal sample unexpectedly carries an anomaly mask")
    else:
        expected = f"{category}/Data/Masks/Anomaly/{image.stem}.png"
        if row["split"] != "test" or row["mask"] != expected:
            raise ValueError("Anomaly mask leaks into training or mismatches the source sample")
        relative(row["mask"])


def parse_split(blob, normal, defect, *, expected_blob=SPLIT_BLOB):
    if git_blob(blob) != expected_blob:
        raise ValueError("Publisher split Git blob differs from pinned revision")
    reader = csv.DictReader(io.StringIO(blob.decode("utf-8"), newline=""))
    if reader.fieldnames != ["object", "split", "label", "image", "mask"]:
        raise ValueError("Unexpected publisher split columns")
    images, masks = {}, set()
    for row in reader:
        if len(images) >= MAX_ROWS or set(row) != ROW_FIELDS or any(x is None for x in row.values()):
            raise ValueError("Invalid or oversized publisher split")
        exact_member(row)
        if row["image"] in images or (row["mask"] and row["mask"] in masks):
            raise ValueError("Duplicate original source membership")
        images[row["image"]] = row
        if row["mask"]:
            masks.add(row["mask"])
    try:
        train, test = images[normal], images[defect]
    except KeyError:
        raise ValueError("Selected original source is absent from publisher split") from None
    if (normal == defect or train["object"] != test["object"]
            or (train["split"], train["label"]) != ("train", "normal")
            or (test["split"], test["label"]) != ("test", "anomaly")):
        raise ValueError("Selected source fails normal-training and anomaly-testing separation")
    return train, test


def captured_members(source, paths):
    keys = {"archive_url", "archive_release", "archive_etag", "archive_size",
            "archive_version_id", "member_sha256", "license"}
    if not isinstance(source, dict) or set(source) != keys:
        raise ValueError("Original source capture manifest is incomplete")
    if (source["archive_url"] != SOURCE or source["archive_release"] != RELEASE
            or source["license"] != LICENSE
            or not isinstance(source["archive_etag"], str)
            or ETAG.fullmatch(source["archive_etag"]) is None
            or type(source["archive_size"]) is not int or source["archive_size"] <= 0
            or (source["archive_version_id"] is not None
                and (not isinstance(source["archive_version_id"], str)
                     or not source["archive_version_id"] or len(source["archive_version_id"]) > 1024))
            or not isinstance(source["member_sha256"], dict)
            or set(source["member_sha256"]) != set(paths)
            or any(not isinstance(x, str) or SHA256.fullmatch(x) is None
                   for x in source["member_sha256"].values())):
        raise ValueError("Source capture metadata does not match the exact publisher object/members")
    return source["member_sha256"]


def qualify(directory, split, source, normal, defect, *, expected_blob=SPLIT_BLOB):
    train, test = parse_split(split, normal, defect, expected_blob=expected_blob)
    paths = (train["image"], test["image"], test["mask"])
    recorded = captured_members(source, paths)
    files = {name: from_root(directory, name) for name in paths}
    media = {}
    for name, path in files.items():
        raw = bounded_file(path)
        observed = digest(raw)
        if observed != recorded[name]:
            raise ValueError("Byte identity does not match independently captured original member")
        media[name] = {"bytes": len(raw), "sha256": observed}
    if source["archive_size"] < sum(x["bytes"] for x in media.values()):
        raise ValueError("Captured archive cannot contain the selected members")
    if len({x["sha256"] for x in media.values()}) != len(paths):
        raise ValueError("Duplicate original bytes across training/test/mask")
    from PIL import Image
    with Image.open(files[train["image"]]) as image:
        if image.width <= 0 or image.height <= 0 or image.width * image.height > 32_000_000:
            raise ValueError("Training image exceeds bounded decode budget")
        expected_format = "PNG" if train["image"].lower().endswith(".png") else "JPEG"
        if image.mode != "RGB" or image.format != expected_format:
            raise ValueError("Unexpected original RGB training codec")
        image.load()
        train_geometry = {"size": list(image.size), "mode": image.mode,
                          "pixel_sha256": digest(image.tobytes())}
    geometry = defect_geometry(files[test["image"]], files[test["mask"]])
    expected_format = "PNG" if test["image"].lower().endswith(".png") else "JPEG"
    if (geometry["image_mode"] != "RGB" or geometry["image_format"] != expected_format
            or geometry["mask_format"] != "PNG"):
        raise ValueError("Unexpected original defect image/mask codecs")
    if (train_geometry["size"] == geometry["size"]
            and train_geometry["pixel_sha256"] == geometry["image_pixel_sha256"]):
        raise ValueError("Duplicate decoded content across training and testing")
    # Recheck the exact original files after semantic decoding.
    for name, path in files.items():
        if digest(bounded_file(path)) != media[name]["sha256"]:
            raise ValueError("Original object changed during semantic validation")
    return {"qualification": "local_semantics_not_source_acquisition_or_production",
            "source_capture": source, "publisher_split": {"revision": SPLIT_REVISION,
            "path": SPLIT_PATH, "git_blob": expected_blob, "sha256": digest(split)},
            "members": media, "train": train, "test": test,
            "training_geometry": train_geometry, "defect_geometry": geometry}


def write_json(path, data):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def prepare(root, split_path, evidence_path, target, report, manifest, normal, defect,
            *, expected_blob=SPLIT_BLOB):
    if (target.exists() or target.is_symlink() or report.exists() or manifest.exists()
            or report.resolve() == manifest.resolve()
            or report.resolve().is_relative_to(target.resolve())
            or manifest.resolve().is_relative_to(target.resolve())):
        raise ValueError("Use fresh paths for local capture and reports")
    split = bounded_file(split_path, MAX_METADATA)
    evidence = bounded_file(evidence_path, MAX_METADATA)
    source = json.loads(evidence)
    result = qualify(root, split, source, normal, defect, expected_blob=expected_blob)
    result["source_capture_sha256"] = digest(evidence)
    target.mkdir(mode=0o700)
    created = []
    try:
        for path in result["members"]:
            dest = target / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(bounded_file(from_root(root, path)))
        (target / "publisher-split.csv").write_bytes(split)
        (target / "source-capture.json").write_bytes(evidence)
        reopened = qualify(target, split, source, normal, defect, expected_blob=expected_blob)
        reopened["source_capture_sha256"] = digest((target / "source-capture.json").read_bytes())
        if result != reopened:
            raise ValueError("Original members changed during copy")
        items = [{"path": name, "mimeType": "image/png" if name.lower().endswith(".png") else "image/jpeg"}
                 for name in sorted(result["members"])]
        items.extend([{"path": "publisher-split.csv", "mimeType": "text/csv"},
                      {"path": "source-capture.json", "mimeType": "application/json"}])
        write_json(report, result)
        created.append(report)
        write_json(manifest, items)
        created.append(manifest)
    except Exception:
        shutil.rmtree(target)
        for path in created:
            path.unlink()
        raise
    return result


def verify(directory, expected_report, *, expected_blob=SPLIT_BLOB):
    previous = json.loads(bounded_file(expected_report, MAX_METADATA))
    evidence = bounded_file(from_root(directory, "source-capture.json"), MAX_METADATA)
    result = qualify(directory, bounded_file(from_root(directory, "publisher-split.csv"), MAX_METADATA),
                     json.loads(evidence),
                     previous["train"]["image"], previous["test"]["image"],
                     expected_blob=expected_blob)
    result["source_capture_sha256"] = digest(evidence)
    if previous != result:
        raise ValueError("Restored original members or semantic evidence changed")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    prep = sub.add_parser("prepare")
    for name in ("source-root", "official-split", "capture-manifest", "directory", "report", "manifest"):
        prep.add_argument("--" + name, type=Path, required=True)
    prep.add_argument("--normal", default=NORMAL)
    prep.add_argument("--defect", default=DEFECT)
    replay = sub.add_parser("verify")
    replay.add_argument("--directory", type=Path, required=True)
    replay.add_argument("--expected-report", type=Path, required=True)
    args = parser.parse_args()
    if args.operation == "prepare":
        result = prepare(args.source_root, args.official_split, args.capture_manifest,
                         args.directory, args.report, args.manifest, args.normal, args.defect)
    else:
        result = verify(args.directory, args.expected_report)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError) as error:
        # No source paths, credentials or unvalidated content in diagnostics.
        raise SystemExit("VisA local qualification failed: " + type(error).__name__) from None
