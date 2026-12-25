#!/usr/bin/env python3
"""Transport the original measurement JDK, not another API-resolved distribution."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import tarfile
from pathlib import Path, PurePosixPath

# Official Eclipse Temurin tag jdk-17.0.21.1+2, linux/x64 HotSpot JDK.
# SHA-256 published by the release API and independently verified against the archive.
PINNED_ARCHIVE_SHA256 = "0b0ac5eab6db6abaec68c9913bcddb31321e5da411c45073d520d9c125e6f7b4"
PINNED_ROOT = "jdk-17.0.21.1+2"
JDK_FILES = ("release", "bin/java", "lib/server/libjvm.so", "lib/modules")
MAX_MEMBERS = 50_000
MAX_BYTES = 2 * 1024 ** 3


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def jdk_identity(root: Path) -> dict[str, str]:
    real = root.resolve(strict=True)
    result = {}
    for name in JDK_FILES:
        path = (real / name).resolve(strict=True)
        if not path.is_file() or not path.is_relative_to(real):
            raise ValueError(f"JDK runtime input not contained in selected installation: {name}")
        result[name] = digest(path)
    if not os.access(real / "bin/java", os.X_OK):
        raise ValueError("Selected JDK java is not executable")
    return result


def campaign_context(path: Path, run: str, attempt: str, source: str) -> dict:
    campaign = json.loads(path.read_text())
    if (campaign.get("schema") != 1 or campaign.get("run_id") != run
            or campaign.get("run_attempt") != attempt or campaign.get("candidate_sha") != source):
        raise ValueError("Wrong original same-run measurement campaign")
    if not re.fullmatch(r"[1-9][0-9]*", run) or not re.fullmatch(r"[1-9][0-9]*", attempt):
        raise ValueError("Invalid current run identity")
    if not re.fullmatch(r"[0-9a-f]{40}", source):
        raise ValueError("Invalid original source revision")
    jdk = campaign.get("jdk")
    if not isinstance(jdk, dict) or set(jdk) != set(JDK_FILES) or any(
            not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value) for value in jdk.values()):
        raise ValueError("Invalid original campaign JDK identities")
    return {"schema": 1, "run": run, "attempt": attempt, "source": source,
            "campaign_sha256": digest(path), "jdk": jdk}


def seal(root: Path, directory: Path, expected: dict, original_archive: Path,
         archive_digest: str = PINNED_ARCHIVE_SHA256) -> None:
    if jdk_identity(root) != expected["jdk"]:
        raise ValueError("Producer JDK differs from original campaign")
    if digest(original_archive) != archive_digest:
        raise ValueError("Producer archive differs from pinned official JDK")
    directory.mkdir(parents=True, exist_ok=False)
    archive = directory / "jdk.tar.gz"
    # Reuse the exact original official bytes instead of recompressing a JDK
    # or relying on another distribution API request at measurement time.
    shutil.copyfile(original_archive, archive)
    if digest(archive) != archive_digest or jdk_identity(root) != expected["jdk"]:
        raise ValueError("Producer JDK changed while sealing")
    manifest = dict(expected, archive_sha256=archive_digest)
    (directory / "manifest.json").write_text(json.dumps(manifest, sort_keys=True) + "\n")


def extract(archive: Path, destination: Path) -> Path:
    destination.mkdir(parents=True, exist_ok=False)
    with tarfile.open(archive, "r:gz") as source:
        seen = set()
        total = 0
        members = []
        for member in source:
            name = PurePosixPath(member.name)
            if (not name.parts or name.parts[0] != PINNED_ROOT or name.is_absolute()
                    or ".." in name.parts or str(name) != member.name.rstrip("/")
                    or name in seen or not (member.isdir() or member.isreg() or member.issym() or member.islnk())):
                raise ValueError(f"Invalid JDK archive member: {member.name}")
            seen.add(name)
            total += member.size
            if len(seen) > MAX_MEMBERS or total > MAX_BYTES or member.size < 0:
                raise ValueError("JDK archive exceeds extraction limits")
            # Reject path escapes before writing any member. The data filter
            # also protects against symlink traversals during extraction.
            tarfile.data_filter(member, str(destination))
            members.append(member)
        source.extractall(destination, members=members, filter="data")
    root = destination / PINNED_ROOT
    for path in root.rglob("*"):
        if path.is_symlink() and not path.resolve().is_relative_to(root.resolve()):
            raise ValueError("JDK archive contains an escaping link")
    return root


def restore(directory: Path, destination: Path, expected: dict,
            archive_digest: str = PINNED_ARCHIVE_SHA256) -> Path:
    archive = directory / "jdk.tar.gz"
    manifest = json.loads((directory / "manifest.json").read_text())
    if digest(archive) != archive_digest or manifest != dict(expected, archive_sha256=archive_digest):
        raise ValueError("Wrong original JDK archive or campaign identity")
    root = extract(archive, destination)
    if jdk_identity(root) != expected["jdk"]:
        raise ValueError("Restored JDK differs from original measurement inputs")
    return root


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("operation", choices=("seal", "restore"))
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java-home", type=Path, required=True)
    parser.add_argument("--pinned-archive", type=Path)
    args = parser.parse_args()
    expected = campaign_context(args.campaign, os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"],
                                os.environ["GITHUB_SHA"])
    if args.operation == "seal":
        if args.pinned_archive is None:
            parser.error("seal requires the exact pinned producer archive")
        seal(args.java_home, args.artifact, expected, args.pinned_archive)
    else:
        print(restore(args.artifact, args.java_home, expected))


if __name__ == "__main__":
    main()
