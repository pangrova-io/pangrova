#!/usr/bin/env python3
"""Assemble the reviewed Velox changes in the order covered by SDK provenance v2."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile


ROOT = Path(__file__).resolve().parents[1]
PATCHES = ROOT / "patches"
MANIFEST = PATCHES / "velox-runtime.json"


def check(condition, message):
    if not condition:
        raise ValueError(message)


def read_checked(path, expected):
    check(not path.is_symlink() and path.is_file(), f"Missing or linked Velox input {path.name}")
    data = path.read_bytes()
    check(hashlib.sha256(data).hexdigest() == expected, f"Velox input digest mismatch for {path.name}")
    return data


def assemble():
    versions = (ROOT / "dependency-versions.txt").read_text(encoding="utf-8")
    pins = re.findall(r"^VELOX_RUNTIME_(MANIFEST|PATCH)_SHA256=([0-9a-f]{64})$", versions, re.M)
    check(len(pins) == 2 and len(dict(pins)) == 2, "Missing or duplicate Velox runtime digest")
    manifest = json.loads(read_checked(MANIFEST, dict(pins)["MANIFEST"]))
    check(manifest["format"] == 1 and manifest["commit"] == "3da0390118fa4b0addbfbdeb03f438ec1b1237a6",
          "Unsupported Velox series format or base commit")
    chunks, seen, owned = [], set(), set()
    for part in manifest["parts"]:
        name = part["id"]
        check(re.fullmatch("[a-z][a-z0-9-]*", name) and name not in seen,
              f"Invalid or duplicate Velox change {name}")
        check(set(part["requires"]) <= seen, f"Missing or out-of-order prerequisite for {name}")
        file = PATCHES / f"velox-runtime-{name}.patch"
        data = read_checked(file, part["sha256"])
        paths = re.findall(r"^diff --git a/(\S+) b/\1$", data.decode("utf-8"), re.M)
        check(paths and paths == part["paths"] and len(set(paths)) == len(paths)
              and not owned.intersection(paths), f"Velox source ownership differs for {name}")
        seen.add(name)
        owned.update(paths)
        chunks.append(data)
    expected = {f"velox-runtime-{name}.patch" for name in seen}
    check({p.name for p in PATCHES.glob("velox-runtime-*.patch")} == expected,
          "Unlisted or missing Velox runtime change")
    result = b"".join(chunks)
    check(hashlib.sha256(result).hexdigest() == dict(pins)["PATCH"],
          "Ordered Velox patch digest differs from the reviewed SDK input")
    return result


def write_patch(output):
    data = assemble()
    output.parent.mkdir(parents=True, exist_ok=True)
    check(not output.is_symlink() and PATCHES.resolve() not in output.resolve().parents,
          "Velox patch output must be a separate build artifact")
    if output.is_file() and output.read_bytes() == data:
        return
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as tmp:
        temporary = Path(tmp.name)
        try:
            tmp.write(data)
            tmp.close()
            os.replace(temporary, output)
        finally:
            temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="build-local patch for git apply and SDK hashing")
    try:
        write_patch(parser.parse_args().output)
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.error(str(error))
