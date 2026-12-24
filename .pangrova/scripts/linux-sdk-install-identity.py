#!/usr/bin/env python3
"""Bind only actual /usr/local dependency outputs to their original runner preimages."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
from pathlib import Path, PurePosixPath

ALLOWED = ("bin", "include", "lib", "share")


def path_name(root: Path, path: Path) -> str:
    value = path.relative_to(root).as_posix()
    pieces = value.split("/")
    if pieces[0] not in ALLOWED or any(p in ("", ".", "..") for p in pieces):
        raise ValueError(f"unexpected install path {value!r}")
    return value


def object_identity(path: Path, root: Path | None = None):
    try:
        value = path.lstat()
    except FileNotFoundError:
        return None
    mode = stat.S_IMODE(value.st_mode)
    if stat.S_ISLNK(value.st_mode):
        result = ["symlink", mode, os.readlink(path)]
        if root is not None:
            target = path.resolve(strict=True)
            try:
                relative = target.relative_to(root.resolve(strict=True)).as_posix()
            except ValueError as invalid:
                raise ValueError(f"installed SDK symlink escapes its root: {path}") from invalid
            result += [relative, object_identity(target)]
        return result
    if stat.S_ISREG(value.st_mode):
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        return ["file", mode, value.st_size, digest]
    if stat.S_ISDIR(value.st_mode):
        return ["directory", mode]
    raise ValueError(f"unsupported install object {path}")


def walk(root: Path):
    def fail(error):
        raise error

    for component in ALLOWED:
        base = root / component
        if not base.is_dir() or base.is_symlink():
            raise ValueError(f"invalid runner installation root: {base}")
        for directory, dirs, names in os.walk(base, followlinks=False, onerror=fail):
            for name in dirs + names:
                path = Path(directory) / name
                if path.is_symlink() or path.is_file():
                    yield path
                elif not path.is_dir():
                    raise ValueError(f"unsupported global SDK path: {path}")


def capture(root: Path, before: Path):
    result = {path_name(root, p): object_identity(p) for p in walk(root)}
    before.write_text(json.dumps(result, sort_keys=True, separators=(",", ":")) + "\n")


def delta(root: Path, before: Path, marker: Path, listing: Path, receipt: Path, unchanged: Path | None = None):
    original = json.loads(before.read_text())
    marker.stat()  # Require the original setup boundary, but compare actual bytes, not timestamp granularity.
    objects = {}
    for path in walk(root):
        name = path_name(root, path)
        current = object_identity(path)
        prior = original.get(name)
        if current == prior:
            continue
        objects[name] = {"before": prior, "after": object_identity(path, root)}
    removed = [name for name in original if not os.path.lexists(root / name)
               or ((root / name).is_dir() and not (root / name).is_symlink())]
    if removed:
        raise ValueError(f"installer deleted an existing runner file: {removed[0]}")
    if not objects:
        raise ValueError("Velox dependency installer did not produce a global SDK delta")
    listing.write_bytes(b"".join(os.fsencode(name) + b"\0" for name in sorted(objects)))
    receipt.write_text(json.dumps(objects, sort_keys=True, separators=(",", ":")) + "\n")
    if unchanged is not None:
        relevant = {name: value for name, value in original.items()
                    if name.split("/", 1)[0] in ("lib", "include", "share") and name not in objects}
        unchanged.write_text(json.dumps(relevant, sort_keys=True, separators=(",", ":")) + "\n")


def verify(root: Path, receipt: Path, phase: str):
    objects = json.loads(receipt.read_text())
    if not objects:
        raise ValueError("empty SDK installation receipt")
    for name, identity in objects.items():
        path = root / name
        if path_name(root, path) != name or PurePosixPath(name).is_absolute():
            raise ValueError("noncanonical installation receipt key")
        # Parent directories may not redirect a trusted SDK install elsewhere.
        for parent in path.parents:
            if parent == root:
                break
            if parent.is_symlink() or (parent.exists() and not parent.is_dir()):
                raise ValueError(f"invalid install parent {parent}")
        actual = object_identity(path, root if phase == "after" else None)
        expected = identity[phase]
        if actual != expected:
            raise ValueError(f"SDK installation {phase} identity mismatch: {name}")
    print(f"verified {len(objects)} exact SDK installation {phase} identities")


def verify_unchanged(root: Path, unchanged: Path, receipt: Path):
    expected = json.loads(unchanged.read_text())
    changed = set(json.loads(receipt.read_text()))
    observed = {path_name(root, p): object_identity(p) for p in walk(root)
                if p.relative_to(root).parts[0] in ("lib", "include", "share") and path_name(root, p) not in changed}
    if observed != expected:
        names = set(observed) ^ set(expected) or {key for key in expected if expected[key] != observed[key]}
        raise ValueError(f"unchanged global SDK link inputs differ: {sorted(names)[0]}")
    print(f"verified {len(expected)} unchanged global SDK link inputs")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("operation", choices=("capture", "delta", "verify-before", "verify-after", "verify-unchanged"))
    parser.add_argument("root", type=Path)
    parser.add_argument("file", type=Path)
    parser.add_argument("--marker", type=Path)
    parser.add_argument("--listing", type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--unchanged", type=Path)
    args = parser.parse_args()
    if args.operation == "capture":
        capture(args.root, args.file)
    elif args.operation == "delta":
        if args.marker is None or args.listing is None or args.receipt is None:
            parser.error("delta requires marker, listing and receipt")
        delta(args.root, args.file, args.marker, args.listing, args.receipt, args.unchanged)
    elif args.operation == "verify-unchanged":
        if args.receipt is None:
            parser.error("verify-unchanged requires receipt")
        verify_unchanged(args.root, args.file, args.receipt)
    else:
        verify(args.root, args.file, args.operation.removeprefix("verify-"))


if __name__ == "__main__":
    main()
