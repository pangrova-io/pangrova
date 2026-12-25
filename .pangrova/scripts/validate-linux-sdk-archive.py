#!/usr/bin/env python3
"""Validate the exact Linux SDK archives before they enter a runner prefix."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import posixpath
import stat
import subprocess
import tarfile
from pathlib import Path, PurePosixPath

ROOTS = {
    "prefix": {"env.sh", "native-deps", "velox"},
    "install": {"bin", "include", "lib", "share"},
}


def member_path(name: str, allowed: set[str]) -> PurePosixPath:
    if name.startswith("/") or "\x00" in name:
        raise ValueError(f"absolute or invalid archive member: {name!r}")
    # GNU tar can represent directories with a final slash.
    raw = name.rstrip("/")
    if not raw or any(part in ("", ".", "..") for part in raw.split("/")):
        raise ValueError(f"noncanonical archive member: {name!r}")
    path = PurePosixPath(raw)
    if path.parts[0] not in allowed:
        raise ValueError(f"unexpected SDK archive member: {name!r}")
    return path


def link_target(member: PurePosixPath, target: str, root: Path, allowed: set[str],
                hardlink: bool) -> PurePosixPath:
    if not target or "\x00" in target:
        raise ValueError("empty SDK link target")
    # A lexical collapse across an intermediate symlink is not equivalent
    # to filesystem resolution. Only initial relative parent hops are allowed.
    pieces = target.split("/")
    seen_component = False
    for part in pieces:
        if part == "..":
            if hardlink or target.startswith("/") or seen_component:
                raise ValueError(f"noncanonical SDK link traversal: {member}")
        elif part not in ("", "."):
            seen_component = True
    if target.startswith("/"):
        if hardlink:
            raise ValueError("absolute hardlink")
        normalized = PurePosixPath(posixpath.normpath(target))
        try:
            relative = normalized.relative_to(PurePosixPath(str(root)))
        except ValueError as invalid:
            raise ValueError(f"escaping SDK symlink: {member}") from invalid
    elif hardlink:
        relative = PurePosixPath(posixpath.normpath(target))
    else:
        relative = PurePosixPath(posixpath.normpath(str(member.parent / target)))
    return member_path(str(relative), allowed)


def validate(stream: tarfile.TarFile, kind: str, root: Path, receipt: dict | None = None) -> set[PurePosixPath]:
    allowed = ROOTS[kind]
    kinds: dict[PurePosixPath, str] = {}
    links: dict[PurePosixPath, PurePosixPath] = {}
    identities: dict[PurePosixPath, list] = {}
    for info in stream:
        name = member_path(info.name, allowed)
        if name in kinds:
            raise ValueError(f"duplicate SDK archive member: {name}")
        if info.mode & (stat.S_ISUID | stat.S_ISGID | stat.S_ISVTX):
            raise ValueError(f"unexpected privileged archive mode: {name}")
        if info.isdir():
            if kind == "install":
                raise ValueError(f"global SDK delta unexpectedly includes directory: {name}")
            kinds[name] = "dir"
        elif info.isreg():
            kinds[name] = "file"
            if kind == "install":
                data = stream.extractfile(info)
                if data is None:
                    raise ValueError(f"missing regular archive content: {name}")
                with data:
                    digest = hashlib.file_digest(data, "sha256").hexdigest()
                identities[name] = ["file", info.mode, info.size, digest]
        elif info.issym() or info.islnk():
            kinds[name] = "symlink" if info.issym() else "hardlink"
            links[name] = link_target(name, info.linkname, root, allowed, info.islnk())
            if info.issym():
                identities[name] = ["symlink", info.mode, info.linkname]
        else:
            raise ValueError(f"unsupported SDK archive member: {name}")
    if not kinds:
        raise ValueError("empty SDK archive")
    if kind == "prefix" and {p.parts[0] for p in kinds} != allowed:
        raise ValueError("incomplete private SDK root")
    for name in kinds:
        for parent in name.parents:
            if parent == PurePosixPath("."):
                break
            if parent in kinds and kinds[parent] != "dir":
                raise ValueError(f"SDK member below non-directory: {name}")
            existing = root / str(parent)
            if os.path.lexists(existing) and (existing.is_symlink() or not existing.is_dir()):
                raise ValueError(f"untrusted existing extraction parent: {existing}")
        if kind == "install":
            existing = root / str(name)
            if os.path.lexists(existing) and existing.is_dir() and not existing.is_symlink():
                raise ValueError(f"SDK delta would replace a directory: {existing}")
    for name, target in links.items():
        if kinds[name] == "hardlink" and kinds.get(target) != "file":
            raise ValueError(f"hardlink not bound to a regular archived file: {name}")
        # Resolve archived link chains; shared-library SONAME links commonly
        # traverse several relative links. Each hop must stay in the selected root.
        visited = {name}
        while kinds.get(target) == "symlink":
            if target in visited:
                raise ValueError(f"cyclic SDK link: {name}")
            visited.add(target)
            target = links[target]
        for ancestor in target.parents:
            if ancestor == PurePosixPath("."):
                break
            if kinds.get(ancestor) == "symlink":
                raise ValueError(f"SDK link traverses an archived directory symlink: {name}")
        if kind == "prefix" and target not in kinds:
            raise ValueError(f"private SDK link target is absent from the archive: {name}")
        if kind == "install" and target not in kinds:
            # A global link may refer to an existing, unchanged runner file.
            # Its post-install payload identity is independently sealed.
            existing = root / str(target)
            if not existing.exists() or not existing.resolve(strict=True).is_relative_to(root.resolve(strict=True)):
                raise ValueError(f"global SDK link target is absent or escapes the runner root: {name}")
    if kind == "install":
        if receipt is None:
            raise ValueError("install archive requires its exact installation receipt")
        expected = {member_path(name, allowed): value["after"] for name, value in receipt.items()}
        if set(kinds) != set(expected):
            raise ValueError("global SDK archive member roster differs from installation receipt")
        for name, shape in kinds.items():
            if shape == "hardlink":
                identities[name] = identities[links[name]]
            elif shape == "symlink":
                target = links[name]
                while kinds.get(target) == "symlink":
                    target = links[target]
                if kinds.get(target) == "hardlink":
                    target_identity = identities[links[target]]
                elif target in identities:
                    target_identity = identities[target]
                    # A hardlink is a file at its own path; a symlink resolves to the file's actual name.
                else:
                    existing = root / str(target)
                    actual = existing.resolve(strict=True)
                    target = PurePosixPath(actual.relative_to(root.resolve(strict=True)).as_posix())
                    st = actual.stat()
                    if actual.is_file():
                        with actual.open("rb") as data:
                            target_identity = ["file", stat.S_IMODE(st.st_mode), st.st_size,
                                               hashlib.file_digest(data, "sha256").hexdigest()]
                    elif actual.is_dir():
                        target_identity = ["directory", stat.S_IMODE(st.st_mode)]
                    else:
                        raise ValueError(f"unsupported SDK symlink target: {actual}")
                identities[name] += [str(target), target_identity]
            if identities.get(name) != expected[name]:
                raise ValueError(f"SDK archive content or mode differs from receipt: {name}")
    return set(kinds)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("kind", choices=ROOTS)
    parser.add_argument("archive", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("--receipt", type=Path)
    args = parser.parse_args()
    receipt = json.loads(args.receipt.read_text()) if args.receipt else None
    with subprocess.Popen(["zstd", "-qdc", str(args.archive)], stdout=subprocess.PIPE) as proc:
        assert proc.stdout is not None
        try:
            with tarfile.open(fileobj=proc.stdout, mode="r|") as archive:
                members = validate(archive, args.kind, args.root, receipt)
            # Tar readers stop at the end marker. Drain any compressed padding
            # before checking the decompressor's exit status.
            while proc.stdout.read(1024 * 1024):
                pass
        finally:
            proc.stdout.close()
        if proc.wait() != 0:
            raise ValueError("SDK archive decompression failed")
    print(f"validated {len(members)} {args.kind} SDK archive members")


if __name__ == "__main__":
    main()
