"""Shared bounded original-source member handling."""

from pathlib import PurePosixPath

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


def bounded_file(path, limit=32 * 1024 * 1024):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError("Absent or oversized source member")
    with path.open("rb") as stream:
        value = stream.read(limit + 1)
    if not value or len(value) > limit or len(value) != path.stat().st_size:
        raise ValueError("Source member changed or exceeded byte budget")
    return value
