"""Bounded exact file receipts for independent SDK fixture generation."""
from pathlib import Path
import hashlib


def receipt(path: Path) -> dict:
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(64 * 1024):
            sha.update(chunk)
    return {"size": path.stat().st_size, "sha256": sha.hexdigest()}
