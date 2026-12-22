#!/usr/bin/env python3
"""Canonicalize the order and timestamps of unsigned, shaded JMH JARs."""

import argparse
from copy import copy
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import tempfile
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile


MANIFEST = "META-INF/MANIFEST.MF"
ZIP_EPOCH = (1980, 1, 1, 0, 0, 0)


def canonicalize(source, destination):
    if source.resolve() == destination.resolve():
        raise ValueError("Source and destination must be different")
    with ZipFile(source) as original:
        info = original.infolist()
        names = [entry.filename for entry in info]
        if MANIFEST not in names or len(names) != len(set(names)):
            raise ValueError("A canonical manifest and unique entries are required")
        for entry in info:
            name = entry.filename
            upper = name.upper()
            path = PurePosixPath(name)
            if (path.is_absolute() or ".." in path.parts or "\\" in name or not name
                    or name != entry.orig_filename or stat.S_ISLNK(entry.external_attr >> 16)):
                raise ValueError(f"Invalid file member: {name!r}")
            meta_name = upper.removeprefix("META-INF/")
            if upper.startswith("META-INF/") and "/" not in meta_name:
                if meta_name.startswith("SIG-") or meta_name.endswith((".SF", ".RSA", ".DSA", ".EC")):
                    raise ValueError("Signed JARs cannot be canonicalized")
                if upper == MANIFEST and name != MANIFEST:
                    raise ValueError("Ambiguous manifest name")
            if entry.compress_type not in {ZIP_STORED, ZIP_DEFLATED} or entry.flag_bits & 1:
                raise ValueError("Unsupported compression or encrypted entry")
            # Keep the Java-independent archive marker. Unrecognized extra
            # metadata fails rather than being silently changed.
            if entry.extra not in {b"", bytes.fromhex("feca0000")}:
                raise ValueError(f"Unsupported ZIP metadata: {name!r}")

        with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as temporary:
            temp = Path(temporary.name)
        try:
            with ZipFile(temp, "w", compression=ZIP_DEFLATED, compresslevel=6) as result:
                result.comment = original.comment
                for entry in sorted(info, key=lambda e: (e.filename != MANIFEST, e.filename)):
                    member = copy(entry)
                    member.date_time = ZIP_EPOCH
                    with original.open(entry) as before, result.open(member, "w") as after:
                        shutil.copyfileobj(before, after)
            os.replace(temp, destination)
        finally:
            temp.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    canonicalize(args.input, args.output)


if __name__ == "__main__":
    main()
