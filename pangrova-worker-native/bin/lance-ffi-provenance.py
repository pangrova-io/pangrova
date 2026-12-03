#!/usr/bin/env python3
"""Bind a Lance archive to the exact owned Rust, header and protocol inputs."""

import argparse
import hashlib
import json
from pathlib import Path
import sys
import tempfile


def digest(path):
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()


def inputs(root):
    native = root / "pangrova-worker-native"
    crate = native / "lance-ffi"
    files = [crate / name for name in ("Cargo.toml", "Cargo.lock", "build.rs", "rust-toolchain.toml",
                                      ".cargo/config.toml", ".cargo/owned-lance-sdk.toml",
                                      "schema-fence/Cargo.toml")]
    files += [native / "bin/build-lance-ffi.sh", native / "bin/prepare-lance-sdk.sh",
              native / "bin/lance-ffi-provenance.py",
              native / "patches/lance-writer-drain.patch", native / "patches/object-store-s3-delete-version.patch"]
    for directory in (crate / "src", crate / "include", crate / "schema-fence/src",
                      root / "pangrova-protocol/src/main/proto",
                      root / "pangrova-protocol/src/main/proto-imports"):
        if not directory.is_dir():
            raise ValueError(f"Missing Lance build input directory: {directory}")
        files.extend(path for path in directory.rglob("*") if path.is_file())
    return {str(path.relative_to(root)): digest(path) for path in sorted(files)}


def seal(root, archive, header, target, captured):
    before = json.loads(captured.read_text())
    if before != inputs(root):
        raise ValueError("Lance inputs changed during compilation; rebuild before linking")
    expected_header = root / "pangrova-worker-native/lance-ffi/include/lance_c_ffi.h"
    if digest(header) != digest(expected_header):
        raise ValueError("Lance installed header differs from its source")
    receipt = {"version": 1, "target": target, "inputs": before,
               "archive_sha256": digest(archive), "header_sha256": digest(header)}
    path = Path(str(archive) + ".provenance.json")
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n")
    temporary.replace(path)


def verify(root, archive, header, target):
    path = Path(str(archive) + ".provenance.json")
    receipt = json.loads(path.read_text())
    expected = {"version": 1, "target": target, "inputs": inputs(root),
                "archive_sha256": digest(archive), "header_sha256": digest(header)}
    if receipt != expected:
        raise ValueError("Lance archive/header/source provenance differs; rebuild with build-lance-ffi.sh")


def prepare_sdk_lock(root):
    native = root / "pangrova-worker-native"
    published = (native / "lance-ffi/Cargo.lock").read_text()
    package = '[[package]]\nname = "object_store"\nversion = "0.10.2"\n'
    origin = ('source = "registry+https://github.com/rust-lang/crates.io-index"\n'
              'checksum = "e6da452820c715ce78221e8202ccc599b4a52f3e1eb3eedb487b680c81a8e3f3"\n')
    if published.count(package + origin) != 1:
        raise ValueError("Expected the published, pinned object_store 0.10.2 package in Cargo.lock")
    content = published.replace(package + origin, package)
    destination = native / "deps-download/object-store-owned/Cargo.lock"
    if destination.is_file() and destination.read_text() == content:
        return
    with tempfile.NamedTemporaryFile(mode="w", dir=destination.parent, delete=False) as output:
        output.write(content)
    Path(output.name).replace(destination)


def verify_sdk_resolution(root, metadata):
    sdk = root / "pangrova-worker-native/deps-download/lance-sdk-owned"
    for name in ("lance", "lance-encoding", "lance-file", "lance-io"):
        expected = (sdk / f"{name}-0.20.0/Cargo.toml").resolve()
        packages = [package for package in metadata["packages"] if package["name"] == name]
        if len(packages) != 1:
            raise ValueError(f"Expected exactly one resolved {name} crate")
        package = packages[0]
        if (package["source"] is not None or package["version"] != "0.20.0"
                or Path(package["manifest_path"]).resolve() != expected):
            raise ValueError(f"Expected Cargo to resolve {name} to the verified SDK source")

    codecs = [package for package in metadata["packages"]
              if package["name"] == "pangrova-lance-schema-fence"]
    expected_codec = (root / "pangrova-worker-native/lance-ffi/schema-fence/Cargo.toml").resolve()
    if (len(codecs) != 1 or codecs[0]["source"] is not None or codecs[0]["version"] != "0.1.0"
            or Path(codecs[0]["manifest_path"]).resolve() != expected_codec):
        raise ValueError("Expected the exact owned V1 schema fence codec")

    objects = [p for p in metadata["packages"] if p["name"] == "object_store"]
    if len(objects) != 2 or {p["version"] for p in objects} != {"0.10.2", "0.11.2"}:
        raise ValueError("Expected both locked object_store versions")
    for package in objects:
        if package["version"] == "0.10.2":
            expected = sdk.parent / "object-store-owned/object_store-0.10.2/Cargo.toml"
            if package["source"] is not None or Path(package["manifest_path"]).resolve() != expected.resolve():
                raise ValueError("Expected the verified object_store 0.10.2 source")
        elif package["source"] != "registry+https://github.com/rust-lang/crates.io-index":
            raise ValueError("Expected the published object_store 0.11.2 source")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("capture", "seal", "verify", "prepare-sdk-lock", "verify-sdk-resolution"))
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--capture", type=Path)
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--header", type=Path)
    parser.add_argument("--target")
    args = parser.parse_args()
    try:
        if args.mode == "prepare-sdk-lock":
            prepare_sdk_lock(args.root)
        elif args.mode == "capture":
            args.capture.write_text(json.dumps(inputs(args.root), sort_keys=True))
        elif args.mode == "seal":
            seal(args.root, args.archive, args.header, args.target, args.capture)
        elif args.mode == "verify":
            verify(args.root, args.archive, args.header, args.target)
        else:
            verify_sdk_resolution(args.root, json.load(sys.stdin))
    except (OSError, ValueError) as failure:
        parser.exit(1, f"Lance C FFI provenance rejected: {failure}\n")


if __name__ == "__main__":
    main()
