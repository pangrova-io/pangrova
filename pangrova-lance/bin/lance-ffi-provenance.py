#!/usr/bin/env python3
"""Bind the production Lance archive to the exact official SDK, header and protocol inputs."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
import sys


def digest(path):
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()


def inputs(root):
    crate = root / "pangrova-lance"
    files = [crate / name for name in ("Cargo.toml", "Cargo.lock", "build.rs",
                                      "rust-toolchain.toml", ".cargo/config.toml")]
    transport = root / "pangrova-filesystem/pangrova-filesystem-native"
    files += [crate / "bin/build-lance-ffi.sh", crate / "bin/lance-ffi-provenance.py",
              transport / "Cargo.toml", transport / "build.rs"]
    # build.rs uses skip_protoc_run(): prost consumes these bytes, not the
    # .proto sources. Bind both sides before Cargo and at configure/link time.
    files.append(root / ".pangrova/scripts/proto-descriptors/canonical-v2.descriptor")
    for directory in (crate / "src", crate / "include", transport / "src", transport / "include",
                      root / "pangrova-protocol/src/main/proto",
                      root / "pangrova-protocol/src/main/proto-imports"):
        if not directory.is_dir():
            raise ValueError(f"Missing Lance build input directory: {directory}")
        files.extend(path for path in directory.rglob("*") if path.is_file())
    return {str(path.relative_to(root)): digest(path) for path in sorted(files)}


def archive_inspector(crate, require_compiler):
    # A release archive can contain LLVM bitcode. Use the compiler's own reader
    # when installed, including when another LLVM release comes first on PATH.
    rustc = shutil.which("rustc")
    if rustc:
        location = subprocess.run([rustc, "--print", "target-libdir"], cwd=crate,
                                  env={**os.environ, "RUSTUP_AUTO_INSTALL": "0"},
                                  capture_output=True, text=True)
        if location.returncode == 0:
            inspector = Path(location.stdout.strip()).parent / "bin" / "llvm-nm"
            if inspector.is_file():
                return str(inspector)
    if require_compiler:
        raise ValueError("Sealing requires llvm-tools-preview from the pinned Rust toolchain")
    # A packaged archive can also be verified on a machine without Rust.
    return shutil.which("llvm-nm") or "nm"


def filesystem_header_for(root, lance_header):
    """Source builds use the filesystem owner; installed kits carry both headers."""
    source_lance_header = root / "pangrova-lance/include/lance_c_ffi.h"
    if lance_header.resolve() == source_lance_header.resolve():
        return root / "pangrova-filesystem/pangrova-filesystem-native/include/pangrova_fs_ffi.h"
    return lance_header.with_name("pangrova_fs_ffi.h")


def official_abi_surface(header, filesystem_header, archive, crate, *, require_compiler):
    headers = {
        "lance_ffi_": header,
        "pangrova_fs_": filesystem_header,
    }
    declared = set()
    for prefix, source_header in headers.items():
        source = re.sub(r"/\*.*?\*/|//[^\n]*", "", source_header.read_text(), flags=re.S)
        symbols = set(re.findall(r"\b(" + prefix + r"[a-z0-9_]+)\s*\(", source))
        if not symbols:
            raise ValueError(f"Canonical header exposes no C ABI: {source_header}")
        declared.update(symbols)
    defined = set()
    pattern = re.compile(r"^\s*[0-9a-fA-F]+\s+[A-Za-z]\s+_?((?:lance_ffi_|pangrova_fs_)[a-z0-9_]+)$")
    inspector = archive_inspector(crate, require_compiler)
    with subprocess.Popen([inspector, "-g", "--defined-only", str(archive)],
                          stdout=subprocess.PIPE, text=True) as process:
        for line in process.stdout:
            match = pattern.fullmatch(line.rstrip())
            if match is None:
                continue
            name = match.group(1)
            if name in defined:
                raise ValueError(f"Duplicate official Lance C symbol: {name}")
            defined.add(name)
        if process.wait() != 0:
            raise ValueError(f"Symbol inspection of {archive} failed with exit {process.returncode}: {inspector}")
    if not defined:
        raise ValueError(f"Cannot inspect actual official Lance archive: {archive}")
    if defined - declared:
        raise ValueError(f"Unexpected official Lance C symbols: {sorted(defined - declared)}")
    if declared - defined:
        raise ValueError(f"Official Lance C ABI is incomplete: {sorted(declared - defined)}")
    return {"declared": sorted(declared), "defined": sorted(defined)}


def validated_link_flags(flags, target):
    if target != "x86_64-unknown-linux-gnu" or not isinstance(flags, list) or not flags \
            or len(flags) > 64 or not all(isinstance(x, str)
                                         and re.fullmatch(r"-l[A-Za-z0-9_+.\-]{1,64}", x) for x in flags):
        raise ValueError("Malformed or unsupported production Native link flags")
    return flags


def read_compiler_link_note(log, target):
    lines = [line.removeprefix("note: native-static-libs: ").split()
             for line in log.read_text().splitlines()
             if line.startswith("note: native-static-libs: ")]
    if len(lines) != 1:
        raise ValueError("Expected one pinned release compiler Native static-link note")
    return validated_link_flags(lines[0], target)


def seal(root, archive, header, target, captured, link_log=None):
    before = json.loads(captured.read_text())
    if before != inputs(root):
        raise ValueError("Lance inputs changed during compilation; rebuild before linking")
    expected_header = root / "pangrova-lance/include/lance_c_ffi.h"
    filesystem_header = filesystem_header_for(root, header)
    expected_filesystem_header = filesystem_header_for(root, expected_header)
    if digest(filesystem_header) != digest(expected_filesystem_header):
        raise ValueError("Native filesystem installed header differs from its source")
    if digest(header) != digest(expected_header):
        raise ValueError("Lance installed header differs from its source")
    official_abi_surface(header, filesystem_header, archive, root / "pangrova-lance", require_compiler=True)
    receipt = {"version": 1, "target": target, "inputs": before,
               "archive_sha256": digest(archive), "header_sha256": digest(header),
               "filesystem_header_sha256": digest(filesystem_header)}
    if link_log is not None:
        receipt["native_link_flags"] = read_compiler_link_note(link_log, target)
    path = Path(str(archive) + ".provenance.json")
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n")
    temporary.replace(path)


def verify(root, archive, header, target, *, show_link_flags=False):
    filesystem_header = filesystem_header_for(root, header)
    path = Path(str(archive) + ".provenance.json")
    receipt = json.loads(path.read_text())
    expected = {"version": 1, "target": target, "inputs": inputs(root),
                "archive_sha256": digest(archive), "header_sha256": digest(header),
               "filesystem_header_sha256": digest(filesystem_header)}
    if "native_link_flags" in receipt:
        expected["native_link_flags"] = validated_link_flags(receipt["native_link_flags"], target)
    if receipt != expected:
        raise ValueError("Lance archive/header/source provenance differs; rebuild with build-lance-ffi.sh")
    official_abi_surface(header, filesystem_header, archive, root / "pangrova-lance", require_compiler=False)
    if show_link_flags:
        if "native_link_flags" not in expected:
            raise ValueError("Sealed release archive has no native-link receipt")
        print(" ".join(expected["native_link_flags"]))



def verify_official_resolution(root, metadata):
    """Validate the actual selected official SDK graph, not all optional lock entries."""
    manifest = (root / "pangrova-lance/Cargo.toml").resolve()
    declared = manifest.read_text()

    def declared_version(name):
        match = re.search(r'(?m)^' + re.escape(name) + r'\s*=\s*\{[^}]*version\s*=\s*"([^"]+)"', declared)
        if match is None:
            match = re.search(r'(?m)^' + re.escape(name) + r'\s*=\s*"([^"]+)"', declared)
        if match is None:
            raise ValueError(f"Missing declared dependency version: {name}")
        return match.group(1).removeprefix("=")

    expected_lance = declared_version("lance-table")
    expected_arrow_major = declared_version("arrow-schema").split(".")[0]
    expected_object_store = declared_version("object_store")
    expected_flatbuffers = declared_version("flatbuffers")
    packages = {entry["id"]: entry for entry in metadata["packages"]}
    resolution = metadata["resolve"]
    selected_root = resolution["root"]
    if Path(packages[selected_root]["manifest_path"]).resolve() != manifest:
        raise ValueError("Expected the selected official Lance manifest")
    nodes = {entry["id"]: entry for entry in resolution["nodes"]}

    def compiled_dependencies(node):
        return {dep["pkg"] for dep in node["deps"]
                if any(kind["kind"] != "dev" for kind in dep["dep_kinds"])}

    pending = [selected_root]
    selected = set()
    while pending:
        node = pending.pop()
        if node not in selected:
            selected.add(node)
            pending.extend(compiled_dependencies(nodes[node]) - selected)
    selected_packages = [packages[identifier] for identifier in selected]
    root_dependencies = [packages[identifier] for identifier in compiled_dependencies(nodes[selected_root])]
    if {(entry["name"], entry["version"]) for entry in root_dependencies
            if entry["name"] == "object_store"} != {("object_store", expected_object_store)}:
        raise ValueError("Expected the pinned official Object Store at the SDK adapter")

    transport = [entry for entry in root_dependencies if entry["name"] == "pangrova-native-filesystem"]
    transport_manifest = (root / "pangrova-filesystem/pangrova-filesystem-native/Cargo.toml").resolve()
    if len(transport) != 1 or transport[0]["source"] is not None or \
            Path(transport[0]["manifest_path"]).resolve() != transport_manifest:
        raise ValueError("Expected the local format-neutral Native filesystem transport")
    transport_id = transport[0]["id"]
    transport_dependencies = [packages[identifier] for identifier in compiled_dependencies(nodes[transport_id])]
    if {(entry["name"], entry["version"]) for entry in transport_dependencies
            if entry["name"] == "object_store"} != {("object_store", expected_object_store)}:
        raise ValueError("Expected the same pinned official Object Store at the filesystem transport")

    # The transport is lower-level than table formats. Its selected closure
    # must not introduce a second SDK or Arrow representation.
    pending = [transport_id]
    transport_selected = set()
    while pending:
        node = pending.pop()
        if node not in transport_selected:
            transport_selected.add(node)
            pending.extend(compiled_dependencies(nodes[node]) - transport_selected)
    for identifier in transport_selected:
        name = packages[identifier]["name"]
        if name in ("lance", "arrow") or name.startswith(("lance-", "arrow-")):
            raise ValueError(f"Native filesystem transport depends on format code: {name}")

    registry = "registry+https://github.com/rust-lang/crates.io-index"
    versions = {}
    for entry in selected_packages:
        if entry["id"] == selected_root:
            # The production crate itself is a workspace package, not a
            # published SDK dependency.
            continue
        name, version = entry["name"], entry["version"]
        if not (name == "lance" or name.startswith("lance-") or name == "arrow"
                or name.startswith("arrow-") or name in {"flatbuffers", "object_store"}):
            continue
        if entry["source"] != registry:
            raise ValueError(f"Expected a published official dependency: {name} {version}")
        versions.setdefault(name, set()).add(version)

    for name, values in versions.items():
        if (name == "lance" or name.startswith("lance-")) and name != "lance-namespace-reqwest-client":
            if values != {expected_lance}:
                raise ValueError(f"Mixed Lance SDK cohort for {name}: {sorted(values)}")
        if name == "arrow" or name.startswith("arrow-"):
            if len(values) != 1 or any(value.split(".")[0] != expected_arrow_major for value in values):
                raise ValueError(f"Mixed Arrow runtime cohort for {name}: {sorted(values)}")
    if versions.get("flatbuffers") != {expected_flatbuffers} or "arrow-schema" not in versions \
            or "lance-table" not in versions:
        raise ValueError("Expected current schema, table and FlatBuffers in the selected SDK")
    if any(entry["name"] == "pangrova-lance-schema-fence" for entry in selected_packages):
        raise ValueError("The modern runtime must not link the independent original schema oracle")
    print(f"Official SDK graph verified: Lance {expected_lance}, Arrow {expected_arrow_major}, "
          f"FlatBuffers {expected_flatbuffers}; direct Object Store {expected_object_store}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["capture", "seal", "verify", "read-link-flags", "verify-official-resolution"])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--capture", type=Path)
    parser.add_argument("--link-log", type=Path)
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--header", type=Path)
    parser.add_argument("--target")
    args = parser.parse_args()
    try:
        if args.mode == "capture":
            args.capture.write_text(json.dumps(inputs(args.root), sort_keys=True))
        elif args.mode == "seal":
            seal(args.root, args.archive, args.header, args.target, args.capture, args.link_log)
        elif args.mode in ("verify", "read-link-flags"):
            verify(args.root, args.archive, args.header, args.target,
                   show_link_flags=args.mode == "read-link-flags")
        else:
            verify_official_resolution(args.root, json.load(sys.stdin))
    except (OSError, ValueError) as failure:
        parser.exit(1, f"Lance C FFI provenance rejected: {failure}\n")


if __name__ == "__main__":
    main()
