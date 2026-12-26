#!/usr/bin/env python3
"""Shared build, verification and signing logic for a MetaServer release.

The release artifact is a deterministic tar.gz with the exact-SHA compiled
`meta-server` executable, configuration schema/examples, licenses and host
deployment templates. It carries `release-provenance.json` and a SHA-256 manifest;
operators sign the archive with an offline Ed25519 key through `ssh-keygen` and
verify the detached signature against an independently provisioned allowed-signers
file. No private key or secret is read from, written to, or committed to the
repository by the packaging path.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
from typing import BinaryIO
import zlib

ARTIFACT = "pangrova-meta"
SIGNATURE_NAMESPACE = "pangrova-meta-release"
PROVENANCE_NAME = "release-provenance.json"
MANIFEST_NAME = "SHA256SUMS"
ARCHIVE_FORMAT = 1

TARGETS = {
    "x86_64-unknown-linux-gnu": ("linux", "x86_64", 62),
    "aarch64-unknown-linux-gnu": ("linux", "aarch64", 183),
    "x86_64-apple-darwin": ("osx", "x86_64", 0x01000007),
    "aarch64-apple-darwin": ("osx", "aarch64", 0x0100000C),
}

ARTIFACT_SOURCES = (
    ("README.md", "pangrova-metastore/pangrova-metastore-server/README.md", 0o644),
    ("LICENSE", "LICENSE", 0o644),
    ("NOTICE", "NOTICE", 0o644),
    ("config/operator-config.schema.json", "pangrova-metastore/pangrova-metastore-server/config/operator-config.schema.json", 0o644),
    ("config/operator-config.example.json", "pangrova-metastore/pangrova-metastore-server/config/operator-config.example.json", 0o644),
    ("config/operator-config.remote.example.json", "pangrova-metastore/pangrova-metastore-server/config/operator-config.remote.example.json", 0o644),
    ("config/README.md", "pangrova-metastore/pangrova-metastore-server/config/README.md", 0o644),
    ("deploy/systemd/pangrova-meta@.service", "deploy/bare-metal/pangrova-meta/pangrova-meta@.service", 0o644),
    ("deploy/systemd/meta-server.env.example", "deploy/bare-metal/pangrova-meta/meta-server.env.example", 0o644),
    ("deploy/systemd/probe-ready.env.example", "deploy/bare-metal/pangrova-meta/probe-ready.env.example", 0o644),
    ("deploy/systemd/probe-ready.sh", "deploy/bare-metal/pangrova-meta/probe-ready.sh", 0o755),
    ("deploy/systemd/pangrova-meta.sysusers", "deploy/bare-metal/pangrova-meta/pangrova-meta.sysusers", 0o644),
    ("deploy/systemd/pangrova-meta.tmpfiles", "deploy/bare-metal/pangrova-meta/pangrova-meta.tmpfiles", 0o644),
)

REQUIRED_ARTIFACT_FILES = {
    "bin/meta-server",
    *(name for name, _, _ in ARTIFACT_SOURCES),
    PROVENANCE_NAME,
    MANIFEST_NAME,
}

EXECUTABLE_ARTIFACT_FILES = {"bin/meta-server", "deploy/systemd/probe-ready.sh"}

LEGACY_KEY_TOKENS = (
    "postgres",
    "postgresql",
    "zookeeper",
    "etcd",
    "jdbc",
    "recovery_daemon",
    "recoverydaemon",
    "recovery-daemon",
    "java_recovery",
    "legacy_pg",
    "legacy_zookeeper",
    "fallback_backend",
    "dual_authority",
    "database_url",
    "metadata_db",
    "metadata_database",
    "datasource",
    "sqlite",
)
LEGACY_EXACT_KEYS = {"zk", "database", "h2", "pg"}
LEGACY_VALUE_SCHEMES = (
    "postgres://",
    "postgresql://",
    "jdbc:",
    "zookeeper://",
    "zk://",
    "etcd://",
    "mysql://",
    "sqlite:",
)

DEFAULT_META_BIN = "/usr/local/bin/meta-server"


class ReleaseError(ValueError):
    """A release identity, integrity or verification failure."""


def fail(message: str) -> None:
    raise ReleaseError(message)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def toolchain_channel(project: Path) -> str:
    path = project / "pangrova-metastore/pangrova-metastore-server/rust-toolchain.toml"
    if not path.is_file():
        fail(f"Missing pinned Rust toolchain file: {path}")
    match = re.search(r'(?m)^\s*channel\s*=\s*"([^"]+)"\s*$', path.read_text())
    if not match or not re.fullmatch(r"[0-9][A-Za-z0-9._-]*", match.group(1)):
        fail("Invalid pinned Rust toolchain channel")
    return match.group(1)


def cargo_package_version(project: Path) -> str:
    root = (project / "pangrova-metastore/pangrova-metastore-server/Cargo.toml").read_text()
    workspace = re.search(r"(?ms)^\[workspace\.package\]\s*(.*?)(?=^\[|\Z)", root)
    if not workspace:
        fail("Missing [workspace.package] in MetaServer Cargo.toml")
    version = re.search(r'(?m)^\s*version\s*=\s*"([^"]+)"\s*$', workspace.group(1))
    server = (project / "pangrova-metastore/pangrova-metastore-server/crates/meta-server/Cargo.toml").read_text()
    if not version or not re.search(r"(?m)^\s*version\.workspace\s*=\s*true\s*$", server):
        fail("meta-server must inherit the exact workspace package version")
    value = version.group(1)
    if not re.fullmatch(r"[0-9][A-Za-z0-9._-]*", value):
        fail("Invalid MetaServer package version")
    return value


def source_identity(project: Path, expected_source: str) -> tuple[str, int]:
    if not re.fullmatch(r"[0-9a-f]{40}", expected_source):
        fail("Expected a full 40-character lowercase source commit")
    actual = subprocess.check_output(
        ["git", "-C", str(project), "rev-parse", "HEAD"], text=True
    ).strip()
    if actual != expected_source:
        fail(f"Source checkout {actual} differs from release revision {expected_source}")
    status = subprocess.check_output(
        ["git", "-C", str(project), "status", "--porcelain"], text=True
    )
    if status.strip():
        tracked = [line for line in status.splitlines() if not line.startswith("?? ")]
        if tracked:
            fail("Tracked source changes would invalidate the exact-SHA release artifact")
        fail("Untracked source files would invalidate the exact-SHA release artifact")
    tree = subprocess.check_output(
        ["git", "-C", str(project), "rev-parse", f"{expected_source}^{{tree}}"], text=True
    ).strip()
    epoch = int(subprocess.check_output(
        ["git", "-C", str(project), "show", "-s", "--format=%ct", expected_source], text=True
    ).strip())
    return tree, epoch


def tracked_file(project: Path, relative: str) -> Path:
    path = project / relative
    if not path.is_file() or path.is_symlink():
        fail(f"Missing or non-regular release source file: {relative}")
    result = subprocess.run(
        ["git", "-C", str(project), "ls-files", "--error-unmatch", "--", relative],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    if result.returncode != 0:
        fail(f"Release source file is not tracked at the exact source commit: {relative}")
    return path


def host_target() -> str:
    system = platform.system().lower()
    machine = platform.machine().lower()
    mapping = {
        ("linux", "x86_64"): "x86_64-unknown-linux-gnu",
        ("linux", "amd64"): "x86_64-unknown-linux-gnu",
        ("linux", "aarch64"): "aarch64-unknown-linux-gnu",
        ("linux", "arm64"): "aarch64-unknown-linux-gnu",
        ("darwin", "x86_64"): "x86_64-apple-darwin",
        ("darwin", "arm64"): "aarch64-apple-darwin",
        ("darwin", "aarch64"): "aarch64-apple-darwin",
    }
    target = mapping.get((system, machine))
    if not target:
        fail(f"Unsupported host target for MetaServer packaging: {system}/{machine}")
    return target


def validate_tag(tag: str | None, package_version: str, candidate: bool) -> tuple[str, str, str]:
    if tag is None:
        # Untagged packaging is always an explicit candidate, never a publish.
        return package_version, "", "candidate"
    if not re.fullmatch(r"v[0-9][A-Za-z0-9._-]*", tag):
        fail("Release tag must be a single v-prefixed version")
    release_version = tag[1:]
    if not candidate and (release_version != package_version or package_version.upper().endswith("-SNAPSHOT")):
        fail("Publishing requires a tag exactly matching the non-SNAPSHOT MetaServer package version")
    return release_version, tag, ("candidate" if candidate else "publish")


ELF_PROGRAM = struct.Struct("<IIQQQQQQ")
ELF_DYNAMIC = struct.Struct("<qQ")
ELF_TABLE_LIMIT = 64 * 1024
ET_EXEC, ET_DYN = 2, 3
PT_LOAD, PT_DYNAMIC = 1, 2
PF_X = 1
DT_NULL, DT_FLAGS_1, DF_1_PIE = 0, 0x6FFFFFFB, 0x08000000


def _elf_table(source: BinaryIO, size: int, offset: int, length: int, record: struct.Struct) -> bytes:
    if (offset < 64 or not 0 < length <= ELF_TABLE_LIMIT
            or length % record.size or offset + length > size):
        fail("Invalid ELF table bounds")
    source.seek(offset)
    data = source.read(length)
    if len(data) != length:
        fail("Truncated ELF table")
    return data


def _check_linux_executable(source: BinaryIO, head: bytes, target: str, machine: int) -> None:
    if len(head) != 64 or head[:7] != b"\x7fELF\x02\x01\x01":
        fail(f"{target} requires a 64-bit little-endian ELF executable")
    kind, actual_machine, version, entry, phoff = struct.unpack_from("<HHIQQ", head, 16)
    ehsize, phentsize, phnum = struct.unpack_from("<HHH", head, 52)
    if kind not in (ET_EXEC, ET_DYN) or actual_machine != machine:
        fail(f"ELF executable type or architecture mismatch for {target}")
    if version != 1 or ehsize != 64 or phentsize != ELF_PROGRAM.size:
        fail("Invalid ELF header version or entry size")
    size = os.fstat(source.fileno()).st_size
    table = _elf_table(source, size, phoff, phnum * phentsize, ELF_PROGRAM)
    loads = []
    dynamic = None
    for segment, flags, offset, address, _, filesz, memsz, align in ELF_PROGRAM.iter_unpack(table):
        if segment not in (PT_LOAD, PT_DYNAMIC):
            continue
        if filesz > memsz or offset + filesz > size or address + memsz > 1 << 64:
            fail("Invalid ELF segment bounds")
        if align > 1 and (align & (align - 1) or offset % align != address % align):
            fail("Invalid ELF segment alignment")
        if segment == PT_LOAD:
            loads.append((offset, address, filesz, flags))
        elif dynamic is not None:
            fail("Multiple ELF dynamic segments")
        else:
            dynamic = offset, address, filesz
    if not entry or not any(flags & PF_X and addr <= entry < addr + length for _, addr, length, flags in loads):
        fail("ELF entry point is outside file-backed executable code")
    if kind == ET_EXEC:
        return

    # Linux PIE and shared libraries both use ET_DYN. An entry point alone
    # cannot distinguish them. Read the mapped dynamic table, even for a
    # stripped executable or a static PIE with no interpreter.
    if dynamic is None:
        fail("Missing ELF PIE dynamic segment")
    offset, address, filesz = dynamic
    if not any(start <= offset and offset + filesz <= start + length and address - addr == offset - start
               for start, addr, length, _ in loads):
        fail("Unmapped ELF dynamic segment")
    table = _elf_table(source, size, offset, filesz, ELF_DYNAMIC)
    flags_1 = None
    for tag, value in ELF_DYNAMIC.iter_unpack(table):
        if tag == DT_NULL:
            break
        if tag == DT_FLAGS_1:
            if flags_1 is not None:
                fail("Duplicate ELF DT_FLAGS_1")
            flags_1 = value
    else:
        fail("Unterminated ELF dynamic segment")
    if flags_1 is None or not flags_1 & DF_1_PIE:
        fail("ELF ET_DYN requires a position-independent executable (DF_1_PIE)")


def check_binary_format(path: Path, target: str, executable_required: bool = True) -> None:
    if not path.is_file() or path.is_symlink():
        fail(f"Missing or non-regular meta-server executable: {path}")
    if executable_required and not (path.stat().st_mode & 0o111):
        fail("meta-server executable is not marked executable")
    if path.stat().st_size == 0:
        fail("meta-server executable is empty")
    system, _, machine = TARGETS[target]
    with path.open("rb") as source:
        head = source.read(64)
        if system == "linux":
            _check_linux_executable(source, head, target, machine)
            return
        if len(head) < 32 or head[:4] != b"\xcf\xfa\xed\xfe":
            fail(f"{target} requires a thin 64-bit Mach-O executable")
        actual_machine, _, file_type = struct.unpack_from("<III", head, 4)
        if file_type != 2 or actual_machine != machine:
            fail(f"Mach-O executable type or architecture mismatch for {target}")


def binary_version(path: Path) -> str:
    try:
        result = subprocess.run([str(path), "--version"], capture_output=True, text=True, timeout=30)
    except OSError as error:
        fail(f"Unable to execute packaged meta-server --version: {error}")
    except subprocess.TimeoutExpired:
        fail("Packaged meta-server --version timed out")
    if result.returncode != 0:
        fail(f"Packaged meta-server --version failed: {result.stderr.strip()}")
    text = result.stdout.strip()
    if "\n" in text or not re.fullmatch(r"meta-server [0-9][A-Za-z0-9._-]*", text):
        fail(f"Unexpected packaged meta-server version output: {text!r}")
    return text


def check_binary_identity(path: Path, target: str, expected_version: str) -> str:
    check_binary_format(path, target)
    actual = binary_version(path)
    if actual != expected_version:
        fail(f"Packaged executable identity {actual!r} differs from expected {expected_version!r}")
    return actual


def legacy_violation(value, path="$") -> str | None:
    if isinstance(value, dict):
        for key, child in value.items():
            if not isinstance(key, str):
                return f"{path}: non-string configuration key"
            normalized = key.lower().replace("-", "_")
            if normalized in LEGACY_EXACT_KEYS or any(token in normalized for token in LEGACY_KEY_TOKENS):
                return f"{path}.{key}: legacy database/coordination/recovery-daemon configuration is forbidden"
            violation = legacy_violation(child, f"{path}.{key}")
            if violation:
                return violation
    elif isinstance(value, list):
        for index, child in enumerate(value):
            violation = legacy_violation(child, f"{path}[{index}]")
            if violation:
                return violation
    elif isinstance(value, str):
        lowered = value.lower()
        for scheme in LEGACY_VALUE_SCHEMES:
            if scheme in lowered:
                return f"{path}: legacy service URI {scheme!r} is forbidden"
    return None


def resolve_ref(root: dict, ref: str) -> dict:
    if not ref.startswith("#/"):
        fail(f"Unsupported non-local JSON schema reference: {ref}")
    node = root
    for part in ref[2:].split("/"):
        part = part.replace("~1", "/").replace("~0", "~")
        if not isinstance(node, dict) or part not in node:
            fail(f"Unresolvable JSON schema reference: {ref}")
        node = node[part]
    if not isinstance(node, dict):
        fail(f"JSON schema reference is not an object: {ref}")
    return node


def _type_matches(instance, expected: str) -> bool:
    if expected == "object":
        return isinstance(instance, dict)
    if expected == "array":
        return isinstance(instance, list)
    if expected == "string":
        return isinstance(instance, str)
    if expected == "integer":
        return isinstance(instance, int) and not isinstance(instance, bool)
    if expected == "number":
        return isinstance(instance, (int, float)) and not isinstance(instance, bool)
    if expected == "boolean":
        return isinstance(instance, bool)
    if expected == "null":
        return instance is None
    fail(f"Unsupported JSON schema type: {expected}")


def validate_json_schema(instance, schema: dict, root: dict | None = None, path: str = "$") -> list[str]:
    """Validate the draft-07 subset used by the operator configuration schema."""
    if root is None:
        root = schema
    errors: list[str] = []
    if "$ref" in schema:
        return validate_json_schema(instance, resolve_ref(root, schema["$ref"]), root, path)
    if "type" in schema:
        types = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
        if not any(_type_matches(instance, item) for item in types):
            return [f"{path}: expected {' or '.join(types)}"]
    if "const" in schema and instance != schema["const"]:
        errors.append(f"{path}: must equal {schema['const']!r}")
    if "enum" in schema and instance not in schema["enum"]:
        errors.append(f"{path}: must be one of {schema['enum']!r}")
    if isinstance(instance, str):
        if "minLength" in schema and len(instance) < schema["minLength"]:
            errors.append(f"{path}: shorter than {schema['minLength']} characters")
        if "maxLength" in schema and len(instance) > schema["maxLength"]:
            errors.append(f"{path}: longer than {schema['maxLength']} characters")
        if "pattern" in schema and not re.search(schema["pattern"], instance):
            errors.append(f"{path}: does not match {schema['pattern']}")
    if isinstance(instance, (int, float)) and not isinstance(instance, bool):
        if "minimum" in schema and instance < schema["minimum"]:
            errors.append(f"{path}: below minimum {schema['minimum']}")
        if "maximum" in schema and instance > schema["maximum"]:
            errors.append(f"{path}: above maximum {schema['maximum']}")
    if isinstance(instance, list):
        if "minItems" in schema and len(instance) < schema["minItems"]:
            errors.append(f"{path}: fewer than {schema['minItems']} items")
        if "maxItems" in schema and len(instance) > schema["maxItems"]:
            errors.append(f"{path}: more than {schema['maxItems']} items")
        if schema.get("uniqueItems"):
            encoded = [json.dumps(item, sort_keys=True) for item in instance]
            if len(set(encoded)) != len(encoded):
                errors.append(f"{path}: items must be unique")
        item_schema = schema.get("items")
        if isinstance(item_schema, dict):
            for index, child in enumerate(instance):
                errors.extend(validate_json_schema(child, item_schema, root, f"{path}[{index}]"))
    if isinstance(instance, dict):
        for required in schema.get("required", []):
            if required not in instance:
                errors.append(f"{path}: missing required property {required!r}")
        properties = schema.get("properties", {})
        additional = schema.get("additionalProperties", True)
        for key, child in instance.items():
            if key in properties:
                errors.extend(validate_json_schema(child, properties[key], root, f"{path}.{key}"))
            elif additional is False:
                errors.append(f"{path}.{key}: unknown property")
            elif isinstance(additional, dict):
                errors.extend(validate_json_schema(child, additional, root, f"{path}.{key}"))
    for keyword in ("allOf",):
        for child_schema in schema.get(keyword, []):
            errors.extend(validate_json_schema(instance, child_schema, root, path))
    if "anyOf" in schema:
        if not any(not validate_json_schema(instance, candidate, root, path) for candidate in schema["anyOf"]):
            errors.append(f"{path}: does not match any allowed schema")
    if "oneOf" in schema:
        matches = [candidate for candidate in schema["oneOf"]
                   if not validate_json_schema(instance, candidate, root, path)]
        if len(matches) != 1:
            errors.append(f"{path}: must match exactly one allowed schema (matched {len(matches)})")
    if "not" in schema and not validate_json_schema(instance, schema["not"], root, path):
        errors.append(f"{path}: matches forbidden schema")
    return errors


def load_schema(path: Path) -> dict:
    if not path.is_file() or path.is_symlink():
        fail(f"Missing operator configuration schema: {path}")
    schema = load_json(path, "operator configuration schema")
    if schema.get("type") != "object":
        fail("Operator configuration schema must describe a JSON object")
    if schema.get("additionalProperties") is not False:
        fail("Operator configuration schema must reject unknown properties")
    return schema


def load_json(path: Path, label: str):
    if not path.is_file() or path.is_symlink():
        fail(f"Missing {label}: {path}")
    try:
        return json.loads(path.read_text())
    except (json.JSONDecodeError, UnicodeDecodeError, OSError) as error:
        fail(f"Invalid {label} JSON: {error}")


def load_json_object(path: Path, label: str) -> dict:
    payload = load_json(path, label)
    if not isinstance(payload, dict):
        fail(f"{label} must be a JSON object")
    return payload


def validate_operator_config(schema_path: Path, config: dict) -> None:
    schema = load_schema(schema_path)
    violation = legacy_violation(config)
    if violation:
        fail(violation)
    errors = validate_json_schema(config, schema)
    if errors:
        fail("Operator configuration schema violations: " + "; ".join(errors[:8]))


def files_manifest(directory: Path) -> str:
    lines = []
    for path in sorted(directory.rglob("*")):
        if path.is_symlink():
            fail(f"Symbolic link is invalid in release directory: {path}")
        relative = path.relative_to(directory).as_posix()
        if "\n" in relative or "\r" in relative:
            fail(f"Invalid newline in release path: {relative!r}")
        if path.is_dir():
            continue
        if not path.is_file():
            fail(f"Non-regular release file: {relative}")
        if relative != MANIFEST_NAME:
            lines.append(f"{sha256(path)}  {relative}\n")
    return "".join(lines)


def create_archive(directory: Path, archive: Path, epoch: int) -> None:
    """Create a deterministic tar.gz (sorted entries, fixed ownership/modes/mtimes)."""
    root = directory.name
    entries: list[tuple[str, Path | None]] = [(root, None)]
    for path in sorted(directory.rglob("*"), key=lambda item: item.relative_to(directory).as_posix()):
        relative = path.relative_to(directory).as_posix()
        arcname = f"{root}/{relative}"
        if path.is_symlink():
            fail(f"Symbolic link is invalid in release directory: {relative}")
        entries.append((arcname, path))

    def normalize(info: tarfile.TarInfo, relative: str, directory: bool = False) -> tarfile.TarInfo:
        info.uid = info.gid = 0
        info.uname = info.gname = ""
        info.mtime = epoch
        if directory:
            info.mode = 0o755
        else:
            info.mode = 0o755 if relative in EXECUTABLE_ARTIFACT_FILES else 0o644
        return info

    with archive.open("xb") as output, gzip.GzipFile(
        filename="", mode="wb", fileobj=output, mtime=epoch, compresslevel=9
    ) as compressed, tarfile.open(fileobj=compressed, mode="w|") as tar:
        for arcname, path in entries:
            relative = arcname[len(root) + 1:] if arcname != root else ""
            if path is None:
                info = normalize(tarfile.TarInfo(arcname), "", directory=True)
                info.type = tarfile.DIRTYPE
                tar.addfile(info)
                continue
            if path.is_dir():
                info = normalize(tarfile.TarInfo(arcname), relative, directory=True)
                info.type = tarfile.DIRTYPE
                tar.addfile(info)
            elif path.is_file():
                info = normalize(tarfile.TarInfo(arcname), relative)
                info.type = tarfile.REGTYPE
                info.size = path.stat().st_size
                with path.open("rb") as source:
                    tar.addfile(info, source)
            else:
                fail(f"Unsupported release directory entry: {arcname}")


def default_binary_path(project: Path, target: str) -> Path:
    workspace = project / "pangrova-metastore/pangrova-metastore-server"
    return workspace / "target" / target / "release" / "meta-server"


def build_release_binary(project: Path, target: str, cargo: str = "cargo") -> Path:
    workspace = project / "pangrova-metastore/pangrova-metastore-server"
    command = [
        cargo, "build", "--release", "--locked", "--manifest-path", str(workspace / "Cargo.toml"),
        "-p", "meta-server", "--bin", "meta-server", "--target", target,
    ]
    result = subprocess.run(command, cwd=project)
    if result.returncode != 0:
        fail(f"cargo build failed with exit code {result.returncode}")
    binary = default_binary_path(project, target)
    if not binary.is_file():
        fail(f"Cargo release binary missing after build: {binary}")
    return binary


def assemble(
    project: Path,
    source: str,
    output: Path,
    binary: Path | None = None,
    target: str | None = None,
    tag: str | None = None,
    candidate: bool = False,
    cargo: str = "cargo",
) -> dict:
    project = project.resolve()
    tree, epoch = source_identity(project, source)
    package_version = cargo_package_version(project)
    release_version, release_tag, release_mode = validate_tag(tag, package_version, candidate)
    target = target or host_target()
    if target not in TARGETS:
        fail(f"Unsupported MetaServer target: {target}")
    if binary is None:
        binary_path = build_release_binary(project, target, cargo)
    else:
        binary_path = Path(binary).resolve()
    expected_version = f"meta-server {package_version}"
    identity = check_binary_identity(binary_path, target, expected_version)
    schema_source = tracked_file(project, "pangrova-metastore/pangrova-metastore-server/config/operator-config.schema.json")
    schema = load_schema(schema_source)
    examples = {}
    for relative in (
        "pangrova-metastore/pangrova-metastore-server/config/operator-config.example.json",
        "pangrova-metastore/pangrova-metastore-server/config/operator-config.remote.example.json",
    ):
        payload = load_json_object(tracked_file(project, relative), f"config example {relative}")
        violation = legacy_violation(payload)
        if violation:
            fail(f"{relative}: {violation}")
        errors = validate_json_schema(payload, schema)
        if errors:
            fail(f"{relative}: " + "; ".join(errors[:8]))
        examples[relative.rsplit("/", 1)[-1]] = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    if output.exists() and any(output.iterdir()):
        fail(f"Release output directory must be empty: {output}")
    output.mkdir(parents=True, exist_ok=True)
    root_name = f"{ARTIFACT}-{release_version}-{target}"
    binary_sha = sha256(binary_path)
    provenance = {
        "format": ARCHIVE_FORMAT,
        "artifact": ARTIFACT,
        "sourceCommit": source,
        "sourceTree": tree,
        "releaseTag": release_tag,
        "releaseMode": release_mode,
        "releaseVersion": release_version,
        "cargoPackageVersion": package_version,
        "rustToolchainChannel": toolchain_channel(project),
        "target": target,
        "binary": {
            "path": "bin/meta-server",
            "sha256": binary_sha,
            "size": binary_path.stat().st_size,
            "version": identity,
        },
        "configSchema": {
            "path": "config/operator-config.schema.json",
            "sha256": sha256(schema_source),
        },
        "configExamples": dict(sorted(examples.items())),
    }
    with tempfile.TemporaryDirectory(prefix="pangrova-meta-release-stage-") as work:
        distribution = Path(work) / root_name
        distribution.mkdir()
        (distribution / "bin").mkdir(mode=0o755)
        shutil.copyfile(binary_path, distribution / "bin/meta-server")
        os.chmod(distribution / "bin/meta-server", 0o755)
        for artifact_path, source_path, mode in ARTIFACT_SOURCES:
            destination = distribution / artifact_path
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(tracked_file(project, source_path), destination)
            if mode == 0o755:
                os.chmod(destination, 0o755)
        (distribution / PROVENANCE_NAME).write_text(json.dumps(provenance, sort_keys=True, indent=2) + "\n")
        (distribution / MANIFEST_NAME).write_text(files_manifest(distribution))
        archive = output / f"{root_name}.tar.gz"
        create_archive(distribution, archive, epoch)
        verify_release(
            archive, expected_source=source, expected_target=target,
            expected_tag=release_tag or None, require_signature=False,
        )
    descriptor = output / f"{root_name}.json"
    descriptor.write_text(json.dumps(provenance, sort_keys=True, indent=2) + "\n")
    archive_sha = sha256(archive)
    (output / MANIFEST_NAME).write_text(
        f"{archive_sha}  {archive.name}\n{sha256(descriptor)}  {descriptor.name}\n"
    )
    return {
        "archive": str(archive),
        "archiveSha256": archive_sha,
        "descriptor": str(descriptor),
        "root": root_name,
        "provenance": provenance,
    }


def allowed_signer_public_key(allowed_signers: Path, identity: str) -> str:
    if not allowed_signers.is_file() or allowed_signers.is_symlink():
        fail(f"Missing allowed-signers file: {allowed_signers}")
    matches = []
    for line in allowed_signers.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        fields = stripped.split()
        if len(fields) < 3:
            fail("Malformed allowed-signers entry")
        if fields[0] == identity:
            if fields[1] != "ssh-ed25519":
                fail("Release signer must use an ssh-ed25519 key")
            matches.append(stripped)
    if len(matches) != 1:
        fail(f"Expected exactly one allowed-signers entry for identity {identity!r}, found {len(matches)}")
    return matches[0]


def verify_detached_signature(archive: Path, signature: Path, allowed_signers: Path, identity: str) -> None:
    allowed_signer_public_key(allowed_signers, identity)
    if not signature.is_file() or signature.is_symlink():
        fail(f"Missing detached signature file: {signature}")
    with archive.open("rb") as payload:
        result = subprocess.run(
            [
                "ssh-keygen", "-Y", "verify", "-f", str(allowed_signers),
                "-I", identity, "-n", SIGNATURE_NAMESPACE, "-s", str(signature),
            ],
            stdin=payload, capture_output=True, text=True, timeout=60,
        )
    if result.returncode != 0:
        fail(f"Detached signature verification failed: {result.stderr.strip() or result.stdout.strip()}")
    if not result.stdout.strip().startswith(f'Good "{SIGNATURE_NAMESPACE}" signature for {identity}'):
        fail(f"Unexpected ssh-keygen verification result: {result.stdout.strip()}")


def sign_archive(archive: Path, key: Path, namespace: str = SIGNATURE_NAMESPACE) -> Path:
    if not archive.is_file() or archive.is_symlink():
        fail(f"Missing release archive to sign: {archive}")
    if not key.is_file() or key.is_symlink():
        fail("Signing key must be a regular file")
    if os.name == "posix" and key.stat().st_mode & 0o077:
        fail("Signing key permissions must not grant group or other access (chmod 600)")
    if namespace != SIGNATURE_NAMESPACE:
        fail(f"Unsupported signature namespace: {namespace}")
    verify_release(archive, require_signature=False)
    signature = archive.with_name(archive.name + ".sig")
    if signature.exists():
        fail(f"Detached signature already exists: {signature}")
    result = subprocess.run(
        ["ssh-keygen", "-Y", "sign", "-f", str(key), "-n", namespace, str(archive)],
        capture_output=True, text=True, timeout=60,
    )
    if result.returncode != 0 or not signature.is_file():
        fail(f"ssh-keygen signing failed: {result.stderr.strip()}")
    return signature


def verify_gzip_member_exact(archive: Path) -> None:
    """Reject invalid, truncated or trailing gzip data after the single member."""
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    eof = False
    try:
        with archive.open("rb") as source:
            while True:
                chunk = source.read(1024 * 1024)
                if not chunk:
                    break
                if eof:
                    fail("Release archive has trailing data after the gzip member")
                pending = chunk
                while pending:
                    decompressor.decompress(pending, 1024 * 1024)
                    if decompressor.eof:
                        eof = True
                        if decompressor.unused_data or decompressor.unconsumed_tail:
                            fail("Release archive has trailing data after the gzip member")
                        pending = b""
                        break
                    pending = decompressor.unconsumed_tail
    except zlib.error as error:
        fail(f"Release archive is not a valid gzip stream: {error}")
    if not eof:
        fail("Release archive gzip stream is truncated")
    if decompressor.unused_data or decompressor.unconsumed_tail:
        fail("Release archive has trailing data after the gzip member")


def _safe_extract(archive: Path, expected_root: str, work: Path) -> Path:
    try:
        with tarfile.open(archive, mode="r:gz") as tar:
            members = tar.getmembers()
            names = [member.name for member in members]
            if len(set(names)) != len(names):
                fail("Release archive has duplicate entries")
            for member in members:
                if member.name != expected_root and not member.name.startswith(expected_root + "/"):
                    fail(f"Release archive has an unexpected root member: {member.name}")
                if not (member.isdir() or member.isfile()):
                    fail(f"Release archive contains non-file entry: {member.name}")
                if member.issym() or member.islnk() or ".." in Path(member.name).parts:
                    fail(f"Release archive contains an unsafe entry: {member.name}")
            try:
                tar.extractall(work, filter="data")
            except TypeError:
                # Python 3.9/3.10 lack the filter argument; member types,
                # names and traversal were validated above before extraction.
                tar.extractall(work)
    except (tarfile.TarError, EOFError, OSError) as error:
        fail(f"Release archive is not a valid deterministic tar.gz: {error}")
    distribution = work / expected_root
    if not distribution.is_dir():
        fail("Release archive root directory is missing")
    return distribution


def validate_provenance(provenance: dict, expected_source: str | None, expected_target: str | None,
                        expected_tag: str | None, distribution: Path,
                        expected_source_tree: str | None = None) -> None:
    if not isinstance(provenance, dict):
        fail("Release provenance must be a JSON object")
    required = {
        "format", "artifact", "sourceCommit", "sourceTree", "releaseTag", "releaseMode",
        "releaseVersion", "cargoPackageVersion", "rustToolchainChannel", "target",
        "binary", "configSchema", "configExamples",
    }
    if set(provenance) != required:
        fail("Release provenance has missing or unexpected fields")
    if provenance["format"] != ARCHIVE_FORMAT or provenance["artifact"] != ARTIFACT:
        fail("Release provenance format or artifact identity mismatch")
    if not re.fullmatch(r"[0-9a-f]{40}", str(provenance["sourceCommit"])):
        fail("Release provenance has invalid source commit")
    if not re.fullmatch(r"[0-9a-f]{40}", str(provenance["sourceTree"])):
        fail("Release provenance has invalid source tree")
    if expected_source is not None and provenance["sourceCommit"] != expected_source:
        fail(f"Release source commit {provenance['sourceCommit']} differs from expected {expected_source}")
    if expected_source_tree is not None and provenance["sourceTree"] != expected_source_tree:
        fail(f"Release source tree {provenance['sourceTree']} differs from expected {expected_source_tree}")
    if provenance["releaseMode"] not in ("candidate", "publish"):
        fail("Release provenance has invalid release mode")
    if not re.fullmatch(r"[0-9][A-Za-z0-9._-]*", str(provenance["releaseVersion"])):
        fail("Release provenance has invalid release version")
    if not re.fullmatch(r"[0-9][A-Za-z0-9._-]*", str(provenance["cargoPackageVersion"])):
        fail("Release provenance has invalid package version")
    if provenance["target"] not in TARGETS:
        fail(f"Release provenance has unsupported target: {provenance['target']}")
    if expected_target is not None and provenance["target"] != expected_target:
        fail(f"Release target {provenance['target']} differs from expected {expected_target}")
    tag = provenance["releaseTag"]
    if provenance["releaseMode"] == "publish":
        if not isinstance(tag, str) or not tag.startswith("v") or tag[1:] != provenance["releaseVersion"]:
            fail("Publish release provenance tag/version mismatch")
        if provenance["releaseVersion"] != provenance["cargoPackageVersion"]:
            fail("Publish release version differs from the exact cargo package version")
    elif tag and (not isinstance(tag, str) or not tag.startswith("v") or tag[1:] != provenance["releaseVersion"]):
        fail("Candidate release provenance tag/version mismatch")
    elif not tag and provenance["releaseVersion"] != provenance["cargoPackageVersion"]:
        fail("Untagged candidate release version differs from the exact cargo package version")
    if expected_tag is not None and tag != expected_tag:
        fail(f"Release tag {tag} differs from expected {expected_tag}")
    if not re.fullmatch(r"[0-9][A-Za-z0-9._-]*", str(provenance["rustToolchainChannel"])):
        fail("Release provenance has invalid Rust toolchain channel")
    binary = provenance["binary"]
    if not isinstance(binary, dict) or set(binary) != {"path", "sha256", "size", "version"}:
        fail("Release provenance binary record is malformed")
    if binary["path"] != "bin/meta-server" or not re.fullmatch(r"[0-9a-f]{64}", str(binary["sha256"])):
        fail("Release provenance binary identity is malformed")
    if binary["version"] != f"meta-server {provenance['cargoPackageVersion']}":
        fail("Release provenance binary version differs from package version")
    schema = provenance["configSchema"]
    if not isinstance(schema, dict) or set(schema) != {"path", "sha256"} or schema["path"] != "config/operator-config.schema.json":
        fail("Release provenance config schema record is malformed")
    examples = provenance["configExamples"]
    if not isinstance(examples, dict) or set(examples) != {
        "operator-config.example.json", "operator-config.remote.example.json"
    } or not all(re.fullmatch(r"[0-9a-f]{64}", str(value)) for value in examples.values()):
        fail("Release provenance config example records are malformed")


def verify_release(
    archive: Path,
    expected_source: str | None = None,
    expected_target: str | None = None,
    expected_tag: str | None = None,
    expected_sha256: str | None = None,
    signature: Path | None = None,
    allowed_signers: Path | None = None,
    signer_identity: str | None = None,
    require_signature: bool = True,
    expected_source_tree: str | None = None,
) -> dict:
    if not archive.is_file() or archive.is_symlink():
        fail(f"Missing release archive: {archive}")
    archive_sha = sha256(archive)
    if expected_sha256 is not None and archive_sha != expected_sha256:
        fail(f"Release archive SHA-256 {archive_sha} differs from expected {expected_sha256}")
    if require_signature:
        if signature is None or allowed_signers is None or not signer_identity:
            fail("Detached signature verification requires --signature, --allowed-signers and --signer-identity")
        verify_detached_signature(archive, signature, allowed_signers, signer_identity)
    elif signature is not None or allowed_signers is not None or signer_identity is not None:
        fail("Signature arguments require signature verification; do not combine with --unsigned")
    if expected_source is not None and not re.fullmatch(r"[0-9a-f]{40}", expected_source):
        fail("Expected source must be a full 40-character commit")
    if expected_source_tree is not None and not re.fullmatch(r"[0-9a-f]{40}", expected_source_tree):
        fail("Expected source tree must be a full 40-character lowercase tree")
    verify_gzip_member_exact(archive)
    with tempfile.TemporaryDirectory(prefix="pangrova-meta-release-verify-") as work:
        work_path = Path(work)
        root_name = archive.name[:-7] if archive.name.endswith(".tar.gz") else archive.stem
        distribution = _safe_extract(archive, root_name, work_path)
        files = {
            path.relative_to(distribution).as_posix()
            for path in distribution.rglob("*") if path.is_file() or path.is_symlink()
        }
        if files != REQUIRED_ARTIFACT_FILES:
            missing = sorted(REQUIRED_ARTIFACT_FILES - files)
            unexpected = sorted(files - REQUIRED_ARTIFACT_FILES)
            fail(f"Release archive contents differ: missing={missing} unexpected={unexpected}")
        for relative in REQUIRED_ARTIFACT_FILES:
            path = distribution / relative
            if path.is_symlink() or not path.is_file():
                fail(f"Release archive entry is not a regular file: {relative}")
            mode = path.stat().st_mode
            if mode & 0o022:
                fail(f"Release file is group/world writable: {relative}")
            if relative in EXECUTABLE_ARTIFACT_FILES and not mode & 0o111:
                fail(f"Release executable lost its executable permission: {relative}")
            if relative not in EXECUTABLE_ARTIFACT_FILES and relative != "bin/meta-server" and mode & 0o111:
                fail(f"Non-executable release file is executable: {relative}")
        manifest_path = distribution / MANIFEST_NAME
        if not manifest_path.is_file() or manifest_path.is_symlink():
            fail("Release archive is missing SHA256SUMS")
        try:
            manifest_text = manifest_path.read_text()
        except (UnicodeDecodeError, OSError) as error:
            fail(f"Release SHA256SUMS is unreadable: {error}")
        actual_lines = manifest_text.splitlines()
        expected_lines = files_manifest(distribution).splitlines()
        if actual_lines != expected_lines:
            fail("Release archive content differs from its SHA256SUMS manifest")
        for line in actual_lines:
            if not re.fullmatch(r"[0-9a-f]{64}  [A-Za-z0-9@._/+:-]+", line):
                fail(f"Malformed SHA256SUMS entry: {line!r}")
        provenance = load_json_object(distribution / PROVENANCE_NAME, "release provenance")
        validate_provenance(
            provenance, expected_source, expected_target, expected_tag, distribution,
            expected_source_tree,
        )
        expected_root = f"{ARTIFACT}-{provenance['releaseVersion']}-{provenance['target']}"
        if root_name != expected_root:
            fail(f"Release archive root {root_name} differs from provenance root {expected_root}")
        schema_path = distribution / provenance["configSchema"]["path"]
        if sha256(schema_path) != provenance["configSchema"]["sha256"]:
            fail("Release configuration schema digest differs from provenance")
        schema = load_schema(schema_path)
        for example_name in provenance["configExamples"]:
            example_path = distribution / "config" / example_name
            example_payload = load_json_object(example_path, f"release configuration example {example_name}")
            encoded = json.dumps(example_payload, sort_keys=True, separators=(",", ":"))
            if hashlib.sha256(encoded.encode()).hexdigest() != provenance["configExamples"][example_name]:
                fail(f"Release configuration example digest differs: {example_name}")
            violation = legacy_violation(example_payload)
            if violation:
                fail(f"{example_name}: {violation}")
            errors = validate_json_schema(example_payload, schema)
            if errors:
                fail(f"{example_name}: " + "; ".join(errors[:8]))
        binary_path = distribution / "bin/meta-server"
        binary_sha = sha256(binary_path)
        if binary_path.stat().st_size != provenance["binary"]["size"]:
            fail("Release binary size differs from provenance")
        if binary_sha != provenance["binary"]["sha256"]:
            fail("Release binary SHA-256 differs from provenance")
        actual_version = check_binary_identity(binary_path, provenance["target"], provenance["binary"]["version"])
        unit = (distribution / "deploy/systemd/pangrova-meta@.service").read_text()
        if f"ExecStart={DEFAULT_META_BIN} " not in unit:
            fail("Release systemd unit does not use the canonical production binary path")
        probe = (distribution / "deploy/systemd/probe-ready.sh").read_text()
        if DEFAULT_META_BIN not in probe:
            fail("Release probe script does not use the canonical production binary path")
        return {
            "archive": str(archive),
            "archiveSha256": archive_sha,
            "sourceCommit": provenance["sourceCommit"],
            "sourceTree": provenance["sourceTree"],
            "releaseTag": provenance["releaseTag"],
            "releaseMode": provenance["releaseMode"],
            "releaseVersion": provenance["releaseVersion"],
            "target": provenance["target"],
            "binarySha256": binary_sha,
            "binaryVersion": actual_version,
            "signatureVerified": require_signature,
            "signerIdentity": signer_identity if require_signature else None,
            "files": len(REQUIRED_ARTIFACT_FILES),
        }
