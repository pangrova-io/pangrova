#!/usr/bin/env python3
"""Freeze the same ordered role inventory for local, extracted image and linked OSS runs."""
import hashlib
import sys
import zipfile
from pathlib import Path


def frozen(directory):
    jars = sorted(directory.glob("*.jar"))
    if not jars or directory.is_symlink() or any(jar.is_symlink() or not jar.is_file() for jar in jars):
        raise SystemExit(f"Missing or invalid runtime jars: {directory}")
    return jars


def digest(stream):
    sha256 = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        sha256.update(chunk)
    return sha256.hexdigest()


def file_digest(path):
    with path.open("rb") as artifact:
        return digest(artifact)


def freeze(stage, isolated, bundle_name, native_entry, native_library):
    inventory = []
    with zipfile.ZipFile(stage / "lib" / bundle_name) as bundle:
        with bundle.open(native_entry) as library:
            native_sha = digest(library)
    expected_sha = file_digest(Path(native_library))
    if native_sha != expected_sha:
        raise SystemExit("ERROR: Staged classifier JNI differs from the Release Native library")

    cli = frozen(stage / "cli")
    if len(cli) != 1:
        raise SystemExit("Stage must contain exactly one CLI executable")
    inventory.extend(cli)
    inventory.extend(frozen(stage / "lib"))
    roles = ("coordinator", "worker", "standalone") if isolated else ("coordinator", "worker")
    for role in roles:
        role_dir = stage / "lib" / role
        jars = frozen(role_dir)
        listed = [role_dir / name for name in (role_dir / "classpath.list").read_text().split()]
        if sorted(listed) != jars or len(set(listed)) != len(listed):
            raise SystemExit(f"Role classpath differs from its inventory: {role}")
        inventory.append(role_dir / "classpath.list")
        inventory.extend(jars)
        if isolated:
            root = role_dir / "plugins"
            plugins = sorted(root.iterdir())
            if root.is_symlink() or [p.name for p in plugins] != ["iceberg", "lance", "paimon"]:
                raise SystemExit(f"Missing or unexpected private connector: {role}")
            for plugin in plugins:
                private = frozen(plugin)
                prefix = f"pangrova-connector-{plugin.name}-"
                if (sum(p.name.startswith(prefix) for p in private) != 1
                        or any(p.name.startswith(prefix) for p in jars)):
                    raise SystemExit(f"Provider must be private to its installation: {plugin}")
                inventory.extend(private)
    shuffle = frozen(stage / "shuffle")
    if len(shuffle) != 1:
        raise SystemExit("Stage must contain exactly one Shuffle executable")
    inventory.extend(shuffle)
    # Check each distinct JAR once. Role classpaths can hard-link the same archive.
    checked_jars = set()
    for path in inventory:
        if path.suffix != ".jar":
            continue
        stat = path.stat()
        identity = (stat.st_dev, stat.st_ino)
        if identity in checked_jars:
            continue
        checked_jars.add(identity)
        with zipfile.ZipFile(path) as jar:
            if native_entry in jar.namelist():
                with jar.open(native_entry) as library:
                    if digest(library) != expected_sha:
                        raise SystemExit(f"ERROR: Stale canonical Native resource in {path}")
    manifest = stage / "runtime.sha256"
    manifest.write_text("".join(f"{file_digest(path)}  {path.relative_to(stage)}\n" for path in inventory))
    return expected_sha


if __name__ == "__main__":
    if len(sys.argv) != 6 or sys.argv[2] not in {"true", "false"}:
        raise SystemExit("Expected stage, isolated flag, classifier jar, native entry and native library")
    print(freeze(Path(sys.argv[1]).resolve(), sys.argv[2] == "true", *sys.argv[3:]))
