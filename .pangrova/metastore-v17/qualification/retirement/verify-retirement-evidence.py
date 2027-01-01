#!/usr/bin/env python3
"""Read-only S43 inventory and signed evidence preflight, never a retirement actuator."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path, PurePosixPath
from xml.etree import ElementTree

SCHEMA = "pangrova-meta-v17-retirement-evidence-v1"
POLICY_SHA256 = "2aefac4aa51aa1301a719cee5dbb971211892e39de1fa05f073004a797582828"
EVIDENCE = frozenset({
    "final_snapshot", "effective_acl_and_root", "legacy_write_and_drain",
    "unknown_custody_roster", "original_native_version_pins", "restore_rehearsal",
    "production_dependency_tree", "retention_audit", "g8_stability",
    "independent_cutover_approval", "independent_retirement_approval",
})
COUNTS = frozenset({"active_legacy_writers", "unconfirmed_drains", "unheld_unknowns",
                    "outstanding_unknowns", "protected_unknowns",
                    "expected_native_pins", "verified_native_pins"})
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_POM_BYTES = 1024 * 1024
MAX_CONFIG_BYTES = 1024 * 1024
MAX_TRACKED_FILES = 100_000
HEX64 = re.compile(r"[0-9a-f]{64}\Z")
COMMIT = re.compile(r"[0-9a-f]{40}\Z")
NS = {"m": "http://maven.apache.org/POM/4.0.0"}
RUNTIME_SCOPES = {"compile", "runtime", "provided", "system"}
CONFIG_PATTERN = re.compile(r"jdbc:postgresql:|postgresql://|pangrova-coordination-zookeeper|zookeeper\.connect", re.I)


class EvidenceError(ValueError):
    pass


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode("ascii")


def strict_json(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise EvidenceError("duplicate JSON key")
            result[key] = value
        return result
    value = json.loads(raw, object_pairs_hook=pairs, parse_constant=lambda _: (_ for _ in ()).throw(
        EvidenceError("nonfinite JSON value")))
    if canonical(value) != raw:
        raise EvidenceError("noncanonical manifest JSON")
    return value


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def require_hash(value):
    if not isinstance(value, str) or not HEX64.fullmatch(value) or value == "0" * 64:
        raise EvidenceError("invalid exact SHA-256")
    return value


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, timeout=30).stdout


def checked_commit(repo, commit):
    if not COMMIT.fullmatch(commit):
        raise EvidenceError("exact full source commit required")
    if git(repo, "rev-parse", "--verify", f"{commit}^{{commit}}").decode().strip() != commit:
        raise EvidenceError("source commit differs")
    return commit


def tracked_tree(repo, commit):
    raw = git(repo, "ls-tree", "-r", "-z", commit)
    entries = {}
    for row in raw.split(b"\0"):
        if not row:
            continue
        meta, name = row.split(b"\t", 1)
        mode, typ, oid = meta.decode("ascii").split(" ")
        name = name.decode("utf-8", "strict")
        if name in entries or len(entries) >= MAX_TRACKED_FILES:
            raise EvidenceError("tracked inventory exceeds bounds or repeats path")
        entries[name] = (mode, typ, oid)
    return entries


def blob(repo, entry, limit):
    mode, typ, oid = entry
    if typ != "blob" or mode not in ("100644", "100755"):
        raise EvidenceError("expected an original regular tracked source")
    if int(git(repo, "cat-file", "-s", oid)) > limit:
        raise EvidenceError("tracked source exceeds inspection bound")
    return git(repo, "cat-file", "blob", oid)


def old_dependency(name):
    return ("postgresql" in name.lower() or "zookeeper" in name.lower()
            or name.lower().startswith("curator-"))


def disposition(module, artifact, scope):
    if scope == "test" or module.startswith("pangrova-testing-"):
        return "OFFLINE_ORACLE_REVIEW"
    if module == "pangrova-connector-iceberg" and artifact == "postgresql":
        return "EXTERNAL_CATALOG_OWNER_REVIEW"
    if scope not in RUNTIME_SCOPES:
        return "UNCLASSIFIED_SCOPE_REVIEW"
    return "LEGACY_RUNTIME_BLOCKER"


def dependencies(root):
    yield "main", root.findall("m:dependencies/m:dependency", NS)
    for profile in root.findall("m:profiles/m:profile", NS):
        profile_id = profile.findtext("m:id", namespaces=NS)
        if not profile_id:
            raise EvidenceError("Maven profile without identity")
        yield "profile:" + profile_id, profile.findall("m:dependencies/m:dependency", NS)


def inventory(repo, commit):
    commit = checked_commit(repo, commit)
    tree = tracked_tree(repo, commit)
    poms, leaves, edges, markers = 0, [], [], []
    for name, entry in sorted(tree.items()):
        if name == "pom.xml" or name.endswith("/pom.xml"):
            poms += 1
            root = ElementTree.fromstring(blob(repo, entry, MAX_POM_BYTES))
            module = root.findtext("m:artifactId", namespaces=NS)
            if not module:
                raise EvidenceError("Maven module without artifact identity")
            if old_dependency(module):
                leaves.append({"module": module, "path": name, "git_blob": entry[2]})
            for location, deps in dependencies(root):
                for dep in deps:
                    artifact = dep.findtext("m:artifactId", namespaces=NS)
                    group = dep.findtext("m:groupId", namespaces=NS)
                    scope = dep.findtext("m:scope", default="compile", namespaces=NS)
                    if artifact and old_dependency(artifact):
                        edges.append({"module": module, "path": name, "git_blob": entry[2],
                                      "location": location, "artifact": artifact, "group": group,
                                      "scope": scope, "disposition": disposition(module, artifact, scope)})
        elif name.startswith(("deploy/", "bin/")) and name.endswith((".yaml", ".yml", ".sh", ".properties", ".json")):
            if entry[0] not in ("100644", "100755"):
                continue
            for line_no, line in enumerate(blob(repo, entry, MAX_CONFIG_BYTES).decode("utf-8").splitlines(), 1):
                if CONFIG_PATTERN.search(line):
                    # Only report path and line, never a connection string or secret.
                    markers.append({"path": name, "git_blob": entry[2], "line": line_no,
                                    "disposition": "LEGACY_CONFIG_REVIEW"})
    result = {"source_commit": commit, "source_tree": git(repo, "rev-parse", f"{commit}^{{tree}}").decode().strip(),
              "policy_sha256": POLICY_SHA256, "pom_count": poms, "legacy_named_modules": leaves,
              "raw_dependency_edges": edges, "legacy_configuration_markers": markers,
              "qualification": "RAW_TRACKED_INVENTORY_NOT_RESOLVED_RUNTIME_GRAPH"}
    result["inventory_sha256"] = digest(canonical(result))
    return result


def read_regular(path, maximum):
    # All proof inputs are local files. Reject symlink/device input and bound
    # bytes before allocation. No remote requests or shell commands on content.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise EvidenceError("nonregular proof input")
        data = stream.read(maximum + 1)
    if len(data) > maximum:
        raise EvidenceError("proof input exceeds bound")
    return data


def verify_signature(raw, signature, key_bytes, key_pin):
    # Dependency is explicitly offline-only and pinned by the verifier README.
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    from cryptography.hazmat.primitives.serialization import load_pem_public_key, Encoding, PublicFormat
    key = load_pem_public_key(key_bytes)
    if not isinstance(key, Ed25519PublicKey):
        raise EvidenceError("retirement signer is not Ed25519")
    if digest(key.public_bytes(Encoding.Raw, PublicFormat.Raw)) != require_hash(key_pin):
        raise EvidenceError("retirement operator key pin differs")
    if len(signature) != 64:
        raise EvidenceError("invalid signature length")
    key.verify(signature, raw)


def inspect_artifact(directory, reference):
    if set(reference) != {"path", "bytes", "sha256"}:
        raise EvidenceError("wrong evidence artifact schema")
    name = reference["path"]
    if not isinstance(name, str):
        raise EvidenceError("wrong evidence artifact path")
    relative = PurePosixPath(name)
    if relative.is_absolute() or name != relative.as_posix() or not relative.parts or ".." in relative.parts:
        raise EvidenceError("noncanonical evidence artifact path")
    if type(reference["bytes"]) is not int or reference["bytes"] <= 0:
        raise EvidenceError("invalid evidence artifact size")
    expected = require_hash(reference["sha256"])
    # Traverse relative directories by descriptor: no symlinks, no
    # time-of-check/time-of-use redirection through a named parent.
    parent = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for component in relative.parts[:-1]:
            child = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            os.close(parent)
            parent = child
        fd = os.open(relative.parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, "rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_size != reference["bytes"]:
                raise EvidenceError("evidence artifact size differs")
            checksum = hashlib.file_digest(stream, "sha256").hexdigest()
            after = os.fstat(stream.fileno())
        if (before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
                after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns) or checksum != expected:
            raise EvidenceError("evidence artifact bytes differ")
        return before.st_dev, before.st_ino
    except OSError as invalid:
        raise EvidenceError("unavailable or symbolic evidence artifact path") from invalid
    finally:
        os.close(parent)


def verify_evidence(inv, manifest_path, signature_path, key_path, key_pin, evidence_dir):
    raw = read_regular(manifest_path, MAX_MANIFEST_BYTES)
    signature = read_regular(signature_path, 64)
    verify_signature(raw, signature, read_regular(key_path, 4096), key_pin)
    manifest = strict_json(raw)
    if set(manifest) != {"schema", "policy_sha256", "source_commit", "source_tree", "inventory_sha256",
                        "summary", "evidence"}:
        raise EvidenceError("wrong retirement manifest schema")
    for key, expected in {"schema": SCHEMA, "policy_sha256": POLICY_SHA256,
                          "source_commit": inv["source_commit"], "source_tree": inv["source_tree"],
                          "inventory_sha256": inv["inventory_sha256"]}.items():
        if manifest[key] != expected:
            raise EvidenceError("retirement evidence not bound to exact approved source and inventory")
    summary, evidence = manifest["summary"], manifest["evidence"]
    if not isinstance(summary, dict) or set(summary) != COUNTS:
        raise EvidenceError("missing exact final hold/drain/pin summary")
    if any(type(n) is not int or not 0 <= n <= 2**63 - 1 for n in summary.values()):
        raise EvidenceError("invalid evidence count")
    if any(summary[k] for k in ("active_legacy_writers", "unconfirmed_drains", "unheld_unknowns")):
        raise EvidenceError("legacy writer/drain/unknown custody remains unresolved")
    if (summary["outstanding_unknowns"] != summary["protected_unknowns"]
            or summary["expected_native_pins"] != summary["verified_native_pins"]):
        raise EvidenceError("incomplete original UNKNOWN custody/native pin evidence")
    if not isinstance(evidence, dict) or set(evidence) != EVIDENCE:
        raise EvidenceError("missing or unexpected exact retirement evidence role")
    paths, objects = set(), set()
    for reference in evidence.values():
        if not isinstance(reference, dict) or reference.get("path") in paths:
            raise EvidenceError("evidence files must be distinct original artifacts")
        object_id = inspect_artifact(evidence_dir, reference)
        if object_id in objects:
            raise EvidenceError("evidence roles cannot alias one original file")
        paths.add(reference["path"])
        objects.add(object_id)
    return digest(raw)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=("inventory", "verify"))
    p.add_argument("--repo", type=Path, required=True)
    p.add_argument("--commit", required=True)
    p.add_argument("--manifest", type=Path)
    p.add_argument("--signature", type=Path)
    p.add_argument("--operator-key", type=Path)
    p.add_argument("--operator-key-sha256")
    p.add_argument("--evidence-dir", type=Path)
    a = p.parse_args()
    try:
        inv = inventory(a.repo, a.commit)
        if a.mode == "inventory":
            print(json.dumps(inv, indent=2, sort_keys=True))
            return 0
        if not all((a.manifest, a.signature, a.operator_key, a.operator_key_sha256, a.evidence_dir)):
            raise EvidenceError("missing independently signed final evidence")
        manifest_digest = verify_evidence(inv, a.manifest, a.signature, a.operator_key,
                                          a.operator_key_sha256, a.evidence_dir)
        blockers = [e for e in inv["raw_dependency_edges"] if e["disposition"] == "LEGACY_RUNTIME_BLOCKER"]
        if blockers or inv["legacy_configuration_markers"]:
            raise EvidenceError("tracked legacy production edges/configuration still require retirement review")
        # Signed claims and bytes are necessary, but their real semantic and
        # external qualification remains an independent G8 decision. This
        # verifier NEVER reports READY, activates, deletes or grants authority.
        print(json.dumps({"status": "REVIEW_REQUIRED", "manifest_sha256": manifest_digest,
                          "inventory_sha256": inv["inventory_sha256"],
                          "qualification": "SIGNATURE_AND_BYTES_ONLY_NOT_G8_OR_RETIREMENT_AUTHORIZATION"}))
        return 0
    except Exception as failure:
        print(json.dumps({"status": "NOT_READY", "reason": str(failure),
                          "qualification": "NO_RETIREMENT_AUTHORITY"}))
        return 1


if __name__ == "__main__":
    sys.exit(main())
