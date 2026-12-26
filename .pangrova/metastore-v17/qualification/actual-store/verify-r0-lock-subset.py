"""Verify actual workspace registry graph is a checksum-exact subset of approved R0.

No local private paths in output. Cargo's actual archive cache is independently
checked for the selected host package list after locked metadata resolution.
"""
import hashlib
import json
import sys
import tomllib
from pathlib import Path

def registry(path):
    packages = tomllib.loads(Path(path).read_text())["package"]
    result = {}
    for p in packages:
        source = p.get("source")
        if source is None:
            if "checksum" in p:
                raise ValueError("local package unexpectedly has registry checksum")
            continue
        if source != "registry+https://github.com/rust-lang/crates.io-index" or not p.get("checksum"):
            raise ValueError("unapproved registry or missing checksum: " + p["name"])
        key = (p["name"],p["version"])
        if key in result:
            raise ValueError("ambiguous dependency " + repr(key))
        result[key] = p["checksum"]
    return result

def verify_subset(approved, actual):
    for key, sha in actual.items():
        if approved.get(key) != sha:
            raise ValueError("actual lock not covered by approved R0: " + repr(key))

def inventory(actual, metadata):
    rows = []
    for p in metadata["packages"]:
        key = (p["name"],p["version"])
        if p["source"] is None:
            continue
        if p["source"] != "registry+https://github.com/rust-lang/crates.io-index":
            raise ValueError("unapproved actual source: " + repr(key))
        expected = actual[key]
        manifest = Path(p["manifest_path"])
        package = manifest.parent
        root = package.parent.parent.parent
        if package.parent.parent.name != "src" or root.name != "registry":
            raise ValueError("unexpected actual Cargo registry structure")
        archive = root / "cache" / package.parent.name / (p["name"] + "-" + p["version"] + ".crate")
        with archive.open("rb") as stream:
            digest = hashlib.file_digest(stream,"sha256").hexdigest()
        if digest != expected:
            raise ValueError("actual archive checksum mismatch: " + repr(key))
        rows.append({"name":key[0],"version":key[1],"license":p["license"],"registry_sha256":digest})
    if not rows:
        raise ValueError("no actual registry archives were verified")
    return sorted(rows,key=lambda p:(p["name"],p["version"]))

def main():
    if len(sys.argv) != 5:
        raise SystemExit("usage: approved-lock actual-lock metadata.json inventory.json")
    approved = registry(sys.argv[1])
    actual = registry(sys.argv[2])
    if not actual:
        raise ValueError("actual registry lock unexpectedly empty")
    verify_subset(approved,actual)
    rows = inventory(actual,json.loads(Path(sys.argv[3]).read_text()))
    Path(sys.argv[4]).write_text(json.dumps({"approved_registry_count":len(approved),
        "actual_lock_registry_count":len(actual),"verified_selected_archives":len(rows),"packages":rows},
        indent=2,sort_keys=True)+"\n")
    print(f"verified actual selected registry archives={len(rows)}; lock exact R0 subset={len(actual)}")

if __name__=="__main__":
    main()
