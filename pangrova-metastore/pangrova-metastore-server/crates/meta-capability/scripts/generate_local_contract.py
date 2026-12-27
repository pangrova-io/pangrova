#!/usr/bin/env python3
"""Optional offline regeneration helper for meta-capability.

This script is a developer helper and is NEVER invoked by Cargo or build.rs.
The crate build only reads checked-in files under
crates/meta-capability/contracts/ and src/local_contract_generated.rs.

Run manually after the canonical v2 descriptor, function-contract JSON
resources or BuiltInCapability Java declarations change:

    python3 crates/meta-capability/scripts/generate_local_contract.py

It refreshes the crate-local artifact copies under contracts/, rewrites
src/local_contract_generated.rs, and prints the contracts/sources.tsv rows.
The checked-in manifest is the only build-time identity input.
"""
import hashlib
import json
import pathlib
import re
import sys

crate = pathlib.Path(__file__).resolve().parents[1]
repo = (
    pathlib.Path(sys.argv[1]).resolve()
    if len(sys.argv) > 1
    else crate.parents[3]
)
tools = repo / "pangrova-protocol/tools/function-contracts"
sys.path.insert(0, str(tools))
from registration_catalog import canonical_json, reject_duplicate_fields
from execution_selection import read_selection, selection_digest

resources = repo / "pangrova-protocol/src/main/resources/function-contracts"
descriptor_src = repo / ".pangrova/scripts/proto-descriptors/canonical-v2.descriptor"
java = repo / "pangrova-protocol/src/main/java/org/pangrova/protocol"
ids = java / "constants/BuiltInCapabilityIdentifiers.java"
catalog = java / "capability/BuiltInCapabilityCatalog.java"
binding_src = resources / "sql-bindings.json"
selection_src = resources / "execution-selection.json"

contracts = crate / "contracts"
descriptor = contracts / "canonical-v2.descriptor"
binding = contracts / "sql-bindings.json"
selection = contracts / "execution-selection.json"
out = crate / "src/local_contract_generated.rs"

def sha(data):
    return hashlib.sha256(data).digest()

def array(data):
    return "[" + ",".join(str(x) for x in data) + "]"

def exact(pattern, text):
    values = re.findall(pattern, text, re.S)
    if len(values) != 1:
        raise ValueError("original exact capability source declaration absent or ambiguous")
    return values[0]

raw = binding_src.read_bytes()
if len(raw) > (1 << 20):
    raise ValueError("original binding declaration too large")
value = json.loads(raw, object_pairs_hook=reject_duplicate_fields)
def validate(value, depth=0):
    if depth > 64:
        raise ValueError("original declaration depth exceeded")
    if type(value) is dict:
        for v in value.values():
            validate(v, depth+1)
    elif type(value) is list:
        for v in value:
            validate(v, depth+1)
    elif type(value) is str:
        if any(ord(c) < 32 or ord(c) > 126 for c in value):
            raise ValueError("original declaration requires printable ASCII")
    elif type(value) not in (bool, int):
        raise ValueError("original declaration requires exact integers/booleans")
validate(value)
binding_hash = sha(canonical_json(value).encode())
selection_hash = bytes.fromhex(selection_digest(read_selection(selection_src.read_text(encoding="utf-8"))))
ids_text, catalog_text = ids.read_text(), catalog.read_text()
overlay_id = exact(r'public static final String GENERATED_VALUES_OVERLAY_ID\s*=\s*"([^"]+)";', ids_text)
version = exact(r'public static final String GENERATED_VALUES_OVERLAY_VERSION\s*=\s*"([^"]+)";', ids_text)
signature = bytes.fromhex(exact(r'private static final byte\[\] GENERATED_VALUES_OVERLAY_SIGNATURE\s*=\s*signature\(\s*"([0-9a-f]{64})"\);', catalog_text))
# The original historical cache-readiness reference is an explicit existing
# data semantic contract, not a new runtime compatibility adapter.
old_version, old_sig = exact(r'historicalGeneratedValuesOverlayPlanRef\(\)\s*\{\s*return capabilityRef\(BuiltInCapabilityIdentifiers\.GENERATED_VALUES_OVERLAY_ID,\s*"([^"]+)",\s*signature\("([0-9a-f]{64})"\)\);\s*\}', catalog_text)
text = "// Generated solely from exact original v2 contract resources; no requester-provided identity.\n"
text += f"pub(super) const RAW_DESCRIPTOR_SHA256:[u8;32]={array(sha(descriptor_src.read_bytes()))};\n"
text += f"pub(super) const BINDING_SHA256:[u8;32]={array(binding_hash)};\n"
text += f"pub(super) const SELECTION_SHA256:[u8;32]={array(selection_hash)};\n"
text += f"pub(super) const OVERLAY_ID:&str={json.dumps(overlay_id)};\n"
text += f"pub(super) const OVERLAY_VERSION:&str={json.dumps(version)};\n"
text += f"pub(super) const OVERLAY_SIGNATURE:[u8;32]={array(signature)};\n"
text += f"pub(super) const HISTORICAL_OVERLAY_VERSION:&str={json.dumps(old_version)};\n"
text += f"pub(super) const HISTORICAL_OVERLAY_SIGNATURE:[u8;32]={array(bytes.fromhex(old_sig))};\n"

contracts.mkdir(parents=True, exist_ok=True)
descriptor.write_bytes(descriptor_src.read_bytes())
binding.write_bytes(raw)
selection.write_bytes(selection_src.read_bytes())
out.write_text(text)

for path in (descriptor, binding, selection, out):
    print(f"{sha(path.read_bytes()).hex()}\t{path.relative_to(crate).as_posix()}")
