# Worker Registry wire qualification

This optional local probe exercises the current Java and Rust representations of
all seven durable Registry mutations, operation lookup, Get, List and Watch.
It runs separately from R0 dependency qualification and S08 storage tests.

## Run from the repository root

Use Bash, Python 3.11 or later, JDK 17, protoc 36.2, protobuf-java 4.36.2 and
the workspace Rust 1.98.1 toolchain. The host Rust target and the dependencies
selected by the product workspace lock must already be available offline.
Supply absolute paths for `JAVA_HOME`, `PROTOC` and `PROTOBUF_JAVA`. The latter
points to the protobuf-java runtime jar. `PYTHON`, `RUSTC` and `CARGO` default
to `python3`, `rustc` and `cargo` on PATH.

```bash
export JAVA_HOME PROTOC PROTOBUF_JAVA
export OUT="$(mktemp -d)"
bash .pangrova/metastore-v17/qualification/wire/registry/run-registry-wire-probe.sh
```

Choose a fresh empty output directory for every run. The script builds
`meta-protocol` with `rpc` from the MetaServer workspace using
`cargo build --locked --offline`. Its private target separates host libraries
from build dependencies. The Rust oracle links the resulting
`meta_protocol::rpc` types and Worker domain model. Java generation consumes
that same build's `meta-v1.descriptor` with the shared Meta v1 proto filenames
discovered by the product build. There is no separate Rust generator.

The runner prints SHA-256 values for the product lock, descriptor and protocol
library. Generated classes, binaries, the descriptor and both complete vector
TSVs stay under `OUT`. Keep them outside the repository.

## Pass criteria

1. The original Java oracle independently constructs the typed intent and
   registration bytes. Every generated message must decode and re-encode
   byte-for-byte in Rust, including all negative cases.
2. Rust checks canonical `WorkerIntent`, `WorkerRegistrationRecord` and
   `WorkerLeaseRecord` semantics, explicit presence, static/lease digest joins
   and pool binding. Exactly 29 cases must pass and 37 must fail semantic
   checks. Receipts use the one known prior registration fixture.
3. Java parses and re-encodes Rust's output. The two TSVs must agree exactly.
   All 66 names, kinds, outcomes, byte lengths and SHA-256 values must match
   the sealed `vector-sha256.tsv` in order.
4. Two additional controls append an unknown field and a duplicate oneof.
   The ordinary generated parser must accept both frames and the fixture's
   exact-byte comparator must reject both. These controls concern the golden
   bytes only. The product RPC codec permits protobuf evolution.

Synthetic inventory and cursor seals give no evidence of actor admission,
capability validity, current authority, cursor expiry, ReadIndex or durability.
Telemetry and the live service require separate checks.

## Historical evidence

The original six-entry public manifest is preserved byte-for-byte at
[history/52e1266faeefed2edae090f8e7d8a3403afa503a.sha256](history/52e1266faeefed2edae090f8e7d8a3403afa503a.sha256).
Its relative paths refer to that Git tree. Verify those exact source objects
without installing or executing the old runner.

```bash
wire=.pangrova/metastore-v17/qualification/wire/registry
revision=52e1266faeefed2edae090f8e7d8a3403afa503a
python3 -B - "$wire" "$revision" <<'PY'
import hashlib
from pathlib import Path
import subprocess
import sys

directory, revision = sys.argv[1:]
def original(name):
    return subprocess.check_output(["git", "show", f"{revision}:{directory}/{name}"])

manifest = Path(directory, "history", revision + ".sha256").read_bytes()
if manifest != original("public-manifest.sha256"):
    raise SystemExit("Historical manifest differs")
for row in manifest.decode().splitlines():
    digest, name = row.split()
    if hashlib.sha256(original(name)).hexdigest() != digest:
        raise SystemExit(f"Historical file differs {name}")
print("Historical Registry source identities verified")
PY
```

The previous descriptor identity, dependency selection and reported results
remain in that revision's README and scripts. The current probe retains the
original Java source and vector manifest. Historical results do not qualify
the current product build.
