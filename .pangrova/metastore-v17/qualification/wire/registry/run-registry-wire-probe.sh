#!/usr/bin/env bash
# Actual canonical product schema; no duplicated test protocol or admission claim.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${SOURCE_REPO:?current Pangrova product source required}"
: "${OUT:?new empty output required}"
: "${JAVA_HOME:?pinned JDK17 required}"
: "${PROTOC:?pinned protoc36.2 required}"
: "${PROTOBUF_JAVA:?pinned protobuf-java4.36.2 required}"
: "${RUSTC:?pinned Rust1.98.1 required}"
: "${R0_LOCK:?exact locked qualification dependency graph required}"
: "${RUST_DEPS:?pinned read-only dependency directory required}"
: "${PROST_RLIB:?matching Prost runtime required}"
: "${PROST_BUILD_RLIB:?matching Prost-build required}"
: "${SHA2_RLIB:?matching sha2 required}"
: "${META_PROTOCOL_RLIB:?actual current product Meta protocol Rust library from same source required}"
[[ "$("$JAVA_HOME/bin/javac" -version)" == 'javac 17.'* ]]
[[ "$("$PROTOC" --version)" == 'libprotoc 36.2' ]]
[[ "$("$RUSTC" --version)" == 'rustc 1.98.1 '* ]]
[[ "$(sha256sum "$R0_LOCK" | cut -d ' ' -f1)" == '47b81c7b392c15c10f58b0208d5960c2a5245cece994958d1a2ac3173b2be4b2' ]]
mkdir -p "$OUT"
[[ -z "$(find "$OUT" -mindepth 1 -maxdepth 1 -print -quit)" ]] || { echo 'Output directory must be empty'; exit 1; }
OUT="$(cd "$OUT" && pwd)"
mkdir "$OUT"/{generated-java,generated-rust,classes,tmp}
export TMPDIR="$OUT/tmp"
proto="$SOURCE_REPO/pangrova-protocol/src/main/proto"
meta="$proto/pangrova/protocol/meta/v1"
# The one actual canonical root and its real imports, not the obsolete fixture.
"$PROTOC" -I "$proto" --include_imports --descriptor_set_out="$OUT/actual.descriptor" --java_out="$OUT/generated-java" "$meta/meta_types.proto" "$meta/meta_service.proto" "$meta/meta_peer.proto"
find "$OUT/generated-java" -name '*.java' > "$OUT/java-sources.txt"
printf '%s\n' "$here/RegistryWireOracle.java" >> "$OUT/java-sources.txt"
"$JAVA_HOME/bin/javac" --release 17 -cp "$PROTOBUF_JAVA" -d "$OUT/classes" @"$OUT/java-sources.txt"
"$JAVA_HOME/bin/java" -cp "$OUT/classes:$PROTOBUF_JAVA" RegistryWireOracle "$OUT/java-vectors.tsv"
"$RUSTC" --edition=2021 -D warnings -L "dependency=$RUST_DEPS" --extern "prost_build=$PROST_BUILD_RLIB" "$here/gen.rs" -o "$OUT/gen"
"$OUT/gen" "$OUT/actual.descriptor" "$OUT/generated-rust"
cp "$here/registry_wire_oracle.rs" "$OUT/registry_wire_oracle.rs"
"$RUSTC" --edition=2021 -D warnings -L "dependency=$RUST_DEPS" -L "dependency=$(dirname "$META_PROTOCOL_RLIB")" --extern "prost=$PROST_RLIB" --extern "sha2=$SHA2_RLIB" --extern "meta_protocol=$META_PROTOCOL_RLIB" "$OUT/registry_wire_oracle.rs" -o "$OUT/registry-wire-oracle"
"$OUT/registry-wire-oracle" "$OUT/java-vectors.tsv" "$OUT/rust-vectors.tsv"
"$JAVA_HOME/bin/java" -cp "$OUT/classes:$PROTOBUF_JAVA" RegistryWireOracle check "$OUT/rust-vectors.tsv"
cmp "$OUT/java-vectors.tsv" "$OUT/rust-vectors.tsv"
python3 - "$OUT/java-vectors.tsv" "$here/vector-sha256.tsv" <<'PY'
from pathlib import Path
import sys,hashlib
vectors,manifest=map(Path,sys.argv[1:]);rows=[]
for line in vectors.read_text().splitlines():
 name,kind,expected,raw=line.split('\t');b=bytes.fromhex(raw);rows.append(f'{name}\t{kind}\t{expected}\t{len(b)}\t{hashlib.sha256(b).hexdigest()}')
if '\n'.join(rows)+'\n'!=manifest.read_text():raise SystemExit('generated canonical Registry vectors differ')
print('56 exact generated Registry vector identities; 2 additional strict raw cases; no actor or service qualification.')
PY
