#!/usr/bin/env bash
# Isolated qualification only. No service is started, and no product source is changed.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${SOURCE_REPO:?original Pangrova Git checkout required}"
: "${OUT:?new empty output directory required}"
: "${PROTOC:?pinned protoc36.2 required}"
: "${PROTOC_GEN_GRPC_JAVA:?pinned grpc-java1.76.0 generator required}"
: "${JAVA_HOME:?pinned JDK17 required}"
: "${PROTOBUF_JAVA_JAR:?pinned protobuf-java4.36.2 required}"
: "${GRPC_JAVA_CP:?same original grpc-java1.76.0 dependencies required}"
: "${RUSTC:?pinned Rust1.98.1 required}"
: "${R0_LOCK:?exact locked R0 probe Cargo.lock required}"
: "${RUST_DEPS:?read-only dependency directory from exact locked R0 probe required}"
: "${PROST_RLIB:?matching Prost0.14.6 runtime required}"
: "${PROST_BUILD_RLIB:?matching Prost-build0.14.6 required}"
: "${TONIC_RLIB:?matching Tonic0.14.11 required}"
: "${TONIC_PROST_RLIB:?matching Tonic-prost0.14.11 required}"
: "${TONIC_PROST_BUILD_RLIB:?matching Tonic-prost-build0.14.11 required}"
export PROTOC
base=21d5bdfc80b46f3a6c75f0af0f29e894badd2674
[[ "$("$PROTOC" --version)" == 'libprotoc 36.2' ]]
[[ "$("$RUSTC" --version)" == 'rustc 1.98.1 '* ]]
[[ "$("$JAVA_HOME/bin/javac" -version)" == 'javac 17.'* ]]
python3 - "$R0_LOCK" <<'LOCKCHECK'
import hashlib, pathlib, sys
expected = "47b81c7b392c15c10f58b0208d5960c2a5245cece994958d1a2ac3173b2be4b2"
if hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest() != expected:
    raise SystemExit("R0 dependency lock mismatch")
LOCKCHECK
mkdir -p "$OUT"
[[ -z "$(find "$OUT" -mindepth 1 -maxdepth 1 -print -quit)" ]] || { echo 'Output directory must be empty'; exit 1; }
OUT="$(cd "$OUT" && pwd)"
mkdir -p "$OUT"/{java-generated,grpc-java-generated,rust-generated,grpc-rust-generated,classes,original}
proto_root="$SOURCE_REPO/pangrova-protocol/src/main/proto"
proto="$proto_root/pangrova/protocol/meta/v1/meta_service.proto"
types="$proto_root/pangrova/protocol/meta/v1/meta_types.proto"
"$PROTOC" -I "$proto_root" --java_out="$OUT/java-generated" --descriptor_set_out="$OUT/anchor.descriptor" --include_imports "$proto" "$types"
python3 - "$OUT/anchor.descriptor" <<'DESCHECK'
import hashlib, pathlib, sys
expected = "932860c344e11c57dbff3d3cd2539acd38cb7fd1c69a4393116b6a3366c2ed94"
if hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest() != expected:
    raise SystemExit("Canonical Meta anchor descriptor mismatch")
DESCHECK
"$PROTOC" -I "$proto_root" --plugin=protoc-gen-grpc-java="$PROTOC_GEN_GRPC_JAVA" --grpc-java_out="$OUT/grpc-java-generated" "$proto"
for path in \
  pangrova-common/src/main/java/org/pangrova/common/api/annotation/Stable.java \
  pangrova-common/src/main/java/org/pangrova/common/validation/Preconditions.java \
  pangrova-execution/pangrova-execution-api/src/main/java/org/pangrova/execution/api/ownership/ExecutionAnchor.java; do
  git -C "$SOURCE_REPO" show "$base:$path" > "$OUT/original/${path##*/}"
done
mapfile_compat() { while IFS= read -r line; do java_sources+=("$line"); done; }
java_sources=()
mapfile_compat < <(find "$OUT/java-generated" -name '*.java' | sort)
"$JAVA_HOME/bin/javac" --release 17 -cp "$PROTOBUF_JAVA_JAR" -d "$OUT/classes" "${java_sources[@]}" "$OUT/original/Stable.java" "$OUT/original/Preconditions.java" "$OUT/original/ExecutionAnchor.java" "$here/AnchorWireOracle.java"
java_sources=()
mapfile_compat < <(find "$OUT/grpc-java-generated" -name '*.java' | sort)
"$JAVA_HOME/bin/javac" --release 17 -cp "$OUT/classes:$PROTOBUF_JAVA_JAR:$GRPC_JAVA_CP" -d "$OUT/classes" "${java_sources[@]}"
"$RUSTC" --edition=2021 "$here/gen.rs" -L "dependency=$RUST_DEPS" --extern "prost_build=$PROST_BUILD_RLIB" -o "$OUT/gen"
"$OUT/gen" "$proto" "$proto_root" "$OUT/rust-generated"
"$RUSTC" --edition=2021 "$here/gen_grpc.rs" -L "dependency=$RUST_DEPS" --extern "tonic_prost_build=$TONIC_PROST_BUILD_RLIB" -o "$OUT/gen-grpc"
"$OUT/gen-grpc" "$proto" "$proto_root" "$OUT/grpc-rust-generated"
"$RUSTC" --edition=2021 --crate-name anchor_grpc --crate-type lib --emit=metadata -D warnings -L "dependency=$RUST_DEPS" --extern "prost=$PROST_RLIB" --extern "tonic=$TONIC_RLIB" --extern "tonic_prost=$TONIC_PROST_RLIB" "$OUT/grpc-rust-generated/pangrova.protocol.meta.v1.rs" -o "$OUT/anchor-grpc.rmeta"
cp "$here/anchor_wire_oracle.rs" "$OUT/anchor_wire_oracle.rs"
"$RUSTC" --edition=2021 "$OUT/anchor_wire_oracle.rs" -D warnings -L "dependency=$RUST_DEPS" --extern "prost=$PROST_RLIB" -o "$OUT/anchor-wire-oracle"
"$JAVA_HOME/bin/java" -cp "$OUT/classes:$PROTOBUF_JAVA_JAR" AnchorWireOracle write "$OUT/java-vectors.tsv"
"$OUT/anchor-wire-oracle" write "$OUT/rust-vectors.tsv"
"$OUT/anchor-wire-oracle" verify "$OUT/java-vectors.tsv"
"$JAVA_HOME/bin/java" -cp "$OUT/classes:$PROTOBUF_JAVA_JAR" AnchorWireOracle verify "$OUT/rust-vectors.tsv"
cmp "$OUT/java-vectors.tsv" "$OUT/rust-vectors.tsv"
cmp "$here/golden-vectors.tsv" "$OUT/java-vectors.tsv"
echo 'Actual generated message/stub qualification only; no RPC service or original authority activation.'
