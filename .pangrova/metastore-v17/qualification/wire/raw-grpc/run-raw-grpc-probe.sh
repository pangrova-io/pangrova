#!/usr/bin/env bash
# Isolated strict transport qualification; no product service or consensus claim.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${OUT:?new empty output directory required}"
: "${PROTO_ROOT:?sole S05 proto directory required}"
: "${PROTOC:?pinned protoc36.2 required}"
: "${RUSTC:?pinned Rust1.98.1 required}"
: "${R0_LOCK:?exact verified R0 lock required}"
: "${RUST_DEPS:?read-only selected R0 dependency directory required}"
: "${PROST_RLIB:?exact selected Prost runtime required}"
: "${TONIC_RLIB:?exact selected Tonic runtime required}"
: "${TOKIO_RLIB:?exact selected Tokio runtime required}"
: "${TOKIO_STREAM_RLIB:?exact selected Tokio Stream runtime required}"
: "${TONIC_PROST_BUILD_RLIB:?exact selected Tonic codegen required}"
[[ "$("$PROTOC" --version)" == 'libprotoc 36.2' ]]
[[ "$("$RUSTC" --version)" == 'rustc 1.98.1 '* ]]
proto="$PROTO_ROOT/pangrova/protocol/meta/v1/execution_anchor_read.proto"
python3 - "$R0_LOCK" "$proto" <<'PY'
import hashlib,pathlib,sys
expected=["47b81c7b392c15c10f58b0208d5960c2a5245cece994958d1a2ac3173b2be4b2","2c6a1d7c7c246e94c9de141457d87883a763e404e878be0f20beba1b492576da"]
for path,digest in zip(sys.argv[1:],expected):
    if hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()!=digest:
        raise SystemExit("exact selected lock or sole S05 proto differs")
PY
mkdir -p "$OUT"
[[ -z "$(find "$OUT" -mindepth 1 -maxdepth 1 -print -quit)" ]]
mkdir "$OUT/generated"
cp "$here/canonical_codec.rs" "$here/raw_grpc_test.rs" "$OUT/"
export PROTOC
"$RUSTC" --edition=2021 -L "dependency=$RUST_DEPS" --extern "tonic_prost_build=$TONIC_PROST_BUILD_RLIB" "$here/gen_strict_grpc.rs" -o "$OUT/gen"
"$OUT/gen" "$proto" "$PROTO_ROOT" "$OUT/generated"
[[ "$(grep -c 'crate::canonical_codec::CanonicalCodec::default' "$OUT/generated/pangrova.protocol.meta.v1.rs")" -eq 2 ]]
! grep -q 'tonic_prost::ProstCodec::default' "$OUT/generated/pangrova.protocol.meta.v1.rs"
"$RUSTC" --edition=2021 --test -D warnings -L "dependency=$RUST_DEPS" --extern "prost=$PROST_RLIB" --extern "tonic=$TONIC_RLIB" --extern "tokio=$TOKIO_RLIB" --extern "tokio_stream=$TOKIO_STREAM_RLIB" "$OUT/raw_grpc_test.rs" -o "$OUT/raw-grpc-test"
certdir="$(mktemp -d)";trap 'rm -rf -- "$certdir"' EXIT;umask 077
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=V17 raw ingress ephemeral test CA' -keyout "$certdir/ca.key" -out "$certdir/ca.pem" >"$certdir/generate.log" 2>&1
for side in server client;do
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$side" -keyout "$certdir/$side.key" -out "$certdir/$side.csr" >>"$certdir/generate.log" 2>&1
  if [[ "$side" == server ]];then printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n' >"$certdir/$side.ext";else printf 'extendedKeyUsage=clientAuth\n' >"$certdir/$side.ext";fi
  openssl x509 -req -in "$certdir/$side.csr" -CA "$certdir/ca.pem" -CAkey "$certdir/ca.key" -CAcreateserial -days 2 -extfile "$certdir/$side.ext" -out "$certdir/$side.pem" >>"$certdir/generate.log" 2>&1
done
PANGROVA_R0_CERT_DIR="$certdir" "$OUT/raw-grpc-test" --nocapture | tee "$OUT/test.log"
