#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${PROTOC:?Set PROTOC to the pinned official protoc 36.2 binary}"
[[ "$("$PROTOC" --version)" == "libprotoc 36.2" ]]
[[ "$(rustc --version)" == "rustc 1.98.1 "* ]]
certdir="$(mktemp -d)"
trap 'rm -rf -- "$certdir"' EXIT
umask 077
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=V17 R0 ephemeral test CA' -keyout "$certdir/ca.key" -out "$certdir/ca.pem" > "$certdir/generate.log" 2>&1
for side in server client; do
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$side" -keyout "$certdir/$side.key" -out "$certdir/$side.csr" >> "$certdir/generate.log" 2>&1
  if [[ "$side" == server ]]; then
    printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n' > "$certdir/$side.ext"
  else
    printf 'extendedKeyUsage=clientAuth\n' > "$certdir/$side.ext"
  fi
  openssl x509 -req -in "$certdir/$side.csr" -CA "$certdir/ca.pem" -CAkey "$certdir/ca.key" -CAcreateserial -days 2 -extfile "$certdir/$side.ext" -out "$certdir/$side.pem" >> "$certdir/generate.log" 2>&1
done
export PANGROVA_R0_CERT_DIR="$certdir"
case "${1:-}" in
  "") cargo test --locked --no-default-features --lib ;;
  --native) cargo test --locked --no-default-features --features rocksdb-probe --lib ;;
  --native-release) cargo test --locked --release --no-default-features --features rocksdb-probe --lib ;;
  *) echo "Usage: bash run-core-probe.sh [--native|--native-release]" >&2; exit 2 ;;
esac
