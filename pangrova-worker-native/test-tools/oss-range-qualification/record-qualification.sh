#!/usr/bin/env bash
# Called only after every actual CMake qualification fixture succeeds.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
worker=$(cd -- "$here/../.." && pwd)
repository=$(cd -- "$worker/.." && pwd)
mapfile -t pin < "$here/sdk-source.lock"
[[ "${#pin[@]}" == 2 && "${pin[1]}" =~ ^[0-9a-f]{40}$ ]] || { echo "Invalid OSS SDK source pin" >&2; exit 1; }
ref="${pin[1]}"
work="$1"
source="$work/source-$ref"
source_archive="$work/sdk-source-$ref.tar"
sdk_archive="$2"
probe="$3"
map="$4"
compiler="$5"
build_type="$6"
protoc="$7"
curl="$8"
ssl="$9"
crypto="${10}"
curl_headers="${11}"
ssl_headers="${12}"
sdk_build=$(cd -- "$(dirname -- "$sdk_archive")/.." && pwd)
sdk_cache="$sdk_build/CMakeCache.txt"
sdk_commands="$sdk_build/compile_commands.json"
descriptor="$repository/.pangrova/scripts/proto-descriptors/canonical-v2.descriptor"
for item in "$source_archive" "$sdk_archive" "$probe" "$map" "$descriptor" "$curl" "$ssl" "$crypto" \
    "$sdk_cache" "$sdk_commands"; do
  [[ -s "$item" ]] || { echo "Missing actual OSS qualification input: $item" >&2; exit 1; }
done
[[ -d "$source/sdk/include" && -x "$compiler" && -x "$protoc" ]] || {
  echo "Missing actual OSS SDK headers or Native tools" >&2; exit 1;
}
[[ "$(git -C "$work/oss-sdk-${pin[0]}" rev-parse HEAD)" == "$ref" ]] || {
  echo "Original OSS SDK commit differs" >&2; exit 1;
}
# The actual upstream configuration must resolve the same concrete headers
# and libraries that the parent Native target selected. Merely passing a
# requested SDK CMake argument or finding a similarly named library is not proof.
cache_value() {
  awk -v key="$1" 'index($0,key ":")==1 {sub(/^[^=]*=/,"");print;found=1}
    END {if(!found)exit 1}' "$sdk_cache"
}
same_selected_file() {
  local value
  value=$(cache_value "$1")
  [[ -e "$value" && "$(realpath -- "$value")" == "$(realpath -- "$2")" ]] || {
    echo "SDK CMake resolved a different input: $1" >&2; exit 1;
  }
}
same_selected_file CMAKE_CXX_COMPILER "$compiler"
same_selected_file CURL_INCLUDE_DIR "$curl_headers"
same_selected_file CURL_LIBRARY_RELEASE "$curl"
same_selected_file OPENSSL_INCLUDE_DIR "$ssl_headers"
same_selected_file OPENSSL_SSL_LIBRARY "$ssl"
same_selected_file OPENSSL_CRYPTO_LIBRARY "$crypto"
# The actual compile commands are recorded without the full environment or
# repository credentials. Only explicit compiler paths/arguments are kept.
# Recreate exact source archive checksum from the immutable checkout. Never
# accept a generated source tree or a different dependency as original bytes.
expected=$(git -C "$work/oss-sdk-${pin[0]}" archive --format=tar "$ref" | sha256sum | cut -d' ' -f1)
actual=$(sha256sum "$source_archive" | cut -d' ' -f1)
[[ "$expected" == "$actual" ]] || { echo "Original OSS SDK source archive differs" >&2; exit 1; }
artifact="$work/artifact"
mkdir -- "$artifact"
cp -- "$source_archive" "$artifact/official-source.tar"
cp -- "$sdk_archive" "$artifact/libalibabacloud-oss-cpp-sdk.a"
cp -- "$probe" "$artifact/oss-range-probe"
cp -- "$map" "$artifact/probe-link.map"
cp -- "$sdk_commands" "$artifact/sdk-compile-commands.json"
tar --sort=name -czf "$artifact/sdk-headers.tar.gz" -C "$source/sdk/include" .
{
  printf 'qualification=private-isolated-oss-range\nsource.commit=%s\nsdk.tag=%s\nsdk.commit=%s\n' \
    "$(git -C "$repository" rev-parse HEAD)" "${pin[0]}" "$ref"
  printf 'build.type=%s\nplatform=%s\n' "$build_type" "$(uname -m)"
  printf 'source.archive.sha256=%s\ncanonical.descriptor.sha256=%s\n' "$actual" \
    "$(sha256sum "$descriptor" | cut -d' ' -f1)"
  printf 'compiler:\n'
  "$compiler" --version
  printf 'protoc:\n'
  "$protoc" --version
  printf 'selected Native transport inputs (verified against SDK CMake):\n'
  sha256sum "$curl" "$ssl" "$crypto"
  printf 'curl.headers=%s\nopenssl.headers=%s\n' \
    "$(realpath -- "$curl_headers")" "$(realpath -- "$ssl_headers")"
  printf 'actual probe dynamic linkage:\n'
  readelf -d "$probe"
} > "$artifact/provenance.txt"
