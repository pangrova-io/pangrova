#!/usr/bin/env bash
set -euo pipefail

# Compare source, not a caller-provided tag: Java and JNI must share one checkout.
if [[ $# -ne 2 ]]; then
    echo "Usage: verify-native-source.sh <expected-checkout> <native-checkout>" >&2
    exit 1
fi
expected="$1"
native_checkout="$2"
for relative in \
    pangrova-protocol/src/main/proto pangrova-protocol/src/main/proto-imports \
    .pangrova/scripts/proto-descriptors \
    pangrova-protocol/src/main/resources/function-contracts pangrova-protocol/tools/function-contracts \
    pangrova-velox/src pangrova-velox/cmake pangrova-velox/bin \
    pangrova-velox/patches pangrova-velox/tools/function-contracts \
    pangrova-velox/CMakeLists.txt pangrova-velox/CMakePresets.json \
    pangrova-velox/jni_exported_symbols.map pangrova-velox/jni_exported_symbols_macos.list \
    pangrova-velox/patch_flight_types.py \
    pangrova-velox/lance-ffi/src pangrova-velox/lance-ffi/include \
    pangrova-velox/filesystem-transport/build.rs \
    pangrova-velox/filesystem-transport/src pangrova-velox/filesystem-transport/Cargo.toml \
    pangrova-velox/lance-ffi/.cargo pangrova-velox/lance-ffi/build.rs \
    pangrova-velox/lance-ffi/Cargo.toml \
    pangrova-velox/lance-ffi/Cargo.lock pangrova-velox/lance-ffi/rust-toolchain.toml; do
    diff -rq -x __pycache__ "$expected/$relative" "$native_checkout/$relative"
done
