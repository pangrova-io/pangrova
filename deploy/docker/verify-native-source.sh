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
    pangrova-lance/src pangrova-lance/include pangrova-lance/bin \
    pangrova-filesystem/pangrova-filesystem-native/build.rs \
    pangrova-filesystem/pangrova-filesystem-native/src pangrova-filesystem/pangrova-filesystem-native/include \
    pangrova-filesystem/pangrova-filesystem-native/Cargo.toml \
    pangrova-lance/.cargo pangrova-lance/build.rs \
    pangrova-lance/Cargo.toml \
    pangrova-lance/Cargo.lock pangrova-lance/rust-toolchain.toml; do
    diff -rq -x __pycache__ "$expected/$relative" "$native_checkout/$relative"
done
