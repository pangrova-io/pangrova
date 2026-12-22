#!/usr/bin/env bash
# ==============================================================================
# build-lance-ffi.sh — Build the official Lance 15 C FFI static library
#
# Produces liblance_c_ffi.a in pangrova-lance/target/<target>/release/
# The CMake build (FindLanceCFFI.cmake) auto-detects this location.
#
# Usage:
#   ./bin/build-lance-ffi.sh              # Build for host platform
#   ./bin/build-lance-ffi.sh --all        # Build for all supported targets
#   ./bin/build-lance-ffi.sh --target <t> # Build for specific target triple
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LANCE_FFI_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

die() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

if [ ! -f "${LANCE_FFI_DIR}/Cargo.toml" ]; then
  die "pangrova-lance/Cargo.toml not found at ${LANCE_FFI_DIR}"
fi

command -v cargo >/dev/null 2>&1 || die "cargo not found; install the pinned Rust toolchain"
command -v rustc >/dev/null 2>&1 || die "rustc not found; install the pinned Rust toolchain"

detect_host_target() {
  local os arch
  os="$(uname -s)"
  arch="$(uname -m)"
  case "${os}" in
    Darwin)
      case "${arch}" in
        arm64|aarch64) echo "aarch64-apple-darwin" ;;
        x86_64)        echo "x86_64-apple-darwin" ;;
        *)             die "Unsupported macOS architecture: ${arch}" ;;
      esac
      ;;
    Linux)
      case "${arch}" in
        x86_64)  echo "x86_64-unknown-linux-gnu" ;;
        aarch64) echo "aarch64-unknown-linux-gnu" ;;
        *)       die "Unsupported Linux architecture: ${arch}" ;;
      esac
      ;;
    *)
      die "Unsupported operating system: ${os}"
      ;;
  esac
}

ALL_TARGETS=(
  "aarch64-apple-darwin"
  "x86_64-apple-darwin"
  "x86_64-unknown-linux-gnu"
  "aarch64-unknown-linux-gnu"
)

require_supported_target() {
  local requested="$1"
  local supported
  for supported in "${ALL_TARGETS[@]}"; do
    if [ "${requested}" = "${supported}" ]; then
      return 0
    fi
  done
  die "Unsupported Lance C FFI target: ${requested}"
}

build_target() {
  local target="$1"
  require_supported_target "${target}"
  echo "=== Building Lance C FFI for ${target} ==="
  cd "${LANCE_FFI_DIR}"
  if [[ "${target}" == *-apple-darwin ]]; then
    export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-13.0}"
  fi
  local build_log input_capture source_root lib_path
  local -a cargo_command
  source_root="$(cd "${SCRIPT_DIR}/../.." && pwd)"
  lib_path="target/${target}/release/liblance_c_ffi.a"
  cargo_command=(cargo build --color never --locked --offline --release --target "$target")
  if [[ "$RECORD_LINK_FLAGS" == true ]]; then
    [[ "$target" == x86_64-unknown-linux-gnu ]] || die "Recording link flags requires the official Linux x86-64 qualifier"
    if [[ -e "$lib_path" || -e "$lib_path.provenance.json" ]]; then
      # A validated warm archive is the same result. Never overwrite it to
      # elicit a missing compiler note or accept a stale link receipt.
      python3 "${SCRIPT_DIR}/lance-ffi-provenance.py" read-link-flags \
        --root "$source_root" --archive "$lib_path" --header include/lance_c_ffi.h --target "$target" >/dev/null
      echo "  OK: reusing verified ${lib_path} and its recorded release link flags"
      return
    fi
    cargo_command=(cargo rustc --color never --locked --offline --release --target "$target"
                   --lib -- --print native-static-libs)
  fi
  input_capture="$(mktemp "${TMPDIR:-/tmp}/pangrova-lance-inputs.XXXXXX")"
  python3 "${SCRIPT_DIR}/lance-ffi-provenance.py" capture \
    --root "$source_root" --capture "$input_capture"
  if ! cargo fetch --color never --locked --target "$target"; then
    die "Lance dependency acquisition failed for $target"
  fi
  if ! cargo metadata --locked --offline --format-version 1 --filter-platform "$target" \
      | python3 "${SCRIPT_DIR}/lance-ffi-provenance.py" verify-official-resolution --root "$source_root"; then
    die "Cargo did not resolve the verified official Lance SDK for $target"
  fi
  build_log="$(mktemp "${TMPDIR:-/tmp}/pangrova-lance-build.XXXXXX")"
  if ! "${cargo_command[@]}" 2>&1 | tee "$build_log"; then
    die "Lance compilation failed; diagnostics retained at ${build_log}"
  fi
  if grep -Eq '^warning(\[|:)' "$build_log"; then
    die "Lance compilation emitted warnings; diagnostics retained at ${build_log}"
  fi
  if [ -f "${lib_path}" ]; then
    if [[ "$RECORD_LINK_FLAGS" == true ]]; then
      python3 "${SCRIPT_DIR}/lance-ffi-provenance.py" seal \
        --root "$source_root" --capture "$input_capture" \
        --archive "$lib_path" --header include/lance_c_ffi.h --target "$target" --link-log "$build_log"
    else
      python3 "${SCRIPT_DIR}/lance-ffi-provenance.py" seal \
        --root "$source_root" --capture "$input_capture" \
        --archive "$lib_path" --header include/lance_c_ffi.h --target "$target"
    fi
    rm -- "$input_capture" "$build_log"
    local size
    size=$(du -h "${lib_path}" | cut -f1)
    echo "  OK: ${lib_path} (${size})"
  else
    echo "  ERROR: ${lib_path} not found after build"
    exit 1
  fi
}

TARGET=""
BUILD_ALL=false
RECORD_LINK_FLAGS=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --record-native-link-flags)
      RECORD_LINK_FLAGS=true
      shift
      ;;
    --all)
      BUILD_ALL=true
      shift
      ;;
    --target)
      [ $# -ge 2 ] || die "--target requires a target triple"
      TARGET="$2"
      shift 2
      ;;
    -h|--help)
      sed -n '2,12p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      die "Unknown argument: $1"
      ;;
  esac
done

if [[ "$BUILD_ALL" == true && "$RECORD_LINK_FLAGS" == true ]]; then
  die "The Linux x86-64 qualification receipt is a single-target operation"
fi

if [ "${BUILD_ALL}" = true ]; then
  for t in "${ALL_TARGETS[@]}"; do
    build_target "${t}"
  done
elif [ -n "${TARGET}" ]; then
  build_target "${TARGET}"
else
  build_target "$(detect_host_target)"
fi

echo "=== Lance C FFI build complete ==="
