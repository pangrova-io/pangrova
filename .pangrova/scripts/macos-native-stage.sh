#!/usr/bin/env bash
# Seal and verify a completed macOS dependency stage, locally or on a compatible runner.
set -euo pipefail

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
operation="${1:-}"
stage="${2:-}"
bundle="${3:-}"
root="${PANGROVA_HOME:-$HOME/.pangrova}"
case "$operation" in
    pack|restore|restore-staged|verify-local) [[ $# == 3 ]] || die "Usage: $0 $operation core|sdk BUNDLE_DIR" ;;
    restore-cached) [[ $# == 3 && "$stage" == sdk ]] || die "Usage: $0 restore-cached sdk BUNDLE_DIR" ;;
    cache-key) [[ $# == 2 && "$stage" == sdk ]] || die "Usage: $0 cache-key sdk" ;;
    *) die "Unknown operation: $operation" ;;
esac
case "$stage" in core|sdk) ;; *) die "Unknown stage: $stage";; esac
[[ "$(uname -s)" == Darwin ]] || die "Native stage bundles are macOS only"
: "${GITHUB_RUN_ID:?missing GitHub run identity}"
: "${GITHUB_SHA:?missing revision identity}"
: "${GITHUB_WORKSPACE:?missing workspace path}"
: "${PANGROVA_LLVM_PREFIX:?missing selected compiler}"
: "${PANGROVA_FLEX_PREFIX:?missing qualified Flex prefix}"
: "${SDKROOT:?missing selected macOS SDK}"
: "${MACOSX_DEPLOYMENT_TARGET:?missing macOS deployment target}"

toolchain_identity() {
    printf '%s\n' "workspace=$GITHUB_WORKSPACE" "prefix=$root" "architecture=$(uname -m)" \
        "sdk=$SDKROOT" "compiler=$PANGROVA_LLVM_PREFIX" "deployment=$MACOSX_DEPLOYMENT_TARGET"
    sw_vers -buildVersion
    xcodebuild -version
    "$PANGROVA_LLVM_PREFIX/bin/clang++" --version
    LC_ALL=C shasum -a 256 "$PANGROVA_LLVM_PREFIX/bin/clang++"
    xcrun --sdk macosx --show-sdk-version
    printf '%s\n' "flex=$PANGROVA_FLEX_PREFIX"
    "$PANGROVA_FLEX_PREFIX/bin/flex" --version
    LC_ALL=C shasum -a 256 "$PANGROVA_FLEX_PREFIX/bin/flex" "$PANGROVA_FLEX_PREFIX/include/FlexLexer.h"
    if [[ -s "$PANGROVA_FLEX_PREFIX/lib/libfl.a" ]]; then
        LC_ALL=C shasum -a 256 "$PANGROVA_FLEX_PREFIX/lib/libfl.a"
    else
        LC_ALL=C shasum -a 256 "$PANGROVA_FLEX_PREFIX/lib/libfl.dylib"
    fi
    brew list --versions openssl@3 libevent
}

same_run_identity() {
    printf '%s\n' 'pangrova-macos-native-stage-v4' "stage=$stage" \
        "run=$GITHUB_RUN_ID" "revision=$GITHUB_SHA"
    toolchain_identity
}

cache_identity() (
    export LC_ALL=C
    printf '%s\n' 'pangrova-macos-sdk-cache-v2' "runner-image=${ImageVersion:-unknown}"
    toolchain_identity
    cd "$GITHUB_WORKSPACE"
    git ls-files -z -- .pangrova/scripts/macos-native-stage.sh \
        .github/actions/setup-native-build .github/actions/setup-macos-native-cache \
        .github/actions/prepare-macos-native-sdk .github/workflows/macos-native-sdk.yml \
        pangrova-velox/dependency-versions.txt pangrova-velox/arrow_unexported_symbols_macos.list \
        pangrova-velox/patch_flight_types.py pangrova-velox/patches \
        pangrova-velox/bin/setup-native-build-env.sh \
        pangrova-velox/bin/apply-velox-patches.sh \
        pangrova-velox/bin/materialize-velox-patch.py \
        pangrova-velox/bin/isolate-arrow-macos-exports.py \
        pangrova-velox/bin/record-function-provenance.sh \
        pangrova-velox/bin/resolve-darwin-libevent.sh \
        pangrova-velox/bin/resolve-darwin-openssl.sh \
        pangrova-velox/bin/prepare-aws-sdk-source.sh \
        pangrova-velox/bin/prepare-boost-source.sh \
        pangrova-velox/cmake/dependency-checks pangrova-velox/tools/function-contracts \
        pangrova-protocol/tools/function-contracts \
        pangrova-protocol/src/main/resources/function-contracts/execution-selection.json \
        | xargs -0 shasum -a 256
)

if [[ "$operation" == cache-key ]]; then
    cache_identity | shasum -a 256 | cut -d' ' -f1
    exit
fi

printf 'macOS Native stage %s %s on runner image %s\n' "$stage" "$operation" "${ImageVersion:-unknown}"

require_file() {
    [[ -f "$root/$1" && -s "$root/$1" ]] || die "Stage $stage lacks required output: $1"
}

require_architecture() {
    xcrun lipo "$root/$1" -verify_arch "$(uname -m)" \
        || die "Stage $stage has an incompatible binary architecture: $1"
}

require_executable() {
    require_file "$1"
    [[ -x "$root/$1" ]] || die "Stage $stage required tool is not executable: $1"
    require_architecture "$1"
}

verify_outputs() {
    require_executable native-deps/bin/protoc
    require_executable native-deps/bin/grpc_cpp_plugin
    require_file native-deps/lib/cmake/protobuf/protobuf-config.cmake
    require_file native-deps/lib/cmake/grpc/gRPCConfig.cmake
    require_file native-deps/lib/cmake/re2/re2Config.cmake
    require_file native-deps/lib/libre2.a
    require_file velox/velox/core/PlanNode.h
    require_file velox/deps-install/lib/libfolly.a
    require_file velox/deps-install/.pangrova-folly-alignment
    require_file velox/deps-install/.pangrova-fbthrift-ready
    require_file velox/deps-install/lib/cmake/Snappy/SnappyConfig.cmake
    require_file velox/deps-install/lib/libsnappy.a
    require_file velox/deps-install/lib/cmake/AWSSDK/AWSSDKConfig.cmake
    [[ -d "$root/velox/.git" ]] || die "Velox source provenance checkout is absent"
    require_architecture native-deps/lib/libre2.a
    require_architecture velox/deps-install/lib/libfolly.a
    if [[ "$stage" == sdk ]]; then
        require_file native-deps/lib/libarrow_flight.dylib
        require_file velox/_build/release/lib/libvelox.a
        require_file velox/_build/release/lib/libvelox.a.pangrova-provenance
        require_file velox/_build/release/CMakeCache.txt
        require_architecture native-deps/lib/libarrow_flight.dylib
        require_architecture velox/_build/release/lib/libvelox.a
    fi
}

local_prefix_identity() {
    python3 - "$root" "$stage" "${PANGROVA_MACOS_STAGE_ARCHIVES:-0}" <<'PYTHON'
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import unicodedata

root = Path(sys.argv[1])
include_archives = sys.argv[2] == "core" and sys.argv[3] == "1"

# APFS preserves the spelling of Unicode filenames but compares their
# canonical equivalents. The archive handoff may restore a decomposed name.
# Normalize only member keys, never filesystem lookup paths or symlink targets.
def canonical_name(name):
    name.encode("utf-8", errors="strict")
    normalized = unicodedata.normalize("NFC", name)
    if normalized in ("", ".", "..") or "/" in normalized or "\x00" in normalized:
        raise ValueError(f"Invalid local stage member name: {name!r}")
    return normalized

def emit(path, relative):
    if (path.name.endswith((".o", ".obj"))
            or (relative == "velox/archive-cache" and not include_archives)):
        return
    info = path.lstat()
    mode = stat.S_IMODE(info.st_mode)
    if stat.S_ISLNK(info.st_mode):
        record = (relative, "symlink", mode, os.readlink(path))
    elif stat.S_ISDIR(info.st_mode):
        record = (relative, "directory", mode)
    elif stat.S_ISREG(info.st_mode):
        with path.open("rb") as stream:
            record = (relative, "file", mode, info.st_size,
                      hashlib.file_digest(stream, "sha256").hexdigest())
    else:
        raise ValueError(f"Unsupported local stage member: {relative}")
    print(json.dumps(record, ensure_ascii=True, separators=(",", ":")))
    if record[1] == "directory":
        children = {}
        for child in path.iterdir():
            name = canonical_name(child.name)
            if name in children:
                raise ValueError(f"Ambiguous normalized stage member: {relative}/{name}")
            children[name] = child
        for name in sorted(children):
            emit(children[name], f"{relative}/{name}")

for directory in ("native-deps", "velox"):
    emit(root / directory, directory)
PYTHON
}

# Hash every member before comparing. A streaming cmp can terminate its producer
# on the first difference, losing the diagnostic and conflating mismatch with
# generation failure. Keep the complete seal comparison and report only the
# first divergent identity record (not file contents).
verify_local_prefix_identity() (
    local actual
    actual="$(mktemp "${TMPDIR:-/tmp}/pangrova-macos-prefix.XXXXXX")" || exit 1
    trap 'rm -f -- "$actual"' EXIT
    local_prefix_identity > "$actual" || exit 1
    python3 - "$bundle/local-prefix.identity" "$actual" <<'PYTHON'
from itertools import zip_longest
import sys

with open(sys.argv[1], "rb") as expected, open(sys.argv[2], "rb") as actual:
    for number, (sealed, restored) in enumerate(zip_longest(expected, actual), 1):
        if sealed != restored:
            def describe(record):
                return repr(record[:1024]) if record is not None else "<missing>"
            print(f"Stage identity record {number} differs: "
                  f"sealed={describe(sealed)} actual={describe(restored)}", file=sys.stderr)
            sys.exit(1)
PYTHON
)

if [[ "$operation" == pack ]]; then
    verify_outputs
    mkdir -p "$bundle"
    same_run_identity > "$bundle/identity.txt"
    cache_identity > "$bundle/cache-identity.txt"
    exclusions=(--exclude='*.o' --exclude='*.obj')
    # The scheduled baseline publishes its source archive cache for diagnostics.
    # Ordinary SDK and test consumers require only installed and generated files.
    if [[ "$stage" == core && "${PANGROVA_MACOS_STAGE_ARCHIVES:-0}" == 1 ]]; then
        [[ -d "$root/velox/archive-cache" ]] || die "Required Velox source archives are absent"
    else
        exclusions+=(--exclude='velox/archive-cache')
    fi
    if [[ "${PANGROVA_MACOS_LOCAL_STAGE:-0}" == 1 ]]; then
        local_prefix_identity > "$bundle/local-prefix.identity"
    fi
    tar -czf "$bundle/prefix.tar.gz" "${exclusions[@]}" -C "$root" native-deps velox
    if [[ "${PANGROVA_MACOS_LOCAL_STAGE:-0}" == 1 ]]; then
        (cd "$bundle" && shasum -a 256 prefix.tar.gz local-prefix.identity identity.txt cache-identity.txt > prefix.sha256)
    else
        (cd "$bundle" && shasum -a 256 prefix.tar.gz > prefix.sha256)
    fi
    du -h "$bundle/prefix.tar.gz"
else
    [[ -f "$bundle/identity.txt" ]] || die "Stage $stage lacks its identity receipt"
    if [[ "$operation" == restore-cached ]]; then
        [[ -s "$bundle/cache-identity.txt" ]] || die "Cached SDK lacks its dependency identity"
        if ! cache_identity | diff -u "$bundle/cache-identity.txt" - >&2; then
            die "Cached SDK dependency inputs, runner image or toolchain do not match"
        fi
    elif ! same_run_identity | diff -u "$bundle/identity.txt" - >&2; then
        die "Stage $stage revision, run, architecture or toolchain does not match"
    fi
    if [[ "$operation" == restore-staged || "$operation" == restore-cached ]]; then
        [[ -s "$bundle/cache-identity.txt" ]] || die "Staged dependency identity is absent"
        cache_identity | diff -u "$bundle/cache-identity.txt" - >&2 \
            || die "Staged dependency inputs, runner image or toolchain do not match"
        # Require every sealed receipt, not merely whatever entries happen to exist.
        [[ "$(wc -l < "$bundle/prefix.sha256" | tr -d ' ')" == 4 ]] \
            || die "Staged checksum receipt has an unexpected number of entries"
        for member in prefix.tar.gz local-prefix.identity identity.txt cache-identity.txt; do
            [[ "$(awk -v name="$member" '$2 == name && length($1) == 64 && $1 !~ /[^0-9a-f]/ {count++} END {print count+0}' "$bundle/prefix.sha256")" == 1 ]] \
                || die "Staged checksum receipt does not bind $member"
        done
    fi
    (cd "$bundle" && shasum -a 256 -c prefix.sha256)
    if [[ "$operation" == verify-local ]]; then
        [[ -s "$bundle/local-prefix.identity" ]] || die "Local stage lacks its sealed prefix identity"
        grep -Eq '^[0-9a-f]{64}  local-prefix\.identity$' "$bundle/prefix.sha256" \
            || die "Local stage prefix identity is not included in the archive checksum receipt"
        verify_local_prefix_identity \
            || die "Local stage members differ from the sealed prefix"
        verify_outputs
        exit 0
    fi
    # Never merge a stage into another restored/partially built SDK tree.
    [[ ! -e "$root/native-deps" && ! -e "$root/velox" ]] \
        || die "Stage $stage requires a fresh dependency prefix"
    mkdir -p "$root"
    # Preserve the exact sealed member mode even when the consumer has a
    # different umask. The full identity is still verified after extraction.
    tar -xzpf "$bundle/prefix.tar.gz" -C "$root"
    if [[ "$operation" == restore-staged || "$operation" == restore-cached ]]; then
        verify_local_prefix_identity \
            || die "Restored stage members differ from the sealed prefix"
    fi
    verify_outputs
fi
