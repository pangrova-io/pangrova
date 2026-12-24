#!/usr/bin/env bash
# Transfer the completed UBSan release dependency cohort between two Linux CI runners.
set -euo pipefail

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
[[ $# == 2 ]] || die "Usage: $0 pack|restore BUNDLE_DIR"
operation="$1"
bundle="$2"
root="$HOME/.pangrova"
[[ "$(uname -s)" == Linux ]] || die "UBSan release stage bundles are Linux only"
: "${GITHUB_RUN_ID:?missing GitHub run identity}"
: "${GITHUB_SHA:?missing revision identity}"
: "${GITHUB_WORKSPACE:?missing workspace path}"
: "${RUNNER_TEMP:?missing runner temporary directory}"
: "${CC:?missing selected C compiler}"
: "${CXX:?missing selected C++ compiler}"

fingerprint() {
    printf '%s\n' 'pangrova-linux-ubsan-release-stage-v1' \
        "attempt=${GITHUB_RUN_ATTEMPT:?missing GitHub run attempt}" "run=$GITHUB_RUN_ID" "revision=$GITHUB_SHA" "workspace=$GITHUB_WORKSPACE" \
        "prefix=$root" "architecture=$(uname -m)"
    (. /etc/os-release; printf 'distribution=%s:%s\n' "$ID" "$VERSION_ID")
    "$CC" -dumpfullversion
    "$CXX" -dumpfullversion
    "$CXX" -dumpmachine
    cmake --version
    dpkg-query -W -f '${binary:Package}=${Version}\n' libc6 libstdc++6 libubsan1 libssl3t64 libcurl4t64 libunwind8
}

verify_outputs() {
    local file
    for file in env.sh velox/scripts/setup-ubuntu.sh velox/velox/core/PlanNode.h \
        velox/_build/release/CMakeCache.txt velox/_build/release/lib/libvelox.a \
        velox/_build/release/lib/libvelox.a.pangrova-provenance \
        native-deps/lib/libprotobuf.a native-deps/lib/libgrpc.a; do
        [[ -s "$root/$file" ]] || die "UBSan release stage lacks required output: $file"
    done
    [[ -d "$root/velox/.git" ]] || die "Velox source provenance checkout is absent"
    grep -Fxq 'CMAKE_BUILD_TYPE:STRING=Release' "$root/velox/_build/release/CMakeCache.txt" \
        || die "UBSan release Velox archive must retain the original Release configuration"
    [[ -s /usr/local/lib/cmake/AWSSDK/AWSSDKConfig.cmake ]] \
        || die "UBSan release stage lacks the Velox AWS SDK installation"
}

case "$operation" in
    pack)
        verify_outputs
        marker="$RUNNER_TEMP/ubsan-before-dependencies"
        [[ -f "$marker" ]] || die "Missing marker for the Velox installation"
        mkdir -p "$bundle"
        fingerprint > "$bundle/identity.txt"
        # Keep the Velox source identity, generated dependencies and installed
        # libraries. Downstream CMake does not compile the Velox object tree.
        tar -C "$root" --zstd -cf "$bundle/dependencies.tar.zst" \
            --exclude='*.o' --exclude='*.obj' --exclude='velox/archive-cache' \
            --exclude='velox/deps-download' \
            env.sh native-deps velox
        # Velox's pinned Linux installer writes to /usr/local. Preserve its
        # actual install paths and symlinks without copying the runner image.
        # ctime includes installed headers that retain the source archive mtime.
        (
            cd /usr/local
            find bin include lib share -xdev \( -type f -o -type l \) -cnewer "$marker" -print0 \
                | tar --zstd -cf "$bundle/velox-install.tar.zst" --null --files-from=-
        )
        (cd "$bundle" && sha256sum dependencies.tar.zst velox-install.tar.zst > sha256sums)
        du -h "$bundle"/*.tar.zst
        ;;
    restore)
        # Compare the installed toolchain and runtime ABI. Image build numbers
        # can differ while the distribution, compiler and libraries still match.
        expected=$(mktemp)
        trap 'rm -f "$expected"' EXIT
        fingerprint > "$expected"
        if ! diff -u "$bundle/identity.txt" "$expected" >&2; then
            die "UBSan release stage revision, run, architecture or toolchain does not match"
        fi
        (cd "$bundle" && sha256sum dependencies.tar.zst velox-install.tar.zst | diff -u sha256sums -)
        for path in env.sh native-deps velox; do
            [[ ! -e "$root/$path" && ! -L "$root/$path" ]] \
                || die "UBSan release stage requires a fresh dependency prefix: $path"
        done
        mkdir -p "$root"
        tar -C "$root" --zstd --no-same-owner -xf "$bundle/dependencies.tar.zst"
        # Reinstall the pinned system packages, including their runtime libraries.
        # The compiled Velox install is restored from the same-run archive.
        (
            cd "$root/velox"
            sudo apt-get install -y libunwind-dev build-essential python3-pip ccache curl ninja-build checkinstall git pkg-config libtool wget
            bash scripts/setup-ubuntu.sh install_velox_deps_from_apt install_faiss_deps
        )
        sudo tar -C /usr/local --zstd --no-same-owner --no-same-permissions \
            -xf "$bundle/velox-install.tar.zst"
        sudo ldconfig
        verify_outputs
        ;;
    *) die "Unknown operation: $operation" ;;
esac
