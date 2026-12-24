#!/usr/bin/env bash
# Single producer for an exact Linux development Release SDK. Native and OSS
# consumers still build and test their own current-source engine.
set -euo pipefail
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
operation="${1:-}"
bundle="${2:-}"
root="${PANGROVA_HOME:-$HOME/.pangrova}"
global=/usr/local
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
[[ "$(uname -s)" == Linux ]] || die "Linux Release SDK requires Linux"
: "${GITHUB_RUN_ID:?missing run}" "${GITHUB_SHA:?missing source}" "${GITHUB_WORKSPACE:?missing workspace}"
: "${RUNNER_TEMP:?missing runner temp}" "${CC:?missing selected C compiler}" "${CXX:?missing selected C++ compiler}"
[[ "${PANGROVA_PRODUCTION_BUILD:-OFF}" == OFF ]] || die "Release qualification SDK cannot be a production or sanitizer SDK"

toolchain_identity() {
    printf '%s\n' "pangrova-linux-release-sdk-v1" "workspace=$GITHUB_WORKSPACE" "prefix=$root" \
        "architecture=$(uname -m)" "runner-image=${ImageVersion:-unknown}" "profile=development-release"
    (. /etc/os-release; printf 'distribution=%s:%s\n' "$ID" "$VERSION_ID")
    for compiler in "$CC" "$CXX"; do
        local selected
        selected="$(readlink -f "$(command -v "$compiler")")"
        printf '%s\n' "compiler=$selected"
        "$selected" -dumpfullversion
        "$selected" -dumpmachine
        sha256sum "$selected"
        for program in cc1 cc1plus as ld; do
            local backend
            backend="$("$selected" -print-prog-name="$program")"
            if [[ "$backend" != */* ]]; then backend="$(command -v "$backend")"; fi
            sha256sum "$(readlink -f "$backend")"
        done
    done
    for tool in cmake ninja pkg-config ld as lld; do
        local executable
        executable="$(readlink -f "$(command -v "$tool")")"
        printf '%s\n' "tool=$executable"
        sha256sum "$executable"
    done
    cmake --version
    ninja --version
    ld --version | sed -n '1p'
    # The original upstream installer selects CPU features; do not reuse a
    # native-compiled archive on a runner lacking the same feature contract.
    awk -F: '/^(flags|Features)[ \t]*:/ {print $2; exit}' /proc/cpuinfo | tr ' ' '\n' | LC_ALL=C sort -u
    dpkg-query -W -f '${binary:Package}=${Version} ${db:Status-Status}\n' | LC_ALL=C sort
}

dependency_identity() (
    export LC_ALL=C
    toolchain_identity
    cd "$GITHUB_WORKSPACE"
    git ls-files -z -- .pangrova/scripts/linux-release-sdk-stage.sh \
        .pangrova/scripts/validate-linux-sdk-archive.py .pangrova/scripts/linux-sdk-install-identity.py \
        .github/actions/setup-native-build .github/workflows/linux-release-sdk.yml \
        pangrova-velox/dependency-versions.txt pangrova-velox/patch_flight_types.py \
        pangrova-velox/bin pangrova-velox/patches pangrova-velox/cmake/dependency-checks \
        pangrova-velox/tools/function-contracts pangrova-protocol/tools/function-contracts \
        pangrova-protocol/src/main/resources/function-contracts/execution-selection.json \
        | xargs -0 sha256sum
)
handoff_identity() {
    printf '%s\n' "run=$GITHUB_RUN_ID" "revision=$GITHUB_SHA" "profile=development-release"
    printf 'producer=%s\nchecksums=%s\n' \
        "$(sha256sum "$bundle/producer.txt" | awk '{print $1}')" \
        "$(sha256sum "$bundle/checksums.sha256" | awk '{print $1}')"
}
verify_outputs() {
    local file
    for file in env.sh native-deps/bin/protoc native-deps/bin/grpc_cpp_plugin \
        native-deps/lib/cmake/protobuf/protobuf-config.cmake native-deps/lib/cmake/grpc/gRPCConfig.cmake \
        native-deps/lib/libre2.a native-deps/lib/libarrow_flight.so \
        velox/velox/core/PlanNode.h velox/_build/release/CMakeCache.txt \
        velox/_build/release/lib/libvelox.a velox/_build/release/lib/libvelox.a.pangrova-provenance; do
        [[ -s "$root/$file" ]] || die "Linux Release SDK lacks $file"
    done
    [[ -d "$root/velox/.git" ]] || die "Velox exact source checkout absent"
    [[ -s "$global/lib/cmake/AWSSDK/AWSSDKConfig.cmake" && -s "$global/lib/libfolly.a" ]] \
        || die "Linux SDK lacks actual original installed AWS/Folly package"
    grep -Fx 'CMAKE_BUILD_TYPE:STRING=Release' "$root/velox/_build/release/CMakeCache.txt"
    # The original provenance validator binds the archive identity to the
    # pinned Velox commit, reviewed patches and actual function inputs.
    local proof="$root/velox/_build/release/lib/libvelox.a.pangrova-provenance"
    local original
    original="$(sha256sum "$proof" | awk '{print $1}')"
    bash "$GITHUB_WORKSPACE/pangrova-velox/bin/record-function-provenance.sh" \
        "$root/velox" "$root/velox/_build/release/lib/libvelox.a"
    [[ "$(sha256sum "$proof" | awk '{print $1}')" == "$original" ]] \
        || die "Original Velox archive provenance would be changed by verification"
}

validate_bundle() {
    [[ ! -L "$root" && ! -L "$global" && -d "$global" ]] || die "Untrusted SDK extraction root"
    local expected
    expected="$(mktemp)"
    dependency_identity > "$expected"
    diff -u "$bundle/dependency-identity.txt" "$expected" || { rm -f "$expected"; die "SDK dependency/toolchain identity differs"; }
    rm -f "$expected"
    local members=(prefix.tar.zst install.tar.zst install-identity.json unchanged-link-inputs.json dependency-identity.txt build-abi.txt producer.txt)
    (cd "$bundle" && sha256sum "${members[@]}" | diff -u checksums.sha256 -)
    python3 "$script_dir/validate-linux-sdk-archive.py" prefix "$bundle/prefix.tar.zst" "$root"
    python3 "$script_dir/validate-linux-sdk-archive.py" install "$bundle/install.tar.zst" "$global" \
        --receipt "$bundle/install-identity.json"
    python3 "$script_dir/linux-sdk-install-identity.py" verify-before "$global" "$bundle/install-identity.json"
    for path in env.sh native-deps velox; do
        [[ ! -e "$root/$path" && ! -L "$root/$path" ]] || die "SDK requires fresh private path: $path"
    done
}

activate_bundle() {
    validate_bundle
    mkdir -p "$root"
    tar -C "$root" --zstd --no-same-owner --same-permissions -xf "$bundle/prefix.tar.zst"
    # Match the original same-run Linux ASan handoff: source-built dependencies
    # are archived separately; apt runtime/system prerequisites are installed
    # normally on the consumer, not captured from the runner.
    (cd "$root/velox"; sudo apt-get install -y libunwind-dev; \
        bash scripts/setup-ubuntu.sh install_velox_deps_from_apt install_faiss_deps)
    python3 "$script_dir/linux-sdk-install-identity.py" verify-before "$global" "$bundle/install-identity.json"
    python3 "$script_dir/validate-linux-sdk-archive.py" install "$bundle/install.tar.zst" "$global" \
        --receipt "$bundle/install-identity.json"
    python3 "$script_dir/linux-sdk-install-identity.py" verify-unchanged "$global" "$bundle/unchanged-link-inputs.json" \
        --receipt "$bundle/install-identity.json"
    local before_abi
    before_abi="$(mktemp)"
    toolchain_identity > "$before_abi"
    diff -u "$bundle/build-abi.txt" "$before_abi" || { rm -f "$before_abi"; die "SDK system dependency/toolchain mismatch before global activation"; }
    rm -f "$before_abi"
    sudo tar -C "$global" --zstd --no-same-owner --same-permissions --no-xattrs --no-acls --no-selinux --unlink-first \
        -xf "$bundle/install.tar.zst"
    sudo ldconfig
    python3 "$script_dir/linux-sdk-install-identity.py" verify-after "$global" "$bundle/install-identity.json"
    python3 "$script_dir/linux-sdk-install-identity.py" verify-unchanged "$global" "$bundle/unchanged-link-inputs.json" \
        --receipt "$bundle/install-identity.json"
    local actual_abi
    actual_abi="$(mktemp)"
    toolchain_identity > "$actual_abi"
    diff -u "$bundle/build-abi.txt" "$actual_abi" || { rm -f "$actual_abi"; die "SDK producer and consumer build ABI differ"; }
    rm -f "$actual_abi"
    verify_outputs
}

case "$operation" in
    cache-key)
        [[ $# == 1 ]] || die "Usage: $0 cache-key"
        dependency_identity | sha256sum | cut -d' ' -f1
        ;;
    capture)
        [[ $# == 2 ]] || die "Usage: $0 capture PREIMAGE"
        dependency_identity > "$RUNNER_TEMP/linux-release-dependency-identity.txt"
        python3 "$script_dir/linux-sdk-install-identity.py" capture "$global" "$bundle"
        touch "$RUNNER_TEMP/linux-release-before-setup"
        ;;
    pack)
        [[ $# == 3 ]] || die "Usage: $0 pack BUNDLE PREIMAGE"
        verify_outputs
        mkdir -p "$bundle"
        [[ -s "$RUNNER_TEMP/linux-release-dependency-identity.txt" ]] || die "Missing original SDK input identity"
        cp "$RUNNER_TEMP/linux-release-dependency-identity.txt" "$bundle/dependency-identity.txt"
        toolchain_identity > "$bundle/build-abi.txt"
        printf '%s\n' "producer-run=$GITHUB_RUN_ID" "producer-revision=$GITHUB_SHA" > "$bundle/producer.txt"
        python3 "$script_dir/linux-sdk-install-identity.py" delta "$global" "$3" \
            --marker "$RUNNER_TEMP/linux-release-before-setup" \
            --listing "$RUNNER_TEMP/linux-release-install-files" --receipt "$bundle/install-identity.json" \
            --unchanged "$bundle/unchanged-link-inputs.json"
        tar -C "$root" --zstd -cf "$bundle/prefix.tar.zst" \
            --exclude='*.o' --exclude='*.obj' --exclude='velox/archive-cache' --exclude='velox/deps-download' \
            env.sh native-deps velox
        (cd "$global"; tar --zstd -cf "$bundle/install.tar.zst" --no-recursion --null \
            --files-from="$RUNNER_TEMP/linux-release-install-files")
        python3 "$script_dir/validate-linux-sdk-archive.py" prefix "$bundle/prefix.tar.zst" "$root"
        python3 "$script_dir/validate-linux-sdk-archive.py" install "$bundle/install.tar.zst" "$global" \
            --receipt "$bundle/install-identity.json"
        (cd "$bundle"; sha256sum prefix.tar.zst install.tar.zst install-identity.json unchanged-link-inputs.json dependency-identity.txt build-abi.txt producer.txt > checksums.sha256)
        handoff_identity > "$bundle/handoff.txt"
        ;;
    restore-cached)
        [[ $# == 2 ]] || die "Usage: $0 restore-cached BUNDLE"
        : "${PANGROVA_SDK_PRODUCER_RUN:?missing trusted producer run}"
        : "${PANGROVA_SDK_PRODUCER_REVISION:?missing trusted producer revision}"
        printf '%s\n' "producer-run=$PANGROVA_SDK_PRODUCER_RUN" \
            "producer-revision=$PANGROVA_SDK_PRODUCER_REVISION" | diff -u "$bundle/producer.txt" - \
            || die "Cached SDK differs from the selected trusted producer"
        activate_bundle
        ;;
    restore)
        [[ $# == 2 ]] || die "Usage: $0 restore BUNDLE"
        printf '%s\n' "producer-run=$GITHUB_RUN_ID" "producer-revision=$GITHUB_SHA" \
            | diff -u "$bundle/producer.txt" - || die "Same-run SDK has a different producer"
        handoff_identity | diff -u "$bundle/handoff.txt" - || die "SDK handoff is not from the requested run"
        activate_bundle
        ;;
    *) die "Unknown Linux SDK operation: $operation" ;;
esac
