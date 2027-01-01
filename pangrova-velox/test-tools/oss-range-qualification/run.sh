#!/usr/bin/env bash
# Linux-only, opt-in qualification; not a Worker build target. No cloud credentials.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
cache=${QUALIFY_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/pangrova-oss-range-qualification}
case "$(uname -s)" in Linux) ;; *) echo "Linux is required (ru_maxrss units and compiler flags)" >&2; exit 2;; esac
mkdir -p "$cache"
cache=$(cd -- "$cache" && pwd)
worker=$(cd -- "$here/../.." && pwd)
root="$(cd -- "$worker/.." && pwd)"
# Exercise the production shared owner without SDK or protobuf dependencies.
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/lease_open.cc" "$worker/src/engine/resource/TaskObjectReadBudget.cpp" \
    "$worker/src/engine/resource/storage/lease/StorageReadLease.cpp" \
    -pthread -o "$cache/lease-open-probe"
"$cache/lease-open-probe"
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/put_receipt.cc" -o "$cache/oss-put-receipt-probe"
"$cache/oss-put-receipt-probe"
bash "$here/prepare-sdk.sh" "$cache"
mapfile -t pin < "$here/sdk-source.lock"
sha="${pin[1]}"
source="$cache/source-$sha"
cmake=${CMAKE_BIN:-cmake}
build="$cache/build-$sha"
"$cmake" -S "$source" -B "$build" -G Ninja "-DCMAKE_MAKE_PROGRAM=${NINJA_BIN:-ninja}" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS=-Wno-error=deprecated-declarations \
    '-DCMAKE_CXX_FLAGS_RELEASE=-O1 -DNDEBUG' -DBUILD_SHARED_LIBS=OFF -DBUILD_SAMPLE=OFF -DBUILD_TESTS=OFF
"$cmake" --build "$build" --target cpp-sdk --parallel "${JOBS:-3}"
# Verify the actual shared provider SDK owner independently of protobuf.
sdk_archive="$build/lib/libalibabacloud-oss-cpp-sdk.a"
"${CXX:-c++}" -std=c++20 -O1 -Wall -Wextra -Werror -I"$worker/src" -I"$source/sdk/include" \
    "$here/sdk_lifetime.cc" "$worker/src/engine/resource/oss/OssSdkLease.cc" \
    "$worker/src/engine/resource/oss/OssSdkSigner.cc" \
    "$sdk_archive" -lcurl -lssl -lcrypto -lpthread -o "$cache/oss-sdk-lifetime-probe"
"$cache/oss-sdk-lifetime-probe"
# Compile the actual shared SPI and exact current canonical schemas. This
# component build is not the hermetic full Worker SDK/Velox link.
proto="$worker/../pangrova-protocol/src/main/proto"
imports="$proto-imports"
pkg-config --atleast-version=7.85 libcurl
protoc=${PROTOC_BIN:-protoc}
# The generated C++ headers enforce compiler/runtime compatibility. Modern
# protobuf releases report different version schemes, so don't compare strings.
echo "Component protobuf: $("$protoc" --version); C++ package $(pkg-config --modversion protobuf)"
generated=$(mktemp -d "$cache/proto.XXXXXXXX")
trap 'rm -rf -- "$generated"' EXIT
mapfile -d '' idl < <(find "$imports/substrait" "$proto/pangrova/protocol/v2" -name '*.proto' -print0)
read -ra pb_flags <<< "$(pkg-config --cflags protobuf)"
read -ra pb_libs <<< "$(pkg-config --libs protobuf)"
"$protoc" -I"$proto" -I"$imports" -I"$(pkg-config --variable=includedir protobuf)" \
    --cpp_out="$generated" "${idl[@]}"
mapfile -d '' generated_sources < <(find "$generated" -name '*.pb.cc' -print0)
objs=()
for file in "${generated_sources[@]}"; do
    object="$file.o"
    "${CXX:-c++}" -std=c++20 -O0 -g0 -I"$generated" "${pb_flags[@]}" -c "$file" -o "$object"
    objs+=("$object")
done
cxx_flags=(-std=c++20 -O1 -Wall -Wextra -Werror -I"$worker/src" -I"$generated"
    "${pb_flags[@]}" -I"$source/sdk/include")
common_sources=(
    "$worker/src/engine/resource/oss/OssScopedVersionReader.cc"
    "$worker/src/engine/resource/oss/OssSdkLease.cc"
    "$worker/src/engine/resource/oss/OssSdkSigner.cc"
    "$worker/src/engine/resource/oss/OssSdkMultipartClient.cc"
    "$worker/src/engine/resource/ExactObjectRoute.cpp"
    "$worker/src/engine/resource/FileContentIdentity.cpp"
    "$worker/src/engine/resource/ArtifactObjectDraft.cpp"
    "$worker/src/engine/resource/NativeMultipartTransfer.cpp"
    "$worker/src/engine/split/ExactSourceIdentity.cpp"
    "$worker/src/engine/resource/TaskObjectReadBudget.cpp"
    "$worker/src/engine/resource/storage/lease/StorageReadLease.cpp"
    "$worker/src/engine/resource/storage/lease/ScopedVersionReadLease.cpp"
    "$worker/src/engine/resource/WorkerStorageAuthority.cpp"
)
common_objects=()
for file in "${common_sources[@]}"; do
    object="$generated/$(basename "$file").o"
    "${CXX:-c++}" "${cxx_flags[@]}" -c "$file" -o "$object"
    common_objects+=("$object")
done
"${CXX:-c++}" "${cxx_flags[@]}" "$here/stable_range.cc" "${common_objects[@]}" "${objs[@]}" \
    "$sdk_archive" "${pb_libs[@]}" \
    -Wl,-rpath,"$(pkg-config --variable=libdir protobuf)" -lcurl -lssl -lcrypto -lpthread -o "$cache/oss-range-probe"
"${CXX:-c++}" "${cxx_flags[@]}" "$here/sdk_multipart.cc" "${common_objects[@]}" "${objs[@]}" \
    "$sdk_archive" "${pb_libs[@]}" \
    -Wl,-rpath,"$(pkg-config --variable=libdir protobuf)" -lcurl -lssl -lcrypto -lpthread \
    -o "$cache/oss-sdk-multipart-probe"
"${CXX:-c++}" "${cxx_flags[@]}" "$here/sdk_multipart_driver.cc" "${common_objects[@]}" "${objs[@]}" \
    "$sdk_archive" "${pb_libs[@]}" \
    -Wl,-rpath,"$(pkg-config --variable=libdir protobuf)" -lcurl -lssl -lcrypto -lpthread \
    -o "$cache/oss-sdk-multipart-driver-probe"
export PYTHONDONTWRITEBYTECODE=1
python3 "$here/sdk_multipart_fixture.py" "$cache/oss-sdk-multipart-probe"
python3 "$here/sdk_multipart_fixture.py" "$cache/oss-sdk-multipart-driver-probe" range-readback
"$cache/oss-range-probe" 1 /dev/null deadline-context
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" deadline-narrow
python3 "$here/stable_fixture.py" "$cache/oss-range-probe"
python3 "$here/stable_fixture.py" "$cache/oss-range-probe" reopen-source
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" lifecycle
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" task-cancel
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" cname-lifecycle
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" cname-task-cancel
python3 "$here/artifact_fixture.py" "$cache/oss-range-probe"
python3 "$here/artifact_write_fixture.py" "$cache/oss-range-probe"
python3 "$here/bench_fixture.py" "$cache/oss-range-probe"
# Pure shared transport-entry fence, independent of either provider SDK.
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/lease_call_start.cc" "$worker/src/engine/resource/TaskObjectReadBudget.cpp" \
    "$worker/src/engine/resource/storage/lease/StorageReadLease.cpp" \
    -pthread -o "$cache/lease-call-start-probe"
"$cache/lease-call-start-probe"

# Optional standalone callback proof in the existing modern Rust SDK test
# graph. The private fixture uses the exact same admitted ordinary Iceberg
# object/owner and SDK/protobuf objects. The selected Lance fixture also
# passes actual SDK-file bytes through that same private Worker task lease,
# never a new provider grant or production C ABI. Publish link arguments only after original gates pass.
if [[ -n "${PANGROVA_JOINED_OWNER_FIXTURE_LINK_ARGS:-}" ]]; then
    link_args="$PANGROVA_JOINED_OWNER_FIXTURE_LINK_ARGS"
    if [[ "$link_args" != /* ]]; then
        echo "Joined-owner link arguments require an absolute output path" >&2
        exit 2
    fi
    "${CXX:-c++}" "${cxx_flags[@]}" -I"$root/pangrova-lance/include" \
        -I"$root/pangrova-filesystem/pangrova-filesystem-native/include" \
        -c "$here/joined_owner.cc" -o "$generated/joined_owner.o"
    "${CXX:-c++}" "${cxx_flags[@]}" -I"$root/pangrova-lance/include" \
        -I"$root/pangrova-filesystem/pangrova-filesystem-native/include" \
        -c "$here/selected_owner.cc" -o "$generated/selected_owner.o"
    "${CXX:-c++}" "${cxx_flags[@]}" -I"$root/pangrova-lance/include" \
        -I"$root/pangrova-filesystem/pangrova-filesystem-native/include" \
        -c "$worker/src/engine/resource/s3/S3ScopedVersionReader.cpp" -o "$generated/selected_s3_reader.o"
    archive="$cache/libpangrova_joined_owner_fixture.a"
    "${AR:-ar}" rcs "$generated/libpangrova_joined_owner_fixture.a" \
        "$generated/joined_owner.o" "$generated/selected_owner.o" "$generated/selected_s3_reader.o" "${common_objects[@]}" "${objs[@]}"
    mv "$generated/libpangrova_joined_owner_fixture.a" "$archive"
    printf '%s\n' '-Wl,--start-group' "$archive" "$sdk_archive" "${pb_libs[@]}" \
        '-Wl,--end-group' "-Wl,-rpath,$(pkg-config --variable=libdir protobuf)" \
        -lstdc++ -lcurl -lssl -lcrypto -lpthread > "$link_args"
    sha256sum "$archive" "$link_args"
fi
