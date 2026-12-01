#!/usr/bin/env bash
# Linux-only, opt-in qualification; not a Worker build target. No cloud credentials.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
cache=${QUALIFY_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/pangrova-oss-range-qualification}
sdk="$cache/oss-sdk-1.10.1"
sha=c42600fb0b2057494ae3b77b93afeff42dfba0a4
case "$(uname -s)" in Linux) ;; *) echo "Linux is required (ru_maxrss units and compiler flags)" >&2; exit 2;; esac
mkdir -p "$cache"
worker=$(cd -- "$here/../.." && pwd)
# Exercise the production shared owner without SDK or protobuf dependencies.
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/lease_open.cc" "$worker/src/engine/resource/TaskObjectReadBudget.cpp" \
    -pthread -o "$cache/lease-open-probe"
"$cache/lease-open-probe"
if [[ ! -d "$sdk/.git" ]]; then
  git clone --depth=1 --branch 1.10.1 https://github.com/aliyun/aliyun-oss-cpp-sdk.git "$sdk"
fi
[[ "$(git -C "$sdk" rev-parse HEAD)" == "$sha" ]] || { echo "wrong SDK checkout" >&2; exit 1; }
# Upstream CMake writes its generated Config.h *into* the source path. Recreate
# the exact committed tree separately; never compile the potentially dirty checkout.
source="$cache/source-$sha"
mkdir -p "$source"
git -C "$sdk" archive "$sha" | tar -x -C "$source"
cmake=${CMAKE_BIN:-cmake}
build="$cache/build-$sha"
"$cmake" -S "$source" -B "$build" -G Ninja "-DCMAKE_MAKE_PROGRAM=${NINJA_BIN:-ninja}" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS=-Wno-error=deprecated-declarations \
    '-DCMAKE_CXX_FLAGS_RELEASE=-O1 -DNDEBUG' -DBUILD_SHARED_LIBS=OFF -DBUILD_SAMPLE=OFF -DBUILD_TESTS=OFF
"$cmake" --build "$build" --target cpp-sdk --parallel "${JOBS:-3}"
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
"${CXX:-c++}" -std=c++20 -O1 -Wall -Wextra -Werror -I"$worker/src" -I"$generated" "${pb_flags[@]}" \
    -I"$source/sdk/include" "$worker/src/engine/resource/oss/OssScopedVersionReader.cc" \
    "$worker/src/engine/split/ExactSourceIdentity.cpp" "$here/stable_range.cc" \
    "$worker/src/engine/resource/TaskObjectReadBudget.cpp" \
    "$worker/src/engine/resource/ScopedVersionReadLease.cpp" \
    "$worker/src/engine/resource/WorkerStorageAuthority.cpp" "${objs[@]}" \
    "$build/lib/libalibabacloud-oss-cpp-sdk.a" "${pb_libs[@]}" \
    -Wl,-rpath,"$(pkg-config --variable=libdir protobuf)" -lcurl -lssl -lcrypto -lpthread -o "$cache/oss-range-probe"
export PYTHONDONTWRITEBYTECODE=1
python3 "$here/stable_fixture.py" "$cache/oss-range-probe"
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" lifecycle
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" task-cancel
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" cname-lifecycle
python3 "$here/lifecycle_fixture.py" "$cache/oss-range-probe" cname-task-cancel
python3 "$here/bench_fixture.py" "$cache/oss-range-probe"
# Pure shared transport-entry fence, independent of either provider SDK.
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/lease_call_start.cc" "$worker/src/engine/resource/TaskObjectReadBudget.cpp" \
    -pthread -o "$cache/lease-call-start-probe"
"$cache/lease-call-start-probe"
