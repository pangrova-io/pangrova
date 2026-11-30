#!/usr/bin/env bash
# Linux-only, opt-in qualification; not a Worker build target. No cloud credentials.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
cache=${QUALIFY_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/pangrova-oss-range-qualification}
sdk="$cache/oss-sdk-1.10.1"
sha=c42600fb0b2057494ae3b77b93afeff42dfba0a4
case "$(uname -s)" in Linux) ;; *) echo "Linux is required (ru_maxrss units and compiler flags)" >&2; exit 2;; esac
mkdir -p "$cache"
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
"${CXX:-c++}" -std=c++20 -O1 -Wall -Wextra -Werror "-I$source/sdk/include" "$here/stable_range.cc" \
    "$build/lib/libalibabacloud-oss-cpp-sdk.a" -lcurl -lssl -lcrypto -lpthread -o "$cache/oss-range-probe"
python3 "$here/stable_fixture.py" "$cache/oss-range-probe"
python3 "$here/bench_fixture.py" "$cache/oss-range-probe"
