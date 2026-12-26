#!/usr/bin/env bash
# Actual production cache metadata and accounting; no provider SDK.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
worker=$(cd -- "$here/../.." && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/pangrova-physical-cache.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/cache_bookkeeping.cc" "$worker/src/engine/resource/artifact/cache/ArtifactCacheBookkeeping.cpp" \
    -pthread -o "$scratch/probe"
"$scratch/probe"
