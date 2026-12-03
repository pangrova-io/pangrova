#!/usr/bin/env bash
# Native shared owned read buffer qualification without SDK dependencies.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
worker=$(cd -- "$here/../.." && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/pangrova-owned-read.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/owned_read_regions.cc" "$worker/src/engine/resource/TaskObjectReadBudget.cpp" \
    -pthread -o "$scratch/probe"
"$scratch/probe" "$@"
