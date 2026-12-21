#!/usr/bin/env bash
# Actual Native vector rescore; no provider or Velox substitute.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
worker=$(cd -- "$here/../.." && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/pangrova-vector-rescore.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/vector_rescore.cc" \
    "$worker/src/capabilities/artifact/VectorCandidateRescorer.cpp" \
    "$worker/src/capabilities/artifact/RowLocatorIndex.cpp" \
    "$worker/src/capabilities/artifact/RowLocatorSidecar.cpp" \
    "$worker/src/vector/VectorDistance.cpp" -o "$scratch/probe"
"$scratch/probe" "$scratch"
