#!/usr/bin/env bash
# Real Native generated-value payload qualification, no cloud/model dependencies.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
worker=$(cd -- "$here/../.." && pwd)
case "$(uname -s)" in Linux) ;; *) echo "Linux is required for RSS reporting" >&2; exit 2;; esac
scratch=$(mktemp -d "${TMPDIR:-/tmp}/pangrova-generated-values.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/generated_values.cc" "$worker/src/capabilities/artifact/GeneratedValueSegment.cpp" \
    -pthread -o "$scratch/probe"
for mode in create eager bounded; do
    "$scratch/probe" "$mode" "$scratch/segment.bin"
done
