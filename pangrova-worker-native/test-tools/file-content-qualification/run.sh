#!/usr/bin/env bash
# Linux-only pure source/read/digest qualification. No cloud credentials.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
worker=$(cd -- "$here/../.." && pwd)
case "$(uname -s)" in Linux) ;; *) echo "Linux is required for RSS reporting" >&2; exit 2;; esac
scratch=$(mktemp -d "${TMPDIR:-/tmp}/pangrova-file-content.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
"${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra -Werror -I"$worker/src" \
    "$here/file_content.cc" "$worker/src/engine/resource/FileContentIdentity.cpp" \
    "$worker/src/engine/resource/ArtifactObjectDraft.cpp" \
    "$worker/src/engine/resource/local/LocalArtifactPublication.cpp" \
    "$worker/src/engine/resource/TaskObjectReadBudget.cpp" -lcrypto -pthread -o "$scratch/probe"
"$scratch/probe" "$scratch" "$@"
