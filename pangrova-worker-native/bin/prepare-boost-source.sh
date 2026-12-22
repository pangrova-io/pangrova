#!/usr/bin/env bash
# Official Boost Unix source distribution shared by Velox's bootstrap/b2 recipes.
# A fresh extraction from authenticated bytes is intentional: b2 mutates its source tree.
set -euo pipefail

boost_archive_digest() {
  openssl dgst -sha256 "$1" | awk '{print $NF}'
}

publish_boost_path() {
  # POSIX rename does not reinterpret an existing directory as a destination
  # container and works on both BSD/macOS and GNU/Linux filesystems.
  python3 -c 'import os, sys; os.replace(sys.argv[1], sys.argv[2])' "$1" "$2"
}

stage_boost_source() (
  set -e
  # This function runs in a subshell. Bash 3 drops function locals before its EXIT trap.
  dependency_dir="$1" url="$2" digest="$3" archive_dir="$4" incoming=''
  mkdir -p "$dependency_dir" "$archive_dir"
  staging=$(mktemp -d "$dependency_dir/.boost-release.XXXXXXXX")
  trap 'rm -rf -- "$staging"; if [[ -n "$incoming" ]]; then rm -f -- "$incoming"; fi' EXIT
  cache="$archive_dir/boost-release-$digest.tar.gz"
  # Include only the strictly pinned archive in the cache; never trust an old
  # build tree or a checksum supplied by the cache itself.
  if [[ ! -f "$cache" || -L "$cache" ]] ||
      [[ "$(boost_archive_digest "$cache")" != "$digest" ]]; then
    incoming=$(mktemp "$archive_dir/.boost-archive.XXXXXXXX")
    curl --disable --fail --show-error --silent --location \
      --proto '=https' --proto-redir '=https' --connect-timeout 30 --max-time 600 \
      --retry 2 --retry-max-time 600 --output "$incoming" "$url"
    [[ "$(boost_archive_digest "$incoming")" == "$digest" ]] ||
      { echo "Official Boost release checksum differs" >&2; exit 1; }
    publish_boost_path "$incoming" "$cache"
  fi
  mkdir "$staging/source"
  tar -xzf "$cache" --strip-components=1 --no-same-owner -C "$staging/source"
  [[ -x "$staging/source/bootstrap.sh" && -f "$staging/source/boost/version.hpp" ]]
  # All validations precede replacement of any previous working source tree.
  # Velox can use sudo for b2 install; removing generated files may need it too.
  if [[ -e "$dependency_dir/boost" || -L "$dependency_dir/boost" ]]; then
    ${SUDO:-} rm -rf -- "$dependency_dir/boost"
  fi
  publish_boost_path "$staging/source" "$dependency_dir/boost"
)

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  source "$(dirname "${BASH_SOURCE[0]}")/../dependency-versions.txt"
  [[ "${1:-}" == "boost-$BOOST_UNIX_RELEASE_VERSION" ]] ||
    { echo "Unpinned Boost version: ${1:-missing}" >&2; exit 1; }
  filename="boost_${BOOST_UNIX_RELEASE_VERSION//./_}.tar.gz"
  stage_boost_source "${2:?Velox dependency directory is required}" \
    "https://archives.boost.io/release/$BOOST_UNIX_RELEASE_VERSION/source/$filename" \
    "$BOOST_UNIX_RELEASE_SHA256" \
    "${VELOX_ARCHIVE_CACHE:?Velox archive cache directory is required}"
fi
