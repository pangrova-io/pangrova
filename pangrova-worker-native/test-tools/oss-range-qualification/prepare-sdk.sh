#!/usr/bin/env bash
# One pinned official checkout for standalone and hosted qualification. No runtime credentials.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
{
  IFS= read -r tag && IFS= read -r ref && ! IFS= read -r extra
} < "$here/sdk-source.lock" || { echo "Invalid official OSS SDK source pin" >&2; exit 1; }
[[ "$tag" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ && "$ref" =~ ^[0-9a-f]{40}$ ]] || {
  echo "Invalid official OSS SDK version or commit" >&2; exit 1;
}
mkdir -p -- "$1"
cache=$(cd -- "$1" && pwd)
checkout="$cache/oss-sdk-$tag"
source="$cache/source-$ref"
archive="$cache/sdk-source-$ref.tar"
if [[ ! -d "$checkout/.git" ]]; then
  git clone --depth=1 --branch "$tag" https://github.com/aliyun/aliyun-oss-cpp-sdk.git "$checkout"
fi
[[ "$(git -C "$checkout" rev-parse HEAD)" == "$ref" ]] || { echo "Wrong official OSS SDK commit" >&2; exit 1; }
git -C "$checkout" fsck --strict --no-dangling
# Upstream CMake writes generated Config.h into its source tree. Compile a
# clean committed archive, not the checkout or a previous generated tree.
git -C "$checkout" archive --format=tar "$ref" > "$archive"
openssl dgst -sha256 "$archive"
temporary=$(mktemp -d "$cache/source.XXXXXXXX")
trap 'rm -rf -- "$temporary"' EXIT
tar -xf "$archive" -C "$temporary"
rm -rf -- "$source"
mv -- "$temporary" "$source"
