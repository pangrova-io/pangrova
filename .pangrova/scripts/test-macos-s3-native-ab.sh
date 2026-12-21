#!/usr/bin/env bash
set -euo pipefail
root="$(git rev-parse --show-toplevel)"
dir="$RUNNER_TEMP/pangrova-native-s3-a-b"
build="$root/pangrova-worker-native/build"
mkdir -p "$dir"
cd "$root"
git apply --check .pangrova/scripts/experimental-darwin-curl.patch

configure() (
  cd pangrova-worker-native
  source "$HOME/.pangrova/env.sh"
  cmake --preset dev-release
  cmake --build build --target pangrova_s3_multipart_sdk_test pangrova_s3_multipart_archive_test
)

probe() {
  local label=$1
  local code=0
  xcrun otool -L "$build/pangrova_s3_multipart_sdk_test" "$build/pangrova_s3_multipart_archive_test" |
    tee "$dir/$label-link.txt"
  ctest --test-dir "$build" --no-tests=error --output-on-failure \
    -R '^S3Multipart(Sdk|Archive)Qualification$' > "$dir/$label-multipart.txt" 2>&1 || code=$?
  cat "$dir/$label-multipart.txt"
  printf '%s\n' "$code" > "$dir/$label-multipart-status.txt"
  code=0
  python3 -B .pangrova/scripts/test-macos-rust-artifact.py "$build/pangrova_s3_multipart_archive_test" \
    > "$dir/$label-artifact.txt" 2>&1 || code=$?
  cat "$dir/$label-artifact.txt"
  printf '%s\n' "$code" > "$dir/$label-artifact-status.txt"
}

configure
probe baseline
git apply .pangrova/scripts/experimental-darwin-curl.patch
trap 'git apply --reverse .pangrova/scripts/experimental-darwin-curl.patch' EXIT
configure
probe candidate
[[ "$(cat "$dir/candidate-multipart-status.txt")" == 0 ]]
[[ "$(cat "$dir/candidate-artifact-status.txt")" == 0 ]]
