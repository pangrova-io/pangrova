#!/usr/bin/env bash
# One fresh Linux test server per checkout. Export the same toolchain for storage tests.
set -euo pipefail
STORE=pangrova-metastore/pangrova-metastore-server
PROBE=.pangrova/metastore-v17/qualification/actual-store
mkdir -p "$RUNNER_TEMP/s08-evidence"
export CARGO_TARGET_DIR="$RUNNER_TEMP/s08-current-target"
test ! -e "$CARGO_TARGET_DIR"
echo "CARGO_TARGET_DIR=$CARGO_TARGET_DIR" >> "$GITHUB_ENV"
test "$(git rev-parse HEAD)" = "$TESTED_SHA"
channel="$(sed -n 's/^channel = "\([^"]*\)"$/\1/p' pangrova-lance/rust-toolchain.toml)"
[[ "$channel" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || exit 1
rustup toolchain install "$channel" --profile minimal
export RUSTUP_TOOLCHAIN="$channel"
test "$(rustc -vV | sed -n 's/^host: //p')" = x86_64-unknown-linux-gnu
[[ "$(rustc --version)" == "rustc $channel "* ]] || exit 1
[[ "$(cargo --version)" == "cargo $channel "* ]] || exit 1
echo "RUSTUP_TOOLCHAIN=$channel" >> "$GITHUB_ENV"
sudo apt-get update
sudo apt-get install -y --no-install-recommends build-essential clang libclang-dev cmake pkg-config
resource_dir="$(clang -print-resource-dir)"
test -s "$resource_dir/include/stdbool.h"
libclang_dir="$(dirname "$(dirname "$resource_dir")")"
test -n "$(find "$libclang_dir" -maxdepth 1 -name 'libclang.so*' -print -quit)"
export LIBCLANG_PATH="$libclang_dir"
export BINDGEN_EXTRA_CLANG_ARGS="-resource-dir=$resource_dir"
export MAVEN_REPO_LOCAL="$RUNNER_TEMP/s08-maven"
bash .pangrova/scripts/proto-descriptor-diff.sh --prepare-only
version=$(sed -n 's:.*<protobuf.version>\([^<]*\)</protobuf.version>.*:\1:p' pom.xml)
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || exit 1
protoc="$MAVEN_REPO_LOCAL/com/google/protobuf/protoc/$version/protoc-$version-linux-x86_64.exe"
test "$("$protoc" --version)" = "libprotoc ${version#*.}"
export PROTOC="$protoc"
for key in LIBCLANG_PATH BINDGEN_EXTRA_CLANG_ARGS PROTOC; do
  echo "$key=${!key}" >> "$GITHUB_ENV"
done
{
  printf 'source.commit=%s\n' "$TESTED_SHA"
  rustc -vV
  cargo --version
  "$protoc" --version
  clang --version
  c++ --version
  uname -a
} > "$RUNNER_TEMP/s08-evidence/toolchain.txt"
sha256sum "$STORE/Cargo.lock" .pangrova/metastore-v17/qualification/rust/Cargo.lock > "$RUNNER_TEMP/s08-evidence/lock-sha256.txt"
[[ "$VERIFY_STORAGE_LOCK" == true || "$VERIFY_STORAGE_LOCK" == false ]] || exit 1
if [[ "$VERIFY_STORAGE_LOCK" == true ]]; then
  cargo metadata --manifest-path "$STORE/Cargo.toml" --locked --format-version 1 --filter-platform x86_64-unknown-linux-gnu > "$RUNNER_TEMP/s08-metadata.json"
  cargo tree --manifest-path "$STORE/Cargo.toml" --locked -e normal,build > "$RUNNER_TEMP/s08-evidence/dependency-tree.txt"
  python3 "$PROBE/verify-r0-lock-subset.py" .pangrova/metastore-v17/qualification/rust/Cargo.lock "$STORE/Cargo.lock" "$RUNNER_TEMP/s08-metadata.json" "$RUNNER_TEMP/s08-evidence/selected-host-packages.json"
fi
cargo build --manifest-path "$STORE/Cargo.toml" --locked -p meta-server --bin meta-server --message-format=json-render-diagnostics > "$RUNNER_TEMP/s08-evidence/product-cli-build.jsonl"
python3 "$PROBE/verify-build-provenance.py" cli "$RUNNER_TEMP/s08-evidence/product-cli-build.jsonl" "$(git rev-parse --show-toplevel)" "$CARGO_TARGET_DIR" "$RUNNER_TEMP/s08-evidence/product-cli-provenance.json"
"$CARGO_TARGET_DIR/debug/meta-server" --version > "$RUNNER_TEMP/s08-evidence/product-cli-version.txt"
git diff --exit-code -- "$STORE/Cargo.lock" .pangrova/metastore-v17/qualification/rust/Cargo.lock
python3 "$PROBE/verify-build-provenance.py" cli-run "$RUNNER_TEMP/s08-evidence/product-cli-provenance.json" "$RUNNER_TEMP/s08-evidence/product-cli-version.txt"
binary="$CARGO_TARGET_DIR/debug/meta-server"
echo "META_SERVER_BIN=$binary" >> "$GITHUB_ENV"
echo "sha256=$(sha256sum "$binary" | cut -d' ' -f1)" >> "$GITHUB_OUTPUT"
