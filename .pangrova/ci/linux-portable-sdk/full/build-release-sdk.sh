#!/usr/bin/env bash
# Actual existing Release SDK producer; use a fixed, private container userspace.
set -euo pipefail
[[ "$(uname -m)" == x86_64 && "$PWD" == /workspace ]]
[[ "${PANGROVA_HOME:?}" == /opt/pangrova-ci/.pangrova ]]
[[ "${CPU_TARGET:?}" == avx && "${PANGROVA_PRODUCTION_BUILD:?}" == OFF ]]
export CC=gcc-13 CXX=g++-13
export CFLAGS='-march=x86-64-v3 -mtune=generic'
export CXXFLAGS="$CFLAGS"
export CMAKE_EXPORT_COMPILE_COMMANDS=ON
export PANGROVA_NATIVE_BUILD_DIR=/opt/pangrova-ci/build-scratch
export PANGROVA_AWS_PREPARE_SCRIPT=/workspace/pangrova-velox/bin/prepare-aws-sdk-source.sh
export CMAKE_BUILD_PARALLEL_LEVEL=2 BUILD_THREADS=2
export PANGROVA_FUNCTION_CONTRACT_PYTHON=python3
export GIT_CONFIG_COUNT=2 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0=/workspace GIT_CONFIG_KEY_1=http.version GIT_CONFIG_VALUE_1=HTTP/1.1
mkdir -p /opt/pangrova-ci/evidence "$PANGROVA_NATIVE_BUILD_DIR"
evidence=/opt/pangrova-ci/evidence
git rev-parse HEAD > "$evidence/source.commit"
git ls-files -z -- pangrova-velox/bin pangrova-velox/patches pangrova-velox/dependency-versions.txt \
  pangrova-velox/patch_flight_types.py pangrova-velox/cmake/dependency-checks \
  pangrova-velox/tools/function-contracts pangrova-protocol/tools/function-contracts \
  pangrova-protocol/src/main/resources/function-contracts/execution-selection.json \
  .pangrova/ci/linux-portable-sdk | xargs -0 sha256sum > "$evidence/source-inputs.sha256"
gcc-13 -dumpfullversion > "$evidence/compiler.txt"
cmake --version >> "$evidence/compiler.txt"
ninja --version >> "$evidence/compiler.txt"
rustc --version >> "$evidence/compiler.txt"
uv --version >> "$evidence/compiler.txt"
java -version 2>> "$evidence/compiler.txt"
bash pangrova-velox/bin/setup-native-build-env.sh --check-tools
if ! strace -f -e trace=execve -s 65535 -o "$evidence/build.execve" \
  bash -x pangrova-velox/bin/setup-native-build-env.sh > "$evidence/build.log" 2>&1; then
  tail -160 "$evidence/build.log" >&2
  exit 1
fi
root="$PANGROVA_HOME"
for file in env.sh native-deps/bin/protoc native-deps/bin/grpc_cpp_plugin \
  native-deps/lib/libarrow_flight.so velox/_build/release/lib/libvelox.a \
  velox/_build/release/lib/libvelox.a.pangrova-provenance; do
  test -s "$root/$file"
done
grep -Fx 'CMAKE_BUILD_TYPE:STRING=Release' "$root/velox/_build/release/CMakeCache.txt"
# Capture actual Ninja invocations before discarding any isolated intermediates.
ninja -C "$root/velox/_build/release" -t commands > "$evidence/velox.commands"
python3 .pangrova/ci/linux-portable-sdk/full/verify-x86-commands.py "$evidence/velox.commands"
python3 .pangrova/ci/linux-portable-sdk/full/verify-x86-commands.py "$evidence/build.execve" --execve
find "$PANGROVA_NATIVE_BUILD_DIR" "$root/velox" -type f -name compile_commands.json -print0 |
  sort -z | xargs -0 -r sha256sum > "$evidence/compile-manifests.sha256"
test -s "$evidence/compile-manifests.sha256"
dpkg-query -W -f '${binary:Package}=${Version} ${db:Status-Status}\n' | LC_ALL=C sort > "$evidence/packages.txt"
sha256sum "$root/velox/_build/release/lib/libvelox.a" "$root/velox/_build/release/lib/libvelox.a.pangrova-provenance" \
  "$root/native-deps/lib/libarrow_flight.so" /usr/local/lib/libfolly.a > "$evidence/link-witness.sha256"
# Keep the actual SDK/source/receipts; isolated compiler objects aren't inputs to
# the downstream build. Never delete any mounted host caches or shared state.
find "$root/velox/_build/release" -type f \( -name '*.o' -o -name '*.obj' \) -delete
rm -rf -- "$PANGROVA_NATIVE_BUILD_DIR"
sha256sum -c "$evidence/link-witness.sha256"
