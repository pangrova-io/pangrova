#!/usr/bin/env bash
# Sequential same-runner BuildKit cold/warm measurement. Never use shared cache.
set -euo pipefail
unset DOCKER_HOST BUILDKIT_HOST
[[ $# -eq 1 && ( "$1" == pair || "$1" == invalidation ) ]]
mode=$1
umask 077
root=$(git rev-parse --show-toplevel)
cd "$root"
head=$(git rev-parse HEAD)
[[ "$head" == "${GITHUB_SHA:?Run on an exact CI checkout}" ]]
[[ -z "$(git status --porcelain --untracked-files=all)" ]]
output=$(mktemp -d "${RUNNER_TEMP:?}/pangrova-cache-pair.XXXXXX")
builder="pangrova-cache-pair-${output##*.}"
probe=pangrova-worker-native/bin/apply-velox-patches.sh
original="$output/original-probe-source"
recipe=deploy/docker/Dockerfile.native-build
full_recipe="$output/original-dockerfile"
cleanup() {
  if [[ -f "$original" ]]; then
    cp -p -- "$original" "$probe"
    rm -- "$original"
  fi
  if [[ -f "$full_recipe" ]]; then
    cp -p -- "$full_recipe" "$recipe"
    rm -- "$full_recipe"
  fi
  docker buildx rm -f "$builder" >/dev/null 2>&1 || true
}
trap cleanup EXIT
docker buildx create --name "$builder" --driver docker-container >/dev/null
docker buildx inspect "$builder" --bootstrap > "$output/builder.txt"
printf 'source=%s\nplatform=linux/amd64\ntarget=native-production-dependencies\n' "$head" > "$output/metadata.txt"
docker buildx version >> "$output/metadata.txt"
uname -sm >> "$output/metadata.txt"
printf 'runner_image=%s:%s\nmode=%s\n' "${ImageOS:-unknown}" "${ImageVersion:-unknown}" "$mode" >> "$output/metadata.txt"
nproc >> "$output/metadata.txt"
build=(docker buildx bake --builder "$builder" --progress plain -f deploy/docker/docker-bake.hcl
       --set native-production-dependencies.args.NATIVE_BUILD_JOBS=2 native-production-dependencies)
capture() {
  local state=$1 start=$SECONDS
  PLATFORMS=linux/amd64 "${build[@]}" 2>&1 | tee "$output/$state.log"
  printf '%s=%s\n' "$state" "$((SECONDS - start))" | tee -a "$output/metadata.txt"
}
clean_input() {
  [[ $(git rev-parse HEAD) == "$head" && -z "$(git status --porcelain --untracked-files=all)" ]]
}
if [[ "$mode" == pair ]]; then
  for state in cold warm; do
    clean_input
    capture "$state"
  done
  python3 deploy/docker/validate-native-cache-pair.py pair "$output/cold.log" "$output/warm.log" |
    tee -a "$output/metadata.txt"
  exit 0
fi
clean_input
# Use the exact same Dockerfile path and prefix steps, not synthetic costs.
cp -p -- "$recipe" "$full_recipe"
python3 - "$recipe" <<'PYTHON'
from pathlib import Path
import sys

recipe = Path(sys.argv[1])
body = recipe.read_bytes()
marker = b"# Velox patches and function-contract inputs"
assert body.count(marker) == 1
prefix, _ = body.split(marker)
assert prefix.endswith(b"\n\n")
assert b"RUN bash /workspace/build-static-system-deps.sh " in prefix
assert b"PANGROVA_NATIVE_BUILD_PHASE=velox" not in prefix
recipe.write_bytes(prefix)
PYTHON
[[ "$(git diff --name-only)" == "$recipe" ]]
capture prefix-only
cp -p -- "$full_recipe" "$recipe"
rm -- "$full_recipe"
clean_input
cp -p -- "$probe" "$original"
printf '\n# Controlled CI cache benchmark input change; no executable change.\n' >> "$probe"
[[ "$(git diff --name-only)" == "$probe" ]]
[[ -z "$(git ls-files --others --exclude-standard)" ]]
git diff --binary -- "$probe" > "$output/velox-input-only.diff"
printf 'probe-original=%s\nprobe-perturbed=%s\n' \
  "$(git hash-object "$original")" "$(git hash-object "$probe")" >> "$output/metadata.txt"
capture velox-input-only
cp -p -- "$original" "$probe"
rm -- "$original"
clean_input
python3 deploy/docker/validate-native-cache-pair.py invalidation "$output/prefix-only.log" "$output/velox-input-only.log" | tee -a "$output/metadata.txt"
printf '%s\n' "Evidence: $output"
