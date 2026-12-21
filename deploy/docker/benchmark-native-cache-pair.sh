#!/usr/bin/env bash
# Sequential same-runner BuildKit cold/warm measurement. Never use shared cache.
set -euo pipefail
unset DOCKER_HOST BUILDKIT_HOST
umask 077
root=$(git rev-parse --show-toplevel)
cd "$root"
head=$(git rev-parse HEAD)
[[ "$head" == "${GITHUB_SHA:?Run on an exact CI checkout}" ]]
[[ -z "$(git status --porcelain --untracked-files=all)" ]]
output=$(mktemp -d "${RUNNER_TEMP:?}/pangrova-cache-pair.XXXXXX")
builder="pangrova-cache-pair-${output##*.}"
cleanup() { docker buildx rm -f "$builder" >/dev/null 2>&1 || true; }
trap cleanup EXIT
docker buildx create --name "$builder" --driver docker-container >/dev/null
docker buildx inspect "$builder" --bootstrap > "$output/builder.txt"
printf 'source=%s\nplatform=linux/amd64\ntarget=native-production-dependencies\n' "$head" > "$output/metadata.txt"
docker buildx version >> "$output/metadata.txt"
uname -sm >> "$output/metadata.txt"
build=(docker buildx bake --builder "$builder" --progress plain -f deploy/docker/docker-bake.hcl
       --set native-production-dependencies.args.NATIVE_BUILD_JOBS=2 native-production-dependencies)
for state in cold warm; do
  [[ $(git rev-parse HEAD) == "$head" && -z "$(git status --porcelain --untracked-files=all)" ]]
  start=$SECONDS
  PLATFORMS=linux/amd64 "${build[@]}" 2>&1 | tee "$output/$state.log"
  printf '%s=%s\n' "$state" "$((SECONDS - start))" | tee -a "$output/metadata.txt"
done
python3 deploy/docker/validate-native-cache-pair.py "$output/cold.log" "$output/warm.log" |
  tee -a "$output/metadata.txt"
printf '%s\n' "Evidence: $output"
