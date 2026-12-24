#!/usr/bin/env bash
# Isolated linked variant: retain the canonical image and installed classifier.
# Only this separately staged test role receives its real linked classifier.
set -euo pipefail
export LC_ALL=C
[[ $# -eq 3 && "$(uname -s)" == Linux && "$(uname -m)" == x86_64 ]] || exit 1
canonical="$(realpath "$1")"
linked="$(realpath "$2")"
source_commit="$3"
tested_python="${PANGROVA_TESTED_PYTHON:?installed canonical wheel required}"
[[ -x "$tested_python" ]]
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"
[[ "$source_commit" =~ ^[0-9a-f]{40}$ && "$(git rev-parse HEAD)" == "$source_commit" ]]
[[ "$(cat "$linked/source.commit")" == "$source_commit" ]]
grep -Fx "source.commit=$source_commit" "$canonical/image-provenance.properties"
(cd "$canonical" && sha256sum -c runtime.sha256)
(cd "$linked" && sha256sum -c SHA256SUMS)
grep -Fx 'CMAKE_BUILD_TYPE:STRING=Release' "$linked/CMakeCache.txt"
grep -Fx 'PANGROVA_LINK_OSS_READER:BOOL=ON' "$linked/CMakeCache.txt"
linked_sha=$(sha256sum "$linked/libpangrova_native.so" | cut -d ' ' -f1)
canonical_sha=$(sed -n 's/^native.sha256=//p' "$canonical/image-provenance.properties")
[[ "$canonical_sha" =~ ^[0-9a-f]{64}$ && "$linked_sha" != "$canonical_sha" ]]
stage=$(mktemp -d "${RUNNER_TEMP:-/tmp}/pangrova-oss-linked-runtime.XXXXXXXX")
echo "Independent linked role runtime: $stage"
# Hardlink immutable unchanged JARs for a bounded extra staging footprint.
cp -al "$canonical/lib" "$canonical/cli" "$canonical/shuffle" "$stage/"
mvn -B clean package -pl pangrova-bundle -DskipTests \
  -Dnative.platform.classifier=linux-x86_64 -Dnative.resource.os=linux \
  -Dnative.resource.arch=x86_64 -Dnative.resource.dir="$linked" \
  -Dnative.library.path="$linked/libpangrova_native.so"
shopt -s nullglob
bundles=(pangrova-bundle/target/pangrova-bundle-*-linux-x86_64.jar)
[[ ${#bundles[@]} -eq 1 ]]
bundle="${bundles[0]}"
name="$(basename "$bundle")"
# Replacing a hardlink via a new inode cannot mutate the production stage.
[[ -f "$stage/lib/$name" && -f "$stage/lib/worker/$name" ]]
while IFS= read -r -d '' destination; do
    cp "$bundle" "$destination.qualification"
    mv "$destination.qualification" "$destination"
done < <(find "$stage/lib" -name "$name" -type f -print0)
python3 deploy/docker/freeze-runtime.py "$stage" true "$name" \
  META-INF/native/linux/x86_64/libpangrova_native.so "$linked/libpangrova_native.so"
run_identity=()
if [[ -n "${GITHUB_ENV:-}" ]]; then
  printf 'PANGROVA_LINKED_STAGE=%s\n' "$stage" >> "$GITHUB_ENV"
  run_identity=("-Dpangrova.acceptance.run=$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-linked")
fi
# The old process roles are independently verified against the pinned prior artifact.
historical=(
  "-Dpangrova.e2e.historical.lib-dir=${PANGROVA_HISTORICAL_STAGE:?}/lib"
  "-Dpangrova.e2e.historical.native-lib=$PANGROVA_HISTORICAL_STAGE/extracted/META-INF/native/linux/x86_64/libpangrova_native.so"
  "-Dpangrova.e2e.historical.jar-manifest=$PANGROVA_HISTORICAL_STAGE/runtime.sha256"
  "-Dpangrova.e2e.historical.image-provenance=$PANGROVA_HISTORICAL_STAGE/image-provenance.properties"
  "-Dpangrova.e2e.historical.image-id=${PANGROVA_HISTORICAL_IMAGE_ID:?}"
  "-Dpangrova.e2e.historical.source-commit=${PANGROVA_HISTORICAL_SOURCE:?}"
  "-Dpangrova.e2e.historical.isolated-connector-candidate=true"
  "-Dpangrova.e2e.historical.linked-lib-dir=${PANGROVA_HISTORICAL_LINKED_STAGE:?}/lib"
  "-Dpangrova.e2e.historical.linked-native-lib=${PANGROVA_HISTORICAL_LINKED_NATIVE:?}"
  "-Dpangrova.e2e.historical.linked-jar-manifest=$PANGROVA_HISTORICAL_LINKED_STAGE/runtime.sha256"
  "-Dpangrova.e2e.historical.oss.fixture-dir=${PANGROVA_HISTORICAL_OSS_FIXTURE:?}"
)
# The test itself checks the actual linked native bytes against every staged
# JNI resource. No image-provenance property is supplied to this local cohort.
# Select each named acceptance explicitly; an existing green test cannot stand in for a missing second one.
for suite in IndependentOssMaterializedDatasetE2ETest IndependentOssTensorDatasetE2ETest \
    IndependentOssLanceTensorDatasetE2ETest IndependentLanceOrdinaryPublicationE2ETest \
    IndependentOssManagedBlobPublicationE2ETest IndependentIcebergCompactionE2ETest \
    IndependentManagedIcebergOssE2ETest IndependentManagedPaimonOssE2ETest \
    IndependentExternalIcebergRegistrationE2ETest IndependentExternalLanceRegistrationE2ETest \
    IndependentExternalPaimonRegistrationE2ETest; do
  mvn -B -Pnative-runtime,full-regression \
    -pl pangrova-testing/pangrova-testing-integration-tests \
    "${run_identity[@]}" "${historical[@]}" -Dpangrova.e2e.excludedGroups=none \
    -Dpangrova.e2e.dataset.test-source="$source_commit" \
    -Dpangrova.e2e.dataset.python="$tested_python" \
    -Dtest="$suite" -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true \
    -Dpangrova.e2e.local.isolated-connector-candidate=true \
    -Dpangrova.e2e.local.lib-dir="$stage/lib" \
    -Dpangrova.e2e.local.native-lib="$linked/libpangrova_native.so" \
    -Dpangrova.e2e.local.jar-manifest="$stage/runtime.sha256" test
done
# Recheck the untouched canonical role byte inventory after linked execution.
(cd "$canonical" && sha256sum -c runtime.sha256)
