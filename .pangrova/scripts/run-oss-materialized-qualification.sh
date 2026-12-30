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
attempt="local-$$-linked"
if [[ -n "${GITHUB_ENV:-}" ]]; then
  printf 'PANGROVA_LINKED_STAGE=%s\n' "$stage" >> "$GITHUB_ENV"
  attempt="$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-linked"
fi
# Same staged library, separate JVMs. Verify every requested class against this attempt.
suites=(
  IndependentOssMaterializedDatasetE2ETest
  IndependentOssTensorDatasetE2ETest
  IndependentOssLanceTensorDatasetE2ETest
  IndependentLanceOrdinaryPublicationE2ETest
  IndependentOssManagedBlobPublicationE2ETest
  IndependentIcebergCompactionE2ETest
  IndependentManagedIcebergOssE2ETest
  IndependentManagedPaimonOssE2ETest
  IndependentExternalIcebergRegistrationE2ETest
  IndependentExternalLanceRegistrationE2ETest
  IndependentExternalPaimonRegistrationE2ETest
)
suite=$(IFS=,; echo "${suites[*]}")
mvn -B -Pnative-runtime,full-regression \
  -pl pangrova-testing/pangrova-testing-integration-tests \
  -Dpangrova.acceptance.run="$attempt" -Dpangrova.e2e.reuseForks=false -Dpangrova.e2e.excludedGroups=none \
  -Dpangrova.e2e.dataset.test-source="$source_commit" \
  -Dpangrova.e2e.dataset.python="$tested_python" \
  -Dtest="$suite" -DfailIfNoTests=true -Dsurefire.failIfNoSpecifiedTests=true \
  -Dpangrova.e2e.local.isolated-connector-candidate=true \
  -Dpangrova.e2e.local.lib-dir="$stage/lib" \
  -Dpangrova.e2e.local.native-lib="$linked/libpangrova_native.so" \
  -Dpangrova.e2e.local.jar-manifest="$stage/runtime.sha256" test
python3 .pangrova/scripts/verify-surefire-selection.py "$suite" "$attempt"
# Recheck the untouched canonical role byte inventory after linked execution.
(cd "$canonical" && sha256sum -c runtime.sha256)
